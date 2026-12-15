/*-------------------------------------------------------------------------
 *
 * fe-dns.c
 *	  Asynchronous name resolution for libpq.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/interfaces/libpq/fe-dns.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres_fe.h"

#include <ares.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#ifdef HAVE_SYS_EPOLL_H
#include <sys/epoll.h>
#include <sys/timerfd.h>
#else
#include <sys/event.h>
#endif

#include "libpq-fe.h"
#include "libpq-int.h"

/*
 * Like libpq-oauth, expose a single readable descriptor to PQsocket().
 * Unlike curl, we consume the events here, including the timer event.
 * Never enable c-ares's event thread or reinitialize a live channel.
 */
struct pg_dns
{
	ares_channel_t *channel;
	int			mux;
	int			firstwait;
#ifdef HAVE_SYS_EPOLL_H
	int			timer;
#endif
	int			io_error;
	bool		done;
	int			status;
	struct ares_addrinfo *result;
	const char *retry_name;		/* filter Additional addresses for this lookup */
	char		owner[255];		/* 253 bytes, optional final dot and NUL */
	ares_dns_record_t *answer;
};

struct svc_target
{
	enum
	{
		TRY_ADDITIONAL,
		RETRY_BY_NAME,
		RESOLVE_BY_NAME
	}			lookup;
	const char *name;
	uint16		priority;
	char		port[6];
};

struct pg_svcb
{
	pg_conn_host *origin;
	ares_dns_record_t *answer;
	struct svc_target targets[FLEXIBLE_ARRAY_MEMBER];
};

/*
 * Hosts borrow the configured service identity and password, never the
 * DNS target name.  Restore the original single host before PQreset.
 */
void
pqDnsReset(PGconn *conn)
{
	struct pg_svcb *svc = conn->svcb;

	if (!svc)
		return;
	free(conn->connhost);
	conn->connhost = svc->origin;
	conn->whichhost = 0;
	conn->nconnhost = 1;
	ares_dns_record_destroy(svc->answer);
	free(svc);
	conn->svcb = NULL;
}

static void
service_result(void *arg, ares_status_t status, size_t timeouts,
			   const ares_dns_record_t *answer)
{
	struct pg_dns *dns = arg;

	if (status == ARES_SUCCESS)
	{
		dns->answer = ares_dns_record_duplicate(answer);
		if (!dns->answer)
			status = ARES_ENOMEM;
	}
	dns->status = status;
	dns->done = true;
}

static int
compare_targets(const void *a, const void *b)
{
	const struct svc_target *ta = a;
	const struct svc_target *tb = b;

	return (int) ta->priority - (int) tb->priority;
}

/*
 * Map ServiceMode records to hosts, not addresses of a single host:
 * target_session_attrs skips all remaining addresses of a rejected host.
 */
static int
install_targets(PGconn *conn, struct pg_dns *dns)
{
	struct pg_svcb *svc;
	pg_conn_host *hosts;
	const char *owner = dns->owner;
	size_t		count;
	int			n = 0;

	if (!dns->answer)
	{
		libpq_append_conn_error(conn, "could not resolve service \"%s\": %s",
								dns->owner, ares_strerror(dns->status));
		return -1;
	}

	count = ares_dns_record_rr_cnt(dns->answer, ARES_SECTION_ANSWER);
	svc = calloc(1, sizeof(*svc) + count * sizeof(struct svc_target));
	if (!svc)
		goto oom;

	/* Follow only CNAMEs in this answer, without changing the TLS name. */
	for (int depth = 0;; depth++)
	{
		const char *alias = NULL;

		for (size_t i = 0; i < count; i++)
		{
			const ares_dns_rr_t *rr = ares_dns_record_rr_get_const(dns->answer, ARES_SECTION_ANSWER, i);

			if (ares_dns_rr_get_type(rr) == ARES_REC_TYPE_CNAME &&
				ares_dns_rr_get_class(rr) == ARES_CLASS_IN &&
				pg_strcasecmp(ares_dns_rr_get_name(rr), owner) == 0)
			{
				alias = ares_dns_rr_get_str(rr, ARES_RR_CNAME_CNAME);
				break;
			}
		}
		if (!alias)
			break;
		if (depth >= 16)
			goto invalid;
		owner = alias;
	}

	for (size_t i = 0; i < count; i++)
	{
		const ares_dns_rr_t *rr = ares_dns_record_rr_get_const(dns->answer, ARES_SECTION_ANSWER, i);
		struct svc_target *t = &svc->targets[n];
		const unsigned char *val;
		size_t		len;
		int			prev = -1;
		bool		usable = true;

		if (ares_dns_rr_get_type(rr) != ARES_REC_TYPE_SVCB ||
			ares_dns_rr_get_class(rr) != ARES_CLASS_IN ||
			pg_strcasecmp(ares_dns_rr_get_name(rr), owner) != 0)
			continue;

		t->priority = ares_dns_rr_get_u16(rr, ARES_RR_SVCB_PRIORITY);
		t->name = ares_dns_rr_get_str(rr, ARES_RR_SVCB_TARGET);
		/* Only ServiceMode records with an explicit target are supported. */
		if (!t->priority || !t->name || !*t->name || strcmp(t->name, ".") == 0)
			goto invalid;

		for (size_t j = 0; j < ares_dns_rr_get_opt_cnt(rr, ARES_RR_SVCB_PARAMS); j++)
		{
			int			key = ares_dns_rr_get_opt(rr, ARES_RR_SVCB_PARAMS,
												  j, &val, &len);

			if (key <= prev || key == 65535)
				goto invalid;
			prev = key;
			switch (key)
			{
				case ARES_SVCB_PARAM_MANDATORY:
					if (!len || len % 2)
						goto invalid;
					for (size_t k = 0; k < len; k += 2)
					{
						int			id = (val[k] << 8) | val[k + 1];
						const unsigned char *data;
						size_t		size;

						if (id == 0 ||
							(k && id <= ((val[k - 2] << 8) | val[k - 1])) ||
							!ares_dns_rr_get_opt_byid(rr, ARES_RR_SVCB_PARAMS,
													  id, &data, &size))
							goto invalid;
						if (id != ARES_SVCB_PARAM_PORT)
							usable = false;
					}
					break;
				case ARES_SVCB_PARAM_NO_DEFAULT_ALPN:
					if (len)
						goto invalid;
					/* This client only supports the default protocol. */
					usable = false;
					break;
				case ARES_SVCB_PARAM_PORT:
					if (len != 2 || !(val[0] || val[1]))
						goto invalid;
					snprintf(t->port, sizeof(t->port), "%d", (val[0] << 8) | val[1]);
					break;
				case ARES_SVCB_PARAM_IPV4HINT:
				case ARES_SVCB_PARAM_IPV6HINT:
					if (!len || len % (key == ARES_SVCB_PARAM_IPV4HINT ? 4 : 16))
						goto invalid;
					break;
			}
		}
		if (usable)
			n++;
		else
			memset(t, 0, sizeof(*t));
	}
	if (!n)
		goto invalid;

	qsort(svc->targets, n, sizeof(struct svc_target), compare_targets);
	hosts = calloc(n, sizeof(*hosts));
	if (!hosts)
		goto oom;
	for (int i = 0; i < n; i++)
	{
		hosts[i] = conn->connhost[0];
		if (svc->targets[i].port[0])
			hosts[i].port = svc->targets[i].port;
	}

	svc->origin = conn->connhost;
	svc->answer = dns->answer;
	dns->answer = NULL;
	conn->svcb = svc;
	conn->connhost = hosts;
	conn->nconnhost = n;
	conn->whichhost = -1;
	return 1;					/* restart the host loop */

invalid:
	libpq_append_conn_error(conn, "invalid or unsupported SVCB response for \"%s\"", dns->owner);
	free(svc);
	return -1;

oom:
	libpq_append_conn_error(conn, "out of memory");
	free(svc);
	return -1;
}

static void
add_address(PGconn *conn, int family, const void *bytes, uint16 port)
{
	AddrInfo   *addr = &conn->addr[conn->naddr++];

	addr->family = family;
	if (family == AF_INET)
	{
		struct sockaddr_in *v4 = (struct sockaddr_in *) &addr->addr.addr;

		v4->sin_family = AF_INET;
		v4->sin_port = htons(port);
		memcpy(&v4->sin_addr, bytes, 4);
		addr->addr.salen = sizeof(*v4);
	}
	else
	{
		struct sockaddr_in6 *v6 = (struct sockaddr_in6 *) &addr->addr.addr;

		v6->sin6_family = AF_INET6;
		v6->sin6_port = htons(port);
		memcpy(&v6->sin6_addr, bytes, 16);
		addr->addr.salen = sizeof(*v6);
	}
#ifdef HAVE_STRUCT_SOCKADDR_SA_LEN
	((struct sockaddr *) &addr->addr.addr)->sa_len = addr->addr.salen;
#endif
}

/* Use only matching address records, not ipv4hint or ipv6hint. */
static const void *
additional_address(const ares_dns_rr_t *rr, const char *name, int *family)
{
	if (ares_dns_rr_get_class(rr) != ARES_CLASS_IN ||
		pg_strcasecmp(ares_dns_rr_get_name(rr), name) != 0)
		return NULL;
	if (ares_dns_rr_get_type(rr) == ARES_REC_TYPE_A)
	{
		*family = AF_INET;
		return ares_dns_rr_get_addr(rr, ARES_RR_A_ADDR);
	}
	if (ares_dns_rr_get_type(rr) == ARES_REC_TYPE_AAAA)
	{
		*family = AF_INET6;
		return ares_dns_rr_get_addr6(rr, ARES_RR_AAAA_ADDR);
	}
	return NULL;
}

static int
service_addresses(PGconn *conn, struct svc_target *t, uint16 port)
{
	const ares_dns_record_t *answer = conn->svcb->answer;
	size_t		count = ares_dns_record_rr_cnt(answer, ARES_SECTION_ADDITIONAL);

	if (!count || t->lookup != TRY_ADDITIONAL)
		return 0;
	conn->addr = calloc(count, sizeof(AddrInfo));
	if (!conn->addr)
	{
		libpq_append_conn_error(conn, "out of memory");
		return -1;
	}
	conn->whichaddr = conn->naddr = 0;
	for (size_t i = 0; i < count; i++)
	{
		const ares_dns_rr_t *rr = ares_dns_record_rr_get_const(answer, ARES_SECTION_ADDITIONAL, i);
		int			family;
		const void *bytes = additional_address(rr, t->name, &family);

		if (bytes)
			add_address(conn, family, bytes, port);
	}
	if (!conn->naddr)
	{
		free(conn->addr);
		conn->addr = NULL;
		return 0;
	}
	return 1;
}

/*
 * Retry a target by name only after exhausting its Additional addresses.
 * A role mismatch must leave them usable on the second prefer-standby pass.
 */
bool
pqDnsRetry(PGconn *conn)
{
	struct svc_target *t = &conn->svcb->targets[conn->whichhost];

	if (t->lookup != TRY_ADDITIONAL)
		return false;
	t->lookup = RETRY_BY_NAME;
	return true;
}

/* A fresh lookup can return some or all of the addresses we just tried. */
static bool
address_tried(PGconn *conn, const struct ares_addrinfo_node *ai)
{
	const ares_dns_record_t *answer = conn->svcb->answer;
	size_t		count = ares_dns_record_rr_cnt(answer, ARES_SECTION_ADDITIONAL);

	for (size_t i = 0; i < count; i++)
	{
		const ares_dns_rr_t *rr = ares_dns_record_rr_get_const(answer, ARES_SECTION_ADDITIONAL, i);
		int			family;
		const void *bytes = additional_address(rr, conn->dns->retry_name, &family);

		if (!bytes || family != ai->ai_family)
			continue;
		if (family == AF_INET &&
			memcmp(&((struct sockaddr_in *) ai->ai_addr)->sin_addr, bytes, 4) == 0)
			return true;
		if (family == AF_INET6 && !((struct sockaddr_in6 *) ai->ai_addr)->sin6_scope_id &&
			memcmp(&((struct sockaddr_in6 *) ai->ai_addr)->sin6_addr, bytes, 16) == 0)
			return true;
	}
	return false;
}

/* c-ares calls this whenever its interest in a socket changes. */
static void
socket_state(void *arg, ares_socket_t fd, int rd, int wr)
{
	struct pg_dns *dns = arg;
#ifdef HAVE_SYS_EPOLL_H
	struct epoll_event ev = {0};

	ev.data.fd = fd;
	ev.events = (rd ? EPOLLIN : 0) | (wr ? EPOLLOUT : 0);
	if (!rd && !wr)
	{
		if (epoll_ctl(dns->mux, EPOLL_CTL_DEL, fd, NULL) < 0 && errno != ENOENT)
			dns->io_error = errno;
	}
	else if (epoll_ctl(dns->mux, EPOLL_CTL_ADD, fd, &ev) < 0 &&
			 (errno != EEXIST || epoll_ctl(dns->mux, EPOLL_CTL_MOD, fd, &ev) < 0))
		dns->io_error = errno;
#else
	struct kevent ev;

	for (int i = 0; i < 2; i++)
	{
		bool		watch = i == 0 ? rd : wr;

		EV_SET(&ev, fd, i == 0 ? EVFILT_READ : EVFILT_WRITE,
			   watch ? EV_ADD : EV_DELETE, 0, 0, NULL);
		if (kevent(dns->mux, &ev, 1, NULL, 0, NULL) < 0 &&
			(watch || errno != ENOENT))
			dns->io_error = errno;
	}
#endif
}

/* Arm even if the resolver expects no further socket activity. */
static int
arm_timer(struct pg_dns *dns)
{
	struct timeval tv;
#ifdef HAVE_SYS_EPOLL_H
	struct itimerspec spec = {0};
#else
	struct kevent ev;
#endif

	if (!ares_timeout(dns->channel, NULL, &tv))
	{
		errno = EINVAL;
		return -1;
	}
#ifdef HAVE_SYS_EPOLL_H
	spec.it_value.tv_sec = tv.tv_sec;
	spec.it_value.tv_nsec = Max(tv.tv_usec * 1000L, 1L);
	return timerfd_settime(dns->timer, 0, &spec, NULL);
#else
	/* On macOS, EV_ADD alone doesn't clear a queued timer event. */
	EV_SET(&ev, 1, EVFILT_TIMER, EV_DELETE, 0, 0, NULL);
	if (kevent(dns->mux, &ev, 1, NULL, 0, NULL) < 0 && errno != ENOENT)
		return -1;
	EV_SET(&ev, 1, EVFILT_TIMER, EV_ADD | EV_ONESHOT, 0,
		   Max(tv.tv_sec * 1000L + (tv.tv_usec + 999) / 1000, 1L), NULL);
	return kevent(dns->mux, &ev, 1, NULL, 0, NULL);
#endif
}

static void
address_result(void *arg, int status, int timeouts, struct ares_addrinfo *result)
{
	struct pg_dns *dns = arg;

	dns->result = result;
	dns->status = status;
	dns->done = true;
}

void
pqDnsCleanup(PGconn *conn)
{
	struct pg_dns *dns = conn->dns;

	if (!dns)
		return;
	/* Destruction can itself invoke callbacks. */
	if (dns->channel)
		ares_destroy(dns->channel);
	if (dns->result)
		ares_freeaddrinfo(dns->result);
	if (dns->answer)
		ares_dns_record_destroy(dns->answer);
	if (dns->mux >= 0)
		close(dns->mux);
	if (dns->firstwait >= 0)
		close(dns->firstwait);
#ifdef HAVE_SYS_EPOLL_H
	if (dns->timer >= 0)
		close(dns->timer);
#endif
	free(dns);
	conn->dns = NULL;
	conn->altsock = PGINVALID_SOCKET;
}

/*
 * PQconnectStart promises a writable first wait, even though the DNS
 * multiplexer only becomes readable.  Wake the caller once, immediately.
 */
bool
pqDnsFirstWait(PGconn *conn)
{
	int			fd = socket(AF_INET, SOCK_DGRAM, 0);

	conn->dns->firstwait = fd;
	if (fd < 0 || fcntl(fd, F_SETFD, FD_CLOEXEC) < 0)
	{
		libpq_append_conn_error(conn, "could not create socket for DNS lookup: %m");
		return false;
	}
	conn->altsock = fd;
	return true;
}

/* Process one batch.  Both multiplexers are level-triggered. */
static int
process_events(struct pg_dns *dns)
{
	ares_fd_events_t fds[8];
	size_t		nfds = 0;
	int			n;
#ifdef HAVE_SYS_EPOLL_H
	struct epoll_event events[lengthof(fds)];

	n = epoll_wait(dns->mux, events, lengthof(events), 0);
#else
	struct kevent events[lengthof(fds)];
	struct timespec nowait = {0};

	n = kevent(dns->mux, NULL, 0, events, lengthof(events), &nowait);
#endif
	if (n < 0 && errno != EINTR)
		return -1;
	for (int i = 0; i < n; i++)
	{
#ifdef HAVE_SYS_EPOLL_H
		uint32		mask = events[i].events;

		if (events[i].data.fd == dns->timer)
			continue;
		fds[nfds].fd = events[i].data.fd;
		fds[nfds].events =
			(mask & (EPOLLIN | EPOLLERR | EPOLLHUP) ? ARES_FD_EVENT_READ : 0) |
			(mask & (EPOLLOUT | EPOLLERR | EPOLLHUP) ? ARES_FD_EVENT_WRITE : 0);
		nfds++;
#else
		size_t		j;

		if (events[i].filter == EVFILT_TIMER)
			continue;

		/* kqueue can report read and write separately for the same fd. */
		for (j = 0; j < nfds; j++)
			if (fds[j].fd == (int) events[i].ident)
				break;
		if (j == nfds)
		{
			fds[j].fd = events[i].ident;
			fds[j].events = 0;
			nfds++;
		}
		fds[j].events |= events[i].filter == EVFILT_READ ?
			ARES_FD_EVENT_READ : ARES_FD_EVENT_WRITE;
#endif
	}
	return ares_process_fds(dns->channel, nfds ? fds : NULL, nfds, 0);
}

/*
 * Use resolve_next_host's return convention.  A zero return with conn->dns
 * still set means wait for readability and come back to pqDnsPoll().
 */
int
pqDnsPoll(PGconn *conn)
{
	struct pg_dns *dns = conn->dns;
	struct ares_addrinfo_node *ai;
	int			ret = -1;

	if (dns->firstwait >= 0)
	{
		close(dns->firstwait);
		dns->firstwait = -1;
	}
	if (!dns->done && !dns->io_error)
	{
		int			rc = process_events(dns);

		if (rc < 0)
			goto io_error;
		if (rc != ARES_SUCCESS)
		{
			libpq_append_conn_error(conn, "could not process DNS events: %s", ares_strerror(rc));
			goto done;
		}
	}
	if (dns->io_error)
	{
		errno = dns->io_error;
		goto io_error;
	}
	if (!dns->done)
	{
		if (arm_timer(dns) < 0)
			goto io_error;
		conn->altsock = dns->mux;
		return 0;
	}

	if (dns->owner[0])
	{
		ret = install_targets(conn, dns);
		goto done;
	}

	if (dns->status != ARES_SUCCESS || !dns->result || !dns->result->nodes)
	{
		libpq_append_conn_error(conn, "could not translate host name \"%s\" to address: %s",
								conn->svcb ? conn->svcb->targets[conn->whichhost].name : PQhost(conn),
								ares_strerror(dns->status));
		ret = 1;
		goto done;
	}

	conn->naddr = conn->whichaddr = 0;
	for (ai = dns->result->nodes; ai; ai = ai->ai_next)
		conn->naddr++;
	conn->addr = calloc(conn->naddr, sizeof(AddrInfo));
	if (!conn->addr)
	{
		libpq_append_conn_error(conn, "out of memory");
		goto done;
	}
	conn->naddr = 0;
	for (ai = dns->result->nodes; ai; ai = ai->ai_next)
	{
		AddrInfo   *addr = &conn->addr[conn->naddr];

		if (dns->retry_name && address_tried(conn, ai))
			continue;
		addr->family = ai->ai_family;
		memcpy(&addr->addr.addr, ai->ai_addr, ai->ai_addrlen);
		addr->addr.salen = ai->ai_addrlen;
		conn->naddr++;
	}
	ret = conn->naddr ? 0 : 1;
	goto done;

io_error:
	libpq_append_conn_error(conn, "could not wait for DNS lookup: %m");
done:
	pqDnsCleanup(conn);
	return ret;
}

/* Initialize once for the lifetime of libpq, not once per connection. */
static int	library_status;
static pthread_once_t library_once = PTHREAD_ONCE_INIT;

static void
init_library(void)
{
	library_status = ares_library_init(ARES_LIB_INIT_ALL);
}

int
pqDnsStart(PGconn *conn, const char *host, const char *port)
{
	struct pg_dns *dns;
	struct ares_options options = {0};
	struct ares_addrinfo_hints hints = {0};
	const char *retry_name = NULL;
	char		target[256];
	int			rc;
#ifdef HAVE_SYS_EPOLL_H
	struct epoll_event ev = {.events = EPOLLIN};
#endif

	if (conn->svcb)
	{
		struct svc_target *t = &conn->svcb->targets[conn->whichhost];

		rc = service_addresses(conn, t, atoi(port));
		if (rc)
			return rc < 0 ? -1 : 0;

		/* Consume the retry even if connect_timeout interrupts the lookup. */
		if (t->lookup == RETRY_BY_NAME)
			retry_name = t->name;
		t->lookup = RESOLVE_BY_NAME;

		/* TargetName is absolute: don't append a local search domain. */
		if (snprintf(target, sizeof(target), "%s.", t->name) >= (int) sizeof(target))
		{
			libpq_append_conn_error(conn, "SVCB target name is too long");
			return 1;
		}
		host = target;
	}

	if (pthread_once(&library_once, init_library) != 0 ||
		library_status != ARES_SUCCESS)
	{
		libpq_append_conn_error(conn, "could not initialize c-ares");
		return -1;
	}

	dns = conn->dns = calloc(1, sizeof(*dns));
	if (!dns)
	{
		libpq_append_conn_error(conn, "out of memory");
		return -1;
	}
	dns->firstwait = -1;
	dns->retry_name = retry_name;
#ifdef HAVE_SYS_EPOLL_H
	dns->timer = -1;
	dns->mux = epoll_create1(EPOLL_CLOEXEC);
	if (dns->mux < 0)
		goto io_error;
	dns->timer = timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC);
	ev.data.fd = dns->timer;
	if (dns->timer < 0 ||
		epoll_ctl(dns->mux, EPOLL_CTL_ADD, dns->timer, &ev) < 0)
		goto io_error;
#else
	dns->mux = kqueue();
	if (dns->mux < 0 || fcntl(dns->mux, F_SETFD, FD_CLOEXEC) < 0)
		goto io_error;
#endif

	options.sock_state_cb = socket_state;
	options.sock_state_cb_data = dns;
	rc = ares_init_options(&dns->channel, &options, ARES_OPT_SOCK_STATE_CB);
	if (rc != ARES_SUCCESS)
	{
		libpq_append_conn_error(conn, "could not initialize DNS resolver: %s", ares_strerror(rc));
		pqDnsCleanup(conn);
		return -1;
	}

	if (strcmp(conn->dns_lookup, "svcb") == 0 && !conn->svcb)
	{
		size_t		len;

		len = snprintf(dns->owner, sizeof(dns->owner), "_postgresql.%s", host);
		if (len >= sizeof(dns->owner) ||
			(len == sizeof(dns->owner) - 1 && dns->owner[len - 1] != '.'))
		{
			libpq_append_conn_error(conn, "service name is too long");
			pqDnsCleanup(conn);
			return -1;
		}
		if (dns->owner[len - 1] == '.')
			dns->owner[len - 1] = '\0';
		ares_query_dnsrec(dns->channel, dns->owner, ARES_CLASS_IN,
						  ARES_REC_TYPE_SVCB, service_result, dns, NULL);
		return pqDnsPoll(conn);
	}

	hints.ai_socktype = SOCK_STREAM;
	hints.ai_family = AF_UNSPEC;
	ares_getaddrinfo(dns->channel, host, port, &hints, address_result, dns);
	return pqDnsPoll(conn);

io_error:
	libpq_append_conn_error(conn, "could not create DNS multiplexer: %m");
	pqDnsCleanup(conn);
	return -1;
}
