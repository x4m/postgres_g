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
};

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

	if (dns->status != ARES_SUCCESS || !dns->result || !dns->result->nodes)
	{
		libpq_append_conn_error(conn, "could not translate host name \"%s\" to address: %s",
								PQhost(conn), ares_strerror(dns->status));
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
	ai = dns->result->nodes;
	for (int i = 0; i < conn->naddr; i++, ai = ai->ai_next)
	{
		conn->addr[i].family = ai->ai_family;
		memcpy(&conn->addr[i].addr.addr, ai->ai_addr, ai->ai_addrlen);
		conn->addr[i].addr.salen = ai->ai_addrlen;
	}
	ret = 0;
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
	int			rc;
#ifdef HAVE_SYS_EPOLL_H
	struct epoll_event ev = {.events = EPOLLIN};
#endif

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

	hints.ai_socktype = SOCK_STREAM;
	hints.ai_family = AF_UNSPEC;
	ares_getaddrinfo(dns->channel, host, port, &hints, address_result, dns);
	return pqDnsPoll(conn);

io_error:
	libpq_append_conn_error(conn, "could not create DNS multiplexer: %m");
	pqDnsCleanup(conn);
	return -1;
}
