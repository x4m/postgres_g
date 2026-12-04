# Copyright (c) 2026, PostgreSQL Global Development Group

package WalPrefix;

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;

# First try the completed history as a control, then the first record of
# each kind.  With a seed, also try a later occurrence where available.
sub targets
{
	my ($primary, $lo, $hi) = @_;
	my $seed = $ENV{PG_TEST_WAL_PREFIX_SEED} // 0;
	die 'expected an unsigned integer seed' unless $seed =~ /\A[0-9]+\z/;
	my $sample = $seed eq '0' ? 'false' : 'sample_rank = 1';
	my $rows = $primary->safe_psql('postgres', qq{
		WITH records AS (
			SELECT start_lsn, end_lsn, resource_manager, record_type,
			       row_number() OVER (ORDER BY start_lsn) AS n
			FROM pg_get_wal_records_info('$lo', '$hi')
		), ranked AS (
			SELECT *, row_number() OVER
				(PARTITION BY resource_manager, record_type ORDER BY n) AS k,
				max(n) OVER () AS last_n
			FROM records
		), sampled AS (
			SELECT *, row_number() OVER
				(PARTITION BY resource_manager, record_type
				 ORDER BY (k = 1), md5(n::text || ':$seed'), n) AS sample_rank
			FROM ranked
		)
		SELECT start_lsn, end_lsn, resource_manager, record_type
		FROM sampled WHERE n = last_n OR k = 1 OR $sample
		ORDER BY (n = last_n) DESC, n});
	die "empty WAL window $lo..$hi" unless length $rows;
	return map { [split /\|/] } split /\n/, $rows;
}

# Recover an independent copy of the same backup for each selected WAL record.
# The primary must archive the WAL for all targets.  Each target carries
# record start/end LSNs; PITR takes the former, replay reports the
# latter.  Don't let a check accidentally exercise a later, completed action.
sub visit
{
	my ($primary, $backup, $targets, $check) = @_;
	my $i = 0;
	for my $target (@$targets)
	{
		my ($start, $end, $rmgr, $type) = @$target;
		my $node = PostgreSQL::Test::Cluster->new('prefix_' . ++$i);
		$node->init_from_backup($primary, $backup, has_restoring => 1);
		$node->append_conf('postgresql.conf', qq[
archive_mode = off
recovery_target_timeline = 'current'
recovery_target_lsn = '$start'
recovery_target_inclusive = on
recovery_target_action = 'pause'
]);
		$node->start;
		$node->poll_query_until('postgres',
			q{SELECT pg_get_wal_replay_pause_state() = 'paused'})
		  or die "replay did not pause at $start";
		my $actual = $node->safe_psql('postgres',
			'SELECT pg_last_wal_replay_lsn()');
		die "at $start expected replay end $end, got $actual"
		  unless $actual eq $end;
		$node->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');
		$node->poll_query_until('postgres', 'SELECT NOT pg_is_in_recovery()')
		  or die "recovery did not end after $start";
		my $ok = $check->($node, "$rmgr/$type at $start");
		$node->teardown_node;
		last unless $ok;
		$node->clean_node unless defined $ENV{PG_TEST_NOCLEAN};
	}
}

1;
