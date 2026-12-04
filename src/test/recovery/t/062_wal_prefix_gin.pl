# Copyright (c) 2026, PostgreSQL Global Development Group
#
# Search for discrepancies between GIN and heap scans after PITR into an
# index insertion.  Do not depend on specific page numbers or split LSNs.
use strict;
use warnings FATAL => 'all';
use FindBin;
use lib "$FindBin::RealBin/..";
use PostgreSQL::Test::Cluster;
use Test::More;
use WalPrefix;

plan skip_all => 'set PG_TEST_EXTRA=wal_prefix to test recovery at WAL prefixes'
  unless ($ENV{PG_TEST_EXTRA} // '') =~ /\bwal_prefix\b/;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(has_archiving => 1, allows_streaming => 1);
$primary->append_conf('postgresql.conf', 'autovacuum = off');
$primary->start;
$primary->safe_psql('postgres', q{
	CREATE EXTENSION pg_walinspect;
	CREATE TABLE docs (id integer, tags int[]);
	INSERT INTO docs SELECT i, '{1}' FROM generate_series(1,120000) i;
	CREATE INDEX docs_tags ON docs USING gin(tags) WITH (fastupdate = off);
	DELETE FROM docs WHERE id BETWEEN 15001 AND 40000});
$primary->safe_psql('postgres', 'VACUUM (INDEX_CLEANUP ON) docs');
$primary->backup('base');
my $lo = $primary->safe_psql('postgres', 'SELECT pg_current_wal_insert_lsn()');

# Fill the hole in batches.  Earlier batches remain visible when recovery
# ends part-way through a later insertion.
for (my $i = 1; $i <= 25000; $i += 500)
{
	$primary->safe_psql('postgres', qq{
		INSERT INTO docs SELECT -g, '{1}' FROM generate_series($i, $i+499) g});
}
my $hi = $primary->safe_psql('postgres', 'SELECT pg_current_wal_flush_lsn()');
my @targets = WalPrefix::targets($primary, $lo, $hi);
ok((grep { $_->[2] eq 'Gin' && $_->[3] eq 'SPLIT' } @targets),
	'workload generated GIN splits') or BAIL_OUT('no split in window');
$primary->safe_psql('postgres', 'SELECT pg_switch_wal()');

# A completed-prefix control comes first.  Compare bags, not counts.  Keep
# the SQL plans in the output so a planner fallback cannot hide an omission.
my $probe = q{SELECT id FROM docs WHERE tags @> '{1}'};
sub check_scans
{
	my ($node, $label) = @_;
	my $out = $node->safe_psql('postgres', qq{
		BEGIN ISOLATION LEVEL REPEATABLE READ;
		SET LOCAL enable_seqscan = on;
		SET LOCAL enable_bitmapscan = off;
		EXPLAIN (COSTS OFF) $probe;
		CREATE TEMP TABLE h ON COMMIT DROP AS $probe;
		SET LOCAL enable_seqscan = off;
		SET LOCAL enable_bitmapscan = on;
		EXPLAIN (COSTS OFF) $probe;
		CREATE TEMP TABLE g ON COMMIT DROP AS $probe;
		SELECT * FROM
			(SELECT count(*), min(id) FROM (TABLE h EXCEPT ALL TABLE g) d) missing,
			(SELECT count(*), min(id) FROM (TABLE g EXCEPT ALL TABLE h) d) extra;
		COMMIT});
	die "unexpected scan plans: $out"
	  unless $out =~ /Seq Scan on docs/ && $out =~ /Bitmap Index Scan on docs_tags/;
	my ($diff) = $out =~ /([^\n]+)$/;
	return is($diff, '0||0|', "$label: missing and extra IDs (count, first)");
}

WalPrefix::visit($primary, 'base', \@targets,
	sub {
		my ($node, $start) = @_;
		return 0 unless check_scans($node, "$start after promotion");
		# Progressively empty ranges of the posting tree.  Do not inspect
		# the tree to find a particular sibling to delete.
		for my $lower (80000, 60000, 45000, 30000, 10000)
		{
			$node->safe_psql('postgres',
				"DELETE FROM docs WHERE id BETWEEN $lower AND 115000");
			$node->safe_psql('postgres', 'VACUUM (INDEX_CLEANUP ON) docs');
			return 0 unless check_scans($node, "$start after vacuum ($lower)");
		}
		return 1;
	});

done_testing();
