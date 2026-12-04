# Copyright (c) 2026, PostgreSQL Global Development Group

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
$primary->start;
$primary->safe_psql('postgres', q{
	CREATE EXTENSION pg_walinspect;
	CREATE TABLE expected (seqname text, firstval bigint);
	CREATE UNLOGGED SEQUENCE base_seq START 7;
	INSERT INTO expected VALUES ('base_seq', 7)});
$primary->backup('base');
my $lo = $primary->safe_psql('postgres', 'SELECT pg_current_wal_insert_lsn()');
$primary->safe_psql('postgres', q{
	BEGIN;
	CREATE UNLOGGED SEQUENCE ephemeral_seq START 41;
	INSERT INTO expected VALUES ('ephemeral_seq', 41);
	COMMIT;
	SELECT nextval('ephemeral_seq');
	BEGIN;
	DROP SEQUENCE ephemeral_seq;
	DELETE FROM expected WHERE seqname = 'ephemeral_seq';
	COMMIT});
my $hi = $primary->safe_psql('postgres', 'SELECT pg_current_wal_flush_lsn()');
my @targets = WalPrefix::targets($primary, $lo, $hi);
$primary->safe_psql('postgres', 'SELECT pg_switch_wal()');

# The completed history has already dropped ephemeral_seq.  Between commits,
# promotion must build its main fork from the init fork reconstructed by redo.
my $saw_ephemeral = 0;
WalPrefix::visit($primary, 'base', \@targets,
	sub {
		my ($node, $label) = @_;
		my $rows = $node->safe_psql('postgres',
			'SELECT seqname, firstval FROM expected ORDER BY seqname');
		for my $row (split /\n/, $rows)
		{
			my ($name, $first) = split /\|/, $row;
			$saw_ephemeral = 1 if $name eq 'ephemeral_seq';
			# Check the copied main fork before asking the sequence AM to
			# interpret it.  A zero page is not an initialized sequence.
			my $initialized = $node->safe_psql('postgres', qq{
				SELECT length(page) = sz AND page <> decode(repeat('00', sz), 'hex')
				FROM (SELECT current_setting('block_size')::integer AS sz) cfg,
				     LATERAL pg_read_binary_file(pg_relation_filepath('$name'),
				                                 0, sz, true) AS page});
			return 0 unless is($initialized, 't', "$label: initialized $name");
			return 0 unless is($node->safe_psql('postgres',
					"SELECT nextval('$name')"), $first, "$label: first $name value");
		}
		return 1;
	});

ok($saw_ephemeral, 'visited a prefix between creation and drop');
done_testing();
