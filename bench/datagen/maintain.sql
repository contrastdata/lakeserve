-- Metadata upkeep as predictive optimization would leave it: compacted manifests, distinct-count
-- statistics in Puffin, one live snapshot. Tables are purged before they are rewritten, so no
-- unreferenced files accumulate (remove_orphan_files refuses intervals under 24 hours).
-- Variables: table (db.name).
CALL bench.system.rewrite_manifests(table => 'bench.${table}');
CALL bench.system.compute_table_stats(table => 'bench.${table}');
CALL bench.system.expire_snapshots(table => 'bench.${table}', older_than => TIMESTAMP '9999-12-31 00:00:00', retain_last => 1);
