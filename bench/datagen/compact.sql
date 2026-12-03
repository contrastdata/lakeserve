-- Bin-packs a table's files to about 256 MB, as automatic compaction would. Variable: table.
CALL bench.system.rewrite_data_files(table => 'bench.${table}',
  options => map('rewrite-all', 'true', 'target-file-size-bytes', '268435456',
                 'max-file-group-size-bytes', '10995116277760'));
