# 3 nodes, SF10. Same rows per file as SF100 in 10,000 files. Purpose: prove the path before the large cluster starts.
run_name     = "pilot"
core_nodes   = 2
max_hours    = 1.5
scale_factor = 10
dbgen_chunks = 8
layouts      = "sorted:1000,random:1000"
plan_file    = "pilot.json"
