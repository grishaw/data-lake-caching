# 10 nodes, SF100. The runs the first two clusters did not do, on a new copy of the data.
run_name     = "rest"
core_nodes   = 9
max_hours    = 2.5
scale_factor = 100
dbgen_chunks = 64
layouts      = "sorted:10000,random:50000"
plan_file    = "rest.json"
