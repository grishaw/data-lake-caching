# 10 nodes, SF100. Every cloud number of the paper in one run.
# max_hours bounds compute at $4.05 per hour. The plan itself bounds S3 requests.
run_name     = "full"
core_nodes   = 9
max_hours    = 6
scale_factor = 100
dbgen_chunks = 64
layouts      = "random:10000,random:20000,random:50000,sorted:10000"
plan_file    = "full.json"
