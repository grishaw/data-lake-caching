# 10 nodes, SF100. Grisha's Table 3 grid: 10,000 files three times, 20,000 and 50,000 files once. Other cells stay local.
# max_hours bounds compute at $4.05 per hour. The plan itself bounds S3 requests.
run_name             = "full"
core_nodes           = 9
max_hours            = 6
scale_factor         = 100
dbgen_chunks         = 64
layouts              = "random:10000,random:20000,random:50000,sorted:10000"
plan_file            = "full.json"
original_cases       = "10000:10:5000"
original_reps        = 1
original_max_seconds = 900
