# 3 nodes, SF10. Same rows per file as SF100 with 10,000 files. Purpose: prove the path, set the noise floor, measure S3 requests per scan.
run_name             = "pilot"
core_nodes           = 2
max_hours            = 3
scale_factor         = 10
dbgen_chunks         = 8
layouts              = "random:1000,sorted:1000,skewqty:1000"
plan_file            = "pilot.json"
original_cases       = "1000:5:500 1000:10:500"
original_reps        = 1
original_max_seconds = 1800
