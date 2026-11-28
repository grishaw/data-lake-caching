# Second cluster on the first full run's bucket and data: ./scripts/cloud.sh resume resume
# run_name and layouts stay as in full.tfvars. Another run_name would replace the bucket and delete the data.
# 3.25 hours of ten nodes cost $13.
run_name             = "full"
core_nodes           = 9
max_hours            = 3.25
scale_factor         = 100
dbgen_chunks         = 64
layouts              = "random:10000,random:20000,random:50000,sorted:10000"
plan_file            = "resume.json"
original_cases       = "10000:10:5000"
original_reps        = 1
original_max_seconds = 900
