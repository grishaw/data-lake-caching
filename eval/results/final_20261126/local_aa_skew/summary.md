| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| aa_skewdata | NO_CACHE | 3 | 6.474 | 0.047 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 30.4 | 0.0 | 1424.5 | 0.0 | 27.01 | 0 | 0.0 | 0.0 | 0 |
| aa_skewdata | NO_CACHE@2 | 3 | 6.441 | 0.067 | 0.995 | (0.976, 1.014) | not separated | 0 | 0.995 | 0 | 0 | 0 | 0.0 | 100 | 30.4 | 0.0 | 1424.5 | 0.0 | 27.01 | 0 | 0.0 | 0.0 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|

Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: [{'cell': 'aa_skewdata', 'ratio': 0.995, 'ci95': (0.976, 1.014), 'timing': 'not separated'}]
Identity: {'git_sha': 'c7cb20f9f2bd72082a47d89d4c4826c3abffaf9f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': 'ee4c983498a30f5fc34933879d2e1306b63e691ee14bd61c67403f5acd055d88'}
