| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| heldout_mix_sorted | NO_CACHE | 3 | 5.389 | 0.04 | None | (None, None) | baseline | 4 | None | 0 | 0 | 0 | 0.0 | 100 | 1.4 | 0.0 | 124.6 | 0.0 | 2.44 | 0 | 0.0 | 0.0 | 0 |
| heldout_mix_sorted | NAIVE_CACHE | 3 | 4.518 | 0.01 | 0.838 | (0.727, 0.942) | separated, lower | 4 | 0.817 | 10 | 0 | 40 | 0.2 | 80 | 1.4 | 0.0 | 97.1 | 0.0 | 1.81 | 40 | 2.7 | 12.0 | 0 |
| heldout_mix_sorted | EXACT_FILE | 3 | 5.498 | 0.025 | 1.02 | (0.964, 1.075) | not separated | 4 | 1.029 | 10 | 0 | 40 | 0.2 | 80.4 | 1.4 | 0.0 | 108.5 | 0.0 | 2.44 | 40 | 7.4 | 22.9 | 0 |
| heldout_mix_sorted | PCC_INLINE | 3 | 5.174 | 0.043 | 0.96 | (0.898, 1.02) | not separated | 4 | 0.961 | 10 | 9 | 31 | 0.38 | 62.7 | 1.4 | 0.0 | 94.0 | 0.0 | 2.44 | 34 | 6.1 | 19.2 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| heldout_mix_sorted | PCC_INLINE | EXACT_FILE | 0.941 | (0.895, 0.982) | not separated |
| heldout_mix_sorted | NAIVE_CACHE | PCC_INLINE | 0.873 | (0.776, 0.959) | not separated |

Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: []
Identity: {'git_sha': 'c7cb20f9f2bd72082a47d89d4c4826c3abffaf9f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': 'c4bdc6c999a94ad460272cb7dd9a71138f0f53a54eeb0ba3b6c573fd59e9bc44'}
