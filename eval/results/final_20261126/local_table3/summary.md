| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| table3_100 | NO_CACHE | 3 | 10.709 | 0.042 | None | (None, None) | baseline | 8 | None | 0 | 0 | 0 | 0.0 | 100 | 6.8 | 0.0 | 1134.3 | 0.0 | 33.95 | 0 | 0.0 | 0.0 | 0 |
| table3_100 | NAIVE_CACHE | 3 | 10.645 | 0.093 | 0.994 | (0.98, 1.008) | not separated | 8 | 0.998 | 0 | 0 | 100 | 0.0 | 100 | 6.8 | 0.0 | 1134.3 | 0.0 | 33.95 | 100 | 6.1 | 29.0 | 0 |
| table3_100 | PCC_INLINE | 3 | 8.889 | 0.076 | 0.83 | (0.781, 0.877) | separated, lower | 8 | 0.864 | 0 | 83 | 17 | 0.83 | 23.8 | 6.8 | 0.0 | 620.2 | 0.0 | 20.82 | 61 | 43.1 | 110.9 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| table3_100 | NAIVE_CACHE | PCC_INLINE | 1.198 | (1.134, 1.272) | separated, higher |

Table 3 table3_100 NO_CACHE 10 queries: paper timer 1.5 s, all costs 1.5 s
Table 3 table3_100 NO_CACHE 50 queries: paper timer 5.9 s, all costs 5.9 s
Table 3 table3_100 NO_CACHE 100 queries: paper timer 10.7 s, all costs 10.7 s
Table 3 table3_100 NAIVE_CACHE 10 queries: paper timer 1.5 s, all costs 1.5 s
Table 3 table3_100 NAIVE_CACHE 50 queries: paper timer 5.8 s, all costs 5.8 s
Table 3 table3_100 NAIVE_CACHE 100 queries: paper timer 10.6 s, all costs 10.6 s
Table 3 table3_100 PCC_INLINE 10 queries: paper timer 1.5 s, all costs 1.5 s
Table 3 table3_100 PCC_INLINE 50 queries: paper timer 4.9 s, all costs 4.9 s
Table 3 table3_100 PCC_INLINE 100 queries: paper timer 8.9 s, all costs 8.9 s
Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: []
Identity: {'git_sha': 'c7cb20f9f2bd72082a47d89d4c4826c3abffaf9f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': 'ce7b4f8e330b10c218f677706bb33b750ae16b1b2eb6401a86056b52563964ae'}
