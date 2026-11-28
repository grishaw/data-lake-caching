| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| table3_1000 | NO_CACHE | 3 | 48.564 | 0.408 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 1000 | 91.1 | 0.0 | 13373.2 | 0.0 | 423.26 | 0 | 0.0 | 0.0 | 0 |
| table3_1000 | NAIVE_CACHE | 3 | 48.633 | 0.096 | 1.001 | (0.994, 1.009) | not separated | 0 | 1.001 | 0 | 0 | 100 | 0.0 | 1000 | 91.1 | 0.0 | 13373.2 | 0.0 | 423.26 | 100 | 6.5 | 29.7 | 0 |
| table3_1000 | PCC_INLINE | 3 | 32.146 | 0.938 | 0.662 | (0.61, 0.721) | separated, lower | 0 | 0.662 | 0 | 83 | 17 | 0.83 | 259.1 | 91.1 | 0.0 | 7955.1 | 0.0 | 276.87 | 86 | 821.7 | 1962.3 | 0 |
| table3_10000 | NO_CACHE | 3 | 376.823 | 1.967 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 10000 | 101.6 | 0.0 | 19460.2 | 0.0 | 130.11 | 0 | 0.0 | 0.0 | 0 |
| table3_10000 | NAIVE_CACHE | 3 | 374.797 | 1.268 | 0.995 | (0.991, 0.998) | not separated | 0 | 0.995 | 0 | 0 | 100 | 0.0 | 10000 | 101.6 | 0.0 | 19460.2 | 0.0 | 130.11 | 100 | 6.7 | 30.1 | 0 |
| table3_10000 | PCC_INLINE | 3 | 87.516 | 1.141 | 0.232 | (0.164, 0.305) | separated, lower | 0 | 0.232 | 0 | 83 | 17 | 0.83 | 1799.9 | 101.6 | 0.0 | 6736.6 | 0.0 | 82.04 | 86 | 923.6 | 2184.1 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| table3_1000 | NAIVE_CACHE | PCC_INLINE | 1.513 | (1.397, 1.645) | separated, higher |
| table3_10000 | NAIVE_CACHE | PCC_INLINE | 4.283 | (3.279, 6.056) | separated, higher |

Table 3 table3_1000 NO_CACHE 10 queries: paper timer 5.5 s, all costs 5.5 s
Table 3 table3_1000 NO_CACHE 50 queries: paper timer 25.0 s, all costs 25.0 s
Table 3 table3_1000 NO_CACHE 100 queries: paper timer 48.6 s, all costs 48.6 s
Table 3 table3_1000 NAIVE_CACHE 10 queries: paper timer 5.6 s, all costs 5.6 s
Table 3 table3_1000 NAIVE_CACHE 50 queries: paper timer 24.9 s, all costs 24.9 s
Table 3 table3_1000 NAIVE_CACHE 100 queries: paper timer 48.6 s, all costs 48.6 s
Table 3 table3_1000 PCC_INLINE 10 queries: paper timer 5.3 s, all costs 5.3 s
Table 3 table3_1000 PCC_INLINE 50 queries: paper timer 16.7 s, all costs 16.7 s
Table 3 table3_1000 PCC_INLINE 100 queries: paper timer 32.1 s, all costs 32.1 s
Table 3 table3_10000 NO_CACHE 10 queries: paper timer 38.1 s, all costs 38.1 s
Table 3 table3_10000 NO_CACHE 50 queries: paper timer 189.2 s, all costs 189.2 s
Table 3 table3_10000 NO_CACHE 100 queries: paper timer 376.8 s, all costs 376.8 s
Table 3 table3_10000 NAIVE_CACHE 10 queries: paper timer 38.0 s, all costs 38.0 s
Table 3 table3_10000 NAIVE_CACHE 50 queries: paper timer 188.2 s, all costs 188.2 s
Table 3 table3_10000 NAIVE_CACHE 100 queries: paper timer 374.8 s, all costs 374.8 s
Table 3 table3_10000 PCC_INLINE 10 queries: paper timer 25.3 s, all costs 25.3 s
Table 3 table3_10000 PCC_INLINE 50 queries: paper timer 49.5 s, all costs 49.5 s
Table 3 table3_10000 PCC_INLINE 100 queries: paper timer 87.5 s, all costs 87.5 s
Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: []
Identity: {'git_sha': 'c7cb20f9f2bd72082a47d89d4c4826c3abffaf9f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': 'b971be972766ed2968aec239a7dde9ab9db2d10695a570fa26aebcf6c66e33b4'}
