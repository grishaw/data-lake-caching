| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| table3_50000 | NO_CACHE | 1 | 2079.603 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 50000 | 937.6 | 0.0 | 49788.5 | 0.0 | 2415.89 | 0 | 0.0 | 0.0 | 0 |
| table3_50000 | PCC_INLINE | 1 | 572.768 | None | 0.275 | (0.215, 0.342) | separated, lower | 0 | 0.275 | 0 | 83 | 17 | 0.83 | 9417.7 | 937.6 | 0.0 | 23625.5 | 0.0 | 1511.99 | 86 | 8987.1 | 20327.7 | 0 |
| zipf_contained_sorted | NO_CACHE | 1 | 222.392 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 10000 | None | 0.0 | 2355.1 | 0.0 | 74.97 | 0 | 0.0 | 0.0 | 0 |
| zipf_contained_sorted | NAIVE_CACHE | 1 | 173.135 | None | 0.779 | (0.661, 0.885) | separated, lower | 0 | 0.779 | 11 | 0 | 39 | 0.22 | 7800 | None | 0.0 | 1918.9 | 0.0 | 68.94 | 39 | 2.7 | 12.0 | 0 |
| zipf_contained_sorted | EXACT_FILE | 1 | 181.002 | None | 0.814 | (0.712, 0.905) | separated, lower | 0 | 0.814 | 11 | 0 | 39 | 0.22 | 7802.0 | None | 0.0 | 1966.4 | 0.0 | 74.97 | 39 | 133.2 | 319.5 | 0 |
| zipf_contained_sorted | PCC_INLINE | 1 | 154.687 | None | 0.696 | (0.579, 0.806) | separated, lower | 0 | 0.696 | 11 | 7 | 32 | 0.36 | 6407.1 | None | 0.0 | 1719.8 | 0.0 | 74.97 | 38 | 130.2 | 312.2 | 0 |
| zipf_contained_sorted | NO_CACHE@2 | 1 | 222.12 | None | 0.999 | (0.988, 1.01) | not separated | 0 | 0.999 | 0 | 0 | 0 | 0.0 | 10000 | None | 0.0 | 2355.1 | 0.0 | 74.97 | 0 | 0.0 | 0.0 | 0 |
| budget25_coverage_sorted | PCC_INLINE | 1 | 168.596 | None | 0.758 | (0.644, 0.858) | separated, lower | 0 | 0.758 | 11 | 3 | 36 | 0.28 | 7203.9 | None | 0.0 | 1860.7 | 0.0 | 74.97 | 18 | 32.5 | 79.0 | 21 |
| budget25_lru_sorted | PCC_INLINE | 1 | 175.952 | None | 0.791 | (0.679, 0.891) | separated, lower | 0 | 0.791 | 8 | 5 | 37 | 0.26 | 7403.2 | None | 0.0 | 1895.9 | 0.0 | 74.97 | 12 | 32.5 | 78.3 | 28 |
| budget50_coverage_sorted | PCC_INLINE | 1 | 159.243 | None | 0.716 | (0.601, 0.825) | separated, lower | 0 | 0.716 | 11 | 6 | 33 | 0.34 | 6605.9 | None | 0.0 | 1755.0 | 0.0 | 74.97 | 28 | 65.0 | 156.6 | 10 |
| budget50_lru_sorted | PCC_INLINE | 1 | 157.272 | None | 0.707 | (0.593, 0.822) | separated, lower | 0 | 0.707 | 11 | 6 | 33 | 0.34 | 6606.0 | None | 0.0 | 1755.0 | 0.0 | 74.97 | 20 | 64.5 | 154.7 | 19 |
| table3_10000 | NO_CACHE | 1 | 588.043 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 10000 | 891.7 | 0.0 | 109828.3 | 0.0 | 11167.57 | 0 | 0.0 | 0.0 | 0 |
| table3_10000 | NAIVE_CACHE | 1 | 582.258 | None | 0.99 | (0.984, 0.996) | not separated | 0 | 0.99 | 0 | 0 | 100 | 0.0 | 10000 | 891.7 | 0.0 | 109828.3 | 0.0 | 11167.57 | 100 | 6.8 | 30.3 | 0 |
| table3_10000 | PCC_INLINE | 1 | 353.575 | None | 0.601 | (0.517, 0.716) | separated, lower | 0 | 0.601 | 0 | 83 | 17 | 0.83 | 2569.5 | 891.7 | 0.0 | 68636.3 | 0.0 | 7115.96 | 86 | 8554.3 | 19295.8 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| zipf_contained_sorted | PCC_INLINE | EXACT_FILE | 0.855 | (0.749, 0.941) | separated, lower |
| zipf_contained_sorted | NAIVE_CACHE | PCC_INLINE | 1.119 | (1.002, 1.292) | not separated |
| table3_10000 | NAIVE_CACHE | PCC_INLINE | 1.647 | (1.377, 1.917) | separated, higher |
| budget25_lru_sorted | lru | coverage | 1.044 | (0.944, 1.15) | not separated |
| budget50_lru_sorted | lru | coverage | 0.988 | (0.973, 1.003) | not separated |

Table 3 table3_50000 NO_CACHE 10 queries: paper timer 205.5 s, all costs 205.5 s
Table 3 table3_50000 NO_CACHE 50 queries: paper timer 1037.1 s, all costs 1037.1 s
Table 3 table3_50000 NO_CACHE 100 queries: paper timer 2079.6 s, all costs 2079.6 s
Table 3 table3_50000 PCC_INLINE 10 queries: paper timer 139.5 s, all costs 139.5 s
Table 3 table3_50000 PCC_INLINE 50 queries: paper timer 312.6 s, all costs 312.6 s
Table 3 table3_50000 PCC_INLINE 100 queries: paper timer 572.7 s, all costs 572.8 s
Table 3 table3_10000 NO_CACHE 10 queries: paper timer 61.6 s, all costs 61.6 s
Table 3 table3_10000 NO_CACHE 50 queries: paper timer 296.4 s, all costs 296.4 s
Table 3 table3_10000 NO_CACHE 100 queries: paper timer 588.0 s, all costs 588.0 s
Table 3 table3_10000 NAIVE_CACHE 10 queries: paper timer 60.3 s, all costs 60.3 s
Table 3 table3_10000 NAIVE_CACHE 50 queries: paper timer 292.0 s, all costs 292.0 s
Table 3 table3_10000 NAIVE_CACHE 100 queries: paper timer 582.3 s, all costs 582.3 s
Table 3 table3_10000 PCC_INLINE 10 queries: paper timer 53.7 s, all costs 53.7 s
Table 3 table3_10000 PCC_INLINE 50 queries: paper timer 196.9 s, all costs 196.9 s
Table 3 table3_10000 PCC_INLINE 100 queries: paper timer 353.6 s, all costs 353.6 s
Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: [{'cell': 'zipf_contained_sorted', 'ratio': 0.999, 'ci95': (0.988, 1.01), 'timing': 'not separated'}]
Identity: {'git_sha': '3fcdf73d9362851e0a9db8ac12e972e7f7761cef', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': 'f362fd28a7794357d12427fd015b581a441a1c55aa43fff308b8d38e06fb9ad5'}
