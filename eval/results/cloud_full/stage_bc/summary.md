| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| table3_10000 | NO_CACHE | 1 | 580.252 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 10000 | 891.7 | 0.0 | 109828.4 | 0.0 | 11167.57 | 0 | 0.0 | 0.0 | 0 |
| table3_10000 | NAIVE_CACHE | 1 | 581.676 | None | 1.002 | (0.998, 1.007) | not separated | 0 | 1.002 | 0 | 0 | 100 | 0.0 | 10000 | 891.7 | 0.0 | 109828.2 | 0.0 | 11167.57 | 100 | 6.8 | 30.3 | 0 |
| table3_10000 | PCC_INLINE | 1 | 326.951 | None | 0.563 | (0.51, 0.621) | separated, lower | 0 | 0.563 | 0 | 83 | 17 | 0.83 | 2569.5 | 891.7 | 0.0 | 68636.3 | 0.0 | 7115.96 | 86 | 8554.3 | 19295.8 | 0 |
| table3_20000 | NO_CACHE | 1 | 963.113 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 20000 | 920.1 | 0.0 | 68659.9 | 0.0 | 5863.27 | 0 | 0.0 | 0.0 | 0 |
| table3_20000 | NAIVE_CACHE | 1 | 956.745 | None | 0.993 | (0.982, 1.004) | not separated | 0 | 0.993 | 0 | 0 | 100 | 0.0 | 20000 | 920.1 | 0.0 | 68659.8 | 0.0 | 5863.27 | 100 | 6.8 | 30.2 | 0 |
| table3_20000 | PCC_INLINE | 1 | 392.358 | None | 0.407 | (0.351, 0.468) | separated, lower | 0 | 0.407 | 0 | 83 | 17 | 0.83 | 4299.0 | 920.1 | 0.0 | 40358.3 | 0.0 | 3693.97 | 86 | 8822.0 | 19974.1 | 0 |
| table3_50000 | PCC_INLINE | 1 | 571.347 | None | None | (None, None) | None | 0 | None | 0 | 83 | 17 | 0.83 | 9417.7 | 937.6 | 0.0 | 23625.5 | 0.0 | 1511.99 | 86 | 8987.1 | 20327.7 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| table3_10000 | NAIVE_CACHE | PCC_INLINE | 1.779 | (1.63, 1.976) | separated, higher |
| table3_20000 | NAIVE_CACHE | PCC_INLINE | 2.438 | (2.135, 2.837) | separated, higher |

Table 3 table3_10000 NO_CACHE 10 queries: paper timer 62.0 s, all costs 62.0 s
Table 3 table3_10000 NO_CACHE 50 queries: paper timer 293.7 s, all costs 293.7 s
Table 3 table3_10000 NO_CACHE 100 queries: paper timer 580.3 s, all costs 580.3 s
Table 3 table3_10000 NAIVE_CACHE 10 queries: paper timer 63.0 s, all costs 63.0 s
Table 3 table3_10000 NAIVE_CACHE 50 queries: paper timer 294.4 s, all costs 294.4 s
Table 3 table3_10000 NAIVE_CACHE 100 queries: paper timer 581.7 s, all costs 581.7 s
Table 3 table3_10000 PCC_INLINE 10 queries: paper timer 56.5 s, all costs 56.5 s
Table 3 table3_10000 PCC_INLINE 50 queries: paper timer 173.7 s, all costs 173.7 s
Table 3 table3_10000 PCC_INLINE 100 queries: paper timer 326.9 s, all costs 327.0 s
Table 3 table3_20000 NO_CACHE 10 queries: paper timer 96.9 s, all costs 96.9 s
Table 3 table3_20000 NO_CACHE 50 queries: paper timer 482.8 s, all costs 482.8 s
Table 3 table3_20000 NO_CACHE 100 queries: paper timer 963.1 s, all costs 963.1 s
Table 3 table3_20000 NAIVE_CACHE 10 queries: paper timer 98.8 s, all costs 98.8 s
Table 3 table3_20000 NAIVE_CACHE 50 queries: paper timer 482.5 s, all costs 482.5 s
Table 3 table3_20000 NAIVE_CACHE 100 queries: paper timer 956.7 s, all costs 956.7 s
Table 3 table3_20000 PCC_INLINE 10 queries: paper timer 76.5 s, all costs 76.5 s
Table 3 table3_20000 PCC_INLINE 50 queries: paper timer 206.7 s, all costs 206.7 s
Table 3 table3_20000 PCC_INLINE 100 queries: paper timer 392.3 s, all costs 392.4 s
Table 3 table3_50000 PCC_INLINE 10 queries: paper timer 139.5 s, all costs 139.5 s
Table 3 table3_50000 PCC_INLINE 50 queries: paper timer 311.3 s, all costs 311.3 s
Table 3 table3_50000 PCC_INLINE 100 queries: paper timer 571.3 s, all costs 571.3 s
Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 23, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {'missing_runs': [{'cell': 'table3_10000', 'method': 'NO_CACHE', 'rep': 1}, {'cell': 'table3_10000', 'method': 'NO_CACHE', 'rep': 2}, {'cell': 'table3_10000', 'method': 'NAIVE_CACHE', 'rep': 1}, {'cell': 'table3_10000', 'method': 'NAIVE_CACHE', 'rep': 2}, {'cell': 'table3_10000', 'method': 'PCC_INLINE', 'rep': 1}, {'cell': 'table3_10000', 'method': 'PCC_INLINE', 'rep': 2}, {'cell': 'table3_50000', 'method': 'NO_CACHE', 'rep': 0}, {'cell': 'table3_50000', 'method': 'NAIVE_CACHE', 'rep': 0}, {'cell': 'table3_50000', 'method': 'NO_CACHE reference'}, {'cell': 'zipf_contained_sorted', 'method': 'NO_CACHE', 'rep': 0}, {'cell': 'zipf_contained_sorted', 'method': 'NAIVE_CACHE', 'rep': 0}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0}, {'cell': 'zipf_contained_sorted', 'method': 'PCC_INLINE', 'rep': 0}, {'cell': 'zipf_contained_sorted', 'method': 'NO_CACHE@2', 'rep': 0}, {'cell': 'zipf_contained_sorted', 'method': 'NO_CACHE reference'}, {'cell': 'budget25_coverage_sorted', 'method': 'PCC_INLINE', 'rep': 0}, {'cell': 'budget25_coverage_sorted', 'method': 'NO_CACHE reference'}, {'cell': 'budget25_lru_sorted', 'method': 'PCC_INLINE', 'rep': 0}, {'cell': 'budget25_lru_sorted', 'method': 'NO_CACHE reference'}, {'cell': 'budget50_coverage_sorted', 'method': 'PCC_INLINE', 'rep': 0}]}
A/A control: []
Identity: {'git_sha': 'f0546eb3b04f520920fd6856158b1425ef42b01f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': '1768783eb33905cd29b5bca6e309f961ee16c1f1d2252f1c60ed1afe6d3560f2'}
