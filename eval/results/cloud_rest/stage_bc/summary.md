| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| zipf_contained_sorted | NO_CACHE | 1 | 219.533 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 10000 | None | 0.0 | 2351.7 | 0.0 | 74.58 | 0 | 0.0 | 0.0 | 0 |
| zipf_contained_sorted | PCC_INLINE | 1 | 152.719 | None | 0.696 | (0.58, 0.809) | separated, lower | 0 | 0.696 | 11 | 7 | 32 | 0.36 | 6407.1 | None | 0.0 | 1716.4 | 0.0 | 74.58 | 38 | 128.8 | 309.0 | 0 |
| budget50_volume_sorted | PCC_INLINE | 1 | 173.267 | None | 0.789 | (0.687, 0.882) | separated, lower | 0 | 0.789 | 6 | 6 | 38 | 0.24 | 7605.9 | None | 0.0 | 1928.4 | 0.0 | 74.58 | 14 | 64.4 | 153.7 | 29 |
| budget25_volume_sorted | PCC_INLINE | 1 | 205.09 | None | 0.934 | (0.867, 0.987) | not separated | 0 | 0.934 | 2 | 2 | 46 | 0.08 | 9201.4 | None | 0.0 | 2210.5 | 0.0 | 74.58 | 6 | 32.2 | 76.9 | 41 |
| table3_50000 | NAIVE_CACHE | 1 | 2104.935 | None | None | (None, None) | None | 0 | None | 0 | 0 | 100 | 0.0 | 50000 | None | 0.0 | 49788.5 | 0.0 | 2415.89 | 100 | 6.8 | 30.2 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|

Table 3 table3_50000 NAIVE_CACHE 10 queries: paper timer 207.9 s, all costs 207.9 s
Table 3 table3_50000 NAIVE_CACHE 50 queries: paper timer 1044.0 s, all costs 1044.0 s
Table 3 table3_50000 NAIVE_CACHE 100 queries: paper timer 2104.9 s, all costs 2104.9 s
Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: []
Identity: {'git_sha': '794244c529552a4d980c6c91896e41d9e02c42f9', 'jar_sha256': 'a271e350fa002af1e67a5fe0cc339a93aefc8f9ad11c0a15688cb1a0969a9f95', 'plan_sha256': 'f4a7e543851803f29ced6ef7f1ed247f57132a4dbe4941853ec77562301f542e'}
