| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| table3_1000 | NO_CACHE | 1 | 226.231 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 1000 | 91.1 | 0.0 | 11252.6 | 0.0 | 1146.17 | 0 | 0.0 | 0.0 | 0 |
| table3_1000 | NAIVE_CACHE | 1 | 224.657 | None | 0.993 | (0.969, 1.018) | not separated | 0 | 0.993 | 0 | 0 | 100 | 0.0 | 1000 | 91.1 | 0.0 | 11252.6 | 0.0 | 1146.17 | 100 | 6.6 | 29.9 | 0 |
| table3_1000 | PCC_INLINE | 1 | 138.142 | None | 0.611 | (0.568, 0.659) | separated, lower | 0 | 0.611 | 0 | 83 | 17 | 0.83 | 259.1 | 91.1 | 0.0 | 7027.5 | 0.0 | 729.4 | 86 | 877.5 | 2081.8 | 0 |
| zipf_contained_sorted | NO_CACHE | 2 | 85.219 | 0.706 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 1000 | 3.2 | 0.0 | 250.9 | 0.0 | 9.46 | 0 | 0.0 | 0.0 | 0 |
| zipf_contained_sorted | NAIVE_CACHE | 2 | 67.31 | 0.283 | 0.79 | (0.67, 0.894) | separated, lower | 0 | 0.79 | 11 | 0 | 39 | 0.22 | 780 | 3.2 | 0.0 | 206.6 | 0.0 | 8.78 | 39 | 2.7 | 11.9 | 0 |
| zipf_contained_sorted | EXACT_FILE | 2 | 72.442 | 0.694 | 0.85 | (0.764, 0.925) | separated, lower | 0 | 0.85 | 11 | 0 | 39 | 0.22 | 780.2 | 3.2 | 0.0 | 212.0 | 0.0 | 9.46 | 39 | 18.4 | 48.6 | 0 |
| zipf_contained_sorted | PCC_INLINE | 2 | 64.619 | 0.248 | 0.758 | (0.658, 0.852) | separated, lower | 0 | 0.758 | 11 | 7 | 32 | 0.36 | 640.8 | 3.2 | 0.0 | 187.4 | 0.0 | 9.46 | 36 | 17.3 | 45.7 | 0 |
| zipf_contained_sorted | NO_CACHE@2 | 2 | 84.847 | 0.306 | 0.996 | (0.988, 1.003) | not separated | 0 | 0.996 | 0 | 0 | 0 | 0.0 | 1000 | 3.2 | 0.0 | 250.9 | 0.0 | 9.46 | 0 | 0.0 | 0.0 | 0 |
| zipf_q1_sorted | NO_CACHE | 1 | 54.652 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 1000 | 5.4 | 0.0 | 178.3 | 0.0 | 9.12 | 0 | 0.0 | 0.0 | 0 |
| zipf_q1_sorted | NAIVE_CACHE | 1 | 44.774 | None | 0.819 | (0.685, 0.948) | separated, lower | 0 | 0.819 | 6 | 0 | 24 | 0.2 | 800 | 5.4 | 0.0 | 146.5 | 0.0 | 7.78 | 24 | 2.7 | 9.4 | 0 |
| zipf_q1_sorted | EXACT_FILE | 1 | 47.766 | None | 0.874 | (0.769, 0.962) | not separated | 0 | 0.874 | 6 | 0 | 24 | 0.2 | 800.7 | 5.4 | 0.0 | 157.2 | 0.0 | 9.12 | 24 | 15.8 | 40.5 | 0 |
| zipf_q1_sorted | PCC_INLINE | 1 | 37.459 | None | 0.685 | (0.561, 0.813) | separated, lower | 0 | 0.685 | 6 | 9 | 15 | 0.5 | 503.6 | 5.4 | 0.0 | 125.7 | 0.0 | 9.12 | 23 | 15.5 | 39.7 | 0 |
| budget50_volume_sorted | PCC_INLINE | 1 | 73.306 | None | 0.86 | (0.77, 0.94) | separated, lower | 0 | 0.86 | 6 | 6 | 38 | 0.24 | 760.7 | 3.2 | 0.0 | 208.5 | 0.0 | 9.46 | 14 | 8.6 | 22.7 | 28 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| table3_1000 | NAIVE_CACHE | PCC_INLINE | 1.626 | (1.513, 1.759) | separated, higher |
| zipf_contained_sorted | PCC_INLINE | EXACT_FILE | 0.892 | (0.808, 0.961) | not separated |
| zipf_contained_sorted | NAIVE_CACHE | PCC_INLINE | 1.042 | (0.942, 1.165) | not separated |
| zipf_q1_sorted | PCC_INLINE | EXACT_FILE | 0.784 | (0.658, 0.915) | separated, lower |
| zipf_q1_sorted | NAIVE_CACHE | PCC_INLINE | 1.195 | (0.998, 1.445) | not separated |

Table 3 table3_1000 NO_CACHE 10 queries: paper timer 24.7 s, all costs 24.7 s
Table 3 table3_1000 NO_CACHE 50 queries: paper timer 115.4 s, all costs 115.4 s
Table 3 table3_1000 NO_CACHE 100 queries: paper timer 226.2 s, all costs 226.2 s
Table 3 table3_1000 NAIVE_CACHE 10 queries: paper timer 25.8 s, all costs 25.8 s
Table 3 table3_1000 NAIVE_CACHE 50 queries: paper timer 114.1 s, all costs 114.2 s
Table 3 table3_1000 NAIVE_CACHE 100 queries: paper timer 224.7 s, all costs 224.7 s
Table 3 table3_1000 PCC_INLINE 10 queries: paper timer 22.1 s, all costs 22.1 s
Table 3 table3_1000 PCC_INLINE 50 queries: paper timer 70.8 s, all costs 70.8 s
Table 3 table3_1000 PCC_INLINE 100 queries: paper timer 138.1 s, all costs 138.1 s
Problems: {'mismatches': 51, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {'mismatches': [{'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0, 'seq': 7, 'got': [3372, '1477833.5181000005', 7]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0, 'seq': 17, 'got': [1859, '6188865.751200001', 2]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0, 'seq': 20, 'got': [1063, '180068.4669999999', 3]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0, 'seq': 25, 'got': [1107, '312535.54209999996', 3]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0, 'seq': 29, 'got': [7248, '2.257675302900001E7', 6]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0, 'seq': 34, 'got': [816, '217044.0511000001', 2]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 0, 'seq': 48, 'got': [2974, '1300688.9353', 7]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 1, 'seq': 7, 'got': [3372, '1477833.5181000002', 7]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 1, 'seq': 17, 'got': [1859, '6188865.751200001', 2]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 1, 'seq': 20, 'got': [1063, '180068.4669999999', 3]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 1, 'seq': 25, 'got': [1107, '312535.54209999996', 3]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 1, 'seq': 29, 'got': [7248, '2.2576753029000007E7', 6]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 1, 'seq': 34, 'got': [816, '217044.0511000001', 2]}, {'cell': 'zipf_contained_sorted', 'method': 'EXACT_FILE', 'rep': 1, 'seq': 48, 'got': [2974, '1300688.9353', 7]}, {'cell': 'zipf_contained_sorted', 'method': 'PCC_INLINE', 'rep': 0, 'seq': 7, 'got': [3372, '1477833.5181000002', 7]}, {'cell': 'zipf_contained_sorted', 'method': 'PCC_INLINE', 'rep': 0, 'seq': 17, 'got': [1859, '6188865.751200001', 2]}, {'cell': 'zipf_contained_sorted', 'method': 'PCC_INLINE', 'rep': 0, 'seq': 20, 'got': [1063, '180068.4669999999', 3]}, {'cell': 'zipf_contained_sorted', 'method': 'PCC_INLINE', 'rep': 0, 'seq': 25, 'got': [1107, '312535.54209999996', 3]}, {'cell': 'zipf_contained_sorted', 'method': 'PCC_INLINE', 'rep': 0, 'seq': 29, 'got': [7248, '2.257675302900001E7', 6]}, {'cell': 'zipf_contained_sorted', 'method': 'PCC_INLINE', 'rep': 0, 'seq': 34, 'got': [816, '217044.0511000001', 2]}]}
A/A control: [{'cell': 'zipf_contained_sorted', 'ratio': 0.996, 'ci95': (0.988, 1.003), 'timing': 'not separated'}]
Identity: {'git_sha': 'c7cb20f9f2bd72082a47d89d4c4826c3abffaf9f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': '5ff36e3c7f62f950de0008885f4f30016067c9019bc012f295abaa63780341f4'}
