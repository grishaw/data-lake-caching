| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| zipf_contained_sorted | NO_CACHE | 1 | 5.321 | None | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 1.3 | 0.0 | 116.9 | 0.0 | 1.63 | 0 | 0.0 | 0.0 | 0 |
| zipf_contained_sorted | PCC_INLINE | 1 | 5.08 | None | 0.955 | (0.883, 1.02) | not separated | 0 | 0.955 | 11 | 7 | 32 | 0.36 | 64.4 | 1.3 | 0.0 | 87.7 | 0.0 | 1.63 | 32 | 6.0 | 18.5 | 0 |
| zipf_skewdata | NO_CACHE | 1 | 6.348 | None | None | (None, None) | baseline | 15 | None | 0 | 0 | 0 | 0.0 | 100 | 10.4 | 0.0 | 1421.5 | 0.0 | 26.95 | 0 | 0.0 | 0.0 | 0 |
| zipf_skewdata | PCC_INLINE | 1 | 5.474 | None | 0.862 | (0.735, 0.975) | not separated | 15 | 1.084 | 11 | 7 | 32 | 0.36 | 66.9 | 10.4 | 0.0 | 950.6 | 0.0 | 18.02 | 38 | 52.1 | 128.1 | 0 |
| share_repeat0_skewdata | NO_CACHE | 3 | 6.406 | 0.049 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 30.4 | 0.0 | 1424.5 | 0.0 | 27.01 | 0 | 0.0 | 0.0 | 0 |
| share_repeat0_skewdata | NAIVE_CACHE | 3 | 5.975 | 0.045 | 0.933 | (0.848, 1.012) | not separated | 0 | 0.933 | 5 | 0 | 45 | 0.1 | 90 | 30.4 | 0.0 | 1282.0 | 0.0 | 24.31 | 45 | 2.9 | 13.3 | 0 |
| share_repeat0_skewdata | EXACT_FILE | 3 | 6.757 | 0.065 | 1.055 | (1.001, 1.1) | not separated | 0 | 1.055 | 5 | 0 | 45 | 0.1 | 90.8 | 30.4 | 0.0 | 1293.1 | 0.0 | 24.52 | 45 | 161.1 | 387.0 | 0 |
| share_repeat0_skewdata | PCC_INLINE | 3 | 6.518 | 0.078 | 1.017 | (0.942, 1.086) | not separated | 0 | 1.017 | 5 | 16 | 29 | 0.42 | 66.2 | 30.4 | 0.0 | 943.2 | 0.0 | 17.89 | 34 | 77.9 | 188.4 | 0 |
| share_repeat30_skewdata | NO_CACHE | 3 | 6.483 | 0.056 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 39.2 | 0.0 | 1424.5 | 0.0 | 27.01 | 0 | 0.0 | 0.0 | 0 |
| share_repeat30_skewdata | NAIVE_CACHE | 3 | 5.275 | 0.06 | 0.814 | (0.694, 0.916) | separated, lower | 0 | 0.814 | 11 | 0 | 39 | 0.22 | 78 | 39.2 | 0.0 | 1111.1 | 0.0 | 21.07 | 39 | 2.5 | 11.5 | 0 |
| share_repeat30_skewdata | EXACT_FILE | 3 | 7.388 | 0.223 | 1.14 | (1.067, 1.216) | separated, higher | 0 | 1.14 | 11 | 0 | 39 | 0.22 | 88.5 | 39.2 | 0.0 | 1261.0 | 0.0 | 23.91 | 39 | 155.7 | 373.3 | 0 |
| share_repeat30_skewdata | PCC_INLINE | 3 | 6.595 | 0.115 | 1.017 | (0.96, 1.07) | not separated | 0 | 1.017 | 5 | 5 | 40 | 0.2 | 82.8 | 39.2 | 0.0 | 1179.2 | 0.0 | 22.36 | 23 | 46.4 | 112.7 | 0 |
| share_repeat60_skewdata | NO_CACHE | 3 | 6.113 | 0.097 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 32.8 | 0.0 | 1424.5 | 0.0 | 27.01 | 0 | 0.0 | 0.0 | 0 |
| share_repeat60_skewdata | NAIVE_CACHE | 3 | 3.267 | 0.097 | 0.534 | (0.369, 0.683) | separated, lower | 0 | 0.534 | 28 | 0 | 22 | 0.56 | 44 | 32.8 | 0.0 | 626.8 | 0.0 | 11.88 | 22 | 1.4 | 6.5 | 0 |
| share_repeat60_skewdata | EXACT_FILE | 3 | 6.569 | 0.009 | 1.074 | (0.98, 1.183) | not separated | 0 | 1.074 | 28 | 0 | 22 | 0.56 | 62.9 | 32.8 | 0.0 | 896.6 | 0.0 | 17.0 | 22 | 75.4 | 181.2 | 0 |
| share_repeat60_skewdata | PCC_INLINE | 3 | 5.982 | 0.045 | 0.978 | (0.91, 1.043) | not separated | 0 | 0.978 | 20 | 0 | 30 | 0.4 | 68.2 | 32.8 | 0.0 | 972.1 | 0.0 | 18.43 | 15 | 25.8 | 63.0 | 0 |
| budget10_volume_sorted | PCC_INLINE | 1 | 5.764 | None | 1.083 | (1.041, 1.126) | not separated | 0 | 1.083 | 0 | 2 | 48 | 0.04 | 96.1 | 1.3 | 0.0 | 113.7 | 0.0 | 1.63 | 2 | 0.6 | 1.8 | 46 |
| budget10_coverage_sorted | PCC_INLINE | 1 | 5.583 | None | 1.049 | (0.986, 1.117) | not separated | 0 | 1.049 | 5 | 2 | 43 | 0.14 | 86.1 | 1.3 | 0.0 | 105.5 | 0.0 | 1.63 | 3 | 0.6 | 1.8 | 40 |
| budget10_lru_sorted | PCC_INLINE | 1 | 5.68 | None | 1.068 | (1.001, 1.13) | not separated | 0 | 1.068 | 4 | 2 | 44 | 0.12 | 88.1 | 1.3 | 0.0 | 107.2 | 0.0 | 1.63 | 2 | 0.6 | 1.8 | 42 |
| budget10_volume_skewqty | PCC_INLINE | 1 | 6.456 | None | 1.017 | (0.93, 1.089) | not separated | 15 | 1.117 | 2 | 2 | 46 | 0.08 | 92.7 | 10.4 | 0.0 | 1317.8 | 0.0 | 24.98 | 3 | 5.2 | 12.7 | 43 |
| budget10_coverage_skewqty | PCC_INLINE | 1 | 5.751 | None | 0.906 | (0.775, 1.031) | not separated | 15 | 1.15 | 11 | 0 | 39 | 0.22 | 78 | 10.4 | 0.0 | 1108.1 | 0.0 | 21.01 | 15 | 5.2 | 14.0 | 23 |
| budget10_lru_skewqty | PCC_INLINE | 1 | 6.093 | None | 0.96 | (0.844, 1.061) | not separated | 15 | 1.118 | 6 | 1 | 43 | 0.14 | 86 | 10.4 | 0.0 | 1222.0 | 0.0 | 23.17 | 4 | 5.2 | 13.1 | 38 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| share_repeat0_skewdata | PCC_INLINE | EXACT_FILE | 0.965 | (0.901, 1.019) | not separated |
| share_repeat0_skewdata | NAIVE_CACHE | PCC_INLINE | 0.917 | (0.844, 0.997) | not separated |
| share_repeat30_skewdata | PCC_INLINE | EXACT_FILE | 0.893 | (0.843, 0.943) | separated, lower |
| share_repeat30_skewdata | NAIVE_CACHE | PCC_INLINE | 0.8 | (0.696, 0.901) | separated, lower |
| share_repeat60_skewdata | PCC_INLINE | EXACT_FILE | 0.911 | (0.847, 0.97) | not separated |
| share_repeat60_skewdata | NAIVE_CACHE | PCC_INLINE | 0.546 | (0.401, 0.671) | separated, lower |
| budget10_coverage_sorted | coverage | volume | 0.969 | (0.909, 1.028) | not separated |
| budget10_lru_sorted | lru | volume | 0.986 | (0.925, 1.044) | not separated |
| budget10_lru_sorted | lru | coverage | 1.017 | (0.979, 1.057) | not separated |
| budget10_coverage_skewqty | coverage | volume | 0.891 | (0.792, 0.98) | not separated |
| budget10_lru_skewqty | lru | volume | 0.944 | (0.869, 1.008) | not separated |
| budget10_lru_skewqty | lru | coverage | 1.059 | (0.986, 1.166) | not separated |

Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: []
Identity: {'git_sha': 'c7cb20f9f2bd72082a47d89d4c4826c3abffaf9f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': '3ce71a35a52d25f870c136a9a2341b411e6abdc0374924512f2d2c72beddedb1'}
