| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| paper_generator_seed1 | NO_CACHE | 3 | 5.931 | 0.084 | None | (None, None) | baseline | 1 | None | 0 | 0 | 0 | 0.0 | 100 | 6.2 | 0.0 | 567.2 | 0.0 | 16.97 | 0 | 0.0 | 0.0 | 0 |
| paper_generator_seed1 | NAIVE_CACHE | 3 | 5.954 | 0.088 | 1.004 | (0.988, 1.02) | not separated | 1 | 1.005 | 0 | 0 | 50 | 0.0 | 100 | 6.2 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 3.2 | 14.7 | 0 |
| paper_generator_seed1 | EXACT_FILE | 3 | 6.551 | 0.122 | 1.105 | (1.08, 1.129) | separated, higher | 1 | 1.106 | 0 | 0 | 50 | 0.0 | 100 | 6.2 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 35.0 | 90.3 | 0 |
| paper_generator_seed1 | PCC_INLINE | 3 | 5.096 | 0.065 | 0.859 | (0.801, 0.913) | separated, lower | 1 | 0.865 | 0 | 42 | 8 | 0.84 | 23.2 | 6.2 | 0.0 | 315.2 | 0.0 | 10.47 | 36 | 23.0 | 59.9 | 0 |
| paper_generator_seed1 | NO_CACHE@2 | 3 | 5.927 | 0.091 | 0.999 | (0.98, 1.019) | not separated | 1 | 1.0 | 0 | 0 | 0 | 0.0 | 100 | 6.2 | 0.0 | 567.2 | 0.0 | 16.97 | 0 | 0.0 | 0.0 | 0 |
| official_q6_sorted | NO_CACHE | 3 | 8.048 | 0.083 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 16.2 | 0.0 | 651.3 | 0.0 | 46.79 | 0 | 0.0 | 0.0 | 0 |
| official_q6_sorted | NAIVE_CACHE | 3 | 6.37 | 0.302 | 0.791 | (0.674, 0.886) | separated, lower | 0 | 0.791 | 14 | 0 | 36 | 0.28 | 72 | 16.2 | 0.0 | 468.5 | 0.0 | 33.65 | 36 | 2.6 | 11.3 | 0 |
| official_q6_sorted | EXACT_FILE | 3 | 9.585 | 0.033 | 1.191 | (1.13, 1.265) | separated, higher | 0 | 1.191 | 14 | 0 | 36 | 0.28 | 76.5 | 16.2 | 0.0 | 632.0 | 0.0 | 46.79 | 36 | 63.6 | 156.5 | 0 |
| official_q6_sorted | PCC_INLINE | 3 | 9.637 | 0.069 | 1.197 | (1.122, 1.275) | separated, higher | 0 | 1.197 | 12 | 8 | 30 | 0.4 | 66.5 | 16.2 | 0.0 | 623.8 | 0.0 | 46.79 | 30 | 53.0 | 130.5 | 0 |
| zipf_contained_sorted | NO_CACHE | 3 | 5.477 | 0.064 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 1.3 | 0.0 | 116.9 | 0.0 | 1.63 | 0 | 0.0 | 0.0 | 0 |
| zipf_contained_sorted | NAIVE_CACHE | 3 | 4.47 | 0.035 | 0.816 | (0.698, 0.921) | separated, lower | 0 | 0.816 | 11 | 0 | 39 | 0.22 | 78 | 1.3 | 0.0 | 92.8 | 0.0 | 1.41 | 39 | 2.6 | 11.8 | 0 |
| zipf_contained_sorted | EXACT_FILE | 3 | 5.477 | 0.098 | 1.0 | (0.928, 1.061) | not separated | 0 | 1.0 | 11 | 0 | 39 | 0.22 | 78.2 | 1.3 | 0.0 | 99.1 | 0.0 | 1.63 | 39 | 7.2 | 22.5 | 0 |
| zipf_contained_sorted | PCC_INLINE | 3 | 5.279 | 0.145 | 0.964 | (0.885, 1.037) | not separated | 0 | 0.964 | 11 | 7 | 32 | 0.36 | 64.4 | 1.3 | 0.0 | 87.7 | 0.0 | 1.63 | 32 | 6.0 | 18.5 | 0 |
| zipf_contained_sorted | NO_CACHE@2 | 3 | 5.476 | 0.118 | 1.0 | (0.984, 1.017) | not separated | 0 | 1.0 | 0 | 0 | 0 | 0.0 | 100 | 1.3 | 0.0 | 116.9 | 0.0 | 1.63 | 0 | 0.0 | 0.0 | 0 |
| share_repeat0_sorted | NO_CACHE | 3 | 5.545 | 0.051 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 1.7 | 0.0 | 130.2 | 0.0 | 2.58 | 0 | 0.0 | 0.0 | 0 |
| share_repeat0_sorted | NAIVE_CACHE | 3 | 5.12 | 0.061 | 0.923 | (0.832, 1.001) | not separated | 0 | 0.923 | 5 | 0 | 45 | 0.1 | 90 | 1.7 | 0.0 | 117.6 | 0.0 | 2.43 | 45 | 3.0 | 13.6 | 0 |
| share_repeat0_sorted | EXACT_FILE | 3 | 5.849 | 0.123 | 1.055 | (1.003, 1.1) | not separated | 0 | 1.055 | 5 | 0 | 45 | 0.1 | 90.2 | 1.7 | 0.0 | 122.1 | 0.0 | 2.58 | 45 | 10.0 | 29.9 | 0 |
| share_repeat0_sorted | PCC_INLINE | 3 | 5.012 | 0.04 | 0.904 | (0.825, 0.98) | not separated | 0 | 0.904 | 1 | 31 | 18 | 0.64 | 37.1 | 1.7 | 0.0 | 78.7 | 0.0 | 2.58 | 19 | 4.2 | 12.6 | 0 |
| share_repeat30_sorted | NO_CACHE | 3 | 5.521 | 0.085 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 1.5 | 0.0 | 122.9 | 0.0 | 2.15 | 0 | 0.0 | 0.0 | 0 |
| share_repeat30_sorted | NAIVE_CACHE | 3 | 4.495 | 0.047 | 0.814 | (0.692, 0.917) | separated, lower | 0 | 0.814 | 11 | 0 | 39 | 0.22 | 78 | 1.5 | 0.0 | 94.3 | 0.0 | 1.61 | 39 | 2.7 | 11.8 | 0 |
| share_repeat30_sorted | EXACT_FILE | 3 | 5.601 | 0.179 | 1.015 | (0.952, 1.071) | not separated | 0 | 1.015 | 11 | 0 | 39 | 0.22 | 78.4 | 1.5 | 0.0 | 105.2 | 0.0 | 2.15 | 39 | 7.5 | 23.2 | 0 |
| share_repeat30_sorted | PCC_INLINE | 3 | 5.118 | 0.053 | 0.927 | (0.857, 0.997) | not separated | 0 | 0.927 | 10 | 13 | 27 | 0.46 | 54.7 | 1.5 | 0.0 | 85.8 | 0.0 | 2.15 | 29 | 5.7 | 17.6 | 0 |
| share_repeat60_sorted | NO_CACHE | 3 | 5.372 | 0.07 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 1.3 | 0.0 | 119.8 | 0.0 | 1.87 | 0 | 0.0 | 0.0 | 0 |
| share_repeat60_sorted | NAIVE_CACHE | 3 | 2.783 | 0.024 | 0.518 | (0.367, 0.666) | separated, lower | 0 | 0.518 | 28 | 0 | 22 | 0.56 | 44 | 1.3 | 0.0 | 52.0 | 0.0 | 0.85 | 22 | 1.5 | 6.7 | 0 |
| share_repeat60_sorted | EXACT_FILE | 3 | 4.654 | 0.049 | 0.866 | (0.792, 0.948) | separated, lower | 0 | 0.866 | 28 | 0 | 22 | 0.56 | 44.8 | 1.3 | 0.0 | 74.6 | 0.0 | 1.87 | 22 | 3.8 | 12.1 | 0 |
| share_repeat60_sorted | PCC_INLINE | 3 | 4.684 | 0.097 | 0.872 | (0.79, 0.956) | not separated | 0 | 0.872 | 28 | 0 | 22 | 0.56 | 44.8 | 1.3 | 0.0 | 74.6 | 0.0 | 1.87 | 22 | 3.8 | 12.1 | 0 |
| paper_generator_seed2 | NO_CACHE | 3 | 6.039 | 0.099 | None | (None, None) | baseline | 3 | None | 0 | 0 | 0 | 0.0 | 100 | 7.1 | 0.0 | 567.2 | 0.0 | 16.97 | 0 | 0.0 | 0.0 | 0 |
| paper_generator_seed2 | NAIVE_CACHE | 3 | 5.91 | 0.064 | 0.979 | (0.961, 0.996) | not separated | 3 | 0.98 | 0 | 0 | 50 | 0.0 | 100 | 7.1 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 3.2 | 14.7 | 0 |
| paper_generator_seed2 | EXACT_FILE | 3 | 6.583 | 0.237 | 1.09 | (1.053, 1.132) | separated, higher | 3 | 1.099 | 0 | 0 | 50 | 0.0 | 100 | 7.1 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 39.8 | 101.7 | 0 |
| paper_generator_seed2 | PCC_INLINE | 3 | 5.373 | 0.137 | 0.89 | (0.836, 0.943) | separated, lower | 3 | 0.899 | 0 | 34 | 16 | 0.68 | 37.5 | 7.1 | 0.0 | 355.3 | 0.0 | 11.59 | 39 | 29.7 | 76.0 | 0 |
| paper_generator_seed3 | NO_CACHE | 3 | 5.962 | 0.115 | None | (None, None) | baseline | 1 | None | 0 | 0 | 0 | 0.0 | 100 | 6.8 | 0.0 | 567.2 | 0.0 | 16.97 | 0 | 0.0 | 0.0 | 0 |
| paper_generator_seed3 | NAIVE_CACHE | 3 | 5.976 | 0.143 | 1.002 | (0.985, 1.02) | not separated | 1 | 1.003 | 0 | 0 | 50 | 0.0 | 100 | 6.8 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 3.2 | 14.7 | 0 |
| paper_generator_seed3 | EXACT_FILE | 3 | 6.47 | 0.055 | 1.085 | (1.064, 1.106) | separated, higher | 1 | 1.087 | 0 | 0 | 50 | 0.0 | 100 | 6.8 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 38.1 | 97.7 | 0 |
| paper_generator_seed3 | PCC_INLINE | 3 | 5.353 | 0.058 | 0.898 | (0.839, 0.957) | not separated | 1 | 0.904 | 0 | 32 | 18 | 0.64 | 40.9 | 6.8 | 0.0 | 358.2 | 0.0 | 11.59 | 41 | 29.8 | 76.5 | 0 |
| paper_rounded_random | NO_CACHE | 3 | 5.757 | 0.045 | None | (None, None) | baseline | 1 | None | 0 | 0 | 0 | 0.0 | 100 | 7.6 | 0.0 | 567.2 | 0.0 | 16.97 | 0 | 0.0 | 0.0 | 0 |
| paper_rounded_random | NAIVE_CACHE | 3 | 4.211 | 0.048 | 0.731 | (0.603, 0.841) | separated, lower | 1 | 0.724 | 16 | 0 | 34 | 0.32 | 68 | 7.6 | 0.0 | 385.7 | 0.0 | 11.54 | 34 | 2.1 | 10.0 | 0 |
| paper_rounded_random | EXACT_FILE | 3 | 5.747 | 0.071 | 0.998 | (0.947, 1.049) | not separated | 1 | 0.997 | 16 | 0 | 34 | 0.32 | 70.5 | 7.6 | 0.0 | 465.5 | 0.0 | 14.38 | 34 | 28.6 | 72.8 | 0 |
| paper_rounded_random | PCC_INLINE | 3 | 4.703 | 0.016 | 0.817 | (0.774, 0.863) | separated, lower | 1 | 0.821 | 11 | 36 | 3 | 0.94 | 13.9 | 7.6 | 0.0 | 281.7 | 0.0 | 9.77 | 22 | 17.8 | 45.4 | 0 |
| paper_test_ranges_random | NO_CACHE | 3 | 5.882 | 0.079 | None | (None, None) | baseline | 50 | None | 0 | 0 | 0 | 0.0 | 100 | 0 | 0.0 | 567.2 | 0.0 | 16.97 | 0 | 0.0 | 0.0 | 0 |
| paper_test_ranges_random | NAIVE_CACHE | 3 | 5.896 | 0.062 | 1.002 | (0.985, 1.019) | not separated | 50 | None | 0 | 0 | 50 | 0.0 | 100 | 0 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 2.5 | 13.3 | 0 |
| paper_test_ranges_random | EXACT_FILE | 3 | 5.873 | 0.04 | 0.999 | (0.976, 1.022) | not separated | 50 | None | 0 | 0 | 50 | 0.0 | 100 | 0 | 0.0 | 567.2 | 0.0 | 16.97 | 50 | 2.1 | 11.0 | 0 |
| paper_test_ranges_random | PCC_INLINE | 3 | 1.106 | 0.01 | 0.188 | (0.074, 0.322) | separated, lower | 50 | None | 0 | 43 | 7 | 0.86 | 14 | 0 | 0.0 | 79.4 | 0.0 | 2.38 | 7 | 0.3 | 1.6 | 0 |
| zipf_sorted | NO_CACHE | 3 | 5.474 | 0.113 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 1.4 | 0.0 | 120.8 | 0.0 | 1.93 | 0 | 0.0 | 0.0 | 0 |
| zipf_sorted | NAIVE_CACHE | 3 | 3.341 | 0.109 | 0.61 | (0.462, 0.743) | separated, lower | 0 | 0.61 | 23 | 0 | 27 | 0.46 | 54 | 1.4 | 0.0 | 64.7 | 0.0 | 1.1 | 27 | 1.8 | 8.2 | 0 |
| zipf_sorted | EXACT_FILE | 3 | 4.935 | 0.144 | 0.902 | (0.827, 0.975) | not separated | 0 | 0.902 | 23 | 0 | 27 | 0.46 | 54.7 | 1.4 | 0.0 | 83.7 | 0.0 | 1.93 | 27 | 5.0 | 15.6 | 0 |
| zipf_sorted | PCC_INLINE | 3 | 4.936 | 0.078 | 0.902 | (0.826, 0.976) | not separated | 0 | 0.902 | 23 | 2 | 25 | 0.5 | 50.7 | 1.4 | 0.0 | 80.4 | 0.0 | 1.93 | 25 | 4.7 | 14.6 | 0 |
| zipf_skewdata | NO_CACHE | 3 | 6.471 | 0.057 | None | (None, None) | baseline | 15 | None | 0 | 0 | 0 | 0.0 | 100 | 10.4 | 0.0 | 1421.5 | 0.0 | 26.95 | 0 | 0.0 | 0.0 | 0 |
| zipf_skewdata | NAIVE_CACHE | 3 | 5.384 | 0.056 | 0.832 | (0.717, 0.94) | separated, lower | 15 | 1.042 | 11 | 0 | 39 | 0.22 | 78 | 10.4 | 0.0 | 1108.1 | 0.0 | 21.01 | 39 | 2.4 | 11.3 | 0 |
| zipf_skewdata | EXACT_FILE | 3 | 5.934 | 0.236 | 0.917 | (0.785, 1.03) | not separated | 15 | 1.169 | 11 | 0 | 39 | 0.22 | 78 | 10.4 | 0.0 | 1108.1 | 0.0 | 21.01 | 39 | 57.6 | 141.5 | 0 |
| zipf_skewdata | PCC_INLINE | 3 | 5.626 | 0.146 | 0.869 | (0.74, 0.983) | not separated | 15 | 1.089 | 11 | 7 | 32 | 0.36 | 66.9 | 10.4 | 0.0 | 950.6 | 0.0 | 18.02 | 38 | 52.1 | 128.1 | 0 |
| official_q6_random | NO_CACHE | 3 | 10.358 | 0.371 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 100 | 0.0 | 4186.2 | 0.0 | 300.06 | 0 | 0.0 | 0.0 | 0 |
| official_q6_random | NAIVE_CACHE | 3 | 7.815 | 0.197 | 0.754 | (0.636, 0.851) | separated, lower | 0 | 0.754 | 14 | 0 | 36 | 0.28 | 72 | 100 | 0.0 | 3014.1 | 0.0 | 216.04 | 36 | 2.6 | 11.3 | 0 |
| official_q6_random | EXACT_FILE | 3 | 13.192 | 0.264 | 1.274 | (1.19, 1.372) | separated, higher | 0 | 1.274 | 14 | 0 | 36 | 0.28 | 100 | 100 | 0.0 | 4186.2 | 0.0 | 300.06 | 36 | 384.8 | 922.5 | 0 |
| official_q6_random | PCC_INLINE | 3 | 11.27 | 0.14 | 1.088 | (1.054, 1.122) | separated, higher | 0 | 1.088 | 0 | 0 | 50 | 0.0 | 100 | 100 | 0.0 | 4186.2 | 0.0 | 300.06 | 0 | 0.0 | 0.0 | 0 |
| official_q1_sorted | NO_CACHE | 3 | 7.861 | 0.193 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 98.8 | 0.0 | 1443.5 | 0.0 | 118.26 | 0 | 0.0 | 0.0 | 0 |
| official_q1_sorted | NAIVE_CACHE | 3 | 7.372 | 0.155 | 0.938 | (0.826, 1.025) | not separated | 0 | 0.938 | 2 | 0 | 18 | 0.1 | 90 | 98.8 | 0.0 | 1299.6 | 0.0 | 106.48 | 18 | 3.7 | 10.4 | 0 |
| official_q1_sorted | EXACT_FILE | 3 | 9.801 | 0.224 | 1.247 | (1.178, 1.34) | separated, higher | 0 | 1.247 | 2 | 0 | 18 | 0.1 | 99.8 | 98.8 | 0.0 | 1443.4 | 0.0 | 118.26 | 18 | 190.2 | 456.2 | 0 |
| official_q1_sorted | PCC_INLINE | 3 | 9.262 | 0.122 | 1.178 | (1.146, 1.21) | separated, higher | 0 | 1.178 | 0 | 0 | 20 | 0.0 | 100 | 98.8 | 0.0 | 1443.5 | 0.0 | 118.26 | 0 | 0.0 | 0.0 | 0 |
| zipf_q1_sorted | NO_CACHE | 3 | 4.303 | 0.345 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 100 | 1.4 | 0.0 | 74.8 | 0.0 | 1.43 | 0 | 0.0 | 0.0 | 0 |
| zipf_q1_sorted | NAIVE_CACHE | 3 | 3.509 | 0.063 | 0.816 | (0.693, 0.931) | separated, lower | 0 | 0.816 | 6 | 0 | 24 | 0.2 | 80 | 1.4 | 0.0 | 60.2 | 0.0 | 1.17 | 24 | 2.6 | 9.3 | 0 |
| zipf_q1_sorted | EXACT_FILE | 3 | 3.931 | 0.088 | 0.913 | (0.861, 0.959) | not separated | 0 | 0.913 | 6 | 0 | 24 | 0.2 | 80.3 | 1.4 | 0.0 | 65.1 | 0.0 | 1.43 | 24 | 4.8 | 14.6 | 0 |
| zipf_q1_sorted | PCC_INLINE | 3 | 3.503 | 0.079 | 0.814 | (0.74, 0.885) | separated, lower | 0 | 0.814 | 4 | 11 | 15 | 0.5 | 50.8 | 1.4 | 0.0 | 50.6 | 0.0 | 1.43 | 15 | 2.7 | 8.4 | 0 |
| threshold100_official_q6_random | PCC_INLINE | 1 | 13.805 | None | 1.333 | (1.241, 1.441) | separated, higher | 0 | 1.333 | 12 | 8 | 30 | 0.4 | 100 | 100 | 0.0 | 4186.2 | 0.0 | 300.06 | 30 | 320.6 | 768.8 | 0 |
| budget25_volume_sorted | PCC_INLINE | 1 | 5.941 | None | 1.085 | (1.016, 1.152) | not separated | 0 | 1.085 | 2 | 4 | 44 | 0.12 | 88.2 | 1.3 | 0.0 | 107.2 | 0.0 | 1.63 | 6 | 1.5 | 4.5 | 38 |
| budget25_coverage_sorted | PCC_INLINE | 1 | 5.575 | None | 1.018 | (0.946, 1.087) | not separated | 0 | 1.018 | 8 | 4 | 38 | 0.24 | 76.2 | 1.3 | 0.0 | 97.4 | 0.0 | 1.63 | 9 | 1.5 | 4.7 | 29 |
| budget25_lru_sorted | PCC_INLINE | 1 | 5.461 | None | 0.997 | (0.932, 1.055) | not separated | 0 | 0.997 | 8 | 3 | 39 | 0.22 | 78.2 | 1.3 | 0.0 | 99.1 | 0.0 | 1.63 | 7 | 1.5 | 4.7 | 32 |
| budget50_volume_sorted | PCC_INLINE | 1 | 5.426 | None | 0.991 | (0.925, 1.05) | not separated | 0 | 0.991 | 6 | 6 | 38 | 0.24 | 76.3 | 1.3 | 0.0 | 97.5 | 0.0 | 1.63 | 14 | 2.9 | 9.2 | 24 |
| budget50_coverage_sorted | PCC_INLINE | 1 | 5.334 | None | 0.974 | (0.892, 1.053) | not separated | 0 | 0.974 | 11 | 5 | 34 | 0.32 | 68.3 | 1.3 | 0.0 | 90.9 | 0.0 | 1.63 | 19 | 3.0 | 9.6 | 15 |
| budget50_lru_sorted | PCC_INLINE | 1 | 5.301 | None | 0.968 | (0.886, 1.043) | not separated | 0 | 0.968 | 11 | 6 | 33 | 0.34 | 66.4 | 1.3 | 0.0 | 89.4 | 0.0 | 1.63 | 16 | 3.0 | 9.4 | 17 |
| budget75_volume_sorted | PCC_INLINE | 1 | 5.25 | None | 0.959 | (0.884, 1.032) | not separated | 0 | 0.959 | 10 | 7 | 33 | 0.34 | 66.4 | 1.3 | 0.0 | 89.4 | 0.0 | 1.63 | 23 | 4.4 | 13.8 | 10 |
| budget75_coverage_sorted | PCC_INLINE | 1 | 5.195 | None | 0.949 | (0.869, 1.026) | not separated | 0 | 0.949 | 11 | 7 | 32 | 0.36 | 64.4 | 1.3 | 0.0 | 87.7 | 0.0 | 1.63 | 26 | 4.4 | 14.1 | 6 |
| budget75_lru_sorted | PCC_INLINE | 1 | 5.22 | None | 0.953 | (0.872, 1.04) | not separated | 0 | 0.953 | 11 | 7 | 32 | 0.36 | 64.4 | 1.3 | 0.0 | 87.7 | 0.0 | 1.63 | 24 | 4.4 | 13.8 | 8 |
| budget25_volume_skewqty | PCC_INLINE | 1 | 6.704 | None | 1.036 | (0.939, 1.122) | not separated | 15 | 1.154 | 4 | 3 | 43 | 0.14 | 87.8 | 10.4 | 0.0 | 1247.7 | 0.0 | 23.66 | 5 | 13.0 | 31.8 | 40 |
| budget25_coverage_skewqty | PCC_INLINE | 1 | 5.692 | None | 0.88 | (0.75, 0.994) | not separated | 15 | 1.114 | 11 | 2 | 37 | 0.26 | 74.7 | 10.4 | 0.0 | 1061.4 | 0.0 | 20.12 | 21 | 12.8 | 32.9 | 17 |
| budget25_lru_skewqty | PCC_INLINE | 1 | 5.842 | None | 0.903 | (0.772, 1.019) | not separated | 15 | 1.138 | 11 | 2 | 37 | 0.26 | 75.2 | 10.4 | 0.0 | 1068.8 | 0.0 | 20.26 | 7 | 13.0 | 32.1 | 31 |
| budget50_volume_skewqty | PCC_INLINE | 1 | 5.936 | None | 0.917 | (0.798, 1.031) | not separated | 15 | 1.085 | 8 | 6 | 36 | 0.28 | 74.7 | 10.4 | 0.0 | 1060.5 | 0.0 | 20.11 | 9 | 26.0 | 63.1 | 32 |
| budget50_coverage_skewqty | PCC_INLINE | 1 | 5.654 | None | 0.874 | (0.744, 0.995) | not separated | 15 | 1.099 | 11 | 5 | 34 | 0.32 | 69.7 | 10.4 | 0.0 | 989.9 | 0.0 | 18.77 | 29 | 25.7 | 64.5 | 9 |
| budget50_lru_skewqty | PCC_INLINE | 1 | 5.583 | None | 0.863 | (0.734, 0.98) | not separated | 15 | 1.088 | 11 | 6 | 33 | 0.34 | 68.6 | 10.4 | 0.0 | 974.2 | 0.0 | 18.47 | 19 | 26.0 | 64.1 | 19 |
| budget75_volume_skewqty | PCC_INLINE | 1 | 5.812 | None | 0.898 | (0.764, 1.013) | not separated | 15 | 1.106 | 10 | 6 | 34 | 0.32 | 70.7 | 10.4 | 0.0 | 1003.6 | 0.0 | 19.03 | 18 | 39.0 | 95.3 | 21 |
| budget75_coverage_skewqty | PCC_INLINE | 1 | 5.517 | None | 0.853 | (0.727, 0.971) | not separated | 15 | 1.082 | 11 | 6 | 33 | 0.34 | 68.2 | 10.4 | 0.0 | 968.8 | 0.0 | 18.37 | 34 | 39.0 | 96.4 | 4 |
| budget75_lru_skewqty | PCC_INLINE | 1 | 5.872 | None | 0.907 | (0.767, 1.046) | not separated | 15 | 1.157 | 11 | 7 | 32 | 0.36 | 66.9 | 10.4 | 0.0 | 950.6 | 0.0 | 18.02 | 26 | 39.0 | 95.5 | 12 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| paper_generator_seed1 | PCC_INLINE | EXACT_FILE | 0.778 | (0.731, 0.824) | separated, lower |
| paper_generator_seed1 | NAIVE_CACHE | PCC_INLINE | 1.168 | (1.096, 1.251) | separated, higher |
| official_q6_sorted | PCC_INLINE | EXACT_FILE | 1.005 | (0.968, 1.043) | not separated |
| official_q6_sorted | NAIVE_CACHE | PCC_INLINE | 0.661 | (0.554, 0.76) | separated, lower |
| zipf_contained_sorted | PCC_INLINE | EXACT_FILE | 0.964 | (0.918, 1.006) | not separated |
| zipf_contained_sorted | NAIVE_CACHE | PCC_INLINE | 0.847 | (0.763, 0.927) | separated, lower |
| share_repeat0_sorted | PCC_INLINE | EXACT_FILE | 0.857 | (0.789, 0.927) | separated, lower |
| share_repeat0_sorted | NAIVE_CACHE | PCC_INLINE | 1.021 | (0.911, 1.136) | not separated |
| share_repeat30_sorted | PCC_INLINE | EXACT_FILE | 0.914 | (0.858, 0.968) | not separated |
| share_repeat30_sorted | NAIVE_CACHE | PCC_INLINE | 0.878 | (0.778, 0.974) | not separated |
| share_repeat60_sorted | PCC_INLINE | EXACT_FILE | 1.006 | (0.99, 1.024) | not separated |
| share_repeat60_sorted | NAIVE_CACHE | PCC_INLINE | 0.594 | (0.461, 0.702) | separated, lower |
| paper_generator_seed2 | PCC_INLINE | EXACT_FILE | 0.816 | (0.764, 0.869) | separated, lower |
| paper_generator_seed2 | NAIVE_CACHE | PCC_INLINE | 1.1 | (1.037, 1.171) | not separated |
| paper_generator_seed3 | PCC_INLINE | EXACT_FILE | 0.827 | (0.781, 0.875) | separated, lower |
| paper_generator_seed3 | NAIVE_CACHE | PCC_INLINE | 1.116 | (1.046, 1.195) | not separated |
| paper_rounded_random | PCC_INLINE | EXACT_FILE | 0.818 | (0.774, 0.869) | separated, lower |
| paper_rounded_random | NAIVE_CACHE | PCC_INLINE | 0.895 | (0.746, 1.028) | not separated |
| paper_test_ranges_random | PCC_INLINE | EXACT_FILE | 0.188 | (0.076, 0.319) | separated, lower |
| paper_test_ranges_random | NAIVE_CACHE | PCC_INLINE | 5.33 | (3.159, 13.338) | separated, higher |
| zipf_sorted | PCC_INLINE | EXACT_FILE | 1.0 | (0.962, 1.033) | not separated |
| zipf_sorted | NAIVE_CACHE | PCC_INLINE | 0.677 | (0.55, 0.775) | separated, lower |
| zipf_skewdata | PCC_INLINE | EXACT_FILE | 0.948 | (0.898, 0.993) | not separated |
| zipf_skewdata | NAIVE_CACHE | PCC_INLINE | 0.957 | (0.912, 1.011) | not separated |
| official_q6_random | PCC_INLINE | EXACT_FILE | 0.854 | (0.784, 0.925) | separated, lower |
| official_q6_random | NAIVE_CACHE | PCC_INLINE | 0.693 | (0.593, 0.776) | separated, lower |
| official_q1_sorted | PCC_INLINE | EXACT_FILE | 0.945 | (0.892, 0.985) | not separated |
| official_q1_sorted | NAIVE_CACHE | PCC_INLINE | 0.796 | (0.695, 0.871) | separated, lower |
| zipf_q1_sorted | PCC_INLINE | EXACT_FILE | 0.891 | (0.819, 0.96) | not separated |
| zipf_q1_sorted | NAIVE_CACHE | PCC_INLINE | 1.002 | (0.859, 1.136) | not separated |
| budget25_coverage_sorted | coverage | volume | 0.938 | (0.883, 0.994) | not separated |
| budget25_lru_sorted | lru | volume | 0.919 | (0.862, 0.978) | not separated |
| budget25_lru_sorted | lru | coverage | 0.98 | (0.928, 1.034) | not separated |
| budget50_coverage_sorted | coverage | volume | 0.983 | (0.921, 1.045) | not separated |
| budget50_lru_sorted | lru | volume | 0.977 | (0.923, 1.025) | not separated |
| budget50_lru_sorted | lru | coverage | 0.994 | (0.939, 1.047) | not separated |
| budget75_coverage_sorted | coverage | volume | 0.989 | (0.96, 1.017) | not separated |
| budget75_lru_sorted | lru | volume | 0.994 | (0.959, 1.033) | not separated |
| budget75_lru_sorted | lru | coverage | 1.005 | (0.971, 1.043) | not separated |
| budget25_coverage_skewqty | coverage | volume | 0.849 | (0.755, 0.932) | separated, lower |
| budget25_lru_skewqty | lru | volume | 0.871 | (0.775, 0.953) | not separated |
| budget25_lru_skewqty | lru | coverage | 1.026 | (0.979, 1.075) | not separated |
| budget50_coverage_skewqty | coverage | volume | 0.952 | (0.879, 1.022) | not separated |
| budget50_lru_skewqty | lru | volume | 0.941 | (0.868, 1.002) | not separated |
| budget50_lru_skewqty | lru | coverage | 0.988 | (0.948, 1.029) | not separated |
| budget75_coverage_skewqty | coverage | volume | 0.949 | (0.893, 1.005) | not separated |
| budget75_lru_skewqty | lru | volume | 1.01 | (0.952, 1.066) | not separated |
| budget75_lru_skewqty | lru | coverage | 1.064 | (1.018, 1.112) | not separated |

Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: [{'cell': 'paper_generator_seed1', 'ratio': 0.999, 'ci95': (0.98, 1.019), 'timing': 'not separated'}, {'cell': 'zipf_contained_sorted', 'ratio': 1.0, 'ci95': (0.984, 1.017), 'timing': 'not separated'}]
Identity: {'git_sha': 'c7cb20f9f2bd72082a47d89d4c4826c3abffaf9f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': '8aefae6be2d10215f7c7451bfb2709c0331bc7415338e59de460bee71ade7324'}
