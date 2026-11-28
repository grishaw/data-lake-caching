| cell | method | repeats | workload_s_mean | workload_s_sd | ratio_to_no_cache | ratio_ci95 | timing | empty_queries | ratio_rows_only | exact_hits | contained_hits | misses | hit_ratio | mean_files_planned | optimal_files | coverage_s_mean | scan_mb | coverage_mb | records_read_m | cache_entries | cache_peak_kb | cache_heap_peak_kb | evictions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| zipf_sorted_1000 | NO_CACHE | 3 | 21.562 | 0.088 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 1000 | 3.2 | 0.0 | 923.2 | 0.0 | 8.05 | 0 | 0.0 | 0.0 | 0 |
| zipf_sorted_1000 | NAIVE_CACHE | 3 | 17.149 | 0.165 | 0.795 | (0.679, 0.902) | separated, lower | 0 | 0.795 | 11 | 0 | 39 | 0.22 | 780 | 3.2 | 0.0 | 735.8 | 0.0 | 7.4 | 39 | 2.7 | 11.9 | 0 |
| zipf_sorted_1000 | EXACT_FILE | 3 | 18.566 | 0.227 | 0.861 | (0.757, 0.96) | not separated | 0 | 0.861 | 11 | 0 | 39 | 0.22 | 780.2 | 3.2 | 0.0 | 743.5 | 0.0 | 8.05 | 39 | 17.6 | 46.6 | 0 |
| zipf_sorted_1000 | PCC_INLINE | 3 | 16.454 | 0.625 | 0.763 | (0.636, 0.875) | separated, lower | 0 | 0.763 | 11 | 7 | 32 | 0.36 | 640.9 | 3.2 | 0.0 | 629.6 | 0.0 | 8.05 | 36 | 16.4 | 43.3 | 0 |
| zipf_sorted_10000 | NO_CACHE | 3 | 185.808 | 0.999 | None | (None, None) | baseline | 0 | None | 0 | 0 | 0 | 0.0 | 10000 | 24.9 | 0.0 | 6120.4 | 0.0 | 7.48 | 0 | 0.0 | 0.0 | 0 |
| zipf_sorted_10000 | NAIVE_CACHE | 3 | 146.161 | 0.04 | 0.787 | (0.666, 0.891) | separated, lower | 0 | 0.787 | 11 | 0 | 39 | 0.22 | 7800 | 24.9 | 0.0 | 4821.5 | 0.0 | 6.89 | 39 | 2.7 | 11.8 | 0 |
| zipf_sorted_10000 | EXACT_FILE | 3 | 149.809 | 1.757 | 0.806 | (0.683, 0.923) | separated, lower | 0 | 0.806 | 11 | 0 | 39 | 0.22 | 7802.0 | 24.9 | 0.0 | 4849.6 | 0.0 | 7.48 | 39 | 127.1 | 300.5 | 0 |
| zipf_sorted_10000 | PCC_INLINE | 3 | 124.319 | 0.185 | 0.669 | (0.528, 0.808) | separated, lower | 0 | 0.669 | 11 | 7 | 32 | 0.36 | 6407.1 | 24.9 | 0.0 | 4043.2 | 0.0 | 7.48 | 38 | 124.0 | 293.6 | 0 |

| cell | first | second | ratio | 95% interval | reading |
|---|---|---|---|---|---|
| zipf_sorted_1000 | PCC_INLINE | EXACT_FILE | 0.886 | (0.781, 0.973) | not separated |
| zipf_sorted_1000 | NAIVE_CACHE | PCC_INLINE | 1.042 | (0.947, 1.189) | not separated |
| zipf_sorted_10000 | PCC_INLINE | EXACT_FILE | 0.83 | (0.703, 0.934) | separated, lower |
| zipf_sorted_10000 | NAIVE_CACHE | PCC_INLINE | 1.176 | (1.045, 1.392) | not separated |

Problems: {'mismatches': 0, 'failed_runs': 0, 'missing_runs': 0, 'short_runs': 0, 'hit_disagreement': 0, 'identity_mismatch': 0, 'skipped_runs': 0}
Problem details: {}
A/A control: []
Identity: {'git_sha': 'f0546eb3b04f520920fd6856158b1425ef42b01f', 'jar_sha256': '9888fd325523b19c94e597d98875adf296b5b1633e999aa71559163c88e63f56', 'plan_sha256': '5c380a08612621dfa8327c8de2fcfa1d1aff4558dda78c02bcc4470575bbff47'}
