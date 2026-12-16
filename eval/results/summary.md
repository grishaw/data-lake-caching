# Results of the cloud runs

Every row is one run. "Cluster" is the cluster it ran on, in the order of the README.
"Ratio" is the time divided by the no-cache time on the same cluster, with a 95% bootstrap interval over the queries.
The interval does not cover the difference between two runs of the same test.
The size of the cache is the largest during the run: "stored" counts the predicates and file names, and "memory" is the estimate of Spark's `SizeEstimator`.

## 100 queries, files in random order

| Files | Method | Cluster | Time (s) | Ratio | Hits | Files read per query | S3 requests (millions) | Cache entries | Cache, stored (KB) | Cache, memory (KB) |
|---|---|---|---|---|---|---|---|---|---|---|
| 10,000 | No cache | 1 | 580.3 |  | 0 of 100 | 10,000 | 4.1 | 0 | 0 | 0 |
| 10,000 | Naive cache | 1 | 581.7 | 1.002 (0.998 to 1.007) | 0 of 100 | 10,000 |  | 100 | 7 | 30 |
| 10,000 | PCC | 1 | 327.0 | 0.563 (0.510 to 0.621) | 83 of 100 | 2,570 | 1.6 | 86 | 8,554 | 19,296 |
| 10,000 | No cache | 2 | 588.0 |  | 0 of 100 | 10,000 | 4.1 | 0 | 0 | 0 |
| 10,000 | Naive cache | 2 | 582.3 | 0.990 (0.984 to 0.996) | 0 of 100 | 10,000 |  | 100 | 7 | 30 |
| 10,000 | PCC | 2 | 353.6 | 0.601 (0.517 to 0.716) | 83 of 100 | 2,570 | 1.7 | 86 | 8,554 | 19,296 |
| 20,000 | No cache | 1 | 963.1 |  | 0 of 100 | 20,000 | 7.5 | 0 | 0 | 0 |
| 20,000 | Naive cache | 1 | 956.7 | 0.993 (0.982 to 1.004) | 0 of 100 | 20,000 |  | 100 | 7 | 30 |
| 20,000 | PCC | 1 | 392.4 | 0.407 (0.351 to 0.468) | 83 of 100 | 4,299 | 2.6 | 86 | 8,822 | 19,974 |
| 50,000 | PCC | 1 | 571.3 |  | 83 of 100 | 9,418 |  | 86 | 8,987 | 20,328 |
| 50,000 | No cache | 2 | 2,079.6 |  | 0 of 100 | 50,000 | 16.8 | 0 | 0 | 0 |
| 50,000 | PCC | 2 | 572.8 | 0.275 (0.215 to 0.342) | 83 of 100 | 9,418 | 5.1 | 86 | 8,987 | 20,328 |
| 50,000 | Naive cache | 3 | 2,104.9 |  | 0 of 100 | 50,000 |  | 100 | 7 | 30 |

PCC hits 4 of the first 10 queries, 40 of the first 50 and 83 of the 100, at every file count.

## Zipf workload, 50 queries, 10,000 sorted files

| Method | Cluster | Time (s) | Ratio | Hits | Files read per query | Cache entries | Cache, stored (KB) | Cache, memory (KB) |
|---|---|---|---|---|---|---|---|---|
| No cache | 2 | 222.4 |  | 0 of 50 | 10,000 | 0 | 0 | 0 |
| Naive cache | 2 | 173.1 | 0.779 (0.661 to 0.885) | 11 of 50 | 7,800 | 39 | 3 | 12 |
| Exact-file cache | 2 | 181.0 | 0.814 (0.712 to 0.905) | 11 of 50 | 7,802 | 39 | 133 | 320 |
| PCC | 2 | 154.7 | 0.696 (0.579 to 0.806) | 18 of 50 | 6,407 | 38 | 130 | 312 |
| No cache, second run | 2 | 222.1 | 0.999 (0.988 to 1.010) | 0 of 50 | 10,000 | 0 | 0 | 0 |
| PCC, limit 25%, coverage-optimized | 2 | 168.6 | 0.758 (0.644 to 0.858) | 14 of 50 | 7,204 | 18 | 32 | 79 |
| PCC, limit 25%, LRU | 2 | 176.0 | 0.791 (0.679 to 0.891) | 13 of 50 | 7,403 | 12 | 32 | 78 |
| PCC, limit 50%, coverage-optimized | 2 | 159.2 | 0.716 (0.601 to 0.825) | 17 of 50 | 6,606 | 28 | 65 | 157 |
| PCC, limit 50%, LRU | 2 | 157.3 | 0.707 (0.593 to 0.822) | 17 of 50 | 6,606 | 20 | 64 | 155 |
| No cache | 3 | 219.5 |  | 0 of 50 | 10,000 | 0 | 0 | 0 |
| PCC | 3 | 152.7 | 0.696 (0.580 to 0.809) | 18 of 50 | 6,407 | 38 | 129 | 309 |
| PCC, limit 50%, volume-optimized | 3 | 173.3 | 0.789 (0.687 to 0.882) | 12 of 50 | 7,606 | 14 | 64 | 154 |
| PCC, limit 25%, volume-optimized | 3 | 205.1 | 0.934 (0.867 to 0.987) | 4 of 50 | 9,201 | 6 | 32 | 77 |
