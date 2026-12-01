# External multiset intersection — benchmark results

Records per full stream: **60000**. Peak Python bytes = tracemalloc peak during a *streaming* run (outputs consumed and discarded); resident estimate = the operator's own hash-table byte accounting.

## skewed_hotkey  (|L|=60000, |R|=60000)

| budget | peak Python | resident est. | spill events | spill bytes | replayed parts | first result @ record | output | correct |
|---|---:|---:|---:|---:|---:|---:|---:|:--:|
| 4.0 KiB | 161.4 KiB | 3.1 KiB | 15 | 2086.5 KiB | 15 | 120000 | 59374 | ✓ |
| 32.0 KiB | 47.7 KiB | 25.6 KiB | 2 | 1720.2 KiB | 2 | 120000 | 59374 | ✓ |
| 256.0 KiB | 31.1 KiB | 28.7 KiB | 0 | 0 | 0 | 120000 | 59374 | ✓ |
| 2048.0 KiB | 31.1 KiB | 28.7 KiB | 0 | 0 | 0 | 120000 | 59374 | ✓ |

## uniform_distinct  (|L|=60000, |R|=60000)

| budget | peak Python | resident est. | spill events | spill bytes | replayed parts | first result @ record | output | correct |
|---|---:|---:|---:|---:|---:|---:|---:|:--:|
| 4.0 KiB | 529.5 KiB | 3.2 KiB | 16 | 8900.1 KiB | 16 | 120000 | 40898 | ✓ |
| 32.0 KiB | 365.7 KiB | 25.6 KiB | 16 | 8898.1 KiB | 16 | 120000 | 40898 | ✓ |
| 256.0 KiB | 367.3 KiB | 204.8 KiB | 15 | 2069.3 KiB | 15 | 120000 | 40898 | ✓ |
| 2048.0 KiB | 1082.1 KiB | 1638.4 KiB | 8 | 908.9 KiB | 8 | 120000 | 40898 | ✓ |

## short_left_stream  (|L|=200, |R|=60000)

| budget | peak Python | resident est. | spill events | spill bytes | replayed parts | first result @ record | output | correct |
|---|---:|---:|---:|---:|---:|---:|---:|:--:|
| 4.0 KiB | 587.1 KiB | 194.9 KiB | 14 | 3910.0 KiB | 14 | 60200 | 190 | ✓ |
| 32.0 KiB | 713.5 KiB | 1264.4 KiB | 3 | 836.9 KiB | 3 | 60200 | 190 | ✓ |
| 256.0 KiB | 611.4 KiB | 1555.9 KiB | 0 | 0 | 0 | 60200 | 190 | ✓ |
| 2048.0 KiB | 611.4 KiB | 1555.9 KiB | 0 | 0 | 0 | 60200 | 190 | ✓ |

## empty_left  (|L|=0, |R|=60000)

| budget | peak Python | resident est. | spill events | spill bytes | replayed parts | first result @ record | output | correct |
|---|---:|---:|---:|---:|---:|---:|---:|:--:|
| 4.0 KiB | 603.5 KiB | 1536.4 KiB | 0 | 0 | 0 | — | 0 | ✓ |
| 32.0 KiB | 603.5 KiB | 1536.4 KiB | 0 | 0 | 0 | — | 0 | ✓ |
| 256.0 KiB | 603.5 KiB | 1536.4 KiB | 0 | 0 | 0 | — | 0 | ✓ |
| 2048.0 KiB | 603.5 KiB | 1536.4 KiB | 0 | 0 | 0 | — | 0 | ✓ |

## empty_right  (|L|=60000, |R|=0)

| budget | peak Python | resident est. | spill events | spill bytes | replayed parts | first result @ record | output | correct |
|---|---:|---:|---:|---:|---:|---:|---:|:--:|
| 4.0 KiB | 603.6 KiB | 1536.5 KiB | 0 | 0 | 0 | — | 0 | ✓ |
| 32.0 KiB | 603.6 KiB | 1536.5 KiB | 0 | 0 | 0 | — | 0 | ✓ |
| 256.0 KiB | 603.6 KiB | 1536.5 KiB | 0 | 0 | 0 | — | 0 | ✓ |
| 2048.0 KiB | 603.6 KiB | 1536.5 KiB | 0 | 0 | 0 | — | 0 | ✓ |

## both_empty  (|L|=0, |R|=0)

| budget | peak Python | resident est. | spill events | spill bytes | replayed parts | first result @ record | output | correct |
|---|---:|---:|---:|---:|---:|---:|---:|:--:|
| 4.0 KiB | 9.1 KiB | 0 | 0 | 0 | 0 | — | 0 | ✓ |
| 32.0 KiB | 9.1 KiB | 0 | 0 | 0 | 0 | — | 0 | ✓ |
| 256.0 KiB | 9.1 KiB | 0 | 0 | 0 | 0 | — | 0 | ✓ |
| 2048.0 KiB | 9.1 KiB | 0 | 0 | 0 | 0 | — | 0 | ✓ |

## disjoint  (|L|=60000, |R|=60000)

| budget | peak Python | resident est. | spill events | spill bytes | replayed parts | first result @ record | output | correct |
|---|---:|---:|---:|---:|---:|---:|---:|:--:|
| 4.0 KiB | 531.6 KiB | 3.2 KiB | 16 | 9314.2 KiB | 16 | — | 0 | ✓ |
| 32.0 KiB | 157.0 KiB | 25.6 KiB | 14 | 2033.7 KiB | 14 | — | 0 | ✓ |
| 256.0 KiB | 82.1 KiB | 161.6 KiB | 0 | 0 | 0 | — | 0 | ✓ |
| 2048.0 KiB | 82.1 KiB | 161.6 KiB | 0 | 0 | 0 | — | 0 | ✓ |

## Spill policy comparison (skewed workload, 32 KiB budget)

| policy | spill events | spill bytes | peak Python | resident est. | elapsed |
|---|---:|---:|---:|---:|---:|
| largest | 2 | 1720.2 KiB | 47.7 KiB | 25.6 KiB | 1.1183 s |
| round_robin | 2 | 1776.7 KiB | 47.6 KiB | 25.6 KiB | 1.1392 s |
