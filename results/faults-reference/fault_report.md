| Scenario | Trials | Undetected | Detect mean | Detect p95 | Detect worst | Recover mean | Recover p95 | Recover worst |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Packet loss | 134 | 0 | 0.45 ms | 0.83 ms | 0.87 ms | 1.19 ms | 1.57 ms | 5.85 ms |
| Reordering | 134 | 0 | 0.43 ms | 0.83 ms | 0.90 ms | 0.46 ms | 0.86 ms | 0.94 ms |
| Feed stall | 20 | 0 | 749 ms | 749 ms | 749 ms | 2,001 ms | 2,001 ms | 2,002 ms |
| Publisher restart | 20 | 0 | 200 ms | 201 ms | 201 ms | 204 ms | 205 ms | 205 ms |
| Gateway hang | 20 | 0 | 999 ms | 1,000 ms | 1,000 ms | 1,501 ms | 1,501 ms | 1,501 ms |
| Burst loss (not in the mean) | 1 | 0 | 6.41 ms | 6.41 ms | 6.41 ms | 21.3 ms | 21.3 ms | 21.3 ms |
| Gateway kill (not in the mean) | 20 | 0 | 0.11 ms | 0.17 ms | 0.22 ms | 0.63 ms | 0.81 ms | 1.46 ms |
| **Mean of 5** | | | **390 ms** | | | **741 ms** | | |
