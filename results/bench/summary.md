| Configuration | Order map | Decode and apply, mean | p50 | p99 | p99.9 | p99.99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 50,000 live orders | 4 MiB | 22.4-26.9 ns | 22.0 ns | 66.0-153.0 ns | 185.0-267.0 ns | 423.0-483.0 ns |
| 500,000 live orders | 32 MiB | 51.0-53.6 ns | 23.0 ns | 283.0-287.0 ns | 387.0-411.0 ns | 9855.0-12287.0 ns |
| 2,000,000 live orders | 128 MiB | 54.9-55.6 ns | 24.0 ns | 295.0-299.0 ns | 403.0-415.0 ns | 10623.0-11263.0 ns |
| 500,000 live, huge pages off | 32 MiB | 54.9-56.6 ns | 23.0 ns | 295.0-299.0 ns | 423.0-435.0 ns | 10367.0-10879.0 ns |
| 500,000 live, prefetch off | 32 MiB | 52.0-53.2 ns | 23.0 ns | 279.0-287.0 ns | 379.0-407.0 ns | 10751.0-11775.0 ns |
| Two-thread ring, saturated, 500,000 live | 32 MiB | 54.6-57.9 ns | | | | 17.3-18.3M msg/s |
