| Offered | Sent | Applied | Messages | Gaps | RcvbufErrors | Socket drops | Checksums ok / bad | recvmmsg + apply = full path | Packets per recvmmsg | Result |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 16M | 16.00M | 32.80M | 31,494,165 | 1 | 21762 | 21762 | 15,135 / 44 | 175.2 + 38.0 = 213.1 ns | 1.1 | FAIL |
| 18M | 18.00M | 12.30M | 20,334,398 | 1 | 41438 | 41438 | 10,919 / 44 | 301.6 + 14.1 = 315.8 ns | 1.0 | FAIL |
