| Offered | Sent | Applied | Messages | Gaps | RcvbufErrors | Socket drops | Checksums ok / bad | recvmmsg + apply = full path | Packets per recvmmsg | Result |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 16M | 16.00M | 28.39M | 25,421,667 | 1 | 23100 | 23100 | 13,657 / 44 | 229.4 + 44.4 = 273.8 ns | 2.2 | FAIL |
| 18M | 18.00M | 11.60M | 15,616,077 | 1 | 90358 | 90358 | 7,772 / 0 | 437.0 + 19.1 = 456.1 ns | 1.9 | FAIL |
