# Tick analysis: `/root/tfwork/ticks/bbo.parquet`

27,055,303 rows, 256 symbols, store mode `bbo`, exchange-time span 2,548.5 ms (10.62 M rows per second of exchange time)

### Rows by type

```
type     rows   pct       shares  avg_price
   Q 20541521 75.92 6.629796e+11   283.9900
   T  6513782 24.08 2.436818e+09   283.6684
```

### DuckDB: rows for locate = 7, by type

```
type  rows
   Q 74582
   T 25089
```

### Most traded symbols (type T)

```
 locate  trades    shares     vwap    low   high  pct_lifting_offer
    159   26401 9970200.0 436.1256 436.00 436.34               45.4
    157   25531 9922900.0 217.8174 217.52 218.02               37.0
    185   25887 9919300.0 168.9140 168.82 169.00               41.4
     71   25827 9894300.0 424.0971 423.91 424.23               49.9
     51   26207 9876100.0 363.6015 363.36 363.82               51.8
    188   26023 9868000.0 440.2892 440.05 440.65               80.4
     75   25950 9850200.0 243.4120 243.29 243.62               40.6
    122   25632 9841300.0 395.6228 395.51 395.75               40.6
```

### Trade size distribution

```
 shares  trades  pct
    100 1766379 27.1
    200 1094625 16.8
    300  815680 12.5
    400  646883  9.9
    500  531732  8.2
    600  446552  6.9
    700  380641  5.8
    800  329038  5.1
    900  279309  4.3
   1000  222943  3.4
```

### Activity per 10 ms of exchange time

```
 buckets  min_rows  mean_rows  p99_rows  max_rows  mean_trades
     255     19280   106099.0    119331    125706      25544.2
```

### Quoted spread, in cents, over every quote change

```
 quote_changes  mean_spread  p50  p99  widest
      20535124        1.038    1    2      65
```

### Widest and tightest symbols by mean spread (cents)

```
   which  locate  mean_spread  quote_changes
tightest      39        1.017          88517
tightest     245        1.018          79652
tightest      88        1.019          83936
  widest      70        1.075          74769
  widest      82        1.067          73305
  widest     132        1.067          78299
```

### pandas: per-symbol trade price range, basis points

```
 count  mean   std  min   50%   90%   99%    max
 256.0 17.29 13.78 2.94 12.95 31.73 69.92 102.68
```

### Consistency checks

- PASS  book never crossed (best bid < best ask at every quote change): 0 of 20,541,521 quote changes crossed
- PASS  every trade prints at the touch: 0 of 6,513,782 trades away from the best price
