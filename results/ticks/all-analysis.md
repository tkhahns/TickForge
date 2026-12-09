# Tick analysis: `/root/tfwork/ticks/all.parquet`

9,998,980 rows, 256 symbols, store mode `all`, exchange-time span 1,494.7 ms (6.69 M rows per second of exchange time)

### Rows by type

```
type    rows   pct       shares  avg_price
   A 4472671 44.73 2459996800.0   283.6977
   D 3527264 35.28 1905502900.0   283.7488
   U  931169  9.31  512079200.0   283.9706
   E  649858  6.50  243343000.0   283.5213
   X  418018  4.18   41801800.0   283.7350
```

### DuckDB: rows for locate = 7, by type

```
type  rows
   A 17502
   D 13856
   E  2543
   U  3627
   X  1632
```

### Most traded symbols (type E)

```
 locate  trades    shares     vwap    low   high  pct_lifting_offer
    181    2711 1019600.0 225.4140 225.36 225.45               62.3
    159    2647 1009800.0 436.1451 436.05 436.25               33.6
    250    2629 1008400.0 347.1401 347.04 347.22               47.7
     10    2656 1001300.0 173.0115 172.92 173.14               65.6
     42    2659  997600.0 210.6931 210.60 210.81               33.9
    206    2646  996100.0 112.2271 112.14 112.44               47.9
    132    2588  995600.0 308.4400 308.37 308.53               43.4
     12    2577  995100.0 187.5256 187.34 187.77               87.6
```

### Trade size distribution

```
 shares  trades  pct
    100  176020 27.1
    200  108778 16.7
    300   81503 12.5
    400   64764 10.0
    500   52933  8.1
    600   44608  6.9
    700   38328  5.9
    800   32923  5.1
    900   27714  4.3
   1000   22287  3.4
```

### Activity per 10 ms of exchange time

```
 buckets  min_rows  mean_rows  p99_rows  max_rows  mean_trades
     150     31691    66660.0     67003     67013       4332.4
```

### Order flow by side

```
side      adds   deletes  replaces  executions  cancels
   B 2235960.0 1765685.0  466769.0    321014.0 209175.0
   S 2236711.0 1761579.0  464400.0    328844.0 208843.0
```

### pandas: per-symbol trade price range, basis points

```
 count  mean  std  min  50%   90%   99%   max
 256.0 12.03 9.93 2.03 8.98 22.42 53.86 77.52
```

### Consistency checks

- PASS  removed volume never exceeds added volume, per symbol: 0 symbols violate it
- PASS  every row has a resolved price: 0 rows with no price or quantity
- PASS  every row has a resolved side: 0 rows with no side
