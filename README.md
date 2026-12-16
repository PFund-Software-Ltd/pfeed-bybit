# pfeed-bybit
Bybit data source plugin for pfeed: historical and live market data from Bybit.

## Historical depth

The batch API discovers daily ZIPs for spot, linear and inverse perpetuals and
dated futures. Options bundles are unsupported. Use inclusive UTC dates.

```python
import pfeed as pe
from pfeed.io.parquet_io import ParquetIO

feed = pe.Bybit().market_feed
args = dict(product="ETH_BTC_CRYPTO", resolution="1q_L2", data_layer="raw",
            start_date="2025-04-29", end_date="2025-04-29",
            io=ParquetIO(base_path="./archives"))
result = feed.download(**args)
if result.success and result.data is not None:
    print(feed.retrieve(**args).data.head(3).collect())
```

Each row flattens one snapshot or delta, keeping `type`, `ts`, `s`, `u`, nested
`b` and `a` price/size levels and optional `cts` and `seq`. PFeed sorts by
`_pfeed_date` derived from millisecond `ts`, preserving source order for ties.
The plugin does not reconstruct the book.

Directory discovery adapted for PFeed from [MarketForge](https://github.com/flowdrivenml/marketforge)
by Pavlo Vanat. Copyright © 2026 MarketForge contributors. Apache-2.0.
