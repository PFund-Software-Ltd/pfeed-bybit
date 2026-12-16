import io
import json
from zipfile import ZipFile

import httpx2
import pytest
from pfeed.io.parquet_io import ParquetIO
from pfund_blocks.resolution import Resolution

DAY = "2025-01-01"
START = 1735689600000


def directory(path, links):
    return (
        f"<title>Directory listing for {path}</title>"
        + "".join(f'<a href="{link}">file</a>' for link in links)
    ).encode()


@pytest.mark.parametrize(
    "basis,market,symbol",
    [
        ("BTC_USDT_CRYPTO", "spot", "BTCUSDT"),
        ("BTC_USDT_PERP", "linear", "BTCUSDT"),
        ("BTC_USD_IPERP", "inverse", "BTCUSD"),
    ],
)
def test_depth_roundtrip(monkeypatch, bybit, tmp_path, basis, market, symbol):
    path = f"/orderbook/{market}/{symbol}/"
    base = "https://quote-saver.bycsi.com" + path
    name = f"{DAY}_{symbol}_ob500.data.zip"
    payload = io.BytesIO()
    with ZipFile(payload, "w") as archive:
        for i, event in enumerate(["snapshot", "delta", "delta"]):
            ts = START if i < 2 else START + 86400000
            archive.writestr(
                f"{i}.data",
                json.dumps(
                    dict(
                        type=event,
                        ts=ts,
                        cts=ts - 1,
                        data=dict(s=symbol, u=i + 1, seq=50 + i, b=[["10", "0"]], a=[]),
                    )
                )
                + "\n",
            )
    calls = []

    def get(url):
        calls.append(url)
        return directory(path, [name, name]) if url == base else payload.getvalue()

    monkeypatch.setattr(bybit.get_batch_api(), "_get", get)
    args = dict(
        product=basis,
        resolution="1q_L2",
        start_date=DAY,
        end_date=DAY,
        data_layer="raw",
        io=ParquetIO(base_path=tmp_path),
    )
    df = bybit.market_feed.download(**args).data.collect()
    assert calls == [base, base + name]
    assert df["type"].to_list() == ["snapshot", "delta"]
    assert df.select("ts", "cts", "u", "seq", "b", "a").row(1) == (
        START,
        START - 1,
        2,
        51,
        [["10", "0"]],
        [],
    )
    assert bybit.market_feed.retrieve(**args).data.collect().equals(df)


@pytest.mark.parametrize(
    "link",
    [
        "../2025-01-01_BTCUSD_ob500.data.zip",
        "2025-01-01_ETHUSD_ob500.data.zip",
        "2025-01-01_BTCUSD_obX.data.zip",
    ],
)
def test_invalid_link(bybit, monkeypatch, link):
    api = bybit.get_batch_api()
    monkeypatch.setattr(
        api, "_get", lambda url: directory("/orderbook/inverse/BTCUSD", [link])
    )
    with pytest.raises(ValueError):
        api.get_data(bybit.create_product("BTC_USD_IPERP"), Resolution("1q_L2"), DAY)


@pytest.mark.parametrize(
    "status,error", [(200, ValueError), (404, None), (500, httpx2.HTTPStatusError)]
)
def test_bad_listing(bybit, monkeypatch, status, error):
    monkeypatch.setattr(
        httpx2,
        "get",
        lambda url, **kw: httpx2.Response(
            status, content=b"Access denied", request=httpx2.Request("GET", url)
        ),
    )

    def fetch():
        return bybit.get_batch_api().get_data(
            bybit.create_product("BTC_USD_IPERP"), Resolution("1q_L2"), DAY
        )

    if error:
        with pytest.raises(error):
            fetch()
    else:
        assert fetch() is None
