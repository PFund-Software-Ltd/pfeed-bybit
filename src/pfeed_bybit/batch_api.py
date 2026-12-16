from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar

if TYPE_CHECKING:
    from httpx2 import Response
    from pfund_blocks.entities.products.product_base import BaseProduct
    from pfund_blocks.resolution import Resolution

import datetime

import polars as pl

# NOTE: do NOT trust the catalog in https://public.bybit.com/trading/, BTC_USDT_FUTs are missing,
# e.g. BTCUSDT-22AUG25 is missing in the catalog but its url is valid: https://public.bybit.com/trading/BTCUSDT-22AUG25/
# the same applies to https://quote-saver.bycsi.com/orderbook/, 'spot' is missing in the catalog but its url is valid: https://quote-saver.bycsi.com/orderbook/spot
"""
Bybit's naming conventions for different contracts (non-spot, no options data):
BTCUSDT = BTC_USDT_PERP
BTCUSDT-22AUG25 = BTC_USDT_FUT
BTCPERP = BTC_USDC_PERP
# BTC-30AUG24 = BTC_USDC_FUT  (DEPRECATED, no USDC futures anymore)
BTCUSD = BTC_USD_IPERP
BTCUSDH25 = BTC_USD_IFUT
"""


# url: e.g. https://quote-saver.bycsi.com/orderbook/linear/BTCUSDT/2025-01-01_BTCUSDT_ob500.data.zip
# NOTE: productId=orderbook/trade, bizType=contract/spot
# See downloadable symbols:
# https://www.bybit.com/x-api/quote/public/support/download/list-options?bizType={contract_or_spot}&productId={orderbook_or_trade}
class BatchAPI:
    """Custom API for downloading data from Bybit"""

    DATA_NAMING_REGEX_PATTERNS: ClassVar[dict[str, str]] = {
        "PERPETUAL": r"(USDT\/|PERP\/)$",  # USDT perp or USDC perp;
        "FUTURE": r"-\d{2}[A-Z]{3}\d{2}\/$",  # USDC futures e.g. BTC-10NOV23/
        "INVERSE-PERPETUAL": r"USD\/$",  # inverse perps;
        "INVERSE-FUTURE": r"USD[A-Z]\d{2}\/$",  # inverse futures e.g. BTCUSDH24/
        "CRYPTO": ".*",  # match everything since everything from https://public.bybit.com/spot is spot
    }

    @staticmethod
    def _get_base_url(product: BaseProduct, resolution: Resolution) -> str:
        if resolution.is_quote():
            if product.is_crypto_spot():
                return "https://quote-saver.bycsi.com/orderbook/spot"
            elif product.is_inverse():
                return "https://quote-saver.bycsi.com/orderbook/inverse"
            else:
                return "https://quote-saver.bycsi.com/orderbook/linear"
        else:
            if product.is_crypto_spot():
                return "https://public.bybit.com/spot"
            else:
                return "https://public.bybit.com/trading"

    @staticmethod
    def _get(url: str, params: dict[str, Any] | None = None) -> bytes | None:
        """Returns the file content, or None if Bybit has no file at the url (404), e.g. a date with no data.

        Any other error raises; the faucet retries the ones listed in Bybit.retry_policy.
        """
        import httpx2

        response: Response = httpx2.get(url, params=params, timeout=60)
        if response.status_code == httpx2.codes.NOT_FOUND:
            return None
        return response.raise_for_status().content

    def get_data(
        self, product: BaseProduct, resolution: Resolution, date: str | datetime.date
    ) -> pl.LazyFrame | None:
        if product.is_option():
            raise ValueError("Bybit option bundles are unsupported by this batch API")
        if resolution.is_quote():
            import re

            from pfund_blocks.resolution import Resolution

            from .depth import discover, read_depth

            if resolution != Resolution("QUOTE_L2"):
                raise ValueError("Bybit archives provide native L2 only")
            if not re.fullmatch(r"[A-Za-z0-9_-]+", product.symbol):
                raise ValueError("Invalid Bybit symbol")
            day = datetime.date.fromisoformat(str(date))
            base = f"{self._get_base_url(product, resolution)}/{product.symbol}/"
            listing = self._get(base)
            if listing is None:
                return None
            frames = []
            for url in discover(listing, base, product.symbol, day):
                payload = self._get(url)
                if payload is None:
                    return None
                frames.append(read_depth(payload, product.symbol, day))
            return pl.concat(frames, how="diagonal_relaxed").lazy() if frames else None

        base_url = self._get_base_url(product, resolution)
        separator = "_" if product.is_crypto_spot() else ""
        filename = f"{product.symbol}{separator}{date}.csv.gz"
        url = f"{base_url}/{product.symbol}/{filename}"
        zipped_data = self._get(url)
        if zipped_data is None:
            return None
        import io

        # Scan all rows for scientific notation in inverse product sizes.
        return pl.read_csv(io.BytesIO(zipped_data), infer_schema_length=None).lazy()
