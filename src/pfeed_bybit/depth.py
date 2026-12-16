"""Bybit L2 listings adapted for PFeed from MarketForge exchanges.py.
Copyright 2026 MarketForge contributors, Apache-2.0.
"""

import datetime as dt
import io
import re
from html.parser import HTMLParser
from urllib.parse import unquote, urljoin, urlsplit
from zipfile import ZipFile

import polars as pl


class Links(HTMLParser):
    """Read archive links and directory-listing headings."""

    def __init__(self) -> None:
        super().__init__()
        self.links: list[str] = []
        self.listing = False
        self.headings: list[str] = []
        self._heading_parts: list[str] | None = None

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        if tag in {"pre", "table"}:
            self.listing = True

        if tag in {"title", "h1"}:
            self._heading_parts = []

        if tag == "a":
            for name, value in attrs:
                if name == "href" and value:
                    self.links.append(value)

    def handle_data(self, data: str) -> None:
        if self._heading_parts is not None:
            self._heading_parts.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag in {"title", "h1"} and self._heading_parts is not None:
            heading = " ".join("".join(self._heading_parts).split())
            self.headings.append(heading)
            self._heading_parts = None


def discover(listing: bytes, base: str, symbol: str, day: dt.date) -> list[str]:
    parser = Links()
    parser.feed(listing.decode())
    root = urlsplit(base)
    path = root.path.rstrip("/")
    headings = {
        f"directory listing for {path}".casefold(),
        f"index of {path}".casefold(),
    }
    named = any(h.casefold().rstrip("/") in headings for h in parser.headings)
    legacy = (
        not parser.headings
        and parser.listing
        and any(link in ("..", "../") for link in parser.links)
    )
    if not (named or legacy) or any(
        token in listing.lower()
        for token in (b"access denied", b"accessdenied", b"request blocked", b"<error>")
    ):
        raise ValueError("Invalid Bybit directory listing")
    files = {}
    for href in parser.links:
        url = urljoin(base, href)
        target = urlsplit(url)
        directory, _, filename = unquote(target.path).rpartition("/")
        if not filename.endswith(".zip"):
            continue
        match = re.fullmatch(
            r"(\d{4}-\d{2}-\d{2})_" + re.escape(symbol) + r"_ob[1-9]\d*\.data\.zip",
            filename,
        )
        if (
            not match
            or target.scheme != "https"
            or target.netloc != root.netloc
            or directory != path
            or target.fragment
        ):
            raise ValueError("Unexpected Bybit archive link")
        if dt.date.fromisoformat(match[1]) == day:
            files.setdefault(filename, url)
    return list(files.values())


def read_depth(payload: bytes, symbol: str, day: dt.date) -> pl.DataFrame:
    frames = []
    with ZipFile(io.BytesIO(payload)) as archive:
        for member in archive.infolist():
            if member.is_dir() or not member.filename.endswith(
                (".data", ".json", ".jsonl", ".ndjson")
            ):
                continue
            with archive.open(member) as stream:
                frame = pl.read_ndjson(stream, infer_schema_length=None).unnest("data")
            frames.append(frame)
    if not frames:
        raise ValueError("No Bybit book members")
    df = pl.concat(frames, how="diagonal_relaxed")
    if (
        df.is_empty()
        or df.filter(
            (
                (pl.col("s") != symbol) | ~pl.col("type").is_in(["snapshot", "delta"])
            ).fill_null(True)
        ).height
    ):
        raise ValueError("Unexpected Bybit instrument or event")
    if any(df.select("b", "a", "ts", "u").null_count().row(0)):
        raise ValueError("Incomplete Bybit book")
    start = (day - dt.date(1970, 1, 1)).days * 86400000
    return df.with_columns(pl.col("b", "a").cast(pl.List(pl.List(pl.String)))).filter(
        pl.col("ts").is_between(start, start + 86400000, closed="left")
    )
