"""Public Deribit inverse options. Shared by the isolated hourly job and the preview export."""
import re
from datetime import UTC, date, datetime
from math import isfinite

import httpx

ENDPOINT = "https://www.deribit.com/api/v2/public/get_book_summary_by_currency"
MONTHS = "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()
NAME = re.compile(r"(BTC|ETH)-(\d{1,2})([A-Z]{3})(\d{2})-(\d+(?:d\d+)?)-([CP])")


def number(value):
    if value is None:
        return None
    if type(value) not in (int, float) or not isfinite(value) or value < 0:
        raise ValueError("Invalid option metric")
    return float(value)


def normalize(currency, rows):
    chain = []
    seen = set()
    if not isinstance(rows, list) or not 0 < len(rows) <= 5000:
        raise ValueError("Empty or oversized option chain")
    for row in rows:
        match = NAME.fullmatch(row["instrument_name"])
        if not match or match[1] != currency:
            raise ValueError("Unexpected option instrument")
        expiry = date(2000 + int(match[4]), MONTHS.index(match[3]) + 1, int(match[2]))
        strike = float(match[5].replace("d", "."))
        key = (expiry, strike, match[6])
        ts = datetime.fromtimestamp(row["creation_timestamp"] / 1000, UTC)
        if key in seen or not isfinite(strike) or strike <= 0 or expiry < ts.date():
            raise ValueError("Duplicate, invalid or expired option")
        seen.add(key)
        chain.append(dict(currency=currency, expiry=expiry, strike=strike, side=match[6],
                          as_of=ts, oi=number(row.get("open_interest")),
                          iv=number(row.get("mark_iv")), underlying=number(row.get("underlying_price"))))
    times = [r["as_of"] for r in chain]
    if (max(times) - min(times)).total_seconds() > 60:
        raise ValueError("Inconsistent option snapshot times")
    return chain


def fetch_books():
    books = {}
    with httpx.Client(timeout=12) as client:
        for currency in ("BTC", "ETH"):
            response = client.get(ENDPOINT, params={"currency": currency, "kind": "option"})
            response.raise_for_status()
            books[currency] = response.json()["result"]
    return books


def fetch_options():
    return [row for currency, book in fetch_books().items() for row in normalize(currency, book)]
