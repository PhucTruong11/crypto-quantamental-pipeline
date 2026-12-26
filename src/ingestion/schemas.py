"""Exact Bronze contract: 20 integer + 18 fractional digits, never rounded."""
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Annotated, Literal

import pyarrow as pa
from pydantic import BaseModel, Field, model_validator

Amount = Annotated[Decimal, Field(ge=0, max_digits=38, decimal_places=18, allow_inf_nan=False)]
SignedAmount = Annotated[Decimal, Field(max_digits=38, decimal_places=18, allow_inf_nan=False)]
MONEY = pa.decimal128(38, 18)
STAMP = pa.timestamp("us", tz="UTC")
PROVENANCE = [("_ingested_at", STAMP), ("_run_id", pa.string()),
              ("_body_sha256", pa.string()), ("_raw_file", pa.string())]


class CandleBar(BaseModel):
    symbol: str
    venue: Literal["binance", "okx"]
    interval: Literal["1h", "1d"]
    bar_ts: datetime
    close_time: datetime
    open: Amount
    high: Amount
    low: Amount
    close: Amount
    volume: Amount
    quote_asset_volume: Amount
    number_of_trades: int | None = Field(default=None, ge=0, strict=True)
    taker_buy_base_vol: Amount | None = None
    taker_buy_quote_vol: Amount | None = None
    volume_ccy: Amount | None = None
    raw_fields_json: str

    @model_validator(mode="after")
    def invariants(self):
        step = timedelta(hours=1) if self.interval == "1h" else timedelta(days=1)
        if any(t.utcoffset() != timedelta(0) for t in [self.bar_ts, self.close_time]):
            raise ValueError("Candle timestamps must be UTC")
        if self.close_time <= self.bar_ts or self.close_time > self.bar_ts + step:
            raise ValueError("Invalid candle close time")
        if min(self.open, self.high, self.low, self.close) <= 0 or not self.low <= min(self.open, self.close) <= max(self.open, self.close) <= self.high:
            raise ValueError("OHLC invariant")
        if self.taker_buy_base_vol is not None and self.taker_buy_base_vol > self.volume:
            raise ValueError("Taker base exceeds base volume")
        if self.taker_buy_quote_vol is not None and self.taker_buy_quote_vol > self.quote_asset_volume:
            raise ValueError("Taker quote exceeds quote volume")
        return self


METRICS = ["tvl_usd", *[f"{name}_{p}_usd" for name in ["fees", "revenue"] for p in ["24h", "7d", "30d"]]]
SIGNED_METRICS = frozenset(f"revenue_{p}_usd" for p in ["24h", "7d", "30d"])
CANDLE_ARROW_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("venue", pa.string()), ("interval", pa.string()),
    ("bar_ts", STAMP), ("close_time", STAMP),
    *[(k, MONEY) for k in ["open", "high", "low", "close", "volume", "quote_asset_volume",
                           "taker_buy_base_vol", "taker_buy_quote_vol", "volume_ccy"]],
    ("number_of_trades", pa.int64()), ("raw_fields_json", pa.string()), *PROVENANCE])
DEFILLAMA_ARROW_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("snapshot_dt", pa.date32()), ("sector", pa.string()),
    *[(k, MONEY) for k in METRICS], ("tvl_source_kind", pa.string()),
    ("metrics_json", pa.string()), ("source_metadata_json", pa.string()), *PROVENANCE])
