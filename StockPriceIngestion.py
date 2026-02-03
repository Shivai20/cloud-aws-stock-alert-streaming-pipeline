import os
import json
import time
import logging
from datetime import datetime, timezone

import boto3
import yfinance as yf
from dotenv import load_dotenv

# -----------------------
# Setup
# -----------------------
load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("producer")

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
KINESIS_STREAM_NAME = os.getenv("KINESIS_STREAM_NAME", "").strip()

STOCK_SYMBOL = os.getenv("STOCK_SYMBOL", "AAPL").strip().upper()
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))

# Optional: include threshold in payload (Lambda can also read its own threshold)
PRICE_THRESHOLD = float(os.getenv("PRICE_THRESHOLD", "0") or 0)

if not KINESIS_STREAM_NAME:
    raise ValueError("Missing KINESIS_STREAM_NAME in environment (.env).")

kinesis = boto3.client("kinesis", region_name=AWS_REGION)


def fetch_latest_price(symbol: str) -> float:
    """
    Fetch the latest market price using yfinance.
    Uses fast_info when available; falls back to history.
    """
    ticker = yf.Ticker(symbol)

    price = None
    try:
        # yfinance fast path (often available)
        if hasattr(ticker, "fast_info") and ticker.fast_info:
            price = ticker.fast_info.get("last_price")
    except Exception:
        price = None

    if price is None:
        # fallback: last close from 1 day history
        hist = ticker.history(period="1d", interval="1m")
        if hist.empty:
            raise RuntimeError(f"No market data returned for {symbol}")
        price = float(hist["Close"].iloc[-1])

    return float(price)


def put_to_kinesis(payload: dict) -> None:
    """
    Sends payload to Kinesis. Uses STOCK_SYMBOL as partition key (stable).
    """
    data_bytes = json.dumps(payload).encode("utf-8")

    resp = kinesis.put_record(
        StreamName=KINESIS_STREAM_NAME,
        Data=data_bytes,
        PartitionKey=payload.get("symbol", STOCK_SYMBOL),
    )

    logger.info(
        "Sent record to Kinesis | shard=%s seq=%s",
        resp.get("ShardId"),
        resp.get("SequenceNumber"),
    )


def main() -> None:
    logger.info("Starting producer | symbol=%s stream=%s", STOCK_SYMBOL, KINESIS_STREAM_NAME)

    while True:
        try:
            price = fetch_latest_price(STOCK_SYMBOL)
            now = datetime.now(timezone.utc).isoformat()

            payload = {
                "symbol": STOCK_SYMBOL,
                "price": price,
                "threshold": PRICE_THRESHOLD,  # optional, useful for debugging
                "timestamp_utc": now,
                "source": "yfinance",
            }

            logger.info("Fetched price | %s = %s", STOCK_SYMBOL, price)
            put_to_kinesis(payload)

        except Exception as e:
            logger.exception("Producer error: %s", str(e))

        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
