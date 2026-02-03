import os
import json
import base64
import logging
from datetime import datetime, timezone
from decimal import Decimal

import boto3

# -----------------------
# Logging
# -----------------------
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("lambda")

# -----------------------
# Env Vars (set in Lambda config)
# -----------------------
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")

DDB_TABLE = os.environ["DDB_TABLE"]            # e.g. StockAlerts
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]    # e.g. arn:aws:sns:us-east-1:xxxx:POI

# Optional: set threshold in Lambda env (recommended)
# If not provided, Lambda will try to use threshold from payload; else defaults to 0
PRICE_THRESHOLD_ENV = os.environ.get("PRICE_THRESHOLD")

# -----------------------
# AWS Clients
# -----------------------
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
sns = boto3.client("sns", region_name=AWS_REGION)
table = dynamodb.Table(DDB_TABLE)


def _to_decimal(value):
    """
    DynamoDB doesn't accept float directly in strict mode; use Decimal.
    """
    if value is None:
        return None
    return Decimal(str(value))


def parse_kinesis_record(record) -> dict:
    """
    Kinesis event record -> decoded JSON dict
    """
    b64_data = record["kinesis"]["data"]
    raw = base64.b64decode(b64_data).decode("utf-8")
    return json.loads(raw)


def get_threshold(payload: dict) -> float:
    """
    Priority:
    1) Lambda env PRICE_THRESHOLD
    2) Payload field "threshold"
    3) default 0 (no alerts)
    """
    if PRICE_THRESHOLD_ENV is not None and str(PRICE_THRESHOLD_ENV).strip() != "":
        return float(PRICE_THRESHOLD_ENV)

    if "threshold" in payload and payload["threshold"] is not None:
        try:
            return float(payload["threshold"])
        except Exception:
            pass

    return 0.0


def should_alert(price: float, threshold: float) -> bool:
    """
    Basic rule: alert if price >= threshold (if threshold > 0)
    """
    if threshold <= 0:
        return False
    return price >= threshold


def write_to_dynamodb(payload: dict, is_alert: bool, threshold: float) -> None:
    """
    Writes each processed record to DynamoDB.
    Uses a composite key style: pk = symbol, sk = timestamp_utc (ISO)
    If your table uses different keys, adjust accordingly.
    """
    symbol = str(payload.get("symbol", "UNKNOWN"))
    timestamp_utc = payload.get("timestamp_utc") or datetime.now(timezone.utc).isoformat()

    item = {
        "symbol": symbol,                 # Partition Key (recommended)
        "timestamp_utc": timestamp_utc,   # Sort Key (recommended)
        "price": _to_decimal(payload.get("price")),
        "threshold": _to_decimal(threshold),
        "is_alert": is_alert,
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "raw": payload,  # stores original payload (OK if size small)
    }

    table.put_item(Item=item)
    logger.info("Wrote to DynamoDB | symbol=%s ts=%s alert=%s", symbol, timestamp_utc, is_alert)


def send_sns_alert(symbol: str, price: float, threshold: float, timestamp_utc: str) -> None:
    """
    Sends a simple alert message.
    """
    subject = f"Stock Alert: {symbol} crossed threshold"
    message = (
        f"Stock price alert triggered.\n\n"
        f"Symbol: {symbol}\n"
        f"Price: {price}\n"
        f"Threshold: {threshold}\n"
        f"Time (UTC): {timestamp_utc}\n"
    )

    resp = sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=subject[:100],  # SNS subject limit safety
        Message=message,
    )

    logger.info("SNS published | message_id=%s", resp.get("MessageId"))


def lambda_handler(event, context):
    """
    Kinesis-triggered Lambda handler.
    Processes multiple records per invocation.
    """
    records = event.get("Records", [])
    logger.info("Received %d records", len(records))

    processed = 0
    alerted = 0
    errors = 0

    for r in records:
        try:
            payload = parse_kinesis_record(r)

            symbol = str(payload.get("symbol", "UNKNOWN"))
            price = float(payload.get("price"))
            timestamp_utc = payload.get("timestamp_utc") or datetime.now(timezone.utc).isoformat()

            threshold = get_threshold(payload)
            is_alert = should_alert(price, threshold)

            write_to_dynamodb(payload, is_alert, threshold)

            if is_alert:
                send_sns_alert(symbol, price, threshold, timestamp_utc)
                alerted += 1

            processed += 1

        except Exception as e:
            errors += 1
            logger.exception("Record processing failed: %s", str(e))

    return {
        "processed": processed,
        "alerted": alerted,
        "errors": errors,
    }
