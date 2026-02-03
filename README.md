# Cloud AWS Stock Alert Streaming Pipeline

A real-time **event-driven cloud pipeline** built on AWS that ingests live stock prices, processes them using serverless compute, stores alerts, and sends notifications when price thresholds are crossed.

**Architecture:**  
EC2 / Local Producer → **Kinesis Data Stream** → **AWS Lambda** → **DynamoDB + SNS**

---

## What this project demonstrates

- Real-time data ingestion using **Amazon Kinesis**
- Serverless stream processing with **AWS Lambda**
- Persistent alert storage using **DynamoDB**
- Event-driven notifications via **Amazon SNS**
- Environment-based configuration using `.env` and Lambda environment variables
- Clean separation of producer and consumer logic

This project reflects **production-style cloud design**, not just scripting.

---

## High-level Architecture

```
Stock Price Producer (Python / EC2 or Local)
        |
        v
AWS Kinesis Data Stream
        |
        v
AWS Lambda (Alert Processor)
        |
        +--> DynamoDB (store alerts)
        |
        +--> SNS (send notifications)
```

---

## Repository Structure

```
cloud-aws-stock-alert-streaming-pipeline/
├── producer/
│   └── StockPriceIngestion.py
├── lambda/
│   └── lambda_handler.py
├── docs/
│   └── screenshots/
├── .env.example
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Tech Stack

- **AWS Services**: Kinesis, Lambda, DynamoDB, SNS, EC2
- **Language**: Python
- **Libraries**:
  - boto3
  - yfinance
  - python-dotenv

---

## Producer: Stock Price Ingestion

The producer:
- Fetches live stock prices using `yfinance`
- Publishes price data as JSON records to **Kinesis**
- Can run locally or on EC2

### Example payload sent to Kinesis
```json
{
  "symbol": "AAPL",
  "price": 182.35,
  "timestamp_utc": "2026-02-03T08:41:12Z"
}
```

---

## Lambda: Stream Processing & Alerts

The Lambda function:
- Is triggered by Kinesis records
- Decodes and parses each event
- Applies threshold-based alert logic
- Writes alert records to DynamoDB
- Publishes notifications to SNS when triggered

Alert logic is configurable via **environment variables**.

---

## Environment Configuration

### Local (.env — NOT committed)
```env
AWS_REGION=us-east-1
KINESIS_STREAM_NAME=stock-price-stream
STOCK_SYMBOL=AAPL
PRICE_THRESHOLD=180
POLL_INTERVAL_SECONDS=30
```

### Example (.env.example — committed)
```env
AWS_REGION=us-east-1
KINESIS_STREAM_NAME=your_stream_name
STOCK_SYMBOL=AAPL
PRICE_THRESHOLD=180
```

### Lambda Environment Variables
Set in AWS Console:
- `AWS_REGION`
- `DDB_TABLE`
- `SNS_TOPIC_ARN`
- `PRICE_THRESHOLD` (optional)

---

## How to Run (Local Producer)

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Configure `.env`

3. Run the producer:
```bash
python producer/StockPriceIngestion.py
```

---

## DynamoDB Design

**Recommended table schema:**
- Partition Key: `symbol` (String)
- Sort Key: `timestamp_utc` (String)

Each record stores:
- price
- threshold
- alert flag
- ingestion timestamp
- raw payload

---

## Key Cloud Concepts Applied

- Event-driven architecture
- Decoupled producer–consumer model
- Serverless stream processing
- Secure configuration management
- Scalable, fault-tolerant ingestion

---

## Future Enhancements

- Support multiple stock symbols
- Replace static thresholds with anomaly detection
- Expose alert history via API (FastAPI)
- Add CloudWatch dashboards
- Infrastructure as Code (Terraform / CloudFormation)

---

## Author

**Shivai Pasricha**  
Cloud • IoT • AI Engineer
