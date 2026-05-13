import boto3
import json
import random
import time
from datetime import datetime

# Connect to Kinesis
kinesis = boto3.client('kinesis', region_name='us-east-1')

# Fake blockchain wallets
WALLETS = [
    "0x1a2b3c4d5e6f",
    "0x7g8h9i0j1k2l",
    "0x3m4n5o6p7q8r",
    "0x9s0t1u2v3w4x",
    "0x5y6z7a8b9c0d"
]

TOKENS = ["AAPL-TOKEN", "TSLA-TOKEN", "MSFT-TOKEN", "GOOGL-TOKEN", "AMZN-TOKEN"]

EVENT_TYPES = ["TRANSFER", "ISSUANCE", "SETTLEMENT", "CORPORATE_ACTION", "FAILED_TRANSACTION"]


def generate_event():
    """Generate a fake blockchain transaction event"""
    return {
        "event_id": f"evt_{random.randint(100000, 999999)}",
        "event_type": random.choice(EVENT_TYPES),
        "sender_wallet": random.choice(WALLETS),
        "receiver_wallet": random.choice(WALLETS),
        "token_id": random.choice(TOKENS),
        "amount": round(random.uniform(100, 10000), 2),
        "timestamp": datetime.now().isoformat(),
        "ledger_source": random.choice(["ETHEREUM_V2", "DTCC_V3"]),
        "status": random.choice(["SUCCESS", "FAILED", "PENDING"])
    }


def send_to_kinesis(event):
    """Send event to Kinesis stream"""
    response = kinesis.put_record(
        StreamName='dtcc-blockchain-events',
        Data=json.dumps(event).encode('utf-8'),
        PartitionKey=event['sender_wallet']
    )
    return response


def main():
    print("Starting blockchain event generator...")
    print("Sending events to Kinesis stream: dtcc-blockchain-events")
    print("-" * 50)

    events_sent = 0

    while True:
        event = generate_event()
        response = send_to_kinesis(event)
        events_sent += 1

        print(f"[{events_sent}] Sent {event['event_type']} | "
              f"Token: {event['token_id']} | "
              f"Amount: ${event['amount']} | "
              f"Source: {event['ledger_source']}")

        time.sleep(1)  # Send one event per second


if __name__ == "__main__":
    main()