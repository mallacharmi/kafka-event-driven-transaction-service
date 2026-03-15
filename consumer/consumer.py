from kafka import KafkaConsumer, KafkaProducer
import json
import mysql.connector
import os
import time
import random
from prometheus_client import start_http_server, Counter

# ---------------- METRICS ---------------- #

transactions_consumed_total = Counter(
    'transactions_consumed_total',
    'Total transactions consumed'
)

transactions_success_total = Counter(
    'transactions_processed_success_total',
    'Successful transactions processed'
)

transactions_failed_total = Counter(
    'transactions_processed_failed_total',
    'Failed transactions processed'
)

# Start metrics server
start_http_server(8081)

# ---------------- KAFKA ---------------- #

consumer = KafkaConsumer(
    "transaction-events",
    bootstrap_servers=os.getenv("KAFKA_BROKER_ADDRESS", "kafka:9092"),
    group_id="transaction-group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

dlq_producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BROKER_ADDRESS", "kafka:9092"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# ---------------- DATABASE ---------------- #

def get_db():
    return mysql.connector.connect(
        host="mysql",
        user="user",
        password="password",
        database="transaction_db"
    )

retry_count = int(os.getenv("RETRY_COUNT", 3))
backoff = int(os.getenv("RETRY_BACKOFF_MS", 1000))

print("Consumer service started...")

# ---------------- CONSUMER LOOP ---------------- #

for msg in consumer:

    transactions_consumed_total.inc()

    tx = msg.value

    print("Received transaction:", tx["transactionId"])

    db = get_db()
    cursor = db.cursor()

    cursor.execute(
        "SELECT status FROM transactions WHERE transaction_id=%s",
        (tx["transactionId"],)
    )

    row = cursor.fetchone()

    # Idempotency check
    if row and row[0] == "PROCESSED":
        print("Transaction already processed. Skipping.")
        continue

    # Insert initial transaction
    if not row:
        cursor.execute(
            """
            INSERT INTO transactions
            (transaction_id,sender_account,receiver_account,amount,currency,status)
            VALUES (%s,%s,%s,%s,%s,'PENDING')
            """,
            (
                tx["transactionId"],
                tx["senderAccount"],
                tx["receiverAccount"],
                tx["amount"],
                tx["currency"]
            )
        )
        db.commit()

    attempt = 0
    success = False

    # ---------------- RETRY LOGIC ---------------- #

    while attempt < retry_count:

        try:

            print(f"Processing attempt {attempt+1}")

            time.sleep(random.randint(1,2))

            # Simulated failure
            if random.random() < 0.1:
                raise Exception("Simulated processing failure")

            cursor.execute(
                "UPDATE transactions SET status='PROCESSED' WHERE transaction_id=%s",
                (tx["transactionId"],)
            )

            db.commit()

            transactions_success_total.inc()

            print("Transaction processed successfully")

            success = True
            break

        except Exception as e:

            attempt += 1

            print(f"Retry {attempt} failed:", str(e))

            time.sleep((backoff * attempt) / 1000)

    # ---------------- DLQ ---------------- #

    if not success:

        cursor.execute(
            "UPDATE transactions SET status='FAILED' WHERE transaction_id=%s",
            (tx["transactionId"],)
        )

        db.commit()

        transactions_failed_total.inc()

        dlq_producer.send("transaction-dlq", tx)

        print("Transaction moved to Dead Letter Queue")