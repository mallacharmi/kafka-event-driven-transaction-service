from fastapi import FastAPI, Header, HTTPException
from kafka import KafkaProducer
import json
import os
import mysql.connector

app = FastAPI()

producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BROKER_ADDRESS", "kafka:9092"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def get_db():
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        user=os.getenv("MYSQL_USER", "user"),
        password=os.getenv("MYSQL_PASSWORD", "password"),
        database=os.getenv("MYSQL_DATABASE", "transaction_db")
    )

@app.get("/health")
def health():
    return {"status": "ok"}

@app.post("/api/transactions")
def create_transaction(transaction: dict, x_api_key: str = Header(...)):

    if x_api_key != os.getenv("API_KEY"):
        raise HTTPException(status_code=401, detail="Invalid API key")

    db = get_db()
    cursor = db.cursor()

    cursor.execute(
        "SELECT transaction_id FROM transactions WHERE transaction_id=%s",
        (transaction["transactionId"],)
    )

    if cursor.fetchone():
        raise HTTPException(status_code=409, detail="Duplicate transaction")

    producer.send(
        "transaction-events",
        key=transaction["transactionId"].encode(),
        value=transaction
    )

    return {"message": "Transaction accepted"}
@app.get("/api/transactions/{transaction_id}")
def get_transaction(transaction_id: str, x_api_key: str = Header(...)):

    if x_api_key != os.getenv("API_KEY"):
        raise HTTPException(status_code=401, detail="Invalid API key")

    db = get_db()
    cursor = db.cursor(dictionary=True)

    cursor.execute(
        "SELECT * FROM transactions WHERE transaction_id=%s",
        (transaction_id,)
    )

    transaction = cursor.fetchone()

    if not transaction:
        raise HTTPException(status_code=404, detail="Transaction not found")

    return transaction