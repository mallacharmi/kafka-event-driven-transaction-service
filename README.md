# Build an Event-Driven Transaction Processing Service with Apache Kafka

## Project Overview

This project implements a robust **event-driven transaction processing
system** using **Apache Kafka, FastAPI, MySQL, and Docker Compose**.

The system simulates financial transaction processing where transaction
requests are published as events to Kafka and processed asynchronously
by a consumer service.

Key features:

-   Event-driven architecture
-   Idempotent transaction processing
-   Retry mechanism with exponential backoff
-   Dead Letter Queue (DLQ)
-   Metrics monitoring with Prometheus format
-   Dockerized microservices

------------------------------------------------------------------------

## Architecture

Client Request ↓ Producer API (FastAPI) ↓ Kafka Topic:
transaction-events ↓ Consumer Service ↓ MySQL Database

------------------------------------------------------------------------

## Technologies Used

-   Apache Kafka
-   FastAPI
-   MySQL
-   Docker Compose
-   Python
-   Prometheus Metrics

------------------------------------------------------------------------

## Project Structure

kafka-transaction-service │ ├── docker-compose.yml ├── .env.example ├──
README.md │ ├── producer │ ├── app.py │ ├── Dockerfile │ └──
requirements.txt │ ├── consumer │ ├── consumer.py │ ├── Dockerfile │ └──
requirements.txt │ ├── database │ └── init.sql │ └── tests ├──
test_api.py └── test_integration.py

------------------------------------------------------------------------

## Kafka Topics

transaction-events -- main transaction topic\
transaction-dlq -- dead letter queue topic

------------------------------------------------------------------------

## API Endpoints

### Create Transaction

POST /api/transactions

Headers:

X-API-KEY: secretapikey Content-Type: application/json

Example Request:

{ "transactionId": "123e4567-e89b-12d3-a456-426614174000",
"senderAccount": "ACC123", "receiverAccount": "ACC456", "amount": 100,
"currency": "USD" }

------------------------------------------------------------------------

### Get Transaction Status

GET /api/transactions/{transactionId}

Example:

GET /api/transactions/123e4567-e89b-12d3-a456-426614174000

------------------------------------------------------------------------

## Idempotency

Duplicate transaction processing is prevented by:

-   Unique constraint on transaction_id
-   Database lookup before processing
-   Skipping already processed transactions

------------------------------------------------------------------------

## Retry Mechanism

Retry attempts: 3\
Backoff delay: 1 second

If processing fails after retries, the message is moved to
**transaction-dlq**.

------------------------------------------------------------------------

## Metrics Endpoint

Consumer exposes metrics at:

http://localhost:8081

Example metrics:

transactions_consumed_total\
transactions_processed_success_total\
transactions_processed_failed_total

------------------------------------------------------------------------

## Running the Project

Run all services:

docker compose up --build

This will start:

-   Zookeeper
-   Kafka
-   MySQL
-   Producer Service
-   Consumer Service

------------------------------------------------------------------------

## Health Check

Producer health endpoint:

http://localhost:8080/health

------------------------------------------------------------------------

## Tests

Tests are included inside the **tests/** directory.

Unit test → API validation\
Integration test → End-to-end transaction flow

------------------------------------------------------------------------

## Author

Malla Charmi
