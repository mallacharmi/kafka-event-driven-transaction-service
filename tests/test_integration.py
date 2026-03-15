import requests
import time

def test_full_flow():

    tx_id = "integration-test-001"

    requests.post(
        "http://localhost:8080/api/transactions",
        headers={"X-API-KEY": "secretapikey"},
        json={
            "transactionId": tx_id,
            "senderAccount": "A",
            "receiverAccount": "B",
            "amount": 50,
            "currency": "USD"
        }
    )

    time.sleep(5)

    r = requests.get(
        f"http://localhost:8080/api/transactions/{tx_id}",
        headers={"X-API-KEY": "secretapikey"}
    )

    assert r.status_code == 200