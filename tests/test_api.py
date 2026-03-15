import requests

def test_transaction_creation():

    r = requests.post(
        "http://localhost:8080/api/transactions",
        headers={"X-API-KEY": "secretapikey"},
        json={
            "transactionId": "unit-test-001",
            "senderAccount": "ACC1",
            "receiverAccount": "ACC2",
            "amount": 100,
            "currency": "USD"
        }
    )

    assert r.status_code in [200, 202]