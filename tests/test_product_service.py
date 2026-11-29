from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

KEYBOARD = {"name": "Keyboard", "price": "89.99", "stock": 5}


def test_create_then_fetch_product(product_client: TestClient) -> None:
    created = product_client.post("/products", json=KEYBOARD)

    assert created.status_code == 201
    product = created.json()
    assert Decimal(product["price"]) == Decimal("89.99")  # exact, no float rounding
    assert product["description"] is None

    assert product_client.get(f"/products/{product['id']}").json() == product


def test_stock_defaults_to_zero(product_client: TestClient) -> None:
    product = product_client.post("/products", json={"name": "Cable", "price": "4.00"}).json()
    assert product["stock"] == 0


def test_in_stock_filter(product_client: TestClient) -> None:
    product_client.post("/products", json={"name": "A", "price": "1.00", "stock": 3})
    product_client.post("/products", json={"name": "B", "price": "1.00", "stock": 0})

    in_stock = product_client.get("/products", params={"in_stock": "true"}).json()
    out_of_stock = product_client.get("/products", params={"in_stock": "false"}).json()
    everything = product_client.get("/products").json()

    assert [p["name"] for p in in_stock] == ["A"]
    assert [p["name"] for p in out_of_stock] == ["B"]
    assert len(everything) == 2


def test_missing_product_returns_404(product_client: TestClient) -> None:
    assert product_client.get("/products/42").status_code == 404


@pytest.mark.parametrize(
    "payload",
    [
        {"name": "Free", "price": "0"},
        {"name": "Negative", "price": "-1.00"},
        {"name": "Fractions of a cent", "price": "1.001"},
        {"name": "Too expensive", "price": "123456789.00"},
        {"name": "Negative stock", "price": "1.00", "stock": -1},
        {"name": "", "price": "1.00"},
        {"price": "1.00"},
    ],
)
def test_invalid_products_are_rejected(product_client: TestClient, payload: dict) -> None:
    assert product_client.post("/products", json=payload).status_code == 422
