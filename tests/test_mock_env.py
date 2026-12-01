"""Verification tests for database seed generation and mock-payment-api contract."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient
from mock_fintech_db.dataset import DEFAULT_DAYS, generate_dataset
from mock_fintech_db.generate_seed import write_seed_sql
from mock_payment_api.main import app, reset_flakiness_state

client = TestClient(app)


def test_dataset_contains_required_edge_cases() -> None:
    orders, payments_by_date = generate_dataset()
    assert len(orders) == len(DEFAULT_DAYS) * 120

    order_ids = {o.order_id for o in orders}
    # Quarantine orders preserve PII
    bad_orders = [o for o in orders if o.amount <= 0 or o.currency != "VND" or not o.customer_id]
    assert len(bad_orders) >= len(DEFAULT_DAYS) * 4
    assert all(o.customer_email and o.customer_phone for o in bad_orders)

    # SCD2 multi-day updates exist
    assert any(o.updated_at.date() > o.created_at.date() for o in orders)

    # Payments cover all days with GMT+7 offsets, orphan payments, and quarantine records
    for d in DEFAULT_DAYS:
        day_payments = payments_by_date[d.isoformat()]
        assert len(day_payments) > 0
        assert any("+07:00" in p.paid_at for p in day_payments)
        assert any(p.order_id is None or p.order_id not in order_ids for p in day_payments)
        assert any(p.amount == "-50000.00" or p.paid_at == "not-a-date" for p in day_payments)


def test_write_seed_sql_outputs_schema_and_inserts(tmp_path: Path) -> None:
    schema_path, seed_path = write_seed_sql(tmp_path)
    assert schema_path.exists()
    assert seed_path.exists()
    assert "CREATE TABLE IF NOT EXISTS public.orders" in schema_path.read_text(encoding="utf-8")
    assert "INSERT INTO public.orders" in seed_path.read_text(encoding="utf-8")


def test_health_endpoint() -> None:
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_payments_date_validation_returns_400() -> None:
    assert client.get("/api/v1/payments").status_code == 400
    assert client.get("/api/v1/payments?date=20-11-2026").status_code == 400


def test_payments_pagination_flakiness_and_overlap_duplicate() -> None:
    reset_flakiness_state()

    p1 = client.get("/api/v1/payments?date=2026-11-20&page=1&limit=50")
    assert p1.status_code == 200
    body1 = p1.json()
    assert body1["pagination"]["has_next"] is True
    last_txn_p1 = body1["data"][-1]["txn_id"]

    # Deterministic 500 -> 429 -> 200 on page 2
    r1 = client.get("/api/v1/payments?date=2026-11-20&page=2&limit=50")
    assert r1.status_code == 500
    r2 = client.get("/api/v1/payments?date=2026-11-20&page=2&limit=50")
    assert r2.status_code == 429
    assert r2.headers.get("Retry-After") == "1"

    p2 = client.get("/api/v1/payments?date=2026-11-20&page=2&limit=50")
    assert p2.status_code == 200
    body2 = p2.json()
    # Overlap duplicate between end of page 1 and start of page 2
    assert body2["data"][0]["txn_id"] == last_txn_p1
