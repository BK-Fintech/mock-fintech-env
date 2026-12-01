"""Deterministic fintech order and payment dataset generator.

Generates 4 consecutive days of synthetic orders (UTC) and payments (GMT+7)
with intentional data quality and reconciliation edge cases defined in module-1-spec.md.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

GMT7 = timezone(timedelta(hours=7))
DEFAULT_DAYS: tuple[date, ...] = (
    date(2026, 11, 19),
    date(2026, 11, 20),
    date(2026, 11, 21),
    date(2026, 11, 22),
)
PAYMENT_METHODS: tuple[str, ...] = ("MOMO", "VNPAY", "ZALOPAY", "CARD")
SEED = 20261120


@dataclass(frozen=True)
class OrderRow:
    """Represents a row in public.orders."""

    order_id: str
    customer_id: str
    customer_email: str
    customer_phone: str
    amount: Decimal
    currency: str
    status: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class PaymentEvent:
    """Represents a raw payment payload returned by Mock Payment Gateway API."""

    txn_id: str
    order_id: str | None
    amount: str
    currency: str
    payment_method: str
    status: str
    paid_at: str
    local_date: str


def _random_amount(rng: random.Random) -> Decimal:
    units = rng.randint(50, 2500)
    cents = rng.choice(["00", "00", "00", "50"])
    return Decimal(f"{units * 1000}.{cents}")


def _iso_gmt7(dt_utc: datetime) -> str:
    return dt_utc.astimezone(GMT7).isoformat()


def generate_dataset(
    days: tuple[date, ...] = DEFAULT_DAYS,
    orders_per_day: int = 120,
) -> tuple[list[OrderRow], dict[str, list[PaymentEvent]]]:
    """Generate deterministic orders and per-day payments (keyed by YYYY-MM-DD in GMT+7)."""
    rng = random.Random(SEED)
    orders: list[OrderRow] = []
    payments_by_date: dict[str, list[PaymentEvent]] = {d.isoformat(): [] for d in days}
    txn_counter = 1

    def next_txn_id(day_str: str) -> str:
        nonlocal txn_counter
        compact = day_str.replace("-", "")
        tid = f"TXN-{compact}-{txn_counter:05d}"
        txn_counter += 1
        return tid

    for day in days:
        day_str = day.isoformat()
        compact_day = day_str.replace("-", "")
        base_utc = datetime(day.year, day.month, day.day, 1, 0, 0, tzinfo=UTC)

        for idx in range(1, orders_per_day + 1):
            order_id = f"ORD-{compact_day}-{idx:04d}"
            cust_num = rng.randint(1, 500)
            customer_id = f"CUST-{cust_num:04d}"
            customer_email = f"customer.{cust_num:04d}@example.com"
            customer_phone = f"09{rng.randint(10000000, 99999999)}"
            amount = _random_amount(rng)
            currency = "VND"

            # Default timestamp in UTC; include boundary cases on first/last valid orders
            if idx == 1:
                created_utc = datetime(
                    day.year, day.month, day.day, 16, 55, 0, tzinfo=UTC
                )  # 23:55 +07:00
            elif idx == 2 and day > days[0]:
                prev = day - timedelta(days=1)
                created_utc = datetime(
                    prev.year, prev.month, prev.day, 17, 15, 0, tzinfo=UTC
                )  # 00:15 +07:00
            else:
                created_utc = base_utc + timedelta(minutes=rng.randint(0, 1200))

            # Quarantine orders (4 per day) with PII preserved for M4
            if idx <= 4:
                bad_amount = (
                    Decimal("-50000.00") if idx == 1 else (Decimal("0.00") if idx == 2 else amount)
                )
                bad_currency = "XYZ" if idx == 3 else "VND"
                bad_customer = "" if idx == 4 else customer_id
                orders.append(
                    OrderRow(
                        order_id=order_id,
                        customer_id=bad_customer,
                        customer_email=customer_email,
                        customer_phone=customer_phone,
                        amount=bad_amount,
                        currency=bad_currency,
                        status="PAID",
                        created_at=created_utc,
                        updated_at=created_utc,
                    )
                )
                continue

            # SCD Type 2 orders created on day 2026-11-20 and updated on later days
            if day == date(2026, 11, 20) and 5 <= idx <= 10:
                new_status = "REFUNDED" if idx <= 6 else "PAID"
                upd_day = date(2026, 11, 22) if idx <= 6 else date(2026, 11, 21)
                updated_utc = datetime(
                    upd_day.year, upd_day.month, upd_day.day, 9, idx, 0, tzinfo=UTC
                )
                orders.append(
                    OrderRow(
                        order_id=order_id,
                        customer_id=customer_id,
                        customer_email=customer_email,
                        customer_phone=customer_phone,
                        amount=amount,
                        currency=currency,
                        status=new_status,
                        created_at=created_utc,
                        updated_at=updated_utc,
                    )
                )
                paid_utc = created_utc + timedelta(minutes=5)
                local_d = paid_utc.astimezone(GMT7).date().isoformat()
                if local_d in payments_by_date:
                    payments_by_date[local_d].append(
                        PaymentEvent(
                            txn_id=next_txn_id(local_d),
                            order_id=order_id,
                            amount=f"{amount:.2f}",
                            currency=currency,
                            payment_method=rng.choice(PAYMENT_METHODS),
                            status="SUCCESS",
                            paid_at=_iso_gmt7(paid_utc),
                            local_date=local_d,
                        )
                    )
                continue

            # MISSING_IN_GATEWAY (idx 11..14): PAID in orders, absent in payments
            if 11 <= idx <= 14:
                orders.append(
                    OrderRow(
                        order_id=order_id,
                        customer_id=customer_id,
                        customer_email=customer_email,
                        customer_phone=customer_phone,
                        amount=amount,
                        currency=currency,
                        status="PAID",
                        created_at=created_utc,
                        updated_at=created_utc,
                    )
                )
                continue

            # 1 Order - N Payment Attempts (idx 15..18): 2 FAILED + 1 SUCCESS
            if 15 <= idx <= 18:
                orders.append(
                    OrderRow(
                        order_id=order_id,
                        customer_id=customer_id,
                        customer_email=customer_email,
                        customer_phone=customer_phone,
                        amount=amount,
                        currency=currency,
                        status="PAID",
                        created_at=created_utc,
                        updated_at=created_utc + timedelta(minutes=4),
                    )
                )
                for attempt in range(3):
                    p_utc = created_utc + timedelta(minutes=attempt + 1)
                    local_d = p_utc.astimezone(GMT7).date().isoformat()
                    if local_d in payments_by_date:
                        payments_by_date[local_d].append(
                            PaymentEvent(
                                txn_id=next_txn_id(local_d),
                                order_id=order_id,
                                amount=f"{amount:.2f}",
                                currency=currency,
                                payment_method=rng.choice(PAYMENT_METHODS),
                                status="SUCCESS" if attempt == 2 else "FAILED",
                                paid_at=_iso_gmt7(p_utc),
                                local_date=local_d,
                            )
                        )
                continue

            # AMOUNT_MISMATCH (idx 19..22)
            if 19 <= idx <= 22:
                orders.append(
                    OrderRow(
                        order_id=order_id,
                        customer_id=customer_id,
                        customer_email=customer_email,
                        customer_phone=customer_phone,
                        amount=amount,
                        currency=currency,
                        status="PAID",
                        created_at=created_utc,
                        updated_at=created_utc + timedelta(minutes=2),
                    )
                )
                p_utc = created_utc + timedelta(minutes=2)
                local_d = p_utc.astimezone(GMT7).date().isoformat()
                mismatch_amt = amount - Decimal("10000.00")
                if local_d in payments_by_date:
                    payments_by_date[local_d].append(
                        PaymentEvent(
                            txn_id=next_txn_id(local_d),
                            order_id=order_id,
                            amount=f"{mismatch_amt:.2f}",
                            currency=currency,
                            payment_method=rng.choice(PAYMENT_METHODS),
                            status="SUCCESS",
                            paid_at=_iso_gmt7(p_utc),
                            local_date=local_d,
                        )
                    )
                continue

            # Standard orders (mostly PAID, some FAILED/CANCELLED)
            status = rng.choices(["PAID", "FAILED", "CANCELLED"], weights=[85, 10, 5], k=1)[0]
            orders.append(
                OrderRow(
                    order_id=order_id,
                    customer_id=customer_id,
                    customer_email=customer_email,
                    customer_phone=customer_phone,
                    amount=amount,
                    currency=currency,
                    status=status,
                    created_at=created_utc,
                    updated_at=created_utc + timedelta(minutes=1),
                )
            )
            if status in ("PAID", "FAILED"):
                p_utc = created_utc + timedelta(minutes=1)
                local_d = p_utc.astimezone(GMT7).date().isoformat()
                if local_d in payments_by_date:
                    payments_by_date[local_d].append(
                        PaymentEvent(
                            txn_id=next_txn_id(local_d),
                            order_id=order_id,
                            amount=f"{amount:.2f}",
                            currency=currency,
                            payment_method=rng.choice(PAYMENT_METHODS),
                            status="SUCCESS" if status == "PAID" else "FAILED",
                            paid_at=_iso_gmt7(p_utc),
                            local_date=local_d,
                        )
                    )

        # ORPHAN_PAYMENT (3 per day)
        for orphan_idx in range(1, 4):
            p_utc = datetime(day.year, day.month, day.day, 6, orphan_idx * 10, 0, tzinfo=UTC)
            orphan_order_id = (
                None if orphan_idx == 3 else f"ORD-ORPHAN-{compact_day}-{orphan_idx:02d}"
            )
            payments_by_date[day_str].append(
                PaymentEvent(
                    txn_id=next_txn_id(day_str),
                    order_id=orphan_order_id,
                    amount="199000.00",
                    currency="VND",
                    payment_method="MOMO",
                    status="SUCCESS",
                    paid_at=_iso_gmt7(p_utc),
                    local_date=day_str,
                )
            )

        # Quarantine payments (4 per day)
        bad_records = [
            ("-50000.00", f"ORD-{compact_day}-0030", "VND", f"{day_str}T10:00:00+07:00"),
            ("120000.00", "", "VND", f"{day_str}T10:05:00+07:00"),
            ("120000.00", f"ORD-{compact_day}-0031", "INVALID", f"{day_str}T10:10:00+07:00"),
            ("120000.00", f"ORD-{compact_day}-0032", "VND", "not-a-date"),
        ]
        for bad_amt, bad_oid, bad_cur, bad_paid_at in bad_records:
            payments_by_date[day_str].append(
                PaymentEvent(
                    txn_id=next_txn_id(day_str),
                    order_id=bad_oid,
                    amount=bad_amt,
                    currency=bad_cur,
                    payment_method="VNPAY",
                    status="SUCCESS",
                    paid_at=bad_paid_at,
                    local_date=day_str,
                )
            )

    return orders, payments_by_date
