"""Generate PostgreSQL schema and seed SQL scripts into an output directory."""

from __future__ import annotations

import argparse
from pathlib import Path

from mock_fintech_db.dataset import OrderRow, generate_dataset

SCHEMA_SQL = """\
CREATE TABLE IF NOT EXISTS public.orders (
    order_id        VARCHAR(32) PRIMARY KEY,
    customer_id     VARCHAR(32) NOT NULL,
    customer_email  VARCHAR(255),
    customer_phone  VARCHAR(32),
    amount          NUMERIC(18, 2) NOT NULL,
    currency        VARCHAR(10) NOT NULL DEFAULT 'VND',
    status          VARCHAR(20) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_updated_at ON public.orders (updated_at);
"""


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _format_insert(rows: list[OrderRow]) -> str:
    values = []
    for r in rows:
        values.append(
            f"({_sql_str(r.order_id)}, {_sql_str(r.customer_id)}, "
            f"{_sql_str(r.customer_email)}, {_sql_str(r.customer_phone)}, "
            f"{r.amount:.2f}, {_sql_str(r.currency)}, {_sql_str(r.status)}, "
            f"{_sql_str(r.created_at.isoformat())}, {_sql_str(r.updated_at.isoformat())})"
        )
    joined = ",\n".join(values)
    return (
        "INSERT INTO public.orders "
        "(order_id, customer_id, customer_email, customer_phone, amount, "
        "currency, status, created_at, updated_at)\n"
        f"VALUES\n{joined}\nON CONFLICT (order_id) DO NOTHING;\n"
    )


def write_seed_sql(output_dir: Path) -> tuple[Path, Path]:
    """Write 01_schema.sql and 02_seed_orders.sql into output_dir."""
    output_dir.mkdir(parents=True, exist_ok=True)
    orders, _ = generate_dataset()

    schema_path = output_dir / "01_schema.sql"
    seed_path = output_dir / "02_seed_orders.sql"

    schema_path.write_text(SCHEMA_SQL, encoding="utf-8")
    seed_path.write_text(_format_insert(orders), encoding="utf-8")
    return schema_path, seed_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate PostgreSQL init SQL scripts.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("mock-order-db/init-db"),
        help="Directory to write 01_schema.sql and 02_seed_orders.sql",
    )
    args = parser.parse_args()
    schema_path, seed_path = write_seed_sql(args.output_dir)
    print(f"Generated {schema_path} and {seed_path}")


if __name__ == "__main__":
    main()
