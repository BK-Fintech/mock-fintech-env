"""FastAPI Mock Payment Gateway with pagination, GMT+7 timestamps, and controlled flakiness."""

from __future__ import annotations

import math
import os
from collections import defaultdict
from dataclasses import asdict
from datetime import date

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from mock_fintech_db.dataset import generate_dataset

app = FastAPI(title="Mock Payment Gateway API", version="0.1.0")

_, _PAYMENTS_BY_DATE = generate_dataset()
_PAGE_CALL_COUNTS: dict[tuple[str, int], int] = defaultdict(int)


def _flakiness_enabled() -> bool:
    return os.getenv("ENABLE_FLAKINESS", "true").lower() in {"1", "true", "yes"}


def reset_flakiness_state() -> None:
    """Reset per-page call counters (useful in tests)."""
    _PAGE_CALL_COUNTS.clear()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/v1/payments")
def list_payments(
    date_str: str | None = Query(default=None, alias="date"),
    page: int = Query(default=1, ge=1),
    limit: int = Query(default=50, ge=1, le=200),
):
    if not date_str:
        raise HTTPException(status_code=400, detail="Missing required query parameter: date (YYYY-MM-DD)")

    try:
        date.fromisoformat(date_str)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail="Invalid date format. Expected YYYY-MM-DD.",
        ) from exc

    if _flakiness_enabled() and page == 2:
        key = (date_str, page)
        _PAGE_CALL_COUNTS[key] += 1
        attempt = _PAGE_CALL_COUNTS[key]
        if attempt == 1:
            return JSONResponse(status_code=500, content={"detail": "Simulated gateway timeout"})
        if attempt == 2:
            return JSONResponse(
                status_code=429,
                content={"detail": "Rate limit exceeded"},
                headers={"Retry-After": "1"},
            )

    records = _PAYMENTS_BY_DATE.get(date_str, [])
    total_items = len(records)
    total_pages = max(1, math.ceil(total_items / limit)) if total_items > 0 else 0

    start = (page - 1) * limit
    end = start + limit
    page_slice = records[start:end]

    # Repeat the last record of the previous page at the start of page >= 2 to simulate overlap duplicates
    if page >= 2 and start > 0 and start < total_items and page_slice:
        overlap = records[start - 1]
        page_slice = [overlap, *page_slice]

    payload = [
        {k: v for k, v in asdict(item).items() if k != "local_date"}
        for item in page_slice
    ]

    return {
        "data": payload,
        "pagination": {
            "page": page,
            "limit": limit,
            "total_items": total_items,
            "total_pages": total_pages,
            "has_next": page < total_pages,
        },
    }
