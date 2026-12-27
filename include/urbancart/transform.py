"""T4: read one POS file into valid rows and rejects."""
from __future__ import annotations

import csv
import datetime as dt
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from . import parsing


@dataclass
class Batch:
    """The result of reading one POS file (given: don't change it)."""
    file_name: str
    rows: list[dict] = field(default_factory=list)       # valid, de-duplicated lines
    rejects: list[tuple[int, str]] = field(default_factory=list)   # (line_number, reason)
    rows_read: int = 0
    duplicates: int = 0


def load_catalog(landing_dir) -> dict[str, str]:
    """sku -> unit ('pcs' or 'kg'). Given."""
    with open(Path(landing_dir) / "catalog" / "products.csv", newline="", encoding="utf-8") as f:
        return {r["sku"].strip().upper(): r["unit"].strip() for r in csv.DictReader(f)}


def _detect_delimiter(header_line: str) -> str:
    """The EU firmware uses ';', the others ','. The header line tells which one it is."""
    return ";" if ";" in header_line else ","


def _normalise_sku(text: str) -> str:
    """' sku-10035 ' -> 'SKU-10035': remove ALL spaces (also inside), then upper-case."""
    return "".join(text.split()).upper()


def _check_row(raw: dict, business_date: dt.date, catalog: dict[str, str]) -> tuple[str | None, dict | None]:
    """Validate one line in the order of DATASET.md. Returns (reason, None) or (None, row)."""
    try:
        sold_at = parsing.parse_sold_at(raw["sold_at"])
    except ValueError:
        return "BAD_TIMESTAMP", None
    if parsing.business_date_of(sold_at) != business_date:
        return "WRONG_DATE", None

    sku = _normalise_sku(raw["sku"])
    if sku not in catalog:
        return "UNKNOWN_SKU", None

    try:
        qty = parsing.parse_qty(raw["qty"], catalog[sku])
    except ValueError:
        return "BAD_QTY", None
    try:
        unit_price = parsing.parse_price(raw["unit_price"])
    except ValueError:
        return "BAD_PRICE", None
    try:
        discount = parsing.parse_discount(raw["discount"])
    except ValueError:
        return "BAD_DISCOUNT", None

    amount = (qty * unit_price * (1 - discount)).quantize(Decimal("0.01"), ROUND_HALF_UP)
    return None, {
        "receipt_id": raw["receipt_id"],
        "line_no": int(raw["line_no"]),
        "sold_at": sold_at,
        "sku": sku,
        "qty": qty,
        "unit_price": unit_price,
        "discount": discount,
        "amount": amount,
        "payment": raw["payment"].upper(),
    }


def read_sales_file(path, business_date: dt.date, catalog: dict[str, str]) -> Batch:
    """T4. Read one POS file: valid de-duplicated rows, rejects with line numbers (DATASET.md §2)."""
    path = Path(path)
    batch = Batch(file_name=path.name)
    seen: set[tuple[str, int]] = set()                   # (receipt_id, line_no) already kept

    with open(path, newline="", encoding="utf-8-sig") as f:   # utf-8-sig = UTF-8, with or without a BOM
        delimiter = _detect_delimiter(f.readline())
        f.seek(0)
        # DictReader gives every value by COLUMN NAME, so the column order doesn't matter.
        reader = csv.DictReader(f, delimiter=delimiter, restval="")
        for raw in reader:
            batch.rows_read += 1
            reason, row = _check_row(raw, business_date, catalog)
            if reason is not None:
                batch.rejects.append((reader.line_num, reason))   # line number in the file, header = 1
                continue
            key = (row["receipt_id"], row["line_no"])
            if key in seen:                              # only VALID rows take part in de-duplication
                batch.duplicates += 1
                continue
            seen.add(key)
            batch.rows.append(row)
    return batch
