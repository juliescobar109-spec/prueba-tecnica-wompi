import hashlib
import json
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import transactions_summary as ts  # noqa: E402


def _tx(id_, status, bin_, created, amount, updated=None):
    return {
        "id": id_,
        "created_at": created,
        "updated_at": updated or created,
        "status": status,
        "payment_method_type": {"type": "CARD", "extra": {"bin": bin_}},
        "amount_in_cents": amount,
    }


def _write_jsonl(path: Path, rows, extra_lines=()):
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
        for line in extra_lines:
            fh.write(line + "\n")


def test_aggregates_only_approved_by_bin_and_day(tmp_path):
    src = tmp_path / "in.jsonl"
    _write_jsonl(
        src,
        [
            _tx("1", "APPROVED", "450668", "2024-07-03 10:00:00", 1000),
            _tx("2", "APPROVED", "450668", "2024-07-03 23:59:59", 2550),
            _tx("3", "APPROVED", "450668", "2024-07-04 00:00:00", 100),
            _tx("4", "DECLINED", "450668", "2024-07-03 11:00:00", 99999),
            _tx("5", "ERROR", "512069", "2024-07-03 11:00:00", 99999),
            _tx("6", "approved ", "512069", "2024-07-03 12:00:00", 500),  # se normaliza
        ],
    )
    out = tmp_path / "out.parquet"
    ts.run(src, out)
    rows = pq.read_table(out).to_pylist()
    assert rows == [
        {"bin": "450668", "transaction_date": date(2024, 7, 3), "approved_tx_count": 2,
         "approved_amount_in_cents": 3550, "approved_amount": Decimal("35.50")},
        {"bin": "450668", "transaction_date": date(2024, 7, 4), "approved_tx_count": 1,
         "approved_amount_in_cents": 100, "approved_amount": Decimal("1.00")},
        {"bin": "512069", "transaction_date": date(2024, 7, 3), "approved_tx_count": 1,
         "approved_amount_in_cents": 500, "approved_amount": Decimal("5.00")},
    ]


def test_duplicates_keep_latest_version_and_invalid_rows_are_skipped(tmp_path):
    src = tmp_path / "in.jsonl"
    _write_jsonl(
        src,
        [
            _tx("1", "DECLINED", "450668", "2024-07-03 10:00:00", 1000, "2024-07-03 10:00:05"),
            _tx("1", "APPROVED", "450668", "2024-07-03 10:00:00", 1000, "2024-07-03 10:01:00"),
            _tx("2", "APPROVED", "45AB68", "2024-07-03 10:00:00", 1000),   # BIN inválido
            _tx("3", "APPROVED", "450668", "fecha-mala", 1000),             # fecha inválida
            _tx("4", "APPROVED", "450668", "2024-07-03 10:00:00", -5),      # monto inválido
        ],
        extra_lines=["{no es json", ""],
    )
    df, report = ts.load_transactions(src)
    assert report.duplicates_removed == 1
    assert report.rejected == {"bin_invalido": 1, "created_at_invalido": 1, "monto_invalido": 1,
                               "json_invalido": 1, "linea_vacia": 1}
    summary = ts.build_summary(df)
    assert summary["approved_tx_count"].tolist() == [1]


def test_idempotent_output(tmp_path):
    src = tmp_path / "in.jsonl"
    _write_jsonl(src, [_tx(str(i), "APPROVED", "450668", f"2024-07-{1 + i % 5:02d} 10:00:00", i)
                       for i in range(100)])
    out = tmp_path / "out.parquet"
    ts.run(src, out)
    h1 = hashlib.sha256(out.read_bytes()).hexdigest()
    ts.run(src, out)
    h2 = hashlib.sha256(out.read_bytes()).hexdigest()
    assert h1 == h2
    assert list(tmp_path.glob("*.tmp")) == []


def test_reads_zip_input(tmp_path):
    import zipfile

    jsonl = tmp_path / "t.jsonl"
    _write_jsonl(jsonl, [_tx("1", "APPROVED", "450668", "2024-07-03 10:00:00", 1000)])
    zpath = tmp_path / "t.zip"
    with zipfile.ZipFile(zpath, "w") as zf:
        zf.write(jsonl, "t.jsonl")
    df, _ = ts.load_transactions(zpath)
    assert len(df) == 1
