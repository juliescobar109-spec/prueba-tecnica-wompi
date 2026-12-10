"""
Genera una vista resumen de transacciones aprobadas por BIN y día.

Entrada : archivo JSON Lines (.jsonl) o un .zip que lo contenga.
Salida  : archivo Parquet con columnas
          bin | transaction_date | approved_tx_count | approved_amount_in_cents | approved_amount

Uso:
    python src/transactions_summary.py \
        --input data/raw/transactions_50k.zip \
        --output output/approved_summary_by_bin_day.parquet
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import re
import sys
import tempfile
import zipfile
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import IO, Iterator

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

LOGGER = logging.getLogger("transactions_summary")

APPROVED_STATUS = "APPROVED"
BIN_PATTERN = re.compile(r"^\d{6,8}$")  # BIN de 6 u 8 dígitos (ISO/IEC 7812)
DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"

OUTPUT_SCHEMA = pa.schema(
    [
        pa.field("bin", pa.string(), nullable=False),
        pa.field("transaction_date", pa.date32(), nullable=False),
        pa.field("approved_tx_count", pa.int64(), nullable=False),
        pa.field("approved_amount_in_cents", pa.int64(), nullable=False),
        pa.field("approved_amount", pa.decimal128(20, 2), nullable=False),
    ]
)


# --------------------------------------------------------------------------- #
# Lectura
# --------------------------------------------------------------------------- #
def open_input(path: Path) -> Iterator[IO[str]]:
    """Abre un .jsonl directamente o el primer .jsonl dentro de un .zip."""
    if path.suffix.lower() == ".zip":
        with zipfile.ZipFile(path) as zf:
            members = [m for m in zf.namelist() if m.lower().endswith((".jsonl", ".json"))]
            if len(members) != 1:
                raise ValueError(f"Se esperaba exactamente un .jsonl dentro de {path}, hay: {members}")
            with zf.open(members[0]) as raw:
                yield io.TextIOWrapper(raw, encoding="utf-8")
    else:
        with open(path, encoding="utf-8") as fh:
            yield fh


# --------------------------------------------------------------------------- #
# Validación / normalización
# --------------------------------------------------------------------------- #
@dataclass
class QualityReport:
    lines_read: int = 0
    valid_records: int = 0
    rejected: dict[str, int] = field(default_factory=dict)
    duplicates_removed: int = 0
    approved_records: int = 0
    status_counts: dict[str, int] = field(default_factory=dict)

    def reject(self, reason: str) -> None:
        self.rejected[reason] = self.rejected.get(reason, 0) + 1

    def log(self) -> None:
        LOGGER.info("Líneas leídas: %s", self.lines_read)
        LOGGER.info("Registros válidos: %s", self.valid_records)
        LOGGER.info("Registros rechazados: %s", self.rejected or 0)
        LOGGER.info("Duplicados eliminados (mismo id): %s", self.duplicates_removed)
        LOGGER.info("Estados: %s", self.status_counts)
        LOGGER.info("Transacciones aprobadas consideradas: %s", self.approved_records)


def parse_record(line: str, report: QualityReport) -> dict | None:
    """Convierte una línea JSON en un registro plano validado o None si es inválida."""
    try:
        raw = json.loads(line)
    except json.JSONDecodeError:
        report.reject("json_invalido")
        return None
    if not isinstance(raw, dict):
        report.reject("json_no_objeto")
        return None

    tx_id = raw.get("id")
    if not tx_id:
        report.reject("id_faltante")
        return None

    status = raw.get("status")
    if not isinstance(status, str) or not status.strip():
        report.reject("status_faltante")
        return None
    status = status.strip().upper()

    pm = raw.get("payment_method_type") or {}
    extra = pm.get("extra") if isinstance(pm, dict) else None
    bin_ = extra.get("bin") if isinstance(extra, dict) else None
    bin_ = str(bin_).strip() if bin_ is not None else ""
    if not BIN_PATTERN.match(bin_):
        report.reject("bin_invalido")
        return None

    try:
        created_at = datetime.strptime(str(raw.get("created_at")).strip(), DATETIME_FORMAT)
    except ValueError:
        report.reject("created_at_invalido")
        return None

    updated_raw = raw.get("updated_at")
    try:
        updated_at = datetime.strptime(str(updated_raw).strip(), DATETIME_FORMAT) if updated_raw else created_at
    except ValueError:
        updated_at = created_at

    amount = raw.get("amount_in_cents")
    # bool es subclase de int: se descarta explícitamente
    if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0:
        report.reject("monto_invalido")
        return None

    return {
        "id": str(tx_id),
        "status": status,
        "bin": bin_,
        "created_at": created_at,
        "updated_at": updated_at,
        "amount_in_cents": amount,
    }


def load_transactions(path: Path) -> tuple[pd.DataFrame, QualityReport]:
    report = QualityReport()
    records: list[dict] = []
    for fh in open_input(path):
        for line in fh:
            report.lines_read += 1
            line = line.strip()
            if not line:
                report.reject("linea_vacia")
                continue
            rec = parse_record(line, report)
            if rec is not None:
                records.append(rec)

    df = pd.DataFrame.from_records(
        records, columns=["id", "status", "bin", "created_at", "updated_at", "amount_in_cents"]
    )
    report.valid_records = len(df)

    # Deduplicación: si un id aparece más de una vez se conserva su versión más reciente.
    before = len(df)
    df = (
        df.sort_values(["id", "updated_at", "status"], kind="mergesort")
        .drop_duplicates(subset="id", keep="last")
        .reset_index(drop=True)
    )
    report.duplicates_removed = before - len(df)
    report.status_counts = df["status"].value_counts().sort_index().to_dict()
    return df, report


# --------------------------------------------------------------------------- #
# Transformación
# --------------------------------------------------------------------------- #
def build_summary(df: pd.DataFrame) -> pd.DataFrame:
    approved = df[df["status"] == APPROVED_STATUS].copy()
    approved["transaction_date"] = approved["created_at"].dt.date

    summary = (
        approved.groupby(["bin", "transaction_date"], as_index=False, sort=True)
        .agg(
            approved_tx_count=("id", "count"),
            approved_amount_in_cents=("amount_in_cents", "sum"),
        )
        .sort_values(["bin", "transaction_date"], kind="mergesort")
        .reset_index(drop=True)
    )
    summary["approved_tx_count"] = summary["approved_tx_count"].astype("int64")
    summary["approved_amount_in_cents"] = summary["approved_amount_in_cents"].astype("int64")
    # Monto en unidades de moneda, exacto (Decimal) para evitar errores de punto flotante.
    summary["approved_amount"] = [
        Decimal(int(c)).scaleb(-2) for c in summary["approved_amount_in_cents"]
    ]
    return summary


# --------------------------------------------------------------------------- #
# Escritura (idempotente y atómica)
# --------------------------------------------------------------------------- #
def write_parquet(summary: pd.DataFrame, output: Path) -> None:
    table = pa.Table.from_pandas(summary, schema=OUTPUT_SCHEMA, preserve_index=False)
    # Se quita la metadata de pandas para que el archivo dependa sólo de los datos.
    table = table.replace_schema_metadata(None)

    output.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{output.name}.", suffix=".tmp", dir=output.parent)
    os.close(fd)
    try:
        pq.write_table(table, tmp_name, compression="snappy")
        os.replace(tmp_name, output)  # reemplazo atómico: nunca queda un archivo a medias
    finally:
        if os.path.exists(tmp_name):
            os.remove(tmp_name)


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def run(input_path: Path, output_path: Path) -> pd.DataFrame:
    LOGGER.info("Leyendo %s", input_path)
    df, report = load_transactions(input_path)
    report.approved_records = int((df["status"] == APPROVED_STATUS).sum())
    report.log()

    summary = build_summary(df)
    write_parquet(summary, output_path)

    LOGGER.info(
        "Vista escrita en %s: %s filas, %s BINs, %s días, %s transacciones, monto total %s",
        output_path,
        len(summary),
        summary["bin"].nunique(),
        summary["transaction_date"].nunique(),
        int(summary["approved_tx_count"].sum()),
        sum(summary["approved_amount"], Decimal("0.00")),
    )
    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    base = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", type=Path, default=base / "data" / "raw" / "transactions_50k.zip",
                        help="Archivo .jsonl o .zip con las transacciones.")
    parser.add_argument("--output", type=Path, default=base / "output" / "approved_summary_by_bin_day.parquet",
                        help="Ruta del archivo Parquet de salida (se sobrescribe).")
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(message)s")
    if not args.input.exists():
        LOGGER.error("No existe el archivo de entrada: %s", args.input)
        return 1
    run(args.input, args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
