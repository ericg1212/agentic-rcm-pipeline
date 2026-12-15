# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Snowflake target for the warehouse loader: `python -m src.warehouse.load --target snowflake`

Each table is staged into a temporary table, then MERGEd on its key, so a rerun
updates rows instead of duplicating them and the target is never emptied.
VARIANT columns travel as JSON text and are parsed inside the MERGE.

Row-by-row binding suits this volume. At production volume the staging step
becomes files plus COPY INTO (or Snowpipe); the MERGE stays the same.
"""
from __future__ import annotations

import json
import re

from src.config.settings import ROOT, SnowflakeConfig

DDL_FILES = (ROOT / "snowflake" / "raw" / "ddl.sql", ROOT / "snowflake" / "raw" / "ddl_phase2.sql")
VARIANT_COLUMNS = {
    "PROCEDURE_CODES", "DIAGNOSIS_CODES", "MODIFIERS", "DRIVING_FIELDS", "FULL_RESPONSE", "VIOLATIONS",
    "CORRECTION_APPLIED",
}
STAGE_TYPES = {"TIMESTAMP": "TIMESTAMP_NTZ", "DOUBLE": "FLOAT", "DECIMAL(10,2)": "NUMBER(10,2)", "VARCHAR[]": "VARCHAR"}


def connect():
    missing = [name for name in ("ACCOUNT", "USER", "PASSWORD") if not getattr(SnowflakeConfig, name)]
    if missing:
        raise RuntimeError("set " + ", ".join(f"SNOWFLAKE_{name}" for name in missing) + " (see .env.example)")
    import snowflake.connector  # optional dependency: requirements-snowflake.txt

    return snowflake.connector.connect(
        account=SnowflakeConfig.ACCOUNT, user=SnowflakeConfig.USER, password=SnowflakeConfig.PASSWORD,
        warehouse=SnowflakeConfig.WAREHOUSE,
    )


def _bind(column: str, value):
    """VARIANT values become JSON text; text that is already JSON passes through."""
    if value is None or column not in VARIANT_COLUMNS or isinstance(value, str):
        return value
    return json.dumps(value, default=str)


def merge_statements(table: str, columns: dict[str, str], key: str) -> tuple[str, str, str]:
    """(create stage, fill stage, merge) for one table. Names come from the fixed table map."""
    stage = f"RAW.STAGE_{table}"
    names = list(columns)
    typed = ", ".join(f"{name} {STAGE_TYPES.get(kind, kind)}" for name, kind in columns.items())
    source = {name: f"PARSE_JSON(s.{name})" if name in VARIANT_COLUMNS else f"s.{name}" for name in names}
    create = f"CREATE OR REPLACE TEMPORARY TABLE {stage} ({typed})"
    fill = f"INSERT INTO {stage} ({', '.join(names)}) VALUES ({', '.join(['%s'] * len(names))})"  # nosec B608
    merge = (
        f"MERGE INTO RAW.{table} t USING {stage} s ON t.{key} = s.{key} "  # nosec B608
        f"WHEN MATCHED THEN UPDATE SET {', '.join(f't.{n} = {source[n]}' for n in names if n != key)} "
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(names)}) VALUES ({', '.join(source[n] for n in names)})"
    )
    return create, fill, merge


def write(rows: dict[str, list[dict]], tables: dict[str, dict[str, str]], keys: dict[str, str],
          connection=None) -> dict[str, int]:
    """Create the RAW tables if needed, then merge every table. Returns rows staged."""
    conn = connection or connect()
    counts: dict[str, int] = {}
    try:
        for ddl in DDL_FILES:
            conn.execute_string(ddl.read_text(encoding="utf-8-sig"))
        cursor = conn.cursor()
        cursor.execute(f"USE DATABASE {SnowflakeConfig.DATABASE}")
        for table, columns in tables.items():
            latest = {r[keys[table]]: r for r in rows.get(table, [])}
            counts[table] = len(latest)
            if not latest:
                continue
            create, fill, merge = merge_statements(table, columns, keys[table])
            cursor.execute(create)
            cursor.executemany(fill, [tuple(_bind(name, r.get(name)) for name in columns) for r in latest.values()])
            cursor.execute(merge)
        conn.commit()
        return counts
    finally:
        if connection is None:
            conn.close()


QUARANTINE_COLUMNS = (
    "CLAIM_ID", "FAILURE_TYPE", "REASON", "RETRY_COUNT", "ORIGINAL_TOPIC", "ERROR_MESSAGE", "PAYLOAD", "FAILED_AT",
    "QUARANTINED_AT",
)
_TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")


def quarantine_insert(table: str) -> str:
    """One parameterized INSERT; the table name comes from config, so it is checked before use."""
    if not _TABLE_NAME.match(table):
        raise ValueError(f"invalid quarantine table name: {table!r}")
    values = ", ".join("PARSE_JSON(%s)" if c == "PAYLOAD" else "%s" for c in QUARANTINE_COLUMNS)
    return f"INSERT INTO {table} ({', '.join(QUARANTINE_COLUMNS)}) SELECT {values}"  # nosec B608


def insert_quarantine(row: dict, table: str, connection=None) -> None:
    """Append one quarantined claim. PAYLOAD travels as JSON text and is parsed in Snowflake."""
    conn = connection or connect()
    try:
        cursor = conn.cursor()
        cursor.execute(f"USE DATABASE {SnowflakeConfig.DATABASE}")
        params = tuple(json.dumps(row.get(c), default=str) if c == "PAYLOAD" else row.get(c) for c in QUARANTINE_COLUMNS)
        cursor.execute(quarantine_insert(table), params)
        conn.commit()
    finally:
        if connection is None:
            conn.close()
