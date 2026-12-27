# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""
Snowflake target, checked without an account: the loader's rows against the
table definitions in snowflake/raw/, and the statements it sends.
"""
from __future__ import annotations

import re

import pytest

from src.config.settings import SnowflakeConfig
from src.consumer.ncci_gate import NCCIGate
from src.warehouse import snowflake_target
from src.warehouse.load import KEYS, TABLES, build_rows, sample_payloads


def _definitions() -> dict[str, dict[str, str]]:
    """{table: {column: rest of its definition}} parsed from the DDL files."""
    text = "\n".join(f.read_text(encoding="utf-8-sig") for f in snowflake_target.DDL_FILES)
    text = re.sub(r"--[^\n]*", "", text)
    found = {}
    for name, body in re.findall(r"CREATE TABLE IF NOT EXISTS RAW\.(\w+) \((.*?)\n\)", text, re.S):
        found[name] = dict(re.findall(r"^\s+([A-Z][A-Z0-9_]+)\s+([A-Z][^\n]*?),?\s*$", body, re.M))
        found[name].pop("PRIMARY", None)
    return found


@pytest.fixture(scope="module")
def rows():
    gate = NCCIGate()
    gate.load()
    return build_rows(*sample_payloads(gate, n=600), gate)


def test_ddl_declares_every_column_the_loader_writes():
    ddl = _definitions()
    for table, columns in TABLES.items():
        assert set(columns) <= set(ddl[table]), table
        variants = {name for name in columns if ddl[table][name].startswith("VARIANT")}
        assert variants == set(columns) & snowflake_target.VARIANT_COLUMNS, table


def test_loader_rows_satisfy_the_ddl_constraints(rows):
    ddl = _definitions()
    problems = set()
    for table, columns in TABLES.items():
        assert rows[table], table
        for column in columns:
            definition = ddl[table][column]
            limit = re.match(r"VARCHAR\((\d+)\)", definition)
            number = re.match(r"NUMBER\((\d+),\s*(\d+)\)", definition)
            for row in rows[table]:
                value = row.get(column)
                if value is None and "NOT NULL" in definition:
                    problems.add(f"{table}.{column} is null")
                if limit and value is not None and len(str(value)) > int(limit.group(1)):
                    problems.add(f"{table}.{column} longer than {limit.group(1)}")
                if number and value is not None:
                    whole_digits = int(number.group(1)) - int(number.group(2))
                    if abs(float(value)) >= 10 ** whole_digits:
                        problems.add(f"{table}.{column} out of range for {number.group(0)}")
    assert not problems, sorted(problems)


def test_load_merges_on_the_key_so_reruns_do_not_duplicate(rows):
    # A crash can replay a claim, which audits it twice under two random action IDs
    gate = NCCIGate()
    gate.load()
    claims, actions, outcomes = sample_payloads(gate, n=100)
    replayed = [{**a, "ACTION_ID": f"replay-{i}"} for i, a in enumerate(actions) if "ACTION_ID" in a]
    again = build_rows(claims, actions + replayed, outcomes, gate)
    assert replayed and len({r["ACTION_ID"] for r in again["ACTION_LOG"]}) == len(actions)
    once = build_rows(claims, actions, outcomes, gate)
    for table in TABLES:
        assert {r[KEYS[table]] for r in once[table]} == {r[KEYS[table]] for r in again[table]}, table

    sent: list[str] = []

    class Cursor:
        def execute(self, statement):
            sent.append(statement)

        def executemany(self, statement, params):
            sent.append(statement)
            assert all(len(p) == statement.count("%s") for p in params)

    class Connection:
        def execute_string(self, script):
            assert "CREATE TABLE IF NOT EXISTS" in script

        def cursor(self):
            return Cursor()

        def commit(self):
            sent.append("COMMIT")

    counts = snowflake_target.write(rows, TABLES, KEYS, connection=Connection())
    assert counts["CLAIM_EVENTS"] == 600
    merges = [s for s in sent if s.startswith("MERGE INTO")]
    assert len(merges) == len(TABLES)
    assert all(f"ON t.{KEYS[t]} = s.{KEYS[t]}" in m for t, m in zip(TABLES, merges))
    assert not [s for s in sent if s.startswith("INSERT INTO") and "RAW.STAGE_" not in s]
    assert sent[-1] == "COMMIT"


def test_missing_credentials_fail_before_connecting(monkeypatch):
    for name in ("ACCOUNT", "USER", "PASSWORD"):
        monkeypatch.setattr(SnowflakeConfig, name, None)
    with pytest.raises(RuntimeError, match="SNOWFLAKE_ACCOUNT"):
        snowflake_target.connect()


def test_quarantine_insert_is_parameterized_and_matches_ddl():
    sql = snowflake_target.quarantine_insert("RAW.CLAIM_QUARANTINE")
    assert sql.count("%s") == len(snowflake_target.QUARANTINE_COLUMNS)
    assert "PARSE_JSON(%s)" in sql
    ddl = _definitions()["CLAIM_QUARANTINE"]
    assert set(snowflake_target.QUARANTINE_COLUMNS) == set(ddl)
    assert ddl["PAYLOAD"].startswith("VARIANT")


@pytest.mark.parametrize("bad", ["RAW.Q; --x", "Q", "RAW.Q.EXTRA", "RAW.'Q'"])
def test_quarantine_insert_rejects_unsafe_table_names(bad):
    with pytest.raises(ValueError):
        snowflake_target.quarantine_insert(bad)


def test_insert_quarantine_sends_payload_as_json_text():
    executed = []

    class Cursor:
        def execute(self, sql, params=None):
            executed.append((sql, params))

    class Conn:
        def cursor(self):
            return Cursor()

        def commit(self):
            executed.append(("COMMIT", None))

    snowflake_target.insert_quarantine({"CLAIM_ID": "C-1", "PAYLOAD": {"a": 1}}, "RAW.CLAIM_QUARANTINE", connection=Conn())
    insert_sql, params = executed[1]
    assert insert_sql.startswith("INSERT INTO RAW.CLAIM_QUARANTINE")
    assert params[snowflake_target.QUARANTINE_COLUMNS.index("PAYLOAD")] == '{"a": 1}'
    assert executed[-1][0] == "COMMIT"
