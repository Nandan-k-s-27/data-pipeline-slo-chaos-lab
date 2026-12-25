"""Each test session gets its own database, built from the same schema file as the lab.

Point LAB_TEST_DSN at any PostgreSQL 18 administrator account. The running lab works too:
    LAB_TEST_DSN=postgresql://lab_admin:lab_admin@127.0.0.1:15432/lab
"""

import os
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from reliability.tracking import Connection

ROOT = Path(__file__).resolve().parents[2]
ROLES = ("pipeline", "source_app", "exporter")
TABLES = """
    source.order_batch, source.payment, source.customer_snapshot,
    data.orders, data.daily_sales, data.payments, data.customers,
    ops.pipeline_run, ops.dataset_freshness, ops.quality_result, ops.rejected_row, ops.quarantined_file
"""


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if "integration" in item.path.parts:
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session")
def database() -> Iterator[str]:
    server = os.environ.get("LAB_TEST_DSN")
    if not server:
        pytest.skip("LAB_TEST_DSN is not set")
    name = f"lab_test_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(server, autocommit=True) as admin:
        for role in ROLES:
            if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                admin.execute(sql.SQL("CREATE ROLE {}").format(sql.Identifier(role)))
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        dsn = make_conninfo(server, dbname=name)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute((ROOT / "db" / "init" / "02_schema.sql").read_bytes())
        yield dsn
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture
def admin(database: str) -> Iterator[Connection]:
    """An administrator connection to empty tables."""
    with psycopg.connect(database, autocommit=True) as conn:
        conn.execute(f"TRUNCATE {TABLES} CASCADE".encode())
        yield conn


@pytest.fixture
def pipeline_dsn(database: str, admin: Connection) -> str:
    """Connects with the rights of the pipeline role, so that a missing grant fails a test."""
    return make_conninfo(database, options="-c role=pipeline")


@pytest.fixture
def landing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("LAB_LANDING", str(tmp_path))
    (tmp_path / "orders").mkdir()
    (tmp_path / "customers").mkdir()
    return tmp_path
