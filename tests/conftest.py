import os
import sys
import uuid
from pathlib import Path

import psycopg
import pytest

ROOT = Path(__file__).parent.parent
sys.path[:0] = [str(ROOT / folder) for folder in ("ingest", "streaming", "airflow/dags")]
SERVER = os.environ.get("TEST_DATABASE_SERVER", "postgresql://postgres:postgres@localhost:5432")


@pytest.fixture
def new_database():
    """Makes a throwaway database from some SQL files and returns its address."""
    made = []

    def make(*files):
        name = f"pipeline_test_{uuid.uuid4().hex[:8]}"
        with psycopg.connect(f"{SERVER}/postgres", autocommit=True) as admin:
            admin.execute(f"CREATE DATABASE {name}")
        made.append(name)
        with psycopg.connect(f"{SERVER}/{name}") as database:
            for file in files:
                database.execute((ROOT / file).read_text())
        return f"{SERVER}/{name}"

    yield make
    with psycopg.connect(f"{SERVER}/postgres", autocommit=True) as admin:
        for name in made:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


@pytest.fixture
def shop_url(new_database):
    return new_database("source/01_schema.sql", "source/02_seed.sql")
