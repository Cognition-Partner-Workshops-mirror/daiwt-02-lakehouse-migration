from datetime import datetime
from pathlib import Path

import duckdb
import pytest
from migration_ci.model import statements
from sqlglot import exp


DIRECTORY = Path(__file__).parent
BASELINE = datetime(2016, 6, 6, 12, 31, 17)
NEW_CUTOFF = "2016-06-07 12:31:17"
STARTED = "2016-06-07 13:00:00"
COMPLETED = "2016-06-07 13:05:00"


def run(db, file, **params):
    for statement in statements((DIRECTORY / file).read_text()):
        statement = statement.transform(
            lambda node: exp.convert(params[node.name]) if isinstance(node, exp.Placeholder) else node
        )
        result = db.execute(statement.sql(dialect="duckdb"))
    return result.fetchall()


@pytest.fixture
def control():
    with duckdb.connect() as db:
        db.execute("CREATE SCHEMA gold")
        run(db, "lineage.sql")
        run(db, "etl_cutoff.sql")
        yield db


def start(db, table_name, cutoff=NEW_CUTOFF, started=STARTED):
    return run(db, "start_replay.sql", table_name=table_name, new_cutoff=cutoff, data_load_started=started)


def complete(db, key=14, completed=COMPLETED):
    run(db, "complete_replay.sql", lineage_key=key, data_load_completed=completed)


def test_replay_changes_only_the_successful_entity(control):
    assert start(control, "Payment Method") == [(14, BASELINE, False)]
    assert start(control, "Stock Item") == [(15, BASELINE, False)]
    assert start(control, "Payment Method", started="2016-06-07 13:01:00") == [(14, BASELINE, False)]
    assert control.sql("SELECT DISTINCT cutoff_time FROM gold.integration_etl_cutoff WHERE table_name <> 'Date'").fetchall() == [(BASELINE,)]

    complete(control, completed="2016-06-07 12:59:00")
    assert start(control, "Payment Method") == [(14, BASELINE, False)]
    complete(control)
    complete(control, completed="2016-06-07 13:06:00")

    assert control.sql("""
        SELECT lineage_key, data_load_started, data_load_completed, was_successful
        FROM gold.integration_lineage WHERE lineage_key >= 14 ORDER BY lineage_key
    """).fetchall() == [
        (14, datetime.fromisoformat(STARTED), datetime.fromisoformat(COMPLETED), True),
        (15, datetime.fromisoformat(STARTED), None, False),
    ]
    assert start(control, "Payment Method") == [(14, datetime.fromisoformat(NEW_CUTOFF), True)]
    assert start(control, "Stock Item") == [(15, BASELINE, False)]
    assert control.sql("SELECT cutoff_time FROM gold.integration_etl_cutoff WHERE table_name = 'Date'").fetchone() == (datetime(2012, 12, 31),)


@pytest.mark.parametrize("table_name,cutoff", [
    ("Date", NEW_CUTOFF),
    ("Unknown", NEW_CUTOFF),
    ("Payment Method", "2016-06-06 12:31:16"),
])
def test_replay_does_not_allocate_for_ineligible_entities(control, table_name, cutoff):
    assert start(control, table_name, cutoff=cutoff) == []
    assert control.sql("SELECT MAX(lineage_key) FROM gold.integration_lineage").fetchone() == (13,)
