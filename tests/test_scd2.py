"""Tests for the SCD Type 2 logic in 13_gold_scd2, run on a local Spark with Delta.

They load scd2() straight from fabric/13_gold_scd2.Notebook, so a change to the notebook
is tested before it can be deployed.
"""
import os
import sys
from datetime import date

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "devops", "ci"))
from notebook_loader import load  # noqa: E402

NOTEBOOK = os.path.join(ROOT, "fabric", "13_gold_scd2.Notebook")
D1 = date(2026, 1, 1)
SCHEMA = ("customer_id string, full_name string, city string, region string, segment string, "
          "customer_key int, valid_from date, valid_to date, is_current boolean")
SRC_SCHEMA = "customer_id string, full_name string, city string, region string, segment string"


@pytest.fixture()
def gold(spark):
    from delta.tables import DeltaTable
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    ns = {"spark": spark, "F": F, "Window": Window, "DeltaTable": DeltaTable, "date": date, "log": []}
    load(NOTEBOOK, ["OPEN_TO", "TRACKED", "scd2"], ns)
    open_to = ns["OPEN_TO"]
    spark.sql("DROP TABLE IF EXISTS dim_customer")
    spark.createDataFrame([
        ("C1", "Olivia Chen", "York", "North", "Consumer", 1, date(1900, 1, 1), open_to, True),
        ("C2", "Sam Patel", "Leeds", "North", "Corporate", 2, date(1900, 1, 1), open_to, True),
        ("C3", "Ada Obi", None, "South", "Consumer", 3, date(1900, 1, 1), open_to, True),
    ], SCHEMA).write.format("delta").saveAsTable("dim_customer")
    return ns


def run(spark, ns, rows, d=D1):
    ns["scd2"]("dim_customer", spark.createDataFrame(rows, SRC_SCHEMA), "customer_id", "customer_key", d)
    return {(r.customer_id, r.customer_key): r for r in spark.read.table("dim_customer").collect()}


def test_changed_customer_gets_a_new_version_and_the_old_one_is_closed(spark, gold):
    dim = run(spark, gold, [("C1", "Olivia Chen", "Bristol", "South", "Consumer")])
    old, new = dim[("C1", 1)], dim[("C1", 4)]
    assert (old.city, old.is_current, old.valid_to) == ("York", False, date(2025, 12, 31))
    assert (new.city, new.is_current, new.valid_from) == ("Bristol", True, D1)
    assert new.valid_to == gold["OPEN_TO"]


def test_unchanged_customer_keeps_one_version(spark, gold):
    dim = run(spark, gold, [("C2", "Sam Patel", "Leeds", "North", "Corporate")])
    assert [k for k in dim if k[0] == "C2"] == [("C2", 2)]


def test_new_customer_gets_the_next_surrogate_key(spark, gold):
    dim = run(spark, gold, [("C9", "New Person", "Bath", "South", "Consumer")])
    assert dim[("C9", 4)].is_current


def test_null_to_value_counts_as_a_change(spark, gold):
    """A plain != returns null when one side is null, so this change would be missed."""
    dim = run(spark, gold, [("C3", "Ada Obi", "Brighton", "South", "Consumer")])
    assert [k for k in dim if k[0] == "C3"] == [("C3", 3), ("C3", 4)]
    assert dim[("C3", 4)].city == "Brighton"


def test_rerunning_the_same_batch_changes_nothing(spark, gold):
    rows = [("C1", "Olivia Chen", "Bristol", "South", "Consumer")]
    first = run(spark, gold, rows)
    second = run(spark, gold, rows)
    assert first.keys() == second.keys()


def test_exactly_one_current_version_per_customer(spark, gold):
    run(spark, gold, [("C1", "Olivia Chen", "Bristol", "South", "Consumer")])
    run(spark, gold, [("C1", "Olivia Chen", "Brighton", "South", "Consumer")], d=date(2026, 1, 3))
    current = spark.sql("SELECT customer_id, COUNT(*) n FROM dim_customer WHERE is_current GROUP BY 1").collect()
    assert all(r.n == 1 for r in current)
    versions = spark.sql("SELECT city FROM dim_customer WHERE customer_id = 'C1' ORDER BY valid_from").collect()
    assert [r.city for r in versions] == ["York", "Bristol", "Brighton"]
