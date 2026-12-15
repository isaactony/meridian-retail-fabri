"""The CD notebook reads its own history from cd_deploy_log. These tests run those queries on a real Delta table."""
import os
import sys
from datetime import datetime

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "devops", "cd"))
import deployer  # noqa: E402


def row(minute, sha, item, action, item_type="Notebook", git_hash="g", ws_hash="w"):
    return dict(logged_at=datetime(2026, 12, 15, 19, minute), commit_sha=sha, branch="main", item_name=item,
                item_type=item_type, action=action, git_hash=git_hash, ws_hash=ws_hash, detail="")


@pytest.fixture
def log(spark):
    spark.sql(f"DROP TABLE IF EXISTS {deployer.LOG_TABLE}")
    yield lambda rows: deployer._log(spark, rows)
    spark.sql(f"DROP TABLE IF EXISTS {deployer.LOG_TABLE}")


def test_no_log_table_means_nothing_deployed(spark, log):
    assert deployer._last_commit(spark) is None
    assert deployer._last_deploys(spark) == {}
    assert deployer._promoted_commits(spark, "Test") == set()


def test_last_commit_is_the_newest_clean_deploy(spark, log):
    log([row(1, "aaa", "nb1", "baseline"), row(2, "bbb", "nb1", "update"), row(3, "bbb", "nb2", "unchanged")])
    assert deployer._last_commit(spark) == "bbb"


def test_a_commit_that_hit_drift_does_not_count_as_deployed(spark, log):
    log([row(1, "aaa", "nb1", "baseline"), row(5, "ccc", "nb1", "drift")])
    assert deployer._last_commit(spark) == "aaa"


def test_promotions_do_not_count_as_dev_deploys(spark, log):
    log([row(1, "aaa", "nb1", "baseline"), row(9, "zzz", "Test", "promote", item_type="Stage")])
    assert deployer._last_commit(spark) == "aaa"
    assert deployer._promoted_commits(spark, "Test") == {"zzz"}
    assert deployer._promoted_commits(spark, "Production") == set()


def test_last_deploy_per_item_wins(spark, log):
    log([row(1, "aaa", "nb1", "baseline", git_hash="g1", ws_hash="w1"),
         row(2, "bbb", "nb1", "update", git_hash="g2", ws_hash="w2"),
         row(3, "ccc", "nb1", "drift", git_hash="g3", ws_hash="w3")])
    assert deployer._last_deploys(spark) == {("nb1", "Notebook"): {"git_hash": "g2", "ws_hash": "w2"}}
