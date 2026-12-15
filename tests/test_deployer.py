"""Unit tests for the CD decisions. No Spark and no Fabric needed."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "devops", "cd"))
from deployer import content_hash, decide, normalize  # noqa: E402


def test_hash_ignores_line_endings_and_trailing_spaces():
    a = {"notebook-content.py": b"x = 1\r\nprint(x)   \n"}
    b = {"notebook-content.py": b"x = 1\nprint(x)\n"}
    assert content_hash(a) == content_hash(b)


def test_hash_ignores_platform_file():
    a = {"pipeline-content.json": b"{}", ".platform": b"one"}
    b = {"pipeline-content.json": b"{}", ".platform": b"two"}
    assert content_hash(a) == content_hash(b)


def test_hash_changes_when_code_changes():
    assert content_hash({"a.py": b"x = 1"}) != content_hash({"a.py": b"x = 2"})


def test_normalize_strips_outer_blank_lines():
    assert normalize(b"\n\nx\n\n") == b"x"


LAST = {"git_hash": "g1", "ws_hash": "w1"}


def test_new_item_is_created():
    assert decide("g1", None, None) == "create"


def test_first_sight_matching_item_is_adopted():
    assert decide("g1", "g1", None) == "baseline"


def test_first_sight_different_item_is_drift_unless_forced():
    assert decide("g1", "w9", None) == "drift"
    assert decide("g1", "w9", None, force=True) == "update"


def test_nothing_changed():
    assert decide("g1", "w1", LAST) == "unchanged"


def test_new_commit_updates_the_item():
    assert decide("g2", "w1", LAST) == "update"


def test_edit_in_fabric_ui_is_never_overwritten():
    assert decide("g2", "w2", LAST) == "drift"
    assert decide("g1", "w2", LAST) == "drift"


def test_force_overwrites_a_ui_edit():
    assert decide("g2", "w2", LAST, force=True) == "update"


class _NoScopeApi:
    """Stands in for FabricApi when the notebook token cannot call the deploy API."""
    def find_deployment_pipeline(self, name):
        return {"id": "dp"}

    def stages(self, pipeline_id):
        return [{"id": "dev"}, {"id": "test"}, {"id": "prod"}]

    def stage_items(self, pipeline_id, stage_id):
        return [{"itemDisplayName": "12_silver_merge", "itemType": "Notebook", "itemId": "x"}]

    def deploy_stage(self, *args, **kwargs):
        raise RuntimeError('403 {"errorCode":"InsufficientScopes"}')


def test_promotion_without_scope_is_recorded_as_pending(monkeypatch):
    import deployer
    monkeypatch.setattr(deployer, "_log", lambda spark, rows: None)
    logged = []
    deployer._promote(_NoScopeApi(), None, "abc1234", "Test",
                      lambda *a, **k: logged.append((a, k)), [], False,
                      only=[{"name": "12_silver_merge", "itemType": "Notebook"}])
    assert logged[0][0][:3] == ("Test", "Stage", "promote_pending")
