"""The backlog check reads streaming checkpoints and Delta logs directly, so small hand-written ones are enough."""
import json

import pytest

from commerce_streaming import config, drain


@pytest.fixture
def checkpoints(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CHECKPOINTS", tmp_path)
    return tmp_path


def batch(root, name, number, offset, finished=True):
    for folder in ("offsets", "commits"):
        (root / name / folder).mkdir(parents=True, exist_ok=True)
    (root / name / "offsets" / str(number)).write_text("v1\n{}\n" + json.dumps(offset))
    if finished:
        (root / name / "commits" / str(number)).write_text("v1\n{}")


def commit(table, version, *actions):
    log = table / "_delta_log"
    log.mkdir(parents=True, exist_ok=True)
    (log / f"{version:020d}.json").write_text("\n".join(json.dumps(a) for a in actions))


ADD, REMOVE = {"add": {"dataChange": True}}, {"remove": {"dataChange": True}}


def test_an_unfinished_batch_does_not_count(checkpoints):
    batch(checkpoints, "bronze", 9, {config.TOPIC: {"0": 50, "1": 40}})
    batch(checkpoints, "bronze", 10, {config.TOPIC: {"0": 90, "1": 90}}, finished=False)
    assert drain.messages_waiting({0: 90, 1: 90}, drain.committed_offset("bronze")) == 90


def test_everything_waits_before_the_first_batch(checkpoints):
    assert drain.committed_offset("bronze") is None
    assert drain.messages_waiting({0: 10, 1: 5}, None) == 15


def test_versions_behind(checkpoints, tmp_path):
    table = tmp_path / "table"
    commit(table, 0, {"metaData": {}})
    commit(table, 1, ADD)
    assert drain.versions_behind("silver", str(table)) == 2      # nothing processed yet: versions 0 and 1
    batch(checkpoints, "silver", 0, {"reservoirVersion": 2, "index": -100})
    assert drain.versions_behind("silver", str(table)) == 0
    commit(table, 2, ADD)
    assert drain.versions_behind("silver", str(table)) == 1


def test_only_appended_data_counts(tmp_path):
    commit(tmp_path, 1, ADD)
    commit(tmp_path, 2, {"add": {"dataChange": False}}, {"remove": {"dataChange": False}})   # OPTIMIZE
    commit(tmp_path, 3, {"txn": {}})                                                          # empty batch
    commit(tmp_path, 4, ADD, REMOVE)                                                          # backfill
    assert drain.last_data_version(str(tmp_path)) == 1


def test_finished_only_when_no_stream_is_behind():
    assert drain.finished({"messages_in_kafka": 10, "silver_batches_finished": 2, "messages_not_in_bronze": 0})
    assert not drain.finished({"messages_in_kafka": 10, "messages_not_in_bronze": 0, "silver_versions_not_in_gold": 1})
