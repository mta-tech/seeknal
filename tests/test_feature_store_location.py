"""Where feature groups are stored: the API default and the one-time copy from /tmp."""

import logging
import os
import threading

import pytest

from seeknal.featurestore.duckdbengine.featurestore import OfflineStoreDuckDB, OnlineStoreDuckDB
from seeknal.workflow.executors import feature_group_executor
from seeknal.workflow.executors.feature_group_executor import copy_old_features_once


def test_the_api_default_is_the_seeknal_folder(tmp_path, monkeypatch):
    monkeypatch.setenv("SEEKNAL_BASE_CONFIG_PATH", str(tmp_path / "home"))

    offline = OfflineStoreDuckDB()._get_table_path("shop", "customer", "spend")
    online = OnlineStoreDuckDB()._get_table_path("shop", "customer", "spend")

    assert offline == str(tmp_path / "home" / "feature_store" / "shop" / "customer" / "spend")
    assert online == str(tmp_path / "home" / "feature_store_online" / "shop" / "customer" / "spend")


def test_without_settings_the_api_default_is_home_seeknal(monkeypatch):
    from seeknal.featurestore.duckdbengine.featurestore import default_offline_path, default_online_path

    monkeypatch.delenv("SEEKNAL_BASE_CONFIG_PATH", raising=False)
    monkeypatch.delenv("XDG_DATA_HOME", raising=False)

    assert default_offline_path() == os.path.join(os.path.expanduser("~/.seeknal"), "feature_store")
    assert default_online_path() == os.path.join(os.path.expanduser("~/.seeknal"), "feature_store_online")


@pytest.fixture
def old_store(tmp_path, monkeypatch):
    old = tmp_path / "old"
    monkeypatch.setattr(feature_group_executor, "OLD_OFFLINE_STORE", old)
    features = old / "shop" / "customer" / "spend"
    features.mkdir(parents=True)
    (features / "data.parquet").write_text("old features")
    return old


def test_old_features_are_copied_once_and_left_in_place(tmp_path, old_store, caplog):
    new_store = tmp_path / "project" / "target" / "offline_store"

    with caplog.at_level(logging.WARNING):
        copy_old_features_once("shop", new_store)

    copied = new_store / "shop" / "customer" / "spend" / "data.parquet"
    assert copied.read_text() == "old features"
    assert (old_store / "shop" / "customer" / "spend" / "data.parquet").exists()
    assert "Copied this project's features" in caplog.text
    assert [p.name for p in new_store.iterdir()] == ["shop"]  # no staging folder left

    (old_store / "shop" / "customer" / "spend" / "data.parquet").write_text("changed")
    copy_old_features_once("shop", new_store)
    assert copied.read_text() == "old features"


def test_features_already_in_the_project_are_not_replaced(tmp_path, old_store):
    new_store = tmp_path / "offline_store"
    (new_store / "shop").mkdir(parents=True)

    copy_old_features_once("shop", new_store)

    assert list((new_store / "shop").iterdir()) == []


def test_nothing_happens_without_old_features(tmp_path, old_store):
    new_store = tmp_path / "offline_store"

    copy_old_features_once("other", new_store)

    assert not new_store.exists()


def test_two_feature_groups_at_once_copy_everything_once(tmp_path, old_store, monkeypatch, caplog):
    for number in range(200):
        group = old_store / "shop" / "customer" / f"group{number}"
        group.mkdir(parents=True)
        (group / "data.parquet").write_text(str(number))
    new_store = tmp_path / "offline_store"

    with caplog.at_level(logging.WARNING):
        steps = [threading.Thread(target=copy_old_features_once, args=("shop", new_store)) for _ in range(4)]
        for step in steps:
            step.start()
        for step in steps:
            step.join()

    assert len(list((new_store / "shop" / "customer").iterdir())) == 201
    assert caplog.text.count("Copied this project's features") == 1
    assert "Could not copy" not in caplog.text
    assert [p.name for p in new_store.iterdir()] == ["shop"]


def test_a_folder_name_with_spaces_is_copied(tmp_path, old_store):
    (old_store / "My Project" / "customer").mkdir(parents=True)
    new_store = tmp_path / "offline_store"

    copy_old_features_once("My Project", new_store)

    assert (new_store / "My Project" / "customer").is_dir()


def test_a_killed_copy_is_cleaned_up(tmp_path, old_store):
    new_store = tmp_path / "offline_store"
    (new_store / ".shop.copying-abc123" / "customer").mkdir(parents=True)

    copy_old_features_once("shop", new_store)

    assert [p.name for p in new_store.iterdir()] == ["shop"]


@pytest.mark.parametrize("project", ["../shop", "a/b", "..", ""])
def test_a_project_name_with_path_parts_is_not_copied(tmp_path, old_store, project):
    new_store = tmp_path / "offline_store"

    copy_old_features_once(project, new_store)

    assert not new_store.exists()


@pytest.mark.skipif(not hasattr(os, "symlink"), reason="needs symlinks")
def test_a_linked_old_folder_is_not_copied(tmp_path, old_store):
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (old_store / "linked").symlink_to(elsewhere)
    new_store = tmp_path / "offline_store"

    copy_old_features_once("linked", new_store)

    assert not (new_store / "linked").exists()


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="needs user ids")
def test_another_users_old_folder_is_not_copied(tmp_path, old_store, monkeypatch, caplog):
    other_user = os.getuid() + 1
    monkeypatch.setattr(feature_group_executor.os, "getuid", lambda: other_user)
    new_store = tmp_path / "offline_store"

    with caplog.at_level(logging.WARNING):
        copy_old_features_once("shop", new_store)

    assert not (new_store / "shop").exists()
    assert "another user" in caplog.text
