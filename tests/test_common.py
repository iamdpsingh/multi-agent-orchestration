from datetime import datetime

import pytest

from platform_agents.common import ComponentError, Database, canonical, read_json, sha, stamp


def test_private_database_restart_rollback_and_schema(tmp_path):
    path = tmp_path / "test.db"
    store = Database(path, 99, "CREATE TABLE facts(value TEXT);")
    with store.transaction() as db:
        db.execute("INSERT INTO facts VALUES ('first')")
    with pytest.raises(RuntimeError):
        with store.transaction() as db:
            db.execute("INSERT INTO facts VALUES ('rolled-back')")
            raise RuntimeError("synthetic failure")
    with Database(path, 99, "").transaction() as db:
        assert [r[0] for r in db.execute("SELECT value FROM facts")] == ["first"]
    with pytest.raises(ComponentError):
        Database(path, 98, "")
    path.chmod(0o644)
    with pytest.raises(ComponentError):
        with store.transaction():
            pass
    with pytest.raises(ComponentError):
        Database(path, 99, "")


def test_storage_shared_directory_symlink_and_json_limits(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir(mode=0o755)
    with pytest.raises(ComponentError):
        Database(shared / "x.db", 99, "")
    target = tmp_path / "target"
    target.write_text("")
    link = tmp_path / "link"
    link.symlink_to(target)
    with pytest.raises(ComponentError):
        Database(link, 99, "")
    p = tmp_path / "input.json"
    p.write_text('{"a":1}')
    assert read_json(p) == {"a": 1}
    with pytest.raises(ComponentError):
        read_json(p, 2)
    assert sha(b"abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    assert canonical({"b": 1, "a": 2}) == '{"a":2,"b":1}'
    assert stamp("2026-01-01T05:30:00+05:30") == "2026-01-01T00:00:00.000000Z"
    with pytest.raises(ComponentError):
        stamp(datetime(2026, 1, 1))
    with pytest.raises(ValueError):
        canonical(float("nan"))
