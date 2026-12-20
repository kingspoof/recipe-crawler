import sqlite3

import pytest

from recipe_crawler import schema
from recipe_crawler.db import DB

TABLES = {"urls", "domains", "recipes", "ingredient_lines", "ingredient_names", "recipe_ingredients_state",
          "recipe_ingredients", "ingredient_info", "candidate_links", "site_candidates"}


def tables(conn):
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' "
                                       "AND name NOT LIKE 'sqlite_%'")}


def test_new_database_gets_the_whole_schema_without_a_backup(tmp_path):
    calls = []
    db = DB(tmp_path / "new.db", backup=lambda: calls.append(1))
    assert schema.version(db.conn) == schema.CURRENT and calls == []
    assert tables(db.conn) == TABLES
    assert {"detected_language", "raw"} <= schema.columns(db.conn, "recipes")
    assert "ingredients_clean" not in schema.columns(db.conn, "recipes")
    assert "original" in schema.columns(db.conn, "ingredient_lines")
    assert "incomplete_discoveries" in schema.columns(db.conn, "domains")
    db.close()


def test_opening_again_changes_nothing(tmp_path):
    DB(tmp_path / "r.db").close()
    db = DB(tmp_path / "r.db")
    assert schema.migrate(db.conn) == 0
    db.close()


def test_newer_database_is_refused_for_writing(tmp_path):
    DB(tmp_path / "r.db").close()
    con = sqlite3.connect(tmp_path / "r.db")
    con.execute(f"PRAGMA user_version = {schema.CURRENT + 1}")
    con.close()
    with pytest.raises(schema.SchemaTooNew):
        DB(tmp_path / "r.db")
    DB(tmp_path / "r.db", readonly=True).close()  # reading still works (with a warning)


def test_older_databases_are_refused_with_a_hint(tmp_path):
    for version, setup in ((3, "CREATE TABLE urls (url TEXT)"), (0, "CREATE TABLE urls (url TEXT)")):
        path = tmp_path / f"v{version}.db"
        con = sqlite3.connect(path)
        con.execute(setup)
        con.execute(f"PRAGMA user_version = {version}")
        con.commit()
        con.close()
        with pytest.raises(SystemExit, match="44e76d8"):
            DB(path)


def test_readonly_never_migrates_or_creates(tmp_path):
    with pytest.raises(SystemExit):
        DB(tmp_path / "missing.db", readonly=True)
    assert not (tmp_path / "missing.db").exists()
    con = sqlite3.connect(tmp_path / "empty.db")
    con.close()
    db = DB(tmp_path / "empty.db", readonly=True)
    assert schema.version(db.conn) == 0 and tables(db.conn) == set()
    db.close()


def test_migration_needing_a_backup(tmp_path, monkeypatch):
    def add_note(conn):
        conn.execute("ALTER TABLE urls ADD COLUMN note TEXT")

    def broken(conn):
        conn.execute("ALTER TABLE urls ADD COLUMN other TEXT")
        raise RuntimeError("bug in migration")

    base = schema.CURRENT
    DB(tmp_path / "r.db").close()  # at the current version
    monkeypatch.setattr(schema, "MIGRATIONS", schema.MIGRATIONS + [schema.Migration(base + 1, "note", add_note)])
    monkeypatch.setattr(schema, "CURRENT", base + 1)
    con = sqlite3.connect(tmp_path / "r.db")
    con.execute("INSERT INTO urls (url, domain) VALUES ('https://x/1', 'x')")
    con.commit()
    con.close()
    with pytest.raises(SystemExit, match="backup"):
        DB(tmp_path / "r.db")  # no backup configured: refused, nothing changed
    con = sqlite3.connect(tmp_path / "r.db")
    assert schema.version(con) == base
    con.close()

    calls = []
    db = DB(tmp_path / "r.db", backup=lambda: calls.append(1))
    assert calls == [1] and schema.version(db.conn) == base + 1 and "note" in schema.columns(db.conn, "urls")
    db.close()

    monkeypatch.setattr(schema, "MIGRATIONS", schema.MIGRATIONS + [schema.Migration(base + 2, "broken", broken)])
    monkeypatch.setattr(schema, "CURRENT", base + 2)
    with pytest.raises(RuntimeError):
        DB(tmp_path / "r.db", backup=lambda: None)
    con = sqlite3.connect(tmp_path / "r.db")
    assert schema.version(con) == base + 1 and "other" not in schema.columns(con, "urls")  # rolled back together
    con.close()
