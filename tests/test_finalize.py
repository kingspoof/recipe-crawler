import json
import sqlite3

import pytest

from recipe_crawler import dataset, finalize, graph
from recipe_crawler.db import DB
from recipe_crawler.ingredients import ensure_schema


@pytest.fixture
def source(tmp_path):
    db = DB(tmp_path / "recipes.db")
    ensure_schema(db.conn)
    c = db.conn
    c.execute("INSERT INTO urls(url, domain) VALUES ('https://x.de/1', 'x.de')")
    c.execute("INSERT INTO recipes(url, domain, site_country, site_region, language, name, ingredients, "
              "instructions, raw, crawled_at) VALUES ('https://x.de/1', 'x.de', 'DE', 'Europe', 'de', 'r', "
              "'[\"1 egg\"]', '[]', '{\"big\": 1}', 0)")
    c.execute("INSERT INTO ingredient_lines(id, line, n, status, items) VALUES (1, '1 egg', 1, 1, '[]')")
    c.execute("INSERT INTO recipe_ingredients VALUES (1, 0, 1, 'egg', 1, 'piece')")
    c.execute("INSERT INTO recipe_ingredients_state VALUES (1, 0, 0)")
    c.execute("INSERT INTO ingredient_info(name, diet, food_group, allergens) VALUES ('egg', 'vegetarian', 'egg', "
              "'[\"egg\"]')")
    db.close()
    return tmp_path / "recipes.db"


def tables(path):
    con = sqlite3.connect(path)
    try:
        return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    finally:
        con.close()


def test_final_database_has_only_the_final_tables_and_no_legacy_columns(source, tmp_path):
    out = tmp_path / "final.db"
    assert finalize.build(source, out) == {"recipes": 1, "ingredient_lines": 1, "recipe_ingredients": 1,
                                           "ingredient_info": 1}
    assert tables(out) == {"recipes", "ingredient_lines", "recipe_ingredients", "ingredient_info"}
    con = sqlite3.connect(out)
    columns = {r[1] for r in con.execute("PRAGMA table_info(recipes)")}
    assert "raw" not in columns and "ingredients_clean" not in columns and "detected_language" in columns
    assert con.execute("SELECT name, site_country FROM recipes").fetchall() == [("r", "DE")]
    con.close()


def test_refuses_an_existing_output_and_removes_a_failed_one(source, tmp_path):
    out = tmp_path / "final.db"
    out.write_text("x")
    with pytest.raises(SystemExit, match="already exists"):
        finalize.build(source, out)
    out.unlink()
    con = sqlite3.connect(source)
    con.execute("DELETE FROM ingredient_info")  # a name without ingredient_info: inconsistent
    con.commit()
    con.close()
    with pytest.raises(RuntimeError, match="without ingredient_info"):
        finalize.build(source, out)
    assert not out.exists()


def test_dataset_builds_from_the_final_database(source, tmp_path):
    out = tmp_path / "final.db"
    finalize.build(source, out)
    db = DB(out, readonly=True)
    data = dataset.build(db.conn, graph.GraphOptions(min_recipes=1, min_weight=1))
    db.close()
    assert list(data["recipes"]["pending"]) == [0] and list(data["recipes"]["diet"]) == ["vegetarian"]
