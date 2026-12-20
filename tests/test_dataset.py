import json
import pickle
import time

import pandas as pd
import pytest

from recipe_crawler import dataset, graph
from recipe_crawler.db import DB
from recipe_crawler.ingredients import ensure_schema


@pytest.fixture
def conn(tmp_path):
    db = DB(tmp_path / "recipes.db")
    ensure_schema(db.conn)
    yield db.conn
    db.close()


def add(conn, lines, region="Europe", domain="x.de", cuisine='["German"]'):
    rid = conn.execute(
        "INSERT INTO recipes(url, domain, site_country, site_region, language, name, ingredients, instructions, "
        "cuisine, total_time_min, crawled_at) VALUES (?, ?, 'DE', ?, 'de', 'r', '[]', '[]', ?, 30, 0)",
        (f"https://{domain}/{time.time_ns()}", domain, region, cuisine)).lastrowid
    conn.executemany("INSERT INTO recipe_ingredients VALUES (?, ?, 0, ?, ?, ?)",
                     [(rid, pos, name, amount, unit) for pos, (name, amount, unit) in enumerate(lines)])
    conn.execute("INSERT INTO recipe_ingredients_state VALUES (?, 0, 0)", (rid,))
    return rid


def info(conn, name, diet, group, allergens):
    conn.execute("INSERT INTO ingredient_info (name, diet, food_group, allergens) VALUES (?, ?, ?, ?)",
                 (name, diet, group, json.dumps(allergens)))


@pytest.fixture
def data(conn):
    for _ in range(3):
        add(conn, [("flour", 200, "g"), ("butter", 50, "g"), ("butter", 1, "tbsp"), ("egg", 2, "piece")])
    add(conn, [("flour", 1, "cup"), ("sugar", 100, "g")], domain="y.de")
    add(conn, [("rice", 300, "g"), ("soy sauce", 2, "tbsp")], region="East Asia", domain="a.jp", cuisine="bad")
    conn.execute("INSERT INTO recipes(url, domain, name, ingredients, instructions, crawled_at) "
                 "VALUES ('https://z/1', 'z', 'unmapped', '[]', '[]', 0)")
    info(conn, "flour", "vegan", "grain", ["gluten"])
    info(conn, "butter", "vegetarian", "dairy", ["milk"])
    info(conn, "egg", "vegetarian", "egg", ["egg"])
    conn.execute("INSERT INTO ingredient_names VALUES ('wheat flour', 'flour'), ('flour', 'flour')")
    return dataset.build(conn, graph.GraphOptions(min_recipes=2, min_weight=1))


def test_ingredient_table(data):
    ing = data["ingredients"]
    assert list(ing.index[:3]) == ["flour", "butter", "egg"]
    flour = ing.loc["flour"]
    assert flour["recipes"] == 4 and flour["share"] == pytest.approx(4 / 5)
    assert flour["domains"] == 2 and flour["aliases"] == ("wheat flour",)
    assert flour["top_unit"] == "g" and flour["top_unit_share"] == 0.75 and flour["median_amount"] == 200
    assert flour["diet"] == "vegan" and flour["allergens"] == ("gluten",) and flour["allergen_gluten"]
    assert ing.loc["butter", "recipes"] == 3  # twice per recipe, counted once
    assert flour["share_europe"] == 1.0 and flour["share_east_asia"] == 0.0
    assert ing.loc["rice", "share_east_asia"] == 1.0
    assert pd.isna(ing.loc["rice", "diet"]) and pd.isna(ing.loc["rice", "allergen_gluten"])
    assert ing.loc["flour", "in_graph"] and not ing.loc["rice", "in_graph"]
    assert ing.loc["flour", "degree"] == 2 and ing.loc["flour", "strength"] == 6
    assert pd.isna(ing.loc["rice", "community"]) and pd.isna(ing.loc["rice", "pagerank"])


def test_recipe_and_edge_tables(data):
    recipes, edges, g = data["recipes"], data["edges"], data["graph"]
    assert len(recipes) == 6 and len(data["recipe_ingredients"]) == 16
    first = recipes.iloc[0]
    assert first["n_ingredients"] == 3 and first["diet"] == "vegetarian"
    assert first["allergens"] == ("gluten", "egg", "milk") and first["cuisine"] == ("German",)
    assert recipes.iloc[4]["cuisine"] == () and recipes.iloc[4]["diet"] == "unknown"  # bad JSON; rice unclassified
    unmapped = recipes.iloc[5]
    assert unmapped["n_ingredients"] == 0 and pd.isna(unmapped["diet"]) and unmapped["allergens"] == ()
    assert set(map(frozenset, edges[["a", "b"]].astype(str).values.tolist())) == set(map(frozenset, g.edges))
    assert edges.iloc[0]["weight"] == 3
    assert g.nodes["flour"]["community"] == g.nodes["egg"]["community"]
    assert {"degree", "strength", "pagerank"} <= set(g.nodes["flour"])


def test_write_and_load(data, tmp_path):
    dataset.write(data, tmp_path / "out")
    g = pickle.load(open(tmp_path / "out" / "graph.pkl", "rb"))
    assert set(map(frozenset, g.edges)) == set(map(frozenset, data["graph"].edges))
    assert g.graph == {} and g.nodes["flour"] == {} and g.edges["flour", "egg"] == {}
    ing = pd.read_pickle(tmp_path / "out" / "ingredients.pkl")
    assert ing.attrs["recipes"] == 5 and ing.loc["flour", "recipes"] == 4
    for name in ("edges", "recipes", "recipe_ingredients"):
        assert len(pd.read_pickle(tmp_path / "out" / f"{name}.pkl"))
    assert "pd.read_pickle" in (tmp_path / "out" / "README.txt").read_text()
    assert any(line.startswith("community 0") for line in dataset.summary(data))


def test_empty_database(conn):
    data = dataset.build(conn, graph.GraphOptions())
    assert data["ingredients"].empty and data["edges"].empty and data["graph"].number_of_nodes() == 0
