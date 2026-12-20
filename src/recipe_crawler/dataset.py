"""Research dataset: the co-occurrence graph plus pandas tables keyed by the same ingredient names.

`dataset OUT` writes into the folder OUT (pd.read_pickle for the tables, pickle.load for the graph):
- graph.pkl: the nx.Graph of graph.build_graph with only its nodes and edges, no attributes: they are in
  ingredients.pkl (node metrics) and edges.pkl (weight, pmi, npmi). Pickled because it loads in seconds
  (GraphML takes minutes); `graph` still writes GraphML with the attributes for Gephi.
- ingredients.pkl: one row per ingredient name in recipe_ingredients (index: name), see ingredient_table().
- edges.pkl: the graph's edges (a, b, weight, pmi, npmi), see graph.py.
- recipes.pkl: one row per recipe (index: id) with its metadata, diet and allergens, see recipe_table().
- recipe_ingredients.pkl: one row per ingredient line (recipe_id, pos, name, amount, unit).
The names are the same everywhere, so the tables join on them: ingredients.loc[list(g.neighbors("basil"))].

Only the graph has thresholds (min_recipes, min_weight, exclude); the tables cover the whole database.
"""

from __future__ import annotations

import json
import logging
import pickle
import re
import sqlite3
import time
from pathlib import Path

import networkx as nx
import pandas as pd

from . import classify, graph, schema

log = logging.getLogger("dataset")

LOUVAIN_SEED = 0  # communities are reproducible for the same graph

README = """\
Ingredient dataset, created {created_at} from {recipes:,} recipes.

    import pickle, pandas as pd
    g = pickle.load(open("graph.pkl", "rb"))              # networkx.Graph: nodes and edges only
    ingredients = pd.read_pickle("ingredients.pkl")       # index: name
    edges = pd.read_pickle("edges.pkl")                   # a, b, weight, pmi, npmi
    recipes = pd.read_pickle("recipes.pkl")               # index: id
    ri = pd.read_pickle("recipe_ingredients.pkl")         # recipe_id, pos, name, amount, unit

graph: ingredients in >= {min_recipes} recipes, edges for pairs in >= {min_weight} recipes{exclude}.
community: Louvain on the edges with npmi > 0 (weighted by npmi), 0 = largest; -1 / NaN = not in the graph.
share_<region>: share of the region's recipes (with mapped ingredients) that use the ingredient.
Ingredient sets per recipe: ri.groupby("recipe_id")["name"].agg(set)
"""


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def _json_tuple(text: object) -> tuple:
    try:
        value = json.loads(text) if isinstance(text, str) and text else []
    except ValueError:
        return ()
    return tuple(str(v) for v in value) if isinstance(value, list) else ()


def recipe_ingredient_table(conn: sqlite3.Connection) -> pd.DataFrame:
    t = time.time()
    ri = pd.read_sql_query("SELECT recipe_id, pos, name, amount, unit FROM recipe_ingredients "
                           "ORDER BY recipe_id, pos", conn)
    ri["name"] = ri["name"].astype("category")
    ri["unit"] = ri["unit"].fillna("").astype("category")
    ri["recipe_id"] = ri["recipe_id"].astype("int64")
    ri["pos"] = ri["pos"].astype("int32")
    log.info("%s ingredient rows (%.0f s)", f"{len(ri):,}", time.time() - t)
    return ri


def recipe_table(conn: sqlite3.Connection, ri: pd.DataFrame) -> pd.DataFrame:
    """Every recipe: metadata, n_ingredients (distinct names), pending (lines not mapped yet), diet (from
    classify.recipe_diets, NaN without mapped ingredients) and allergens (tuple, in classify.ALLERGENS order)."""
    t = time.time()
    recipes = pd.read_sql_query(
        "SELECT id, name, url, domain, site_country AS country, site_region AS region, language, cuisine, "
        "category, keywords, prep_time_min, cook_time_min, total_time_min, recipe_yield, rating_value, "
        "rating_count, date_published FROM recipes ORDER BY id", conn, index_col="id")
    for column in ("cuisine", "category", "keywords"):
        recipes[column] = recipes[column].map(_json_tuple)
    for column in ("domain", "country", "region", "language"):
        recipes[column] = recipes[column].astype("category")
    for column in ("prep_time_min", "cook_time_min", "total_time_min", "rating_count"):
        recipes[column] = recipes[column].astype("Int64")
    recipes["n_ingredients"] = ri.groupby("recipe_id")["name"].nunique().reindex(recipes.index, fill_value=0)
    if schema.has_table(conn, "recipe_ingredients_state"):
        recipes["pending"] = recipes.index.map(dict(conn.execute(
            "SELECT recipe_id, pending FROM recipe_ingredients_state"))).astype("Int64")
    else:  # the final database has no state table: everything is mapped there
        recipes["pending"] = pd.array([0] * len(recipes), dtype="Int64")
    diets = classify.recipe_diets(conn)
    recipes["diet"] = pd.Categorical(recipes.index.map(diets), categories=classify.DIETS)
    allergens = classify.recipe_allergens(conn)
    recipes["allergens"] = [tuple(a for a in classify.ALLERGENS if a in allergens.get(id, ()))
                            for id in recipes.index]
    log.info("%s recipes (%.0f s)", f"{len(recipes):,}", time.time() - t)
    return recipes


def ingredient_table(conn: sqlite3.Connection, ri: pd.DataFrame, recipes: pd.DataFrame) -> pd.DataFrame:
    """One row per name: recipes (using it), share (of the recipes with mapped ingredients), domains (sites
    using it: few = maybe one site's quirk), top_unit with its share of the lines and the median amount in it,
    aliases (names merged into it by `names`), diet / food_group / allergens (tuple) / one bool per allergen
    (NaN before `classify`), share_<region> per site_region."""
    t = time.time()
    used = ri[["recipe_id", "name"]].drop_duplicates()
    total = used["recipe_id"].nunique()
    counts = used.groupby("name", observed=True).size()
    df = pd.DataFrame({"recipes": counts, "share": counts / total})
    df.index = df.index.astype(str)
    df.index.name = "name"

    used = used.assign(domain=used["recipe_id"].map(recipes["domain"]),
                       region=used["recipe_id"].map(recipes["region"]))
    df["domains"] = used.groupby("name", observed=True)["domain"].nunique().set_axis(df.index)

    lines = ri.groupby(["name", "unit"], observed=True).size().rename("n").reset_index()
    lines["share"] = lines["n"] / lines.groupby("name", observed=True)["n"].transform("sum")
    top = lines.sort_values("n", ascending=False, kind="stable").drop_duplicates("name").set_index("name")
    top.index = top.index.astype(str)
    df["top_unit"] = top["unit"].astype(str).reindex(df.index)
    df["top_unit_share"] = top["share"].reindex(df.index)
    in_top = ri[ri["unit"].astype(str).values == df["top_unit"].reindex(ri["name"].astype(str)).values]
    median = in_top.groupby("name", observed=True)["amount"].median()
    median.index = median.index.astype(str)
    df["median_amount"] = median.reindex(df.index)

    aliases: dict[str, list[str]] = {}
    merged = (conn.execute("SELECT name, canonical FROM ingredient_names WHERE name <> canonical ORDER BY name")
              if schema.has_table(conn, "ingredient_names") else [])  # not in the final database
    for name, canonical in merged:
        aliases.setdefault(canonical, []).append(name)
    df["aliases"] = [tuple(aliases.get(n, ())) for n in df.index]

    known = classify.info(conn)
    df["diet"] = pd.Categorical([known[n][0] if n in known else None for n in df.index], categories=classify.DIETS)
    df["food_group"] = pd.Categorical([known[n][1] if n in known else None for n in df.index],
                                      categories=classify.FOOD_GROUPS)
    df["allergens"] = [tuple(known[n][2]) if n in known else None for n in df.index]
    for a in classify.ALLERGENS:
        df[f"allergen_{a}"] = pd.array([a in known[n][2] if n in known else None for n in df.index],
                                       dtype="boolean")

    per_region = used.dropna(subset=["region"])
    region_totals = per_region.drop_duplicates("recipe_id").groupby("region", observed=True).size()
    by_region = per_region.groupby(["name", "region"], observed=True).size().unstack(fill_value=0)
    by_region.index = by_region.index.astype(str)
    for region, n in region_totals.sort_values(ascending=False).items():
        df[f"share_{_slug(region)}"] = (by_region[region].reindex(df.index, fill_value=0) / n
                                        if region in by_region else 0.0)
    log.info("%s ingredients (%.0f s)", f"{len(df):,}", time.time() - t)
    return df.sort_values(["recipes", "share"], ascending=False, kind="stable")


def add_graph_metrics(g: nx.Graph) -> list[set[str]]:
    """Sets degree, strength (summed weight), pagerank (by weight) and community on the nodes; returns the
    communities, largest first. Communities come from the edges with npmi > 0, weighted by npmi: weight alone
    puts salt and onion at the center of everything."""
    t = time.time()
    nx.set_node_attributes(g, dict(g.degree()), "degree")
    nx.set_node_attributes(g, dict(g.degree(weight="weight")), "strength")
    nx.set_node_attributes(g, nx.pagerank(g, weight="weight") if g.number_of_edges() else
                           {n: 1 / max(len(g), 1) for n in g}, "pagerank")
    positive = nx.Graph()
    positive.add_nodes_from(g)
    positive.add_weighted_edges_from((a, b, d["npmi"]) for a, b, d in g.edges(data=True) if d["npmi"] > 0)
    communities = sorted(nx.community.louvain_communities(positive, weight="weight", seed=LOUVAIN_SEED),
                         key=lambda c: (-len(c), min(c)))
    for i, members in enumerate(communities):
        for n in members:
            g.nodes[n]["community"] = i
    g.graph["communities"] = len(communities)
    log.info("graph metrics, %d communities (%.0f s)", len(communities), time.time() - t)
    return communities


def edge_table(g: nx.Graph) -> pd.DataFrame:
    edges = pd.DataFrame([(a, b, d["weight"], d["pmi"], d["npmi"]) for a, b, d in g.edges(data=True)],
                         columns=["a", "b", "weight", "pmi", "npmi"])
    names = sorted(g.nodes)
    edges["a"] = pd.Categorical(edges["a"], categories=names)
    edges["b"] = pd.Categorical(edges["b"], categories=names)
    edges["weight"] = edges["weight"].astype("int64")
    return edges.sort_values("weight", ascending=False, kind="stable", ignore_index=True)


def build(conn: sqlite3.Connection, opts: graph.GraphOptions) -> dict:
    ri = recipe_ingredient_table(conn)
    recipes = recipe_table(conn, ri)
    ingredients = ingredient_table(conn, ri, recipes)
    g = graph.build_graph(conn, opts)
    communities = add_graph_metrics(g)
    nodes = pd.DataFrame.from_dict({n: {k: d.get(k) for k in ("degree", "strength", "pagerank", "community")}
                                    for n, d in g.nodes(data=True)}, orient="index")
    ingredients["in_graph"] = ingredients.index.isin(nodes.index)
    for column in ("degree", "strength", "community"):
        ingredients[column] = (nodes[column].reindex(ingredients.index).astype("Int64") if len(nodes)
                               else pd.array([None] * len(ingredients), dtype="Int64"))
    ingredients["pagerank"] = nodes["pagerank"].reindex(ingredients.index) if len(nodes) else float("nan")
    meta = {k: v for k, v in g.graph.items() if k != "communities"}
    for df in (ingredients, recipes, ri):
        df.attrs.update(meta)
    return {"graph": g, "ingredients": ingredients, "edges": edge_table(g), "recipes": recipes,
            "recipe_ingredients": ri, "communities": communities}


def bare(g: nx.Graph) -> nx.Graph:
    """The nodes and edges of g without any attributes."""
    out = nx.Graph()
    out.add_nodes_from(g)
    out.add_edges_from(g.edges())
    return out


def write(data: dict, out: str | Path) -> None:
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    t = time.time()
    with open(out / "graph.pkl", "wb") as f:
        pickle.dump(bare(data["graph"]), f, protocol=pickle.HIGHEST_PROTOCOL)
    for name in ("ingredients", "edges", "recipes", "recipe_ingredients"):
        data[name].to_pickle(out / f"{name}.pkl")
    g = data["graph"].graph
    (out / "README.txt").write_text(README.format(
        created_at=g["created_at"], recipes=g["recipes"], min_recipes=g["min_recipes"], min_weight=g["min_weight"],
        exclude=f", without {g['exclude']}" if g.get("exclude") else ""), encoding="utf-8")
    size = sum(p.stat().st_size for p in out.glob("*.pkl")) / 1e6
    log.info("wrote %s (%.0f MB) in %.0f s", out, size, time.time() - t)


def summary(data: dict, top: int = 6) -> list[str]:
    ingredients, recipes = data["ingredients"], data["recipes"]
    out = [f"{len(ingredients):,} ingredients ({int(ingredients['in_graph'].sum()):,} in the graph), "
           f"{len(data['edges']):,} edges, {len(recipes):,} recipes, "
           f"{len(data['recipe_ingredients']):,} ingredient rows"]
    out += graph.summary(data["graph"], top)[1:]
    uses = ingredients["recipes"]
    for i, members in enumerate(data["communities"][:12]):
        names = sorted(members, key=lambda n: -uses.get(n, 0))
        out.append(f"community {i} ({len(members):,}): " + ", ".join(names[:top]))
    return out
