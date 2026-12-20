"""The final database: one file with only the tables the finished dataset needs.

`finalize OUT.db` copies from the working database (read only) into a new file:
- recipes: metadata of every recipe; list fields are JSON text, `raw` and the notebook leftovers are left out.
- recipe_ingredients: recipe_id, pos, line_id, name, amount, unit (a line can give several rows for one pos).
- ingredient_lines: every distinct ingredient line with the original text and what Gemini made of it (items).
- ingredient_info: diet, food group and allergens per ingredient name.
Crawl state (urls, domains, scout tables) and the intermediate ingredient_names / recipe_ingredients_state stay
behind in the working database.
"""

from __future__ import annotations

import logging
import shutil
import sqlite3
import time
from pathlib import Path

from . import schema

log = logging.getLogger("finalize")

FINAL_SCHEMA = """
CREATE TABLE recipes (
    id             INTEGER PRIMARY KEY,
    url            TEXT NOT NULL UNIQUE,
    domain         TEXT NOT NULL,
    site_country   TEXT,           -- ISO code of the cuisine the site covers ('' = international / unknown)
    site_region    TEXT,
    language       TEXT,           -- the site's configured language (or the page's label on multilingual sites)
    detected_language TEXT,        -- langdetect on the text, 'und' = undecidable
    name           TEXT NOT NULL,
    description    TEXT,
    ingredients    TEXT NOT NULL,  -- JSON list of strings
    instructions   TEXT NOT NULL,  -- JSON list of strings
    cuisine        TEXT,           -- JSON list
    category       TEXT,           -- JSON list
    keywords       TEXT,           -- JSON list
    prep_time_min  INTEGER,
    cook_time_min  INTEGER,
    total_time_min INTEGER,
    recipe_yield   TEXT,
    image          TEXT,
    author         TEXT,
    date_published TEXT,
    rating_value   REAL,
    rating_count   INTEGER,
    nutrition      TEXT,           -- JSON object
    crawled_at     REAL NOT NULL
);

CREATE TABLE ingredient_lines (
    id       INTEGER PRIMARY KEY,
    line     TEXT NOT NULL UNIQUE,  -- the line as normalised for Gemini
    original TEXT,                  -- the line as it appears in the recipes
    n        INTEGER NOT NULL,      -- recipes using it
    status   INTEGER NOT NULL,      -- 1 = done, -1 = failed, -2 = too long (skipped)
    items    TEXT,                  -- JSON: what Gemini made of the line
    model    TEXT,
    done_at  REAL
);

CREATE TABLE recipe_ingredients (
    recipe_id INTEGER NOT NULL REFERENCES recipes(id),
    pos       INTEGER NOT NULL,                          -- position of the line in the recipe
    line_id   INTEGER NOT NULL REFERENCES ingredient_lines(id),
    name      TEXT NOT NULL,                             -- canonical English name, key of ingredient_info
    amount    REAL,
    unit      TEXT
);

CREATE TABLE ingredient_info (
    name       TEXT PRIMARY KEY,  -- recipe_ingredients.name
    diet       TEXT NOT NULL,     -- vegan | vegetarian | pescatarian | meat | unknown
    food_group TEXT NOT NULL,
    allergens  TEXT NOT NULL,     -- JSON list of the 14 EU allergens, [] = none
    model      TEXT,
    done_at    REAL
);
"""

INDEXES = """
CREATE INDEX recipes_domain ON recipes(domain);
CREATE INDEX recipes_country ON recipes(site_country);
CREATE INDEX recipe_ingredients_recipe ON recipe_ingredients(recipe_id);
CREATE INDEX recipe_ingredients_name ON recipe_ingredients(name);
"""

COPY = {
    "recipes": "id, url, domain, site_country, site_region, language, detected_language, name, description, "
               "ingredients, instructions, cuisine, category, keywords, prep_time_min, cook_time_min, "
               "total_time_min, recipe_yield, image, author, date_published, rating_value, rating_count, "
               "nutrition, crawled_at",
    "ingredient_lines": "id, line, original, n, status, items, model, done_at",
    "recipe_ingredients": "recipe_id, pos, line_id, name, amount, unit",
    "ingredient_info": "name, diet, food_group, allergens, model, done_at",
}


def build(source: Path, out: Path) -> dict[str, int]:
    """Writes `out` (must not exist) from `source`; returns the row count per table."""
    if out.exists():
        raise SystemExit(f"{out} already exists: delete it or choose another name.")
    source = Path(source).resolve()
    free = shutil.disk_usage(out.resolve().parent).free
    if free < 0.6 * source.stat().st_size:  # the copy is roughly half the size of the source
        raise SystemExit(f"Only {free / 1e9:.1f} GB free next to {out}: need about "
                         f"{0.6 * source.stat().st_size / 1e9:.1f} GB.")
    out.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(out, isolation_level=None, uri=True)
    try:
        conn.execute("PRAGMA journal_mode=OFF")  # a half-written output is deleted, not recovered
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("ATTACH DATABASE ? AS src", (f"{source.as_uri()}?mode=ro",))
        for stmt in schema.statements(FINAL_SCHEMA):
            conn.execute(stmt)
        counts = {}
        conn.execute("BEGIN")  # one read snapshot of the source for all tables
        for table, columns in COPY.items():
            t = time.time()
            conn.execute(f"INSERT INTO main.{table}({columns}) SELECT {columns} FROM src.{table}")
            counts[table] = conn.execute(f"SELECT COUNT(*) FROM main.{table}").fetchone()[0]
            expected = conn.execute(f"SELECT COUNT(*) FROM src.{table}").fetchone()[0]
            if counts[table] != expected:
                raise RuntimeError(f"{table}: copied {counts[table]} of {expected} rows")
            log.info("%s: %s rows (%.0f s)", table, f"{counts[table]:,}", time.time() - t)
        conn.execute("COMMIT")
        for stmt in schema.statements(INDEXES):
            log.info(stmt.split(" ON ")[0].replace("CREATE INDEX ", "index "))
            conn.execute(stmt)
        problems = check(conn)
        if problems:
            raise RuntimeError("; ".join(problems))
        conn.execute(f"PRAGMA user_version = {schema.CURRENT}")  # readable by the commands as any database
        conn.execute("DETACH DATABASE src")
        return counts
    except BaseException:
        conn.close()
        out.unlink(missing_ok=True)
        raise
    finally:
        conn.close()


def check(conn: sqlite3.Connection) -> list[str]:
    """What is inconsistent in the finished database (empty = fine)."""
    checks = {
        "recipe_ingredients without a recipe":
            "SELECT COUNT(*) FROM recipe_ingredients ri WHERE NOT EXISTS (SELECT 1 FROM recipes r WHERE r.id = ri.recipe_id)",
        "recipe_ingredients without a line":
            "SELECT COUNT(*) FROM recipe_ingredients ri WHERE NOT EXISTS (SELECT 1 FROM ingredient_lines l WHERE l.id = ri.line_id)",
        "ingredient names without ingredient_info":
            "SELECT COUNT(*) FROM (SELECT DISTINCT name FROM recipe_ingredients) x "
            "WHERE name NOT IN (SELECT name FROM ingredient_info)",
    }
    problems = [f"{n} {what}" for what, sql in checks.items() if (n := conn.execute(sql).fetchone()[0])]
    quick = conn.execute("PRAGMA quick_check").fetchone()[0]
    return problems + ([] if quick == "ok" else [f"quick_check: {quick}"])
