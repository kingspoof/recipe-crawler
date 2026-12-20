"""Schema versions of recipes.db, in one place.

The version is stored in `PRAGMA user_version`. Each migration runs in its own BEGIN IMMEDIATE transaction
together with the version bump, so a crash leaves the database at the old or the new version, never between.

- A database newer than this code is refused for writing (an old checkout must not touch a migrated DB).
- Read-only commands never migrate (see DB(readonly=True)).
- Migrations marked `backup` get a full backup first (`recipe-crawler backup --full`), if there is data
  (`backup` can be a function: only when this database has what the migration deletes).
- Version 1 is the baseline: the layout the crawler and ingredient_processing.ipynb created, plus
  ingredient_lines.original. On the existing database it only adds what is missing, so nothing is reprocessed.

To change the schema: append a Migration with the next version. Never edit or reorder old ones.
Every migration must be idempotent (check before it adds: a column, a table, an index), so that it also
works on a database where the change was already made by hand or by an older checkout.
"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass
from typing import Callable

log = logging.getLogger("schema")

CRAWLER_TABLES = """
CREATE TABLE IF NOT EXISTS urls (
    url         TEXT PRIMARY KEY,
    domain      TEXT NOT NULL,
    -- pending | done | no_recipe | error | failed | blocked | gone
    status      TEXT NOT NULL DEFAULT 'pending',
    attempts    INTEGER NOT NULL DEFAULT 0,
    http_status INTEGER,
    error       TEXT,
    updated_at  REAL
);
CREATE INDEX IF NOT EXISTS urls_domain_status ON urls(domain, status);

CREATE TABLE IF NOT EXISTS domains (
    domain        TEXT PRIMARY KEY,
    discovered_at REAL,
    sitemaps_read INTEGER,
    urls_found    INTEGER
);

CREATE TABLE IF NOT EXISTS recipes (
    id             INTEGER PRIMARY KEY,  -- stable, referenced by recipe_ingredients.recipe_id
    url            TEXT NOT NULL UNIQUE,
    domain         TEXT NOT NULL,
    site_country   TEXT,
    site_region    TEXT,
    language       TEXT,           -- site's configured language (or the page's own label)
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
    raw            TEXT,           -- original JSON-LD node
    crawled_at     REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS recipes_domain ON recipes(domain);
"""


INGREDIENT_TABLES = """
CREATE TABLE IF NOT EXISTS ingredient_lines (
    id INTEGER PRIMARY KEY,
    line TEXT NOT NULL UNIQUE,
    n INTEGER NOT NULL,
    status INTEGER NOT NULL DEFAULT 0,
    items TEXT,
    model TEXT,
    done_at REAL
);
CREATE INDEX IF NOT EXISTS ingredient_lines_todo ON ingredient_lines(status, n DESC);

CREATE TABLE IF NOT EXISTS ingredient_names (
    name TEXT PRIMARY KEY,
    canonical TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS recipe_ingredients_state (
    recipe_id INTEGER PRIMARY KEY,  -- recipes.id
    mapped_at REAL NOT NULL,
    pending INTEGER NOT NULL        -- lines of the recipe that were not done yet when it was mapped
);
"""

RECIPE_INGREDIENTS = """
CREATE TABLE IF NOT EXISTS recipe_ingredients (
    recipe_id INTEGER NOT NULL,  -- recipes.id
    pos INTEGER NOT NULL,        -- position of the line in the recipe
    line_id INTEGER NOT NULL,    -- ingredient_lines.id
    name TEXT NOT NULL,
    amount REAL,
    unit TEXT
);
"""

# Site discovery (`scout`): new tables only, nothing existing changes.
SCOUT_TABLES = """
-- External hosts linked from crawled pages, counted once per page (written in batches during `crawl`).
CREATE TABLE IF NOT EXISTS candidate_links (
    host        TEXT NOT NULL,     -- as seen in the link, lowercase
    from_domain TEXT NOT NULL,     -- the configured site whose page linked to it
    pages       INTEGER NOT NULL,  -- pages of from_domain that link to host
    first_seen  REAL,
    last_seen   REAL,
    PRIMARY KEY (host, from_domain)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS site_candidates (
    domain       TEXT PRIMARY KEY,  -- host without "www."
    host         TEXT NOT NULL,     -- host to probe (and to put in config.toml)
    source       TEXT NOT NULL,     -- comma-separated: links, wdc
    seen_count   INTEGER NOT NULL DEFAULT 0,  -- crawled pages linking to it
    linked_sites INTEGER NOT NULL DEFAULT 0,  -- distinct crawled sites linking to it
    wdc_entities INTEGER,                     -- Recipe entities in Web Data Commons
    -- new | ok | links | blocked | no_recipes | unreachable | bad_data
    status       TEXT NOT NULL DEFAULT 'new',
    hit_rate     REAL,
    est_urls     INTEGER,
    language     TEXT,
    mode         TEXT,              -- sitemaps | links
    url_pattern  TEXT,              -- suggested, from the sample pages with recipes
    probed_at    REAL,
    notes        TEXT,
    added_at     REAL NOT NULL
);
"""


INGREDIENT_INFO = """
CREATE TABLE IF NOT EXISTS ingredient_info (
    name       TEXT PRIMARY KEY,  -- recipe_ingredients.name (canonical)
    diet       TEXT NOT NULL,     -- vegan | vegetarian | pescatarian | meat | unknown
    food_group TEXT NOT NULL,     -- classify.FOOD_GROUPS
    allergens  TEXT NOT NULL,     -- JSON list of classify.ALLERGENS (the 14 EU allergens), [] = none
    model      TEXT,
    done_at    REAL
);
"""


class SchemaTooNew(SystemExit):
    pass


def statements(script: str) -> list[str]:
    """The statements of a script (no triggers here, so splitting on ';' is safe). executescript() would
    COMMIT first, which breaks the one-transaction-per-migration rule."""
    return [s.strip() for s in script.split(";") if s.strip()]


def columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def has_table(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)).fetchone() is not None


def _v1_baseline(conn: sqlite3.Connection) -> None:
    for stmt in statements(CRAWLER_TABLES + INGREDIENT_TABLES + RECIPE_INGREDIENTS):
        conn.execute(stmt)
    if "original" not in columns(conn, "ingredient_lines"):
        conn.execute("ALTER TABLE ingredient_lines ADD COLUMN original TEXT")  # schema only, instant on 2M rows
        log.info("migration: added ingredient_lines.original")
    # Created only if recipe_ingredients has no index on these columns yet (map --full names them differently).
    for column in ("recipe_id", "name"):
        if not _has_index_on(conn, "recipe_ingredients", column):
            conn.execute(f"CREATE INDEX recipe_ingredients_{column.split('_')[0]} ON recipe_ingredients({column})")


def _has_index_on(conn: sqlite3.Connection, table: str, column: str) -> bool:
    for _, name, *_ in conn.execute(f"PRAGMA index_list({table})"):
        if [r[2] for r in conn.execute(f"PRAGMA index_info({name})")] == [column]:
            return True
    return False


def _v2_incomplete_discoveries(conn: sqlite3.Connection) -> None:
    # schema only (no table rewrite), instant on the real database: no backup needed
    if "incomplete_discoveries" not in columns(conn, "domains"):
        conn.execute("ALTER TABLE domains ADD COLUMN incomplete_discoveries INTEGER NOT NULL DEFAULT 0")


def _v3_scout_tables(conn: sqlite3.Connection) -> None:
    # CREATE TABLE IF NOT EXISTS: idempotent, and new empty tables only, so no backup needed
    for stmt in statements(SCOUT_TABLES):
        conn.execute(stmt)


def _v5_drop_legacy_ingredients(conn: sqlite3.Connection) -> None:
    # `ingredients` was written by ingredient_splitting.ipynb (one row per line, never translated) and is
    # replaced by ingredient_lines + recipe_ingredients. Deletes data: full backup first.
    conn.execute("DROP TABLE IF EXISTS ingredients")


def _v4_ingredient_info(conn: sqlite3.Connection) -> None:
    # a new empty table: idempotent, no backup needed
    for stmt in statements(INGREDIENT_INFO):
        conn.execute(stmt)


def _v6_detected_language(conn: sqlite3.Connection) -> None:
    # lang_processing.ipynb may have added the column already; it stored "lucien" for undetectable text
    if "detected_language" not in columns(conn, "recipes"):
        conn.execute("ALTER TABLE recipes ADD COLUMN detected_language TEXT")  # added by migration only; schema only, instant
        # 'und' = undetermined, NULL = not done yet
    else:
        conn.execute("UPDATE recipes SET detected_language = 'und' WHERE detected_language = 'lucien'")


def _v6_needs_backup(conn: sqlite3.Connection) -> bool:
    return "detected_language" in columns(conn, "recipes")  # only then does it rewrite data


@dataclass(frozen=True)
class Migration:
    version: int
    description: str
    apply: Callable[[sqlite3.Connection], None]
    # take a full backup first (if the database has data); a function decides per database
    backup: bool | Callable[[sqlite3.Connection], bool] = True

    def needs_backup(self, conn: sqlite3.Connection) -> bool:
        return self.backup(conn) if callable(self.backup) else self.backup


MIGRATIONS = [
    Migration(1, "baseline (crawler + ingredient tables, ingredient_lines.original)", _v1_baseline, backup=False),
    Migration(2, "domains.incomplete_discoveries", _v2_incomplete_discoveries, backup=False),
    Migration(3, "scout tables: candidate_links, site_candidates", _v3_scout_tables, backup=False),
    Migration(4, "ingredient_info (diet, food group, allergens per ingredient)", _v4_ingredient_info, backup=False),
    Migration(5, "drop the legacy notebook table `ingredients`", _v5_drop_legacy_ingredients,
              backup=lambda conn: has_table(conn, "ingredients")),
    Migration(6, "recipes.detected_language (langdetect on the text)", _v6_detected_language,
              backup=_v6_needs_backup),
]
CURRENT = len(MIGRATIONS)
assert [m.version for m in MIGRATIONS] == list(range(1, CURRENT + 1))


def version(conn: sqlite3.Connection) -> int:
    return conn.execute("PRAGMA user_version").fetchone()[0]


def check_not_newer(conn: sqlite3.Connection, where: str = "the database") -> int:
    v = version(conn)
    if v > CURRENT:
        raise SchemaTooNew(f"{where} is at schema version {v}, this code only knows {CURRENT}: update the code "
                           "(git pull) instead of running an old version against a migrated database.")
    return v


def pending(conn: sqlite3.Connection) -> list[Migration]:
    return MIGRATIONS[check_not_newer(conn):]


def has_data(conn: sqlite3.Connection) -> bool:
    return any(has_table(conn, t) and conn.execute(f"SELECT 1 FROM {t} LIMIT 1").fetchone()
               for t in ("recipes", "ingredient_lines", "urls"))


def migrate(conn: sqlite3.Connection, backup: Callable[[], object] | None = None) -> int:
    """Brings the database to CURRENT. `backup` is called once before the first migration that needs one;
    without it, such a migration is refused. Returns the number of migrations applied."""
    from .db import transaction

    todo = pending(conn)
    if not todo:
        return 0
    if any(m.needs_backup(conn) for m in todo) and has_data(conn):
        if backup is None:
            raise SystemExit(f"Schema migration to version {CURRENT} needs a full backup first: set [backup] dir "
                             "in config.toml (outside iCloud).")
        log.info("full backup before migrating to schema version %d", CURRENT)
        backup()
    for m in todo:
        with transaction(conn):
            m.apply(conn)
            conn.execute(f"PRAGMA user_version = {m.version}")
        log.info("schema version %d: %s", m.version, m.description)
    return len(todo)
