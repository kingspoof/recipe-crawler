"""The schema of recipes.db (the working database), in one place.

`SCHEMA` is the whole layout, written as it is now: a new database gets it in one transaction and is stamped
`BASELINE` in `PRAGMA user_version`. The history before that is gone on purpose; a database that is older
(version 1-5, or unversioned with tables) is refused: open it once with commit 44e76d8 first.

(recipes.db files from before this layout also have the notebooks' columns `ingredients_processed`,
`ingredients_clean` and `recipes_ingredients_processed` on `recipes`; nothing reads them, and `finalize` leaves
them out.)

- A database newer than this code is refused for writing (an old checkout must not touch a migrated DB).
- Read-only commands never migrate (see DB(readonly=True)).
- To change the schema after the baseline: append a Migration to MIGRATIONS (version BASELINE + 1, ...) and
  change SCHEMA to the result, so new and migrated databases end up the same. Each migration runs in its own
  BEGIN IMMEDIATE transaction together with the version bump, so a crash leaves the old or the new version.
  Migrations marked `backup` get a full backup first (`recipe-crawler backup --full`), if there is data
  (`backup` can be a function: only when this database has what the migration deletes).
  Every migration must be idempotent (check before it adds a column, table or index).
"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass
from typing import Callable

log = logging.getLogger("schema")

BASELINE = 6

# Also the template `map --full` copies for its rebuilt table.
RECIPE_INGREDIENTS = """
CREATE TABLE IF NOT EXISTS recipe_ingredients (
    recipe_id INTEGER NOT NULL,  -- recipes.id
    pos INTEGER NOT NULL,        -- position of the line in the recipe
    line_id INTEGER NOT NULL,    -- ingredient_lines.id
    name TEXT NOT NULL,
    amount REAL,
    unit TEXT
)
"""

SCHEMA = f"""
-- crawl state
CREATE TABLE urls (
    url         TEXT PRIMARY KEY,
    domain      TEXT NOT NULL,
    -- pending | done | no_recipe | error | failed | blocked | gone
    status      TEXT NOT NULL DEFAULT 'pending',
    attempts    INTEGER NOT NULL DEFAULT 0,
    http_status INTEGER,
    error       TEXT,
    updated_at  REAL
);
CREATE INDEX urls_domain_status ON urls(domain, status);

CREATE TABLE domains (
    domain        TEXT PRIMARY KEY,
    discovered_at REAL,
    sitemaps_read INTEGER,
    urls_found    INTEGER,
    incomplete_discoveries INTEGER NOT NULL DEFAULT 0
);

-- the recipes
CREATE TABLE recipes (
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
    crawled_at     REAL NOT NULL,
    detected_language TEXT         -- langdetect on the text, 'und' = undecidable, NULL = not done yet
);
CREATE INDEX recipes_domain ON recipes(domain);

-- ingredient processing (Gemini)
CREATE TABLE ingredient_lines (
    id INTEGER PRIMARY KEY,
    line TEXT NOT NULL UNIQUE,
    n INTEGER NOT NULL,
    status INTEGER NOT NULL DEFAULT 0,
    items TEXT,
    model TEXT,
    done_at REAL,
    original TEXT
);
CREATE INDEX ingredient_lines_todo ON ingredient_lines(status, n DESC);

CREATE TABLE ingredient_names (
    name TEXT PRIMARY KEY,
    canonical TEXT NOT NULL
);

CREATE TABLE recipe_ingredients_state (
    recipe_id INTEGER PRIMARY KEY,  -- recipes.id
    mapped_at REAL NOT NULL,
    pending INTEGER NOT NULL        -- lines of the recipe that were not done yet when it was mapped
);

{RECIPE_INGREDIENTS};
CREATE INDEX recipe_ingredients_recipe ON recipe_ingredients(recipe_id);
CREATE INDEX recipe_ingredients_name ON recipe_ingredients(name);

CREATE TABLE ingredient_info (
    name       TEXT PRIMARY KEY,  -- recipe_ingredients.name (canonical)
    diet       TEXT NOT NULL,     -- vegan | vegetarian | pescatarian | meat | unknown
    food_group TEXT NOT NULL,     -- classify.FOOD_GROUPS
    allergens  TEXT NOT NULL,     -- JSON list of classify.ALLERGENS (the 14 EU allergens), [] = none
    model      TEXT,
    done_at    REAL
);

-- site discovery (`scout`)
-- External hosts linked from crawled pages, counted once per page (written in batches during `crawl`).
CREATE TABLE candidate_links (
    host        TEXT NOT NULL,     -- as seen in the link, lowercase
    from_domain TEXT NOT NULL,     -- the configured site whose page linked to it
    pages       INTEGER NOT NULL,  -- pages of from_domain that link to host
    first_seen  REAL,
    last_seen   REAL,
    PRIMARY KEY (host, from_domain)
) WITHOUT ROWID;

CREATE TABLE site_candidates (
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
)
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


@dataclass(frozen=True)
class Migration:
    version: int
    description: str
    apply: Callable[[sqlite3.Connection], None]
    # take a full backup first (if the database has data); a function decides per database
    backup: bool | Callable[[sqlite3.Connection], bool] = True

    def needs_backup(self, conn: sqlite3.Connection) -> bool:
        return self.backup(conn) if callable(self.backup) else self.backup


MIGRATIONS: list[Migration] = []  # version BASELINE + 1, BASELINE + 2, ...
CURRENT = BASELINE + len(MIGRATIONS)


def version(conn: sqlite3.Connection) -> int:
    return conn.execute("PRAGMA user_version").fetchone()[0]


def check_not_newer(conn: sqlite3.Connection, where: str = "the database") -> int:
    v = version(conn)
    if v > CURRENT:
        raise SchemaTooNew(f"{where} is at schema version {v}, this code only knows {CURRENT}: update the code "
                           "(git pull) instead of running an old version against a migrated database.")
    return v


def needs_migration(conn: sqlite3.Connection) -> bool:
    return check_not_newer(conn) < CURRENT


def has_data(conn: sqlite3.Connection) -> bool:
    return any(has_table(conn, t) and conn.execute(f"SELECT 1 FROM {t} LIMIT 1").fetchone()
               for t in ("recipes", "ingredient_lines", "urls"))


def _has_tables(conn: sqlite3.Connection) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'").fetchone() is not None


def migrate(conn: sqlite3.Connection, backup: Callable[[], object] | None = None) -> int:
    """Brings the database to CURRENT: a new one gets SCHEMA, an existing one the migrations after its version.
    `backup` is called once before the first migration that needs one; without it, such a migration is refused.
    Returns the number of steps applied."""
    from .db import transaction

    v = check_not_newer(conn)
    if v == CURRENT:
        return 0
    steps = 0
    if v < BASELINE:
        if v or _has_tables(conn):
            raise SystemExit(f"The database is at schema version {v} (this code starts at {BASELINE}): open it "
                             "once with commit 44e76d8 (`git checkout 44e76d8`) to migrate it, then come back.")
        with transaction(conn):
            for stmt in statements(SCHEMA):
                conn.execute(stmt)
            conn.execute(f"PRAGMA user_version = {BASELINE}")
        log.info("created the schema (version %d)", BASELINE)
        v, steps = BASELINE, 1
    todo = MIGRATIONS[v - BASELINE:]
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
    return steps + len(todo)
