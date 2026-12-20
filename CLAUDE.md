# recipe-crawler

Polite crawler for schema.org recipes, plus an ingredient pipeline (Gemini) and a research dataset on top.
`README.md` has the details per command; this file is what to know before changing things.

## Commands

    uv run pytest -q                      # all tests, ~5 s
    uv run recipe-crawler <command>       # crawl, lines, process, map, names, classify, langs, graph, dataset, finalize, ...

Pipeline order after crawling: `lines` -> `process` (Gemini) -> `map` -> `names` -> `classify` -> `langs`.
Then `dataset OUT` (pickles) and `finalize OUT.db` (the database for others).

## Databases

- `data.nosync/recipes.db` is the **working database** (~10 GB): crawl queue (`urls`, ~9M pending), `raw` JSON-LD,
  scout tables, intermediate ingredient tables. Never copy it with `cp` while something runs, never `VACUUM` or
  `DROP COLUMN` on it (see "Database safety" in the README). The disk is almost full (~13 GB free).
- `data.nosync/final.db` is only a **copy for study colleagues** (`finalize`): recipes (no `raw`),
  recipe_ingredients, ingredient_lines, ingredient_info. Delete it after handing it over; rebuild it with
  `finalize` when needed (it refuses an existing output).
- Schema: `schema.py` is one baseline `SCHEMA` (user_version 6). Change it by appending a `Migration` **and**
  updating `SCHEMA` so new and migrated databases match. Databases below version 6 are refused.
- The live `recipes.db` still has three unused notebook columns on `recipes` (`ingredients_processed`,
  `ingredients_clean`, `recipes_ingredients_processed`); new databases don't.

## Where location and language come from

- `site_country` / `site_region` are **per site**, copied from `config.toml` when a recipe is saved. `country` is the
  cuisine the site covers, not where it is registered. Region follows from the country (`scout.COUNTRY_REGION`).
- A domain covering several countries uses `country_by_path` (cookpad.com: `/id/`, `/vn/`, ...); `Site.location(url)`.
- Empty country on purpose: kitchenstories.com, whats4eats.com, internationalcuisine.com, afrifoodnetwork.com,
  plantbasedarab.com, goya.com.
- `language` is the site's configured language (the page's own label only on sites with `language = ""`);
  `detected_language` is langdetect on the text, a cross-check only (`und` = undecidable).

## Conventions

- Match the surrounding code: short docstrings that say why, comments only where the reason is not obvious.
- Write commands open the database with `DB(path)` (migrates), read-only ones with `DB(path, readonly=True)`.
- One `crawl` / `process` / `map` / `lines` / `backup` per database at a time (lock files).
- Tests use tiny temporary databases; nothing in the tests touches `data.nosync/`.
- Work on a branch and open a PR straight into `main`.
