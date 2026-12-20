"""Language detection from the recipe text (ported from lang_processing.ipynb).

`recipes.language` is the site's configured language (or the page's own label on multilingual sites);
`recipes.detected_language` is what langdetect makes of the text, as a cross-check. UNDETERMINED ("und") means the
text was too short or langdetect could not decide.
"""

from __future__ import annotations

import json
import logging
import sqlite3

from langdetect import DetectorFactory, LangDetectException, detect

log = logging.getLogger(__name__)

DetectorFactory.seed = 0  # deterministic results

UNDETERMINED = "und"
MIN_CHARS = 20  # shorter text is mostly impossible to classify
BACKFILL_CHUNK = 1000


def detect_language(*parts: list[str] | str | None) -> str:
    """Primary language subtag of the joined text (lists of lines are joined with newlines), or "und"."""
    text = "\n".join(p if isinstance(p, str) else "\n".join(p or []) for p in parts if p).strip()
    if len(text) < MIN_CHARS:
        return UNDETERMINED
    try:
        return detect(text).split("-")[0].lower()
    except LangDetectException:
        return UNDETERMINED


def backfill(conn: sqlite3.Connection, limit: int | None = None) -> int:
    """Detect the language of every recipe without detected_language; returns how many were done.
    Resumable: each chunk is committed on its own."""
    done = 0
    while limit is None or done < limit:
        n = min(BACKFILL_CHUNK, limit - done) if limit is not None else BACKFILL_CHUNK
        rows = conn.execute(
            "SELECT id, ingredients, instructions FROM recipes WHERE detected_language IS NULL LIMIT ?", (n,)
        ).fetchall()
        if not rows:
            break
        updates = [(detect_language(json.loads(ing), json.loads(ins)), rid) for rid, ing, ins in rows]
        conn.executemany("UPDATE recipes SET detected_language = ? WHERE id = ?", updates)
        done += len(rows)
        log.info("detected the language of %d recipes", done)
    return done


def summary(conn: sqlite3.Connection) -> list[str]:
    total, todo, und, agree = conn.execute(
        """SELECT COUNT(*), SUM(detected_language IS NULL), SUM(detected_language = ?),
                  SUM(detected_language = language) FROM recipes""", (UNDETERMINED,)).fetchone()
    total, todo, und, agree = total or 0, todo or 0, und or 0, agree or 0
    known = total - todo
    out = [f"recipes: {total:,}, detected: {known:,}, to do: {todo:,}, undetermined: {und:,}",
           f"detected == language: {agree:,} of {known - und:,} determined"]
    out += [f"  {r[0] or '-':<6}{r[1]:>10,}" for r in conn.execute(
        "SELECT detected_language, COUNT(*) FROM recipes GROUP BY 1 ORDER BY 2 DESC LIMIT 15")]
    return out
