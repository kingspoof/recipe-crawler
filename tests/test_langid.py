import json

from recipe_crawler import langid
from recipe_crawler.db import DB

DE = ["200 g Mehl", "2 Eier", "1 Prise Salz und etwas Zucker"]
DE_STEPS = ["Das Mehl mit den Eiern und der Milch zu einem glatten Teig verrühren und kurz ruhen lassen."]


def test_detects_the_language_of_the_joined_lists():
    assert langid.detect_language(DE, DE_STEPS) == "de"


def test_short_or_empty_text_is_undetermined():
    assert langid.detect_language([], []) == langid.UNDETERMINED
    assert langid.detect_language(["1 egg"], None) == langid.UNDETERMINED


def test_backfill_fills_only_missing_and_is_resumable(tmp_path):
    db = DB(tmp_path / "r.db")
    for i, done in enumerate([None, None, "fr"]):
        db.conn.execute(
            "INSERT INTO recipes (url, domain, name, ingredients, instructions, crawled_at, detected_language) "
            "VALUES (?, 'x', 'n', ?, ?, 0, ?)", (f"u{i}", json.dumps(DE), json.dumps(DE_STEPS), done))
    assert langid.backfill(db.conn, limit=1) == 1
    assert langid.backfill(db.conn) == 1
    assert [r[0] for r in db.conn.execute("SELECT detected_language FROM recipes ORDER BY url")] == ["de", "de", "fr"]
    assert langid.backfill(db.conn) == 0
    db.close()
