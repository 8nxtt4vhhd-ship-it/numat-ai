import json
from contextlib import closing
from pathlib import Path
import sqlite3


REPORT_DB = Path(__file__).resolve().parent / "data" / "production_manager_reports.sqlite3"
REPORT_FIELDS = {
    "ff1": "FF1 Comments",
    "ff2": "FF2 Comments",
    "ff3": "FF3 Comments",
    "below_target": "Was production below target?",
    "target_comments": "Comments on production versus target",
    "stall": "What time did issues occur and how long was production stalled?",
    "solution": "What was the solution to the problem?",
    "bag_changed": "Did you change a bag today?",
    "comments": "Any other comments",
}


def load_manager_report(day):
    if not REPORT_DB.exists():
        return {}
    with closing(sqlite3.connect(REPORT_DB)) as db:
        row = db.execute("SELECT answers FROM reports WHERE day = ?", (day,)).fetchone()
    return json.loads(row[0]) if row else {}


def save_manager_report(day, answers):
    REPORT_DB.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(REPORT_DB)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS reports (day TEXT PRIMARY KEY, answers TEXT NOT NULL)")
        db.execute("INSERT OR REPLACE INTO reports VALUES (?, ?)", (day, json.dumps(answers)))
