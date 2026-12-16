"""One transaction per observation. Discord delivery is independent of recording."""
import sqlite3
from dataclasses import dataclass
from pathlib import Path

from workbook import read_history


@dataclass(frozen=True)
class Status:
    online: bool
    title: str | None = None
    category: str | None = None
    viewers: int | None = None
    adult: bool | None = None
    avatar: str | None = None
    preview: str | None = None


def connect(path: Path | str):
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    db.executescript("""
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS streams (
            id INTEGER PRIMARY KEY,
            channel TEXT NOT NULL COLLATE NOCASE,
            started INTEGER NOT NULL,
            ended INTEGER CHECK(ended >= started),
            last_live INTEGER,
            first_offline INTEGER,
            misses INTEGER NOT NULL DEFAULT 0,
            title TEXT, category TEXT, adult INTEGER, avatar TEXT, preview TEXT,
            viewers INTEGER, peak INTEGER,
            viewer_total INTEGER NOT NULL DEFAULT 0,
            samples INTEGER NOT NULL DEFAULT 0,
            notes TEXT NOT NULL DEFAULT '',
            message_id TEXT,
            pending INTEGER NOT NULL DEFAULT 0,
            attempts INTEGER NOT NULL DEFAULT 0,
            retry_at INTEGER NOT NULL DEFAULT 0,
            UNIQUE(channel, started)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS one_active ON streams(channel) WHERE ended IS NULL;
        CREATE INDEX IF NOT EXISTS waiting ON streams(retry_at) WHERE pending=1;
        CREATE TABLE IF NOT EXISTS report (
            id INTEGER PRIMARY KEY CHECK(id=1),
            destination TEXT, message_id TEXT, published TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            retry_at INTEGER NOT NULL DEFAULT 0
        );
        INSERT OR IGNORE INTO report(id) VALUES(1);
    """)
    return db


def import_history(db, path):
    rows = read_history(path)  # Validate every row before writing any of them.
    before = db.total_changes
    with db:
        db.executemany("""
            INSERT INTO streams(channel,started,ended,notes)
            VALUES(?,?,?,'Imported UTC times')
            ON CONFLICT(channel,started) DO NOTHING
        """, rows)
    return db.total_changes - before


def completed(db):
    return db.execute("""
        SELECT channel, started, ended, title, category, peak,
               1.0 * viewer_total / NULLIF(samples, 0) AS average, notes
        FROM streams WHERE ended IS NOT NULL ORDER BY started DESC, id DESC
    """).fetchall()


def note(text, message):
    if message in text:
        return text
    return (text + ". " if text else "") + message


def observe(db, channel, status, now, interval, confirmations, known_offline=False):
    """Only call with a validated Picarto response. Timestamps are Unix seconds."""
    with db:
        row = db.execute("SELECT * FROM streams WHERE channel=? AND ended IS NULL",
                         (channel,)).fetchone()
        if not row:
            if not status.online:
                return
            notes = "" if known_offline else "Already live at first check"
            db.execute("""
                INSERT INTO streams(channel, started, last_live, notes, pending)
                VALUES(?,?,?,?,1)
            """, (channel, now, now, notes))
            row = db.execute("SELECT * FROM streams WHERE channel=? AND ended IS NULL",
                             (channel,)).fetchone()
            event = "live"
        else:
            event = None

        # A lengthy outage can otherwise add hours to a stream that ended earlier.
        gap = now - row["last_live"] > 3 * interval
        notes = row["notes"]
        if status.online:
            if gap:
                notes = note(notes, "Gap between live checks")
            v = status.viewers
            peak = row["peak"]
            if v is not None:
                peak = max(peak or 0, v)
            db.execute("""
                UPDATE streams SET last_live=?, first_offline=NULL, misses=0,
                    title=COALESCE(?, title), category=COALESCE(?, category),
                    adult=COALESCE(?, adult), avatar=COALESCE(?, avatar),
                    preview=COALESCE(?, preview), viewers=?, peak=?,
                    viewer_total=viewer_total+?, samples=samples+?, notes=?
                WHERE id=?
            """, (now, status.title, status.category, status.adult, status.avatar,
                  status.preview, v, peak, v or 0, int(v is not None), notes, row["id"]))
            return event

        # Record the first valid offline result. A second check confirms it,
        # without adding the confirmation delay to the duration.
        first = row["first_offline"] if row["first_offline"] is not None else now
        if row["misses"] + 1 < confirmations:
            db.execute("UPDATE streams SET first_offline=?, misses=misses+1 WHERE id=?",
                       (first, row["id"]))
            return
        if first - row["last_live"] > 3 * interval:
            first = row["last_live"] + interval
            notes = note(notes, "End estimated after a gap in checks")
        db.execute("""
            UPDATE streams SET ended=?, notes=?, pending=1, attempts=0, retry_at=0,
                first_offline=NULL, misses=0 WHERE id=?
        """, (max(first, row["started"]), notes, row["id"]))
        return "ended"
