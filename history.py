"""Keep track of when each streamer goes live and how long they stream for."""

import sqlite3
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Status:
    # The only thing I need from Picarto every time is whether they're online. The rest can be missing, even when they're live.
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
    # One row per stream. Keep updating it until there's an end time. one_active stops me opening a second stream for the same channel.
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
    """)
    return db


def note(text, message):
    # Only mention gaps once, even if there were several during the stream.
    if message in text:
        return text
    return (text + ". " if text else "") + message


def observe(db, channel, status, now, interval, confirmations, known_offline=False):
    """Record one successful Picarto check. Timestamps are in Unix seconds."""
    with db:
        row = db.execute("SELECT * FROM streams WHERE channel=? AND ended IS NULL",
                         (channel,)).fetchone()
        if not row:
            if not status.online:
                return
            # If they're already live the first time I check, I've got no idea how long they've actually been streaming for.
            notes = "" if known_offline else "Already live at first check"
            # pending tells the watcher there's an alert to send. The stream still gets saved even if Discord is down.
            db.execute("""
                INSERT INTO streams(channel, started, last_live, notes, pending)
                VALUES(?,?,?,?,1)
            """, (channel, now, now, notes))
            row = db.execute("SELECT * FROM streams WHERE channel=? AND ended IS NULL",
                             (channel,)).fetchone()
            event = "live"
        else:
            event = None

        gap = now - row["last_live"] > 3 * interval
        notes = row["notes"]
        if status.online:
            # They could've stopped and started again during the gap. There's no way to tell, so just make a note of it.
            if gap:
                notes = note(notes, "Gap between live checks")
            v = status.viewers
            peak = row["peak"]
            # Zero viewers counts towards the average. A missing viewer count doesn't.
            if v is not None:
                peak = max(peak or 0, v)
            # If they're back before I can confirm they've gone offline, clear the misses and carry on with the same stream.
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

        # Say Picarto shows them as offline at 8:01 and confirms it at 8:02. I still want 8:01 as the end time.
        first = row["first_offline"] if row["first_offline"] is not None else now
        if row["misses"] + 1 < confirmations:
            db.execute("UPDATE streams SET first_offline=?, misses=misses+1 WHERE id=?",
                       (first, row["id"]))
            return
        # If the bot was down for hours, counting all of that as streaming time seems a bit much. Use one interval after the last live check.
        if first - row["last_live"] > 3 * interval:
            first = row["last_live"] + interval
            notes = note(notes, "End estimated after a gap in checks")
        # Keep the Discord message ID so I can update the original alert.
        db.execute("""
            UPDATE streams SET ended=?, notes=?, pending=1, attempts=0, retry_at=0,
                first_offline=NULL, misses=0 WHERE id=?
        """, (max(first, row["started"]), notes, row["id"]))
        return "ended"
