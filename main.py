"""Monitor Picarto, log sessions in SQLite and update Discord alerts.

Python 3.10+. Set CHANNEL_NAME and DISCORD_WEBHOOK_URL. Attach a Railway volume.
Set DASHBOARD_PASSWORD to enable the private website and CSV import.
Run with 'check' to verify settings without sending messages. Run with no
arguments to watch. Only the optional online dashboard needs Uvicorn.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import calendar
import csv
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import secrets
import signal
import sqlite3
import sys
import tempfile
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

ROOT = Path(__file__).resolve().parent
CHANNEL = re.compile(r"[A-Za-z0-9_-]{1,64}")
INTERVAL = 60
SPACING = 2.5  # Pace public API calls, including when many channels are configured.
EDGES = (0, 3, 6, 9, 18, 20, 22, 24)
UTC_FORMAT = "%Y-%m-%d %H:%M:%S UTC"


def utc(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).strftime(UTC_FORMAT)


def duration(seconds):
    h, remainder = divmod(seconds, 3600)
    m, s = divmod(remainder, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def log(line):
    print(f"{utc(time.time())} | {line}", flush=True)


def channel_names(value):
    names = {}
    for item in value.split(","):
        name = item.strip()
        if not CHANNEL.fullmatch(name):
            raise ValueError("Set CHANNEL_NAME to a Picarto username or comma-separated usernames.")
        names.setdefault(name.lower(), name)
    return list(names.values())


def webhook_url(raw, message_id=None, *, check=False):
    """Keep thread IDs when editing, and never include secrets in error messages."""
    try:
        url = urlsplit(raw.strip())
    except ValueError:
        raise ValueError("Check the Discord webhook address.") from None
    path = url.path.rstrip("/")
    if (url.scheme != "https" or not re.fullmatch(
            r"(?:(?:canary|ptb)\.)?discord(?:app)?\.com", url.netloc.lower())
            or not re.fullmatch(r"/api/(?:v[0-9]+/)?webhooks/[0-9]+/[A-Za-z0-9._-]+", path)):
        raise ValueError("Copy the full Discord webhook URL from your channel settings.")
    params = {}
    thread = parse_qs(url.query, keep_blank_values=True).get("thread_id", [])
    if thread and not re.fullmatch("[0-9]+", thread[0]):
        raise ValueError("The Discord thread ID should contain only digits.")
    if thread and not check:
        params["thread_id"] = thread[0]
    if message_id is not None:
        if not re.fullmatch("[0-9]{1,22}", str(message_id)):
            raise ValueError("Invalid saved Discord message ID.")
        path += "/messages/" + str(message_id)
    elif not check:
        params["wait"] = "true"
    return url._replace(path=path, query=urlencode(params), fragment="").geturl()


def destination(hook):
    # Only the destination ID and thread are used. Rotating a token is safe.
    if not hook:
        return None
    url = urlsplit(webhook_url(hook))
    return url.path.split("/")[-2] + "/" + parse_qs(url.query).get("thread_id", [""])[0]


def hooks_for(names, env):
    default = env.get("DISCORD_WEBHOOK_URL", "").strip()
    hooks = {}
    for name in names:
        key = "DISCORD_WEBHOOK_URL_" + name.upper()
        hook = env.get(key, default).strip()
        if hook:
            try:
                webhook_url(hook)
            except ValueError as exc:
                raise ValueError(f"{name} • {exc}") from None
        hooks[name] = hook
    return hooks


# The original pair of tables also works with an existing Picarto Tracker database.
SCHEMA = """
CREATE TABLE IF NOT EXISTS sessions (
    id INTEGER PRIMARY KEY,
    channel TEXT NOT NULL COLLATE NOCASE,
    started INTEGER NOT NULL, last_live INTEGER NOT NULL,
    first_offline INTEGER, ended INTEGER,
    late INTEGER NOT NULL DEFAULT 0, gap INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT 'Picarto', snapshot TEXT,
    message_id TEXT, pending INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0, retry_at INTEGER NOT NULL DEFAULT 0,
    peak INTEGER, destination TEXT,
    UNIQUE(channel, started),
    CHECK(last_live >= started AND (ended IS NULL OR ended >= last_live))
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live ON sessions(channel) WHERE ended IS NULL;
CREATE INDEX IF NOT EXISTS queue ON sessions(pending, retry_at);
CREATE TABLE IF NOT EXISTS checks (
    channel TEXT PRIMARY KEY COLLATE NOCASE, last_ok INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE VIEW IF NOT EXISTS streams AS
SELECT channel AS streamer, datetime(started,'unixepoch') AS started_utc,
       datetime(ended,'unixepoch') AS ended_utc,
       CASE WHEN NOT (late OR gap) THEN ended-started END AS duration_seconds,
       CASE WHEN gap THEN 'Monitoring gap' WHEN late THEN 'Joined live'
            WHEN ended IS NULL THEN 'Open' ELSE 'Complete' END AS coverage, source
FROM sessions;
"""


def connect(path):
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    columns = {r[1] for r in db.execute("PRAGMA table_info(sessions)")}
    with db:
        if "peak" not in columns:
            db.execute("ALTER TABLE sessions ADD COLUMN peak INTEGER")
        if "destination" not in columns:
            db.execute("ALTER TABLE sessions ADD COLUMN destination TEXT")
    return db


@contextmanager
def single_watcher(folder):
    with (folder / "tracker.lock").open("a+b") as lock:
        try:
            if os.name == "nt":
                import msvcrt
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise ValueError("Another watcher may already be using this data folder.") from None
        yield


def current(db, name):
    return db.execute("SELECT * FROM sessions WHERE channel=? AND ended IS NULL",
                      (name,)).fetchone()


def viewer_count(value):
    return (int(value) if type(value) in (int, str) and
            re.fullmatch("[0-9]{1,12}", str(value)) else None)


def seed(db, path):
    """Merge a CSV using the workbook's first three columns, with no alerts."""
    return merge_history(db, path.read_bytes())


def merge_history(db, data, *, latest=None):
    key = "csv/" + hashlib.sha256(data).hexdigest()
    if db.execute("SELECT 1 FROM metadata WHERE key=?", (key,)).fetchone():
        return 0
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    if not {"Streamer", "Started", "Ended"}.issubset(reader.fieldnames or []):
        raise ValueError("History CSV needs the headers Streamer, Started, Ended.")
    added = skipped = 0
    with db:
        for row in reader:
            name = (row["Streamer"] or "").strip()
            a, b = (row["Started"] or "").strip(), (row["Ended"] or "").strip()
            if not a and not b:
                continue
            if not b and (row.get("Recording") or "").startswith("Open"):
                skipped += 1
                continue
            try:
                if not CHANNEL.fullmatch(name):
                    raise ValueError
                start, end = (int(datetime.strptime(t, UTC_FORMAT)
                                  .replace(tzinfo=timezone.utc).timestamp()) for t in (a, b))
                if not 0 < start < end or (latest is not None and end > latest):
                    raise ValueError
            except (ValueError, OverflowError):
                raise ValueError(f"Invalid history row {reader.line_num}. Use YYYY-MM-DD HH:MM:SS UTC.") from None
            # A second export or an active tracker can have overlapping records.
            if db.execute("""SELECT 1 FROM sessions WHERE channel=? AND started<?
                             AND (ended IS NULL OR ended>?)""", (name, end, start)).fetchone():
                skipped += 1
                continue
            quality = row.get("Recording") or "Complete"
            if quality not in ("Complete", "Joined live", "Monitoring gap"):
                raise ValueError(f"Unknown recording status on history row {reader.line_num}.")
            status = dict(title=(row.get("Title") or "")[:800],
                          category=(row.get("Category") or "")[:250])
            db.execute("""INSERT INTO sessions
                          (channel,started,last_live,ended,late,gap,source,snapshot,peak)
                          VALUES(?,?,?,?,?,?,'CSV',?,?)""",
                       (name, start, end, end, int(quality == "Joined live"),
                        int(quality == "Monitoring gap"), json.dumps(status),
                        viewer_count(row.get("Peak Viewers"))))
            added += 1
        db.execute("INSERT INTO metadata VALUES(?,?)", (key, str(added)))
    log(f"Imported {added} sessions. Skipped {skipped} open or overlapping rows. No alerts sent.")
    return added


def adopt_state(db, name, path, now, hook):
    """Read the old state file once, if it exists. Leave it untouched."""
    if not path.is_file() or db.execute("SELECT 1 FROM checks WHERE channel=?", (name,)).fetchone():
        return False
    try:
        state = json.loads(path.read_text(encoding="utf-8-sig"))
        last = min(now, int(path.stat().st_mtime))
        if state.get("was_live") is not True:
            return False
        dt = datetime.fromisoformat(state["stream_start_dt"].replace("Z", "+00:00"))
        if dt.tzinfo is None or not 0 < dt.timestamp() <= now:
            raise ValueError
        start = int(dt.timestamp())
        snap = state.get("last_live_status")
        snap = snap if isinstance(snap, dict) else {}
        msg = str(state.get("discord_message_id") or "")
        msg = msg if re.fullmatch("[0-9]{1,22}", msg) else None
    except (ValueError, OSError, AttributeError, TypeError, KeyError, OverflowError):
        log(f"{name} | Ignored an invalid old state file.")
        return False
    if db.execute("SELECT 1 FROM sessions WHERE channel=? AND (ended IS NULL OR ended>=?)",
                  (name, start)).fetchone():
        return False
    with db:
        db.execute("""INSERT INTO sessions
                      (channel,started,last_live,snapshot,message_id,pending,source,peak,destination)
                      VALUES(?,?,?,?,?,?,'Old watcher',?,?)""",
                   (name, start, max(start, last), json.dumps(snap), msg,
                    int(bool(hook and not msg)), viewer_count(snap.get("viewers")), destination(hook)))
        db.execute("INSERT INTO checks VALUES(?,?)", (name, max(start, last)))
    log(f"{name} | Resumed the previous script's stream.")
    return True


def observe(db, name, status, now, hook="", gap_limit=300):
    """Store one successful check atomically. Discord can be down for the whole session."""
    online = status.get("online")
    if type(online) is not bool:
        raise ValueError("A valid online status is required.")
    route = destination(hook)
    with db:
        previous = db.execute("SELECT last_ok FROM checks WHERE channel=?", (name,)).fetchone()
        if previous and previous[0] >= now:
            return None  # Ignore a stale response or backwards clock jump.
        interrupted = not previous or now - previous[0] > gap_limit
        row = current(db, name)
        db.execute("""INSERT INTO checks VALUES(?,?) ON CONFLICT(channel)
                      DO UPDATE SET last_ok=excluded.last_ok""", (name, now))
        if online:
            count = viewer_count(status.get("viewers"))
            snapshot = json.dumps(status)
            if not row:
                db.execute("""INSERT INTO sessions
                              (channel,started,last_live,late,snapshot,pending,peak,destination)
                              VALUES(?,?,?,?,?,?,?,?)""",
                           (name, now, now, int(interrupted), snapshot, int(bool(hook)), count, route))
                return "live"
            peak = max((n for n in (row["peak"], count) if n is not None), default=None)
            gap = int(row["gap"] or now - row["last_live"] > gap_limit)
            db.execute("""UPDATE sessions SET last_live=?, snapshot=?, peak=?, gap=?,
                          first_offline=NULL WHERE id=?""", (now, snapshot, peak, gap, row["id"]))
            if row["first_offline"] is not None:
                return "resumed"
            if gap and not row["gap"]:
                return "gap"
        elif row and row["first_offline"] is None:
            db.execute("UPDATE sessions SET first_offline=?,gap=? WHERE id=?",
                       (now, int(row["gap"] or interrupted), row["id"]))
            return "confirming"
        elif row:
            # Confirm the first offline time, so the extra check adds no minutes.
            db.execute("""UPDATE sessions SET ended=first_offline, first_offline=NULL,
                          pending=?, attempts=0, retry_at=0, destination=coalesce(destination,?)
                          WHERE id=?""", (int(bool(hook)), route, row["id"]))
            return "ended"
    return None


class ServiceError(Exception):
    def __init__(self, code=0, retry=0, detail=None):
        self.code, self.retry, self.detail = code, retry, detail
        super().__init__(f"HTTP {code}" if code else "connection or response error")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def request(method, url, body=None):
    """Only call HTTPS endpoints made by the app. Don't log remote bodies or URLs."""
    agent = "PicartoTracker/4.0"
    if not url.startswith("https://api.picarto.tv/"):
        agent = "DiscordBot (https://docs.python.org/3/library/urllib.request.html, 4.0) " + agent
    headers = {"User-Agent": agent, "Accept": "application/json"}
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    try:
        req = Request(url, data, headers, method=method)
        with build_opener(NoRedirect()).open(req, timeout=12) as response:
            raw = response.read(2_000_001)
            if not raw or len(raw) > 2_000_000:
                raise ServiceError()
            return json.loads(raw)
    except HTTPError as exc:
        retry = exc.headers.get("Retry-After") if exc.headers else None
        detail = None
        try:
            obj = json.loads(exc.read(8192))
            if isinstance(obj, dict):
                detail = obj.get("code")
                retry = obj.get("retry_after") or retry
        except (OSError, HTTPException, ValueError, RecursionError):
            pass
        finally:
            exc.close()
        try:
            seconds = max(0, math.ceil(float(retry)))
        except (TypeError, ValueError, OverflowError):
            seconds = 0
        raise ServiceError(exc.code, seconds or (60 if exc.code == 429 else 0), detail) from None
    except (OSError, ValueError, HTTPException, RecursionError):
        raise ServiceError() from None


def picture(value):
    if isinstance(value, str) and re.fullmatch(r"https?://[^\s<>]{1,1010}", value):
        return value
    return None


def channel_status(name):
    raw = request("GET", "https://api.picarto.tv/api/v1/channel/name/" + name)
    flag = raw.get("online") if isinstance(raw, dict) else None
    if type(flag) not in (bool, int) or flag not in (0, 1):
        raise ServiceError()
    thumbs = raw.get("thumbnails")
    preview = None
    if isinstance(thumbs, dict):
        preview = next((picture(thumbs.get(k)) for k in ("web", "mobile", "thumbnail")
                        if picture(thumbs.get(k))), None)
    return dict(online=bool(flag), title=str(raw.get("title") or "Untitled stream")[:800],
                category=str(raw.get("category") or "Unknown")[:250],
                adult=raw.get("adult") in (True, 1, "1", "true"),
                avatar=picture(raw.get("avatar")), preview=preview,
                viewers=viewer_count(raw.get("viewers")))


def embed(row):
    name, start, end = row["channel"], row["started"], row["ended"]
    live = end is None
    snap = json.loads(row["snapshot"] or "{}")
    fields = []

    def field(label, value, inline=True):
        fields.append({"name": label, "value": str(value if value is not None else "Unknown")[:300],
                       "inline": inline})

    def stamp(t):
        return f"<t:{t}:F>\n{utc(t)}"

    field("Category", snap.get("category") or "Unknown")
    if live:
        field("Viewers", snap.get("viewers"))
        field("Adult", "Yes" if snap.get("adult") else "No")
    elif row["peak"] is not None:
        field("Peak viewers seen", row["peak"])
    field("First seen live" if row["late"] else "Started", stamp(start), False)
    if not live:
        field("First seen offline" if row["gap"] else "Ended", stamp(end), False)
        if not row["gap"]:
            field("Observed duration" if row["late"] else "Duration", duration(end - start), False)
    if row["gap"]:
        field("Monitoring gap", "Some checks were missed. Actual duration unknown.", False)
    elif row["late"]:
        field("Partial recording", "Already live when monitoring began.", False)
    result = {
        "title": name + (" is LIVE on Picarto" if live else " is no longer streaming"),
        "url": f"https://picarto.tv/{name}",
        "color": 0x138B71 if live else 0x58657E,
        "description": str(snap.get("title") or "Untitled stream")[:800],
        "fields": fields,
        "timestamp": datetime.fromtimestamp(start if live else end, timezone.utc).isoformat(),
        "footer": {"text": "Picarto stream alert • " + ("Live" if live else "Ended")},
    }
    if picture(snap.get("avatar")):
        result["thumbnail"] = {"url": snap["avatar"]}
    if live and picture(snap.get("preview")):
        result["image"] = {"url": snap["preview"]}
    return result


def deliver(hook, row):
    message = row["message_id"]
    payload = {"embeds": [embed(row)], "allowed_mentions": {"parse": []}}
    while True:
        try:
            result = request("PATCH" if message else "POST", webhook_url(hook, message), payload)
        except ServiceError as err:
            if message and err.code == 404 and err.detail == 10008:
                message = None  # The original message was deleted.
                continue
            if err.code == 400 and (
                    "image" in payload["embeds"][0] or "thumbnail" in payload["embeds"][0]):
                payload["embeds"][0].pop("image", None)
                payload["embeds"][0].pop("thumbnail", None)
                continue
            raise
        value = str(result.get("id", "")) if isinstance(result, dict) else ""
        if not re.fullmatch("[0-9]{1,22}", value):
            raise ServiceError()
        return value


def cooldown(db, key):
    row = db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
    return int(row[0]) if row else 0


def pause(db, key, until):
    db.execute("INSERT OR REPLACE INTO metadata VALUES(?,?)", (key, str(until)))


def next_alert(db, hooks, verified, now):
    """Never replay an old live alert until Picarto confirms the channel is still live."""
    if cooldown(db, "discord_resume") > now:
        return None
    routes = {name.lower(): hook for name, hook in hooks.items() if hook}
    for row in db.execute("""SELECT * FROM sessions WHERE pending=1 AND first_offline IS NULL
                             AND retry_at<=? ORDER BY (ended IS NULL) DESC,id""", (now,)):
        name = row["channel"].lower()
        hook = routes.get(name)
        if not hook or (row["ended"] is None and (
                name not in verified or now - row["last_live"] > gap_threshold(len(hooks)))):
            continue
        route = destination(hook)
        if row["destination"] and route != row["destination"]:
            continue  # Do not send past streams to a different Discord channel.
        if cooldown(db, "discord/" + route.split("/")[0]) <= now:
            return row, hook
    return None


async def send_one(db, row, hook):
    """Leave the queue intact if Discord is unavailable. Polls continue during delivery."""
    name = row["channel"]
    try:
        message = await asyncio.to_thread(deliver, hook, dict(row))
    except ServiceError as err:
        delay = max(err.retry, min(3600, 30 * 2 ** min(row["attempts"], 7)))
        if err.code in (401, 403, 404):
            delay = max(delay, 900)
        until = math.ceil(time.time()) + delay
        with db:
            # If the session ended during the call its new summary can be tried next.
            db.execute("""UPDATE sessions SET attempts=attempts+1,retry_at=?
                          WHERE id=? AND ended IS ?""", (until, row["id"], row["ended"]))
            if err.code == 429:
                pause(db, "discord_resume", until)
            elif err.code in (401, 403, 404):
                pause(db, "discord/" + destination(hook).split("/")[0], until)
        log(f"{name} | Discord {err}. Saved. Retry in {delay}s.")
    else:
        # A slow live post can finish after the end was observed. Queue its edit.
        with db:
            db.execute("""UPDATE sessions SET pending=CASE WHEN ended IS ? THEN 0 ELSE pending END,
                          message_id=?,attempts=0,retry_at=0 WHERE id=?""",
                       (row["ended"], message, row["id"]))
        log(f"{name} | Discord alert {'updated' if row['message_id'] else 'sent'}.")


async def discord_loop(db, hooks, verified, stop):
    while not stop.is_set():
        ready = next_alert(db, hooks, verified, int(time.time()))
        if ready:
            await send_one(db, *ready)
        await wait_or_stop(stop, 1 if ready else 2)


async def wait_or_stop(stop, seconds):
    try:
        await asyncio.wait_for(stop.wait(), timeout=max(0.01, seconds))
    except asyncio.TimeoutError:
        pass


CSV_COLUMNS = ["Streamer", "Started", "Ended", "Start Date", "End Date", "Start Hour",
               "Start Day", "Start Month", "Start Time", "Start Window", "End Time",
               "Duration", "Duration Seconds", "Time Zone", "Recording", "Peak Viewers",
               "Title", "Category", "Source"]


def label(row):
    if row["ended"] is None:
        if row["first_offline"] is not None:
            return "Open · checking end"
        return "Open · gap" if row["gap"] else "Open · joined live" if row["late"] else "Open"
    return "Monitoring gap" if row["gap"] else "Joined live" if row["late"] else "Complete"


def collect(db, names=(), errors=None, now=None):
    """Only include the fields needed by the private report."""
    now = int(time.time()) if now is None else now
    aliases = {n.lower(): n for n in names}
    rows, active = [], {}
    for row in db.execute("""SELECT channel,started,ended,late,gap,first_offline,
                             peak,snapshot,source FROM sessions ORDER BY started DESC,id DESC"""):
        name = aliases.setdefault(row["channel"].lower(), row["channel"])
        snap = json.loads(row["snapshot"] or "{}")
        rows.append([name, row["started"], row["ended"], label(row), row["peak"],
                     snap.get("title") or "", snap.get("category") or "", row["source"]])
        if row["ended"] is None:
            active[name] = "Confirming end" if row["first_offline"] else "Live"
    checks = {r[0].lower(): r[1] for r in db.execute("SELECT channel,last_ok FROM checks")}
    monitoring = []
    for name in names:
        last = checks.get(name.lower())
        state = active.get(name, "Offline" if last else "Waiting")
        if last and now - last > gap_threshold(len(names)):
            state = "Stale"
        monitoring.append([name, (errors or {}).get(name) or state, last])
    return dict(generated=now, names=list(aliases.values()), rows=rows, monitoring=monitoring,
                edges=EDGES, columns=CSV_COLUMNS)


def safe_cell(value):
    # Avoid Excel evaluating a stream title or channel name as a formula.
    if not isinstance(value, str):
        return value
    value = value.replace("\x00", "").encode("utf-8", "replace").decode()
    if value.lstrip().startswith(("=", "+", "-", "@", "＝", "＋", "－", "＠")):
        return "'" + value
    return value


def csv_bytes(data):
    out = io.StringIO(newline="")
    writer = csv.writer(out, quoting=csv.QUOTE_ALL)
    writer.writerow(CSV_COLUMNS)
    for name, a, b, quality, peak, title, category, source in data["rows"]:
        start = datetime.fromtimestamp(a, timezone.utc)
        end = utc(b) if b is not None else ""
        sec = b - a if quality == "Complete" else None
        window = next(f"{lo:02}:00–{hi:02}:00" for lo, hi in zip(EDGES, EDGES[1:])
                      if lo <= start.hour < hi)
        writer.writerow(map(safe_cell, [
            name, utc(a), end, utc(a)[:10], end[:10], start.hour, calendar.day_name[start.weekday()],
            calendar.month_name[start.month], utc(a)[11:19], window, end[11:19],
            duration(sec) if sec is not None else "", sec, "UTC", quality, peak, title, category, source
        ]))
    return out.getvalue().encode("utf-8-sig")


def render(data):
    # The only variable data in the document is JSON. Never interpolate into markup.
    content = json.dumps(data, separators=(",", ":"), ensure_ascii=True).replace("<", "\\u003c")
    return TEMPLATE.replace("/*DATA*/null", content).encode("utf-8")


def atomic_save(path, data):
    temp = tempfile.NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with temp:
            temp.write(data)
        os.replace(temp.name, path)
    finally:
        Path(temp.name).unlink(missing_ok=True)


def save_files(folder, data):
    success = True
    for filename, build in (("streams.csv", csv_bytes), ("StreamReport.html", render)):
        try:
            atomic_save(folder / filename, build(data))
        except OSError:
            success = False
            log(f"Could not update {filename}. Check disk space and close open copies. SQLite is current.")
    return success


MAX_UPLOAD = 1024 * 1024


async def receive_csv(receive):
    data = bytearray()
    while True:
        event = await receive()
        if event["type"] != "http.request":
            raise ValueError
        data.extend(event.get("body", b""))
        if len(data) > MAX_UPLOAD:
            raise OverflowError
        if not event.get("more_body"):
            return bytes(data)


async def import_csv(db, receive, headers, token, dirty):
    if (not secrets.compare_digest(headers.get(b"x-tracker-import", b""), token.encode())
            or headers.get(b"sec-fetch-site", b"same-origin") != b"same-origin"):
        return 403, b"Reload your dashboard and try again."
    if headers.get(b"content-type", b"").split(b";")[0].lower() != b"text/csv":
        return 415, b"Choose a CSV file."
    try:
        data = await asyncio.wait_for(receive_csv(receive), timeout=20)
        added = merge_history(db, data, latest=int(time.time()))
    except asyncio.TimeoutError:
        return 408, b"Upload timed out. Please try again."
    except OverflowError:
        return 413, b"Choose a CSV smaller than 1 MiB."
    except (ValueError, csv.Error):
        return 400, (b"Import cancelled. Use a UTF-8 CSV with Streamer, Started and Ended. "
                     b"Check that each finished stream is in the past and uses UTC timestamps.")
    except sqlite3.Error:
        return 503, b"Could not save the import. Check your volume and try again."
    if added and dirty is not None:
        dirty.set()
    return 200, f"Added {added} finished streams. No Discord alerts sent for imported rows.".encode()


def make_app(db, names, errors, password, dirty=None):
    """Authenticated report and append-only CSV import. Public liveness check."""
    expected = b"Basic " + base64.b64encode(("tracker:" + password).encode("utf-8"))
    token = secrets.token_urlsafe(32)

    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        path = scope["path"]
        status, body, mime = 200, b"", b"text/plain; charset=utf-8"
        headers = [(b"cache-control", b"private, no-store"), (b"x-content-type-options", b"nosniff"),
                   (b"x-frame-options", b"DENY"), (b"referrer-policy", b"no-referrer"),
                   (b"content-security-policy", b"default-src 'none'; script-src 'unsafe-inline'; "
                    b"style-src 'unsafe-inline'; img-src data:; connect-src 'self'; frame-ancestors 'none'; "
                    b"base-uri 'none'; form-action 'none'")]
        auth = dict(scope["headers"]).get(b"authorization", b"")
        upload = path == "/import" and scope["method"] == "POST"
        if scope["method"] not in ("GET", "HEAD") and not upload:
            status, body = 405, b"Method not allowed"
        elif path == "/healthz":
            body = b"OK"
        elif not secrets.compare_digest(auth, expected):
            status, body = 401, b"Sign in to view your streams."
            headers.append((b"www-authenticate", b'Basic realm="Picarto Tracker", charset="UTF-8"'))
        elif upload:
            status, body = await import_csv(db, receive, dict(scope["headers"]), token, dirty)
        elif path == "/":
            mime = b"text/html; charset=utf-8"
            data = collect(db, names, errors)
            data["uploadToken"] = token
            data["temporary"] = bool(os.getenv("RAILWAY_SERVICE_ID") and
                                     not os.getenv("RAILWAY_VOLUME_MOUNT_PATH"))
            body = render(data)
        elif path == "/streams.csv":
            mime = b"text/csv; charset=utf-8"
            body = csv_bytes(collect(db, names, errors))
            headers.append((b"content-disposition", b'attachment; filename="streams.csv"'))
        else:
            status, body = 404, b"Not found"
        headers += [(b"content-type", mime), (b"content-length", str(len(body)).encode())]
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": b"" if scope["method"] == "HEAD" else body})
    return app


def period(count):
    return max(INTERVAL, SPACING * count)


def gap_threshold(count):
    return max(300, math.ceil(2.5 * period(count)))


def dashboard(db, names, errors, dirty):
    password = os.getenv("DASHBOARD_PASSWORD")
    if not password:
        return None
    if len(password.strip()) < 16 or not password.isascii():
        raise ValueError("Choose a unique DASHBOARD_PASSWORD of 16+ ASCII characters.")
    try:
        import uvicorn
    except ImportError:
        raise ValueError("Install requirements.txt for the dashboard, or unset DASHBOARD_PASSWORD.") from None
    port = int(os.getenv("PORT") or "8000")
    if not 1 <= port <= 65535:
        raise ValueError("Choose a PORT from 1 to 65535.")
    host = "0.0.0.0" if os.getenv("PORT") else "127.0.0.1"
    log(f"Private dashboard on {host} port {port}. Use HTTPS on a host.")
    config = uvicorn.Config(make_app(db, names, errors, password, dirty), host=host, port=port,
                            workers=1, loop="asyncio", lifespan="off", access_log=False,
                            log_level="warning", ws="none", proxy_headers=False,
                            limit_concurrency=16, timeout_keep_alive=5)
    return uvicorn.Server(config)


async def poll_channels(db, hooks, verified, errors, dirty, stop):
    """Stagger requests and allow a slow channel to time out independently."""
    loop = asyncio.get_running_loop()
    lock = asyncio.Lock()
    next_slot = 0.0
    cycle = period(len(hooks))
    limit = gap_threshold(len(hooks))

    async def poll(name, hook):
        nonlocal next_slot
        while not stop.is_set():
            async with lock:
                while True:
                    if stop.is_set():
                        return
                    delay = max(next_slot - loop.time(), cooldown(db, "picarto_resume") - time.time())
                    if delay <= 0:
                        break
                    await wait_or_stop(stop, delay)
                started = loop.time()
                next_slot = started + SPACING
            delay = cycle
            try:
                status = await asyncio.to_thread(channel_status, name)
            except ServiceError as exc:
                # An API outage or a missing field is never an offline observation.
                verified.discard(name.lower())
                state = f"Check failed ({exc})"
                if state != errors.get(name):
                    log(f"{name} | Picarto {exc}. Last valid state preserved.")
                    dirty.set()
                errors[name] = state
                delay = max(delay, 900 if exc.code == 404 else 0,
                            loop.time() - started + exc.retry)
                if exc.code == 429:
                    with db:
                        pause(db, "picarto_resume", max(cooldown(db, "picarto_resume"),
                                                       math.ceil(time.time()) + exc.retry))
            else:
                now = int(time.time())
                event = observe(db, name, status, now, hook, limit)
                if errors.pop(name, None) or event:
                    log(f"{name} | {event or ('live' if status['online'] else 'offline')}")
                    dirty.set()
                if status["online"]:
                    verified.add(name.lower())
                else:
                    verified.discard(name.lower())
            await wait_or_stop(stop, started + delay - loop.time())

    await asyncio.gather(*(poll(name, hook) for name, hook in hooks.items()))


async def file_loop(db, folder, names, errors, dirty, stop):
    retry = 0
    while not stop.is_set():
        if dirty.is_set() or time.monotonic() >= retry:
            dirty.clear()
            data = collect(db, names, errors)
            ok = await asyncio.to_thread(save_files, folder, data)
            retry = time.monotonic() + (600 if ok else 60)
        await wait_or_stop(stop, 1)


async def watch(db, folder, hooks):
    names = list(hooks)
    stop, dirty = asyncio.Event(), asyncio.Event()
    verified, errors = set(), dict.fromkeys(names, "Waiting")
    server = dashboard(db, names, errors, dirty)
    loop = asyncio.get_running_loop()
    if sys.platform != "win32":
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
    for name, hook in hooks.items():
        path = folder / f"state_{name}.json"
        if not path.exists():
            path = ROOT / path.name
        adopt_state(db, name, path, int(time.time()), hook)
        if not hook:
            log(f"{name} | Discord disabled. Recording only.")
        elif db.execute("""SELECT 1 FROM sessions WHERE channel=? AND destination!=?
                           AND (ended IS NULL OR pending=1)""", (name, destination(hook))).fetchone():
            log(f"{name} | Old alerts belong to a different webhook. Those alerts are paused.")
    log(f"Watching {', '.join(names)} about every {period(len(names)):g}s. Data folder {folder}")
    tasks = [asyncio.create_task(poll_channels(db, hooks, verified, errors, dirty, stop)),
             asyncio.create_task(file_loop(db, folder, names, errors, dirty, stop))]
    if any(hooks.values()):
        tasks.append(asyncio.create_task(discord_loop(db, hooks, verified, stop)))
    if server:
        tasks.append(asyncio.create_task(server.serve()))
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        stop.set()
        if server:
            server.should_exit = True
        finished = await asyncio.gather(*tasks, return_exceptions=True)
        save_files(folder, collect(db, names, dict.fromkeys(names, "Stopped")))
        for result in finished:
            if isinstance(result, Exception):
                raise result
        log("Stopped. Open streams will resume on the next check.")


def check(hooks):
    """Read-only connection test. No SQLite changes and no Discord posts."""
    ok = True
    for index, (name, hook) in enumerate(hooks.items()):
        if index:
            time.sleep(SPACING)
        try:
            status = channel_status(name)
            log(f"{name} | Picarto is {'live' if status['online'] else 'offline'}.")
        except ServiceError as err:
            log(f"{name} | Picarto {err}.")
            ok = False
            if err.code == 429:
                break
    for hook in dict.fromkeys(hooks.values()):
        if not hook:
            log("No default webhook for one or more channels. Recording only.")
            continue
        try:
            resp = request("GET", webhook_url(hook, check=True))
            if not isinstance(resp, dict) or not resp.get("id"):
                raise ServiceError()
            log("Discord webhook recognised. No message sent.")
        except ServiceError as err:
            log(f"Discord {err}. Check the webhook setting.")
            ok = False
    return 0 if ok else 1


def data_folder(env):
    mount = env.get("RAILWAY_VOLUME_MOUNT_PATH")
    custom = env.get("STREAM_DATA_DIR")
    if mount:
        volume = Path(mount).resolve()
        if not volume.is_dir():
            raise ValueError("Railway reported a volume but it is unavailable. Check the mount path.")
        if custom:
            folder = Path(custom).expanduser().resolve()
            if folder.is_relative_to(volume):
                return folder
            log("STREAM_DATA_DIR points outside the Railway volume. Using the mounted volume.")
        return volume
    if env.get("RAILWAY_SERVICE_ID"):
        log("WARNING • No Railway volume found. Records can disappear on redeploy. Attach a volume at /data.")
    return Path(custom or ROOT).expanduser().resolve()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", nargs="?", default="watch",
                        choices=("watch", "report", "import", "check"))
    parser.add_argument("csv", nargs="?", help="CSV path for import")
    args = parser.parse_args()
    if (args.action == "import") != bool(args.csv):
        parser.error("Use import with one CSV filename. Other commands need no filename.")
    hooks = {}
    if args.action in ("watch", "check"):
        names = channel_names(os.getenv("CHANNEL_NAME", ""))
        hooks = hooks_for(names, os.environ)
        if args.action == "check":
            return check(hooks)
    folder = data_folder(os.environ)
    if args.action == "watch" and not (os.getenv("STREAM_DATA_DIR") or os.getenv("RAILWAY_VOLUME_MOUNT_PATH")):
        log("Using the program folder. On a host, point STREAM_DATA_DIR at persistent storage.")
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    with single_watcher(folder), closing(connect(folder / "streams.sqlite3")) as db:
        if args.action == "import":
            seed(db, Path(args.csv))
        else:
            history = folder / "history.csv"
            if not history.is_file():
                history = ROOT / "history.csv"
            if history.is_file():
                try:
                    seed(db, history)
                except (OSError, ValueError, csv.Error) as exc:
                    if args.action != "watch":
                        raise
                    log(f"Could not import history.csv. Recording will continue. {exc}")
        if args.action == "watch":
            asyncio.run(watch(db, folder, hooks))
        else:
            data = collect(db)
            if not save_files(folder, data):
                return 1
            print(f"Saved {len(data['rows'])} recordings to {folder / 'streams.csv'} "
                  f"and {folder / 'StreamReport.html'}.")
    return 0


# The report runs offline. Its only data source is the JSON snapshot above.
TEMPLATE = r"""<!doctype html>
<html lang="en-AU">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; connect-src 'self'; base-uri 'none'; form-action 'none'">
<title>Stream history · Picarto Tracker</title>
<style>
:root{color-scheme:light;--ink:#19253a;--muted:#586981;--line:#dfe5ed;--accent:#2655ae;--green:#116755}
*{box-sizing:border-box}body{margin:0;background:#f5f7fb;font:14px/1.45 'Segoe UI',system-ui,sans-serif;color:var(--ink);font-variant-numeric:tabular-nums}
main,.bar{width:min(1170px,94%);margin:auto}.bar,.row,.group,.brand,.subtitle,.metricTitle,.tabs,.legend,.person,.status{display:flex;align-items:center}
.row,.bar{justify-content:space-between;gap:14px;flex-wrap:wrap}.group{gap:9px;flex-wrap:wrap}
header{background:#14223a;color:white}.bar{min-height:63px;padding:12px 0}.brand{font-size:17px;letter-spacing:-.35px;font-weight:680;gap:10px}
.brand svg{color:#1b2845;background:#78e4c7;padding:5px;border-radius:9px}
.bar small{color:#c1cde0;font-size:13px;margin-right:6px}.bar button{color:white;background:#293952;border-color:#40516b;height:32px;font-size:13px;padding:0 11px}
button,select{font:inherit;font-weight:550;cursor:pointer;display:inline-flex;gap:8px;align-items:center;justify-content:center;border:1px solid #cdd7e5;color:var(--ink);background:#fff;border-radius:8px;height:38px;padding:0 13px}
button:disabled{opacity:.5;cursor:default}select{padding-right:6px;max-width:220px}button:hover:enabled,select:hover{border-color:var(--accent)}
button:focus-visible,select:focus-visible{outline:3px solid #d58a1e;outline-offset:2px}
#export{background:var(--accent);border-color:var(--accent);color:white}#export:hover:enabled{background:#1e4794}
h1,h2,p{margin:0}h1{font-size:32px;letter-spacing:-1.15px;font-weight:680;line-height:1.2}h2{font-weight:660;font-size:19px;letter-spacing:-.45px}
.heading{margin:28px 0 21px}.note,.subtitle{color:var(--muted);font-size:13px}.subtitle{gap:8px;margin-top:5px}
#monitor{display:flex;flex-wrap:wrap;gap:8px;margin:-3px 0 17px}#monitor:empty{display:none}
.status{gap:7px;padding:5px 10px;background:white;border:1px solid var(--line);border-radius:7px;font-size:13px;overflow-wrap:anywhere}
.dot{width:8px;height:8px;border-radius:50%;flex:none;background:#93a1b6}.dot.live{background:#059769}.dot.warn{background:#d69422}
.metrics,.panel{background:#fff;border:1px solid var(--line);border-radius:14px;box-shadow:0 2px 4px #14223a04}
.metrics{display:grid;grid-template-columns:repeat(4,1fr);padding:19px 0 17px}.metric{padding:0 24px}.metric+.metric{border-left:1px solid #e5eaf2}
.metricTitle{gap:8px;font-weight:520;font-size:13px;color:var(--muted)}.metricTitle svg{color:#42619a}
.metric strong{display:block;margin-top:5px;font-size:27px;font-weight:660;letter-spacing:-.7px;line-height:1.35}
.panel{padding:20px 23px;margin-top:18px}.panel .note{margin-top:3px}
#extra:not(:empty){margin:10px 3px -4px;font-size:13px;color:#8b4a07}
.tabs{padding:3px;background:#edf1f7;border-radius:9px}.tabs button,#bins,#reset,.pager button{height:31px;font-size:13px}
.tabs button{border:0;background:none;color:var(--muted)}.tabs button[aria-pressed=true]{color:var(--accent);background:white;box-shadow:0 1px 3px #1b28451f;border-radius:6px}
#bins{height:37px}table{border-collapse:collapse;width:100%;text-align:left;white-space:nowrap}.scroll{overflow-x:auto}
#heat{border-spacing:4px;border-collapse:separate;table-layout:fixed;text-align:center;margin:11px 0 8px}
#heat th{font-weight:560;font-size:12px;padding:4px 0;color:var(--muted)}#heat tbody th{font-size:13px;color:var(--ink)}
#heat th:first-child{width:54px;text-align:left}#heat thead th:last-child{width:60px}
#heat td{padding:0;font-size:13px;font-weight:590}#heat tfoot td{padding-top:2px}
#heat button{border:none;border-radius:5px;width:100%;height:32px;font-size:13px;padding:0;font-weight:580}
#heat button:hover:enabled,#heat button[aria-pressed=true]{outline:2px solid #17243c;outline-offset:1px}#heat button:disabled{opacity:1;outline:none}
.legend{gap:3px;color:var(--muted);font-size:12px}.legend i{height:11px;width:18px;border-radius:2px}.legend span{margin:0 3px}
#insight{font-size:13px;color:var(--accent);font-weight:600}
#log{margin-top:15px;font-size:13px}#log th{font-size:12px;font-weight:600;color:#50617c;background:#f3f6fa}#log td,#log th{padding:10px 12px;border-bottom:1px solid #ebeff5}
#log tbody tr:hover{background:#f7faff}#log th:first-child{border-radius:7px 0 0 7px}#log th:last-child{border-radius:0 7px 7px 0}
.person{gap:9px;font-weight:600}.initial{display:grid;place-items:center;border-radius:50%;width:26px;height:26px;font-size:12px;color:#245eae;background:#e4eeff}
.alt{background:#e8e5fc;color:#6849ae}.pill{border-radius:12px;padding:3px 9px;font-size:12px;color:var(--green);background:#e2f6ee;font-weight:550}.flag{color:#864208;background:#fff1d7}
.detail{max-width:230px;margin:3px 0 0 35px;overflow:hidden;text-overflow:ellipsis;font-size:12px;color:var(--muted)}
.pager{margin-top:15px}.pager .note{margin:0}footer{margin:18px 3px 30px}
@media(max-width:1000px){.metric{padding:0 18px}.metric strong{font-size:24px}.panel{padding:18px}#heat{min-width:730px}.heading{margin:22px 0 17px}#filters{width:100%}#export{margin-left:auto}}
@media(max-width:690px){main,.bar{width:calc(100% - 28px)}.bar{gap:7px}.bar small{display:none}.brand{font-size:16px}.heading{gap:14px}h1{font-size:27px}
#filters{display:grid;grid-template-columns:1fr 1fr;gap:8px}#filters>*{max-width:none;min-width:0;width:100%;font-size:13px;padding:0 7px}
.metrics{grid-template-columns:1fr 1fr;row-gap:16px;padding:15px 0}.metric{padding:0 13px}.metric:nth-child(3){border:0}.metric strong{font-size:22px}.metricTitle{font-size:12px;gap:5px}
.panel{padding:14px 12px;margin-top:14px}.tabs button,#bins{font-size:12px;padding:0 7px}.note,.subtitle,#insight{font-size:12px}.legend{display:none}.row{gap:10px}
#heat{min-width:0;border-spacing:2px}#heat th:first-child{width:31px}#heat thead th:last-child{width:32px}#heat th,#heat tbody th,#heat td,#heat button{font-size:11px}#heat button{border-radius:4px;height:29px}
#heat .span{display:block;font-size:0}#heat .span:after{content:attr(data-mini);font-size:10px}
#log thead{display:none}#log,#log tbody{display:block}#log tr{display:grid;grid-template-columns:minmax(0,1fr) auto;padding:10px 0;row-gap:7px;border-top:1px solid var(--line)}
#log td{display:block;min-width:0;overflow:hidden;text-overflow:ellipsis;padding:0 1px;border:0;font-size:12px}#log td:first-child{grid-column:1;grid-row:1}#log td:nth-child(6){grid-column:2;grid-row:1;align-self:center;text-align:right;padding:4px 0}
#log td:nth-child(2),#log td:nth-child(3){grid-column:1}#log td:nth-child(4){grid-column:2;grid-row:2;text-align:right}#log td:nth-child(5){grid-column:2;grid-row:3;text-align:right}
#log td[data-label]:before{content:attr(data-label) ' ';color:var(--muted)}.pager button{padding:0 8px}.detail{max-width:80%}}
@media(max-width:390px){.metricTitle svg{display:none}#heat button,#heat td{font-size:10px}.tabs button{padding:0 5px}#log td{font-size:11px}}

[hidden]{display:none!important}
dialog{width:min(440px,92%);padding:24px;border:1px solid var(--line);border-radius:15px;color:var(--ink);box-shadow:0 16px 70px #10192c33}
dialog::backdrop{background:#13213b73}dialog p{margin:10px 0 14px}
dialog input{max-width:100%;margin:5px 0 12px}
dialog .group{justify-content:flex-end}#startImport{background:var(--accent);border-color:var(--accent);color:white}
#notice{color:#8b4a07;background:#fff4db;padding:12px 16px;border-radius:10px;margin:14px 0}
#importStatus{margin:0 0 12px;color:var(--green)}#importStatus.problem{color:#983f1b}
@media(max-width:420px){#reload{font-size:0;padding:0 7px;gap:0}.bar{width:calc(100% - 18px)}.brand{font-size:14px;gap:6px}.bar button{padding:0 7px}}
</style>
</head>
<body>
<header><div class="bar">
<div class="brand"><svg width="31" height="31" viewBox="0 0 24 24" aria-hidden="true"><path d="M2 10v4M7 5v14M12 2v20M17 7v10M22 10v4" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round"/></svg>Picarto Tracker</div>
<div class="group"><small id="updated"></small><button hidden id="importBtn">Import CSV</button><button aria-label="Reload" id="reload"><svg width="15" height="15" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2" fill="none" aria-hidden="true"><path d="M20 5v6h-6M20 10a8.5 8.5 0 1 0 0 5"/></svg>Reload</button></div>
</div></header>
<main>
<p id="notice" hidden>No Railway volume detected. Attach a volume at /data before importing. A redeploy can erase temporary records.</p>
<dialog id="importDialog" aria-labelledby="importTitle">
<h2 id="importTitle">Import stream history</h2>
<p>Choose your history.csv file or a previous export. The tracker adds finished streams, skips overlapping records and leaves Discord silent.</p>
<input id="upload" type="file" accept=".csv,text/csv" aria-label="Stream history CSV">
<p id="importStatus" role="status" aria-live="polite"></p>
<div class="group"><button id="cancelImport">Cancel</button><button id="startImport">Import</button></div>
</dialog>
<div class="row heading">
<div><h1>Stream history</h1><p class="subtitle" id="dates"></p></div>
<div class="group" id="filters">
<select id="name" aria-label="Streamer"><option value="">All streamers</option></select>
<select id="period" aria-label="Start date range"><option value="0">All time</option><option value="7">Last 7 days</option><option value="30">Last 30 days</option><option value="90">Last 90 days</option><option value="365">Last year</option></select>
<select id="zone" aria-label="Time zone"><option value="UTC">UTC</option><option value="Australia/Sydney">Sydney</option><option value="Etc/GMT-10">AEST · UTC+10</option><option value="Etc/GMT+7">MST · UTC−7</option><option value="local">My time zone</option></select>
<button id="export"><svg width="16" height="16" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2" fill="none" aria-hidden="true"><path d="M12 2v13M6 10l6 6 6-6M3 16v5h18v-5"/></svg>Export CSV</button>
</div></div>
<div id="monitor"></div>
<section aria-label="Complete streams" class="metrics">
<div class="metric"><div class="metricTitle"><svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="1.9" aria-hidden="true"><rect x="2" y="4" width="20" height="16" rx="3"/><path d="m10 9 5 3-5 3Z"/></svg>Complete streams</div><strong id="count"></strong></div>
<div class="metric"><div class="metricTitle"><svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="1.9" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 6v6l4 2"/></svg>Total streamed</div><strong id="total"></strong></div>
<div class="metric"><div class="metricTitle"><svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="1.9" aria-hidden="true"><path d="M5 20V9M12 20V4M19 20V11M1 14h22" /></svg>Average duration</div><strong id="avg"></strong></div>
<div class="metric"><div class="metricTitle"><svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="1.9" aria-hidden="true"><circle cx="12" cy="14" r="8"/><path d="M9 2h6M12 2v4M17 8l3-3M12 14l3-4"/></svg>Longest stream</div><strong id="longest"></strong></div>
</section>
<p id="extra" role="status"></p>
<section class="panel">
<div class="row"><div><h2>When streams start</h2><p class="note" id="hint">Select a cell to filter the log by day and start time.</p></div>
<div class="group">
<select id="bins" aria-label="Time windows"><option value="workbook">Workbook windows</option><option value="three">3-hour windows</option></select>
<div class="tabs"><button id="counts" aria-pressed="true">Count</button><button id="share" aria-pressed="false">% of starts</button></div>
</div></div>
<div class="scroll"><table id="heat" aria-label="Start times by day of the week"></table></div>
<div class="row"><p id="insight"></p><div class="legend" id="legend"></div></div>
</section>
<section class="panel" id="sessions">
<div class="row"><div><h2>Stream log</h2><p class="note" id="subtitle"></p></div><button id="reset" style="display:none">Clear selection</button></div>
<div class="scroll"><table id="log">
<thead><tr><th>Streamer</th><th>Started</th><th>Ended</th><th>Duration</th><th>Peak viewers</th><th>Recording</th></tr></thead>
<tbody id="records"></tbody></table></div>
<div class="row pager"><span id="range" class="note"></span><div class="group"><button id="prev">Previous</button><button id="next">Next</button></div></div>
</section>
<footer class="note">Totals include complete streams only. Overlapping streams count separately. Time windows in the workbook vary in length. CSV exports include all matching rows and the original UTC timestamps.</footer>
</main>
<script>
"use strict";
const data=/*DATA*/null;
const el=id=>document.getElementById(id), put=(id,value)=>el(id).textContent=value;
const pad=n=>String(n).padStart(2,'0');
const days=['Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday'];
const months=['January','February','March','April','May','June','July','August','September','October','November','December'];
const colours=['#f0f3f8','#e1edff','#c1dbff','#92bdfb','#649dee','#396ece','#234f9e'];
const limit=10;
let page=0,pct=false,rows=[],filtered=[],complete=[],tz,edges,windows,selection=null;
function add(tag,parent,value,cls){
 const e=document.createElement(tag);
 if(value!==undefined)e.textContent=value;
 if(cls)e.className=cls;
 parent.appendChild(e);return e;
}
function lengthText(n){
 if(n===null)return '—';
 const m=Math.round(n/60);
 return Math.floor(m/60).toLocaleString('en-AU')+'h '+pad(m%60)+'m';
}
function duration(n){return n===null?'—':pad(Math.floor(n/3600))+':'+pad(Math.floor(n/60)%60)+':'+pad(n%60)}
function utc(t){return t===null?'':new Date(t*1000).toISOString().slice(0,19).replace('T',' ')+' UTC'}
function update(){
 selection=null;page=0;
 const name=el('name').value, period=+el('period').value;
 tz=el('zone').value==='local'?Intl.DateTimeFormat().resolvedOptions().timeZone:el('zone').value;
 edges=el('bins').value==='three'?[0,3,6,9,12,15,18,21,24]:data.edges;
 windows=edges.slice(1).map((b,i)=>pad(edges[i])+':00–'+pad(b)+':00');
 const fmt=new Intl.DateTimeFormat('en-GB',{timeZone:tz,weekday:'long',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'});
 function parts(t){
  if(t===null)return null;
  const p=Object.fromEntries(fmt.formatToParts(new Date(t*1000)).map(v=>[v.type,v.value]));
  p.date=p.year+'-'+p.month+'-'+p.day;p.time=p.hour+':'+p.minute+':'+p.second;
  p.short=+p.day+' '+months[+p.month-1].slice(0,3)+' '+p.year;
  p.full=p.short+' · '+p.time;return p;
 }
 put('updated',parts(data.generated).full+'  '+tz);
 const monitor=el('monitor');monitor.replaceChildren();
 for(const [channel,state,last] of data.monitoring){
  if(name&&name!==channel)continue;
  const box=add('div',monitor,undefined,'status');
  add('span',box,'','dot '+(state==='Live'?'live':state==='Offline'?'':'warn'));
  add('b',box,channel);add('span',box,state);
  if(last)box.title='Last successful check '+parts(last).full+' '+tz;
 }
 rows=data.rows.filter(r=>(!name||r[0]===name)&&(!period||r[1]>=data.generated-period*86400))
 .map(([channel,a,b,quality,peak,title,category,source])=>{
   const start=parts(a),end=parts(b),d=days.indexOf(start.weekday),w=edges.findIndex(v=>v>+start.hour)-1;
   const sec=quality==='Complete'?b-a:null;
   return {channel,a,b,start,end,d,w,quality,sec,peak,title,category,source};
 });
 complete=rows.filter(r=>r.sec!==null);
 const n=complete.length, sum=complete.reduce((s,r)=>s+r.sec,0);
 put('count',n.toLocaleString('en-AU'));put('total',lengthText(sum));put('avg',lengthText(n?sum/n:null));
 put('longest',lengthText(n?complete.reduce((v,r)=>Math.max(v,r.sec),0):null));
 const extra=rows.length-n;
 put('extra',extra?extra+' open or partial '+(extra===1?'record is':'records are')+' shown in the log only.':'');
 put('dates',rows.length?rows.at(-1).start.short+' – '+rows[0].start.short+'  ·  '+tz:'No starts in this period');
 heat();log();
}
function heat(){
 el('counts').setAttribute('aria-pressed',!pct);el('share').setAttribute('aria-pressed',pct);
 const cells=days.map(()=>windows.map(()=>0)),totals=windows.map(()=>0);
 complete.forEach(r=>{cells[r.d][r.w]++;totals[r.w]++});
 const max=Math.max(1,...cells.flat()),n=complete.length;
 const show=v=>pct?(n?(v/n*100).toFixed(1)+'%':'—'):String(v);
 const table=el('heat');table.replaceChildren();
 const head=add('tr',add('thead',table));add('th',head,'Day');
 windows.forEach((label,i)=>{
   const span=add('span',add('th',head),label,'span');
   span.dataset.mini=pad(edges[i])+'–'+pad(edges[i+1]);
 });
 add('th',head,'Total');
 const body=add('tbody',table);
 cells.forEach((line,d)=>{
  const tr=add('tr',body);add('th',tr,days[d].slice(0,3));
  line.forEach((v,w)=>{
   const btn=add('button',add('td',tr),v?show(v):'–');
   const level=v?Math.ceil(6*v/max):0,key=d+'-'+w;
   btn.style.backgroundColor=colours[level];if(level>=5)btn.style.color='white';
   btn.title=days[d]+' '+windows[w]+' · '+v+' of '+n;
   btn.setAttribute('aria-label',btn.title);btn.setAttribute('aria-pressed',key===selection);btn.disabled=!v;
   btn.onclick=()=>{
    selection=selection===key?null:key;page=0;heat();log();
    el('sessions').scrollIntoView({block:'nearest'});
   };
  });
  add('td',tr,show(line.reduce((a,b)=>a+b,0)));
 });
 const foot=add('tr',add('tfoot',table));add('th',foot,'Total');
 [...totals,n].forEach(v=>add('td',foot,show(v)));
 const top=Math.max(...totals),names=windows.filter((_,i)=>totals[i]===top);
 put('insight',!n?'No complete streams in this period.':names.length>2?
    names.length+' time windows tied with '+top+' starts each.':
    names.join(' and ')+' had the most starts · '+top+' of '+n+(names.length>1?' each':''));
}
function log(){
 const body=el('records');body.replaceChildren();
 const key=selection&&selection.split('-').map(Number);
 filtered=selection?complete.filter(r=>r.d===key[0]&&r.w===key[1]):rows;
 const n=filtered.length, first=page*limit;
 put('subtitle',(key?days[key[0]]+' · '+windows[key[1]]:'Newest first')+' · '+tz);
 el('reset').style.display=key?'inline-flex':'none';el('export').disabled=!n;
 filtered.slice(first,first+limit).forEach(r=>{
   const tr=add('tr',body),person=add('td',tr),wrap=add('div',person,undefined,'person');
   add('span',wrap,r.channel[0].toUpperCase(),'initial'+(data.names.indexOf(r.channel)%2?' alt':''));
   add('span',wrap,r.channel);
   if(r.title||r.category){
     const info=[r.category,r.title].filter(Boolean).join(' · ');
     add('div',person,info,'detail').title=info;
   }
   const start=add('td',tr,r.start.full),end=add('td',tr,r.end?r.end.full:'—');
   start.title=utc(r.a);end.title=utc(r.b);start.dataset.label='Start';end.dataset.label='End';
   add('td',tr,duration(r.sec)).dataset.label='Time';
   add('td',tr,r.peak??'—').dataset.label='Peak';
   const note=add('span',add('td',tr),r.quality,'pill'+(r.sec===null?' flag':''));
   note.title=r.source;
 });
 put('range',n?(first+1)+'–'+Math.min(n,first+limit)+' of '+n+' records':'No records in this period');
 el('prev').disabled=!page;el('next').disabled=first+limit>=n;
}
function exportCSV(){
 const lines=[data.columns];
 for(const r of filtered){
   const s=r.start,e=r.end;
   lines.push([r.channel,utc(r.a),utc(r.b),s.date,e?e.date:'',+s.hour,days[r.d],months[+s.month-1],s.time,
    windows[r.w],e?e.time:'',r.sec===null?'':duration(r.sec),r.sec??'',tz,r.quality,r.peak??'',r.title,r.category,r.source]);
 }
 const quote=v=>{
   let s=String(v).replaceAll('\u0000','');
   if(/^[\s]*[=+@＝＋－＠-]/u.test(s))s="'"+s;
   return '"'+s.replaceAll('"','""')+'"';
 };
 const csv='\uFEFF'+lines.map(row=>row.map(quote).join(',')).join('\r\n')+'\r\n';
 const blob=new Blob([csv],{type:'text/csv;charset=utf-8'});
 const a=document.createElement('a');
 a.href=URL.createObjectURL(blob);a.download=(el('name').value||'all')+'-streams.csv';
 a.click();setTimeout(()=>URL.revokeObjectURL(a.href),2000);
}
el('notice').hidden=!data.temporary;
if(data.uploadToken && ['https:','http:'].includes(location.protocol)){
 const dialog=el('importDialog'),start=el('startImport'),cancel=el('cancelImport'),file=el('upload');
 const say=(message,problem=false)=>{
   put('importStatus',message);el('importStatus').className=problem?'problem':'';
 };
 el('importBtn').hidden=false;
 el('importBtn').onclick=()=>{file.value='';say('');dialog.showModal()};
 cancel.onclick=()=>dialog.close();
 dialog.oncancel=e=>{if(cancel.disabled)e.preventDefault()};
 start.onclick=async()=>{
   const csv=file.files[0];
   if(!csv||csv.size>1048576){say('Select a CSV file of up to 1 MiB.',true);return}
   start.disabled=cancel.disabled=file.disabled=true;
   say('Importing history…');
   try{
     const response=await fetch('/import',{method:'POST',mode:'same-origin',credentials:'same-origin',
       redirect:'error',headers:{'Content-Type':'text/csv','X-Tracker-Import':data.uploadToken},body:csv});
     const message=await response.text();
     if(response.ok){
       say(message);
       file.hidden=start.hidden=true;
       cancel.textContent='View history';
       cancel.onclick=()=>dialog.close();
       dialog.onclose=()=>location.reload();
     }else say(message.substring(0,250)||'Check the file and try again.',true);
   }catch(e){say('Connection interrupted. Reload to check the log. Repeating the same import is safe.',true)}
   finally{start.disabled=cancel.disabled=file.disabled=false}
 };
}
const legend=el('legend');add('span',legend,'Fewer');
colours.forEach(c=>add('i',legend).style.background=c);add('span',legend,'More');
for(const n of data.names)el('name').add(new Option(n,n));
for(const id of ['name','period','zone','bins'])el(id).onchange=update;
el('reload').onclick=()=>location.reload();el('export').onclick=exportCSV;
el('counts').onclick=()=>{pct=false;heat()};el('share').onclick=()=>{pct=true;heat()};
el('reset').onclick=()=>{selection=null;page=0;heat();log()};
el('prev').onclick=()=>{--page;log()};el('next').onclick=()=>{++page;log()};
update();
</script>
</body>
</html>
"""


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("Tracker stopped.")
    except (ValueError, OSError, sqlite3.Error, csv.Error) as exc:
        sys.exit(f"Tracker stopped. {exc}")
