"""Picarto stream logger for a single Railway worker. See README.md for setup."""
import argparse
import asyncio
import base64
import hashlib
import hmac
import io
import secrets
import sqlite3
from collections import deque
from threading import Thread
from zipfile import ZipFile
import logging
import os
import signal
import time
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx

from history import completed, connect, import_history, observe
from services import ServiceError, Webhook, alert, picarto
from workbook import CHANNEL, TEMPLATE, export_book

LOG = logging.getLogger("picarto")


@dataclass(frozen=True)
class Settings:
    channels: tuple[str, ...]
    alerts: Webhook
    report: Webhook | None
    directory: Path
    zone: ZoneInfo
    interval: int = 60
    confirmations: int = 2

    @classmethod
    def read(cls, env):
        unique = {}
        for name in env.get("CHANNEL_NAME", "").split(","):
            name = name.strip()
            if not CHANNEL.fullmatch(name):
                raise ValueError("Set CHANNEL_NAME to a Picarto name or comma-separated names.")
            unique.setdefault(name.lower(), name)
        try:
            alerts = Webhook.parse(env.get("DISCORD_WEBHOOK_URL", ""))
        except ValueError:
            raise ValueError("Check DISCORD_WEBHOOK_URL in Railway Variables.") from None
        report_url = env.get("REPORT_WEBHOOK_URL", "").strip()
        try:
            report = None
            if report_url:
                report = alerts if report_url.lower() == "same" else Webhook.parse(report_url)
        except ValueError:
            raise ValueError("REPORT_WEBHOOK_URL must be a Discord webhook, 'same' or blank.") from None
        mount = env.get("RAILWAY_VOLUME_MOUNT_PATH")
        if (env.get("RAILWAY_PROJECT_ID") or env.get("RAILWAY_SERVICE_ID")) and not mount:
            raise ValueError("Attach a Railway volume to this service at /data before starting.")
        directory = Path(mount or env.get("DATA_DIR") or "data")
        if mount and not directory.is_dir():
            raise ValueError("The Railway volume mount directory is missing. Check the volume.")
        try:
            zone = ZoneInfo(env.get("DISPLAY_TIMEZONE", "Australia/Sydney"))
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError("Use a valid DISPLAY_TIMEZONE, e.g. Australia/Sydney or UTC.") from None
        try:
            interval = int(env.get("CHECK_INTERVAL_SECONDS", "60"))
            checks = int(env.get("OFFLINE_CONFIRMATIONS", "2"))
            if interval < 1 or checks < 1:
                raise ValueError
        except ValueError:
            raise ValueError("CHECK_INTERVAL_SECONDS and OFFLINE_CONFIRMATIONS need positive integers.") from None
        if not TEMPLATE.is_file():
            raise ValueError("Include template.xlsx next to the Python files.")
        return cls(tuple(unique.values()), alerts, report, directory, zone, interval, checks)


def retry_delay(error, attempts):
    # Keep delays across process restarts, and honour longer Retry-After values.
    return max(getattr(error, "delay", 0), min(3600, 30 * 2 ** min(attempts, 7)))


def safe_reason(error):
    # HTTP client exceptions may include the full secret webhook URL.
    return str(error) if isinstance(error, ServiceError) else type(error).__name__


class Watcher:
    def __init__(self, config, db, client, clock=time.time):
        self.cfg, self.db, self.client, self.clock = config, db, client, clock
        self.book = config.directory / "Streamtimes.xlsx"
        self.rendered = None
        self.last_good = {}
        self.last_error = {}
        self.picarto_after = {}
        self.discord_after = {}
        self.api_after = 0

    def now(self):
        return int(self.clock())

    def check_channels(self):
        live = set()
        for channel in self.cfg.channels:
            now = self.now()
            if now < max(self.api_after, self.picarto_after.get(channel, 0)):
                continue
            try:
                status = picarto(self.client, channel)
            except (ServiceError, httpx.HTTPError) as error:
                self.last_error[channel] = self.now()
                delay = getattr(error, "delay", 0)
                self.picarto_after[channel] = self.now() + delay
                if isinstance(error, ServiceError) and str(error) == "Picarto HTTP 429":
                    self.api_after = self.picarto_after[channel]
                LOG.warning("%s check skipped (%s). Previous state kept.", channel, safe_reason(error))
                continue
            now = self.now()
            previous = self.last_good.get(channel)
            known = previous is not None and now - previous <= 3 * self.cfg.interval
            if status.online:
                live.add(channel.lower())
            event = observe(self.db, channel, status, now, self.cfg.interval,
                            self.cfg.confirmations, known_offline=known)
            if event:
                LOG.info("%s %s. Saved to SQLite.", channel, event)
            elif previous is None:
                LOG.info("%s first check returned %s.", channel, "live" if status.online else "offline")
            self.last_good[channel] = now
            self.last_error.pop(channel, None)
        return live

    def write_snapshot(self):
        # The database is append-only for completed sessions. A new count,
        # a restart or a missing file triggers a fresh export.
        count = self.db.execute("SELECT count(*) FROM streams WHERE ended IS NOT NULL").fetchone()[0]
        version = f"1/{self.cfg.zone.key}/{count}"
        if version != self.rendered or not self.book.is_file():
            export_book(self.book, completed(self.db), self.cfg.zone)
            self.rendered = version
            LOG.info("Saved Streamtimes.xlsx with %d completed streams.", count)
        return version if count else None

    def deliver(self, hook, payload, row, book=None):
        # Save successful message IDs before doing any further network calls.
        now = self.now()
        if now < max(row["retry_at"], self.discord_after.get(hook.destination, 0)):
            return
        try:
            return hook.publish(self.client, payload, row["message_id"], book)
        except (ServiceError, httpx.HTTPError) as error:
            wait = retry_delay(error, row["attempts"])
            until = self.now() + wait
            self.discord_after[hook.destination] = self.now() + getattr(error, "delay", 0)
            query = ("UPDATE streams SET retry_at=?, attempts=attempts+1 WHERE id=?"
                     if book is None else "UPDATE report SET retry_at=?, attempts=attempts+1 WHERE id=?")
            with self.db:
                self.db.execute(query, (until, row["id"]))
            LOG.warning("Discord %s failed (%s). Retrying in at least %ds.",
                        "alert" if book is None else "workbook", safe_reason(error), wait)

    def send_alerts(self, live):
        # A failed live notice becomes an end summary if the stream is already over.
        for row in self.db.execute("""
                SELECT * FROM streams WHERE pending=1 AND retry_at<=?
                ORDER BY ended IS NULL DESC, id
                """, (self.now(),)).fetchall():
            if row["ended"] is None and row["channel"].lower() not in live:
                continue
            message_id = self.deliver(self.cfg.alerts, alert(row), row)
            if message_id:
                with self.db:
                    self.db.execute("""
                        UPDATE streams SET message_id=?, pending=0, attempts=0, retry_at=0 WHERE id=?
                    """, (message_id, row["id"]))
                LOG.info("Discord alert updated for %s.", row["channel"])

    def send_report(self, version):
        hook = self.cfg.report
        if not hook or not version:
            return
        with self.db:
            self.db.execute("""
                UPDATE report SET destination=?, message_id=NULL, published=NULL, attempts=0, retry_at=0
                WHERE destination IS NOT ?
            """, (hook.destination, hook.destination))
        row = self.db.execute("SELECT * FROM report").fetchone()
        if row["published"] == version or row["retry_at"] > self.now():
            return
        payload = {"content": f"**Picarto stream history**\nUpdated <t:{self.now()}:f>. "
                              "Download the attached Excel file for all completed streams."}
        message_id = self.deliver(hook, payload, row, self.book.read_bytes())
        if message_id:
            with self.db:
                self.db.execute("""
                    UPDATE report SET message_id=?, published=?, attempts=0, retry_at=0 WHERE id=1
                """, (message_id, version))
            LOG.info("Discord workbook updated.")

    def tick(self):
        live = self.check_channels()
        version = None
        try:
            version = self.write_snapshot()
        except Exception as error:
            # A broken template or a locked Excel file must not stop alerts.
            LOG.error("Excel export failed (%s). Will retry next check.", safe_reason(error))
        self.send_alerts(live)
        if version:
            try:
                self.send_report(version)
            except OSError as error:
                LOG.error("Could not read snapshot (%s). Will retry next check.", safe_reason(error))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true",
                        help="Validate configuration and storage without contacting Discord or Picarto.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    try:
        cfg = Settings.read(os.environ)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    cfg.directory.mkdir(parents=True, exist_ok=True)
    LOG.info("Watching %s every %ds. Workbook delivery to Discord is %s.",
             ", ".join(cfg.channels), cfg.interval, "enabled" if cfg.report else "off")
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    with closing(connect(cfg.directory / "streams.sqlite3")) as db:
        if args.check:
            LOG.info("Configuration and SQLite opened successfully. No requests sent.")
            return
        old = cfg.directory / "history.xlsx"
        if old.exists():
            try:
                added = import_history(db, old)
                LOG.info("History import added %d rows. No historical alerts queued.", added)
            except Exception as error:
                LOG.error("Skipped history.xlsx (%s). Check columns A:C, then restart.",
                          str(error) if type(error) is ValueError else type(error).__name__)
        with httpx.Client(timeout=12, follow_redirects=False,
                          headers={"User-Agent": "PicartoStreamLogger/3.0"}) as client:
            watcher = Watcher(cfg, db, client)
            if os.environ.get("DASHBOARD_PASSWORD"):
                try:
                    start_dashboard(watcher, stop)
                except Exception as error:
                    LOG.error("Dashboard unavailable (%s). Monitoring continues.", type(error).__name__)
            else:
                LOG.info("Dashboard off. Set DASHBOARD_PASSWORD to enable it.")
            while not stop.is_set():
                start = time.monotonic()
                watcher.tick()
                stop.wait(max(1, cfg.interval - (time.monotonic() - start)))


# Optional web dashboard. Keeping the interface with the watcher makes this a two-file upgrade.
COOKIE = "__Host-picarto"
TTL = 7 * 24 * 3600
MAX_UPLOAD = 4 * 1024 * 1024



def snapshot(path, channels, good, failed, interval, timezone, sharing, now):
    """Return only display fields. No tokens, webhook destinations or message IDs."""
    uri = path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as con:
        con.row_factory = sqlite3.Row
        rows = [dict(row) for row in con.execute("""
            SELECT channel, started, ended, title, category, peak, viewers,
                   viewer_total * 1.0 / NULLIF(samples,0) AS average,
                   first_offline, last_live, notes
              FROM streams ORDER BY started DESC, id DESC
        """)]
    opened = {r["channel"].casefold(): r for r in rows if r["ended"] is None}
    statuses = []
    for name in channels:
        active = opened.get(name.casefold())
        last = good.get(name)
        if name in failed or (last is not None and now - last > max(3 * interval, 60)):
            state = "Delayed"
        elif last is None:
            state = "Checking"
        elif active is None:
            state = "Offline"
        elif active["first_offline"] is not None:
            state = "Confirming end"
        else:
            state = "Live"
        statuses.append({"name": name, "checked": last, "state": state, "active": active})
    return {"now": now, "zone": timezone, "channels": statuses, "report": sharing,
            "rows": [r for r in rows if r["ended"] is not None], "interval": interval}


def load_upload(path, raw, now):
    """Only accept a small UTC timing workbook. Never unpack files onto disk."""
    with ZipFile(io.BytesIO(raw)) as z:
        if len(z.infolist()) > 200 or sum(i.file_size for i in z.infolist()) > 24 * 1024 * 1024:
            raise ValueError("Workbook too large")
        for name in ("xl/workbook.xml", "xl/worksheets/sheet1.xml", "xl/sharedStrings.xml"):
            if name in z.namelist():
                data = z.read(name)
                if b"\0" in data or b"<!DOCTYPE" in data.upper() or b"<!ENTITY" in data.upper():
                    raise ValueError("Unsupported workbook")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, timeout=5)) as db:
        # A transaction around the import prevents an incomplete file or invalid
        # timestamps from adding any rows. Existing and in-progress records win.
        db.create_function("cutoff", 0, lambda: now + 300)
        db.execute("""
            CREATE TEMP TRIGGER valid_archive BEFORE INSERT ON main.streams
            WHEN NEW.ended IS NULL OR NEW.ended > cutoff()
            BEGIN SELECT RAISE(ABORT, 'Expected completed sessions'); END;
        """)
        return import_history(db, io.BytesIO(raw))


def create_app(watcher, password):
    from aiohttp import web

    if len(password.strip()) < 16:
        raise ValueError("Choose a private password with at least 16 characters.")
    cfg = watcher.cfg
    path = cfg.directory / "streams.sqlite3"
    page = DASHBOARD_HTML.encode("utf-8")
    script = page.split(b"<script>", 1)[1].split(b"</script>", 1)[0].replace(b"\r\n", b"\n")
    digest = base64.b64encode(hashlib.sha256(script).digest()).decode()
    secret = password.encode()
    sessions = {}
    failures = deque()
    import_lock = asyncio.Lock()
    headers = {
        "Cache-Control": "private, no-store",
        "X-Content-Type-Options": "nosniff",
        "X-Frame-Options": "DENY",
        "Referrer-Policy": "no-referrer",
        "Content-Security-Policy": (
            "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; "
            "form-action 'none'; connect-src 'self'; img-src data:; "
            "style-src 'unsafe-inline'; script-src 'sha256-" + digest + "'"
        ),
    }

    @web.middleware
    async def protect(request, handler):
        response = None
        if request.method == "POST" and request.headers.get("X-Picarto") != "1":
            response = web.Response(status=403)
        elif request.path not in ("/", "/login"):
            session = request.cookies.get(COOKIE, "")
            if sessions.get(session, 0) <= time.monotonic():
                response = web.Response(status=401)
        if response is None:
            try:
                response = await handler(request)
            except web.HTTPException as err:
                response = web.Response(status=err.status)
            except Exception as err:
                LOG.warning("Dashboard request failed (%s)", type(err).__name__)
                response = web.Response(status=503)
        response.headers.update(headers)
        return response

    async def home(request):
        return web.Response(body=page, content_type="text/html", charset="utf-8")

    async def login(request):
        now = time.monotonic()
        while failures and failures[0] <= now - 60:
            failures.popleft()
        if len(failures) >= 10:
            return web.Response(status=429, headers={"Retry-After": "60"})
        if request.content_length is None or request.content_length > 2048:
            return web.Response(status=400)
        entered = await request.read()
        if not hmac.compare_digest(secret, entered):
            failures.append(now)
            return web.Response(status=401)
        failures.clear()
        for key in list(sessions):
            if sessions[key] <= now:
                sessions.pop(key)
        if len(sessions) >= 32:
            sessions.pop(next(iter(sessions)))
        key = secrets.token_urlsafe(32)
        sessions[key] = now + TTL
        response = web.Response(status=204)
        response.set_cookie(COOKIE, key, secure=True, httponly=True, samesite="Strict",
                            max_age=TTL, path="/")
        return response

    async def logout(request):
        sessions.pop(request.cookies.get(COOKIE), None)
        response = web.Response(status=204)
        response.set_cookie(COOKIE, "", secure=True, httponly=True, samesite="Strict",
                            max_age=0, path="/")
        return response

    async def data(request):
        result = await asyncio.to_thread(snapshot, path, cfg.channels, watcher.last_good.copy(),
                                         watcher.last_error.copy(), cfg.interval, cfg.zone.key,
                                         bool(cfg.report), watcher.now())
        return web.json_response(result)

    async def upload(request):
        if cfg.report and request.headers.get("X-Report-Confirmed") != "yes":
            return web.Response(status=409)
        if request.content_length is None or request.content_length > MAX_UPLOAD:
            return web.Response(status=413)
        if import_lock.locked():
            return web.Response(status=429)
        async with import_lock:
            raw = await request.read()
            try:
                added = await asyncio.to_thread(load_upload, path, raw, watcher.now())
            except sqlite3.OperationalError:
                return web.Response(status=503)
            except Exception:
                return web.Response(status=422)
        LOG.info("Dashboard import added %d completed streams. No historical alerts queued.", added)
        return web.json_response({"added": added})

    app = web.Application(middlewares=[protect], client_max_size=MAX_UPLOAD+1,
                          handler_args={"auto_decompress": False})
    app.add_routes([web.get("/", home), web.post("/login", login),
                    web.get("/api/streams", data), web.post("/logout", logout),
                    web.post("/api/import", upload)])
    return app


def start_dashboard(watcher, stop):
    """Keep the watcher running even if the dashboard settings need attention."""
    password = os.environ["DASHBOARD_PASSWORD"]
    if len(password.strip()) < 16:
        LOG.error("Dashboard off. Use a password of at least 16 characters. Recording continues.")
        return

    from aiohttp import web

    async def serve():
        port = int(os.environ.get("PORT", "8080"))
        app = create_app(watcher, password)
        runner = web.AppRunner(app, access_log=None, shutdown_timeout=3)
        await runner.setup()
        try:
            await web.TCPSite(runner, "0.0.0.0", port).start()
            LOG.info("Dashboard ready on port %s. Use the HTTPS Railway domain.", port)
            while not stop.is_set():
                await asyncio.sleep(1)
        finally:
            await runner.cleanup()

    def run():
        try:
            asyncio.run(serve())
        except Exception as error:
            LOG.error("Dashboard unavailable (%s). Monitoring continues.", type(error).__name__)

    Thread(target=run, name="dashboard", daemon=True).start()


DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en-AU">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer">
<meta name="color-scheme" content="light">
<title>Stream journal · Picarto</title>
<style>
:root{--ink:#19253d;--dim:#59677e;--line:#dfe5ed;--accent:#5641be;--soft:#f1efff;--green:#007662;--surface:#fff;--bg:#f5f7fb}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Arial,sans-serif;font-variant-numeric:tabular-nums}
button,select,input{font:inherit;color:inherit;border:1px solid #d6dce6;border-radius:9px;background:white;padding:9px 13px;max-width:100%;min-width:0}
button,select{cursor:pointer;font-weight:550;font-size:14px}button:hover,select:hover{background:#f0f2fa;border-color:#b6bdd4}
button:focus-visible,input:focus-visible,select:focus-visible,a:focus-visible{outline:3px solid #8a7de6;outline-offset:3px}button:disabled{opacity:.42;cursor:default}
button.primary{background:var(--accent);color:#fff;border-color:var(--accent)}button.primary:hover{background:#4632a4}
a{color:var(--accent);text-underline-offset:3px}
[hidden]{display:none!important}h1,h2,h3,p{margin:0}h1,h2,h3{line-height:1.2;letter-spacing:-.03em}h1{font-size:clamp(27px,3.5vw,36px)}h2{font-size:20px}h3{font-size:16px}
.wrap{width:min(1170px,93%);margin:auto}.flex,.split,.logo{display:flex;align-items:center;gap:12px;flex-wrap:wrap}.split{justify-content:space-between}.logo{gap:10px;flex-wrap:nowrap;font-weight:700;font-size:18px;letter-spacing:-.45px}
header{background:white;border-bottom:1px solid var(--line)}header .wrap{padding:16px 0}header .flex{gap:9px}.logo svg{flex:none}.logo em{font-weight:450;font-style:normal;color:var(--dim);font-size:15px;padding-left:10px;border-left:1px solid var(--line)}
.small,small{font-size:13px;color:var(--dim)}.sub{margin-top:5px;color:var(--dim);font-size:14px}.label{font-size:11px;font-weight:700;letter-spacing:.1em;text-transform:uppercase;color:var(--dim)}.badge{background:var(--soft);border-radius:25px;padding:5px 11px;color:var(--accent);font-size:13px;font-weight:600}
main{padding:30px 0}.panel{background:var(--surface);border:1px solid var(--line);border-radius:16px;box-shadow:0 3px 10px #24395e04;margin-bottom:18px;padding:23px}
#live{margin:20px 0;display:grid;grid-template-columns:repeat(auto-fit,minmax(min(315px,100%),1fr));gap:12px}.channel{padding:15px 18px;background:#fff;border:1px solid var(--line);border-radius:13px;min-width:0}.name{font-size:16px;font-weight:650;overflow-wrap:anywhere}.state{font-weight:650;font-size:13px;color:var(--dim)}.state:before{content:"";display:inline-block;width:8px;height:8px;border-radius:50%;background:#98a4b8;margin-right:6px}.on{color:var(--green)}.on:before{background:#07977b}.oncard{background:#f0fcf7;border-color:#a9dfd0}.warn{color:#965303}.warn:before{background:#e59b3f}.channel .small{margin-top:6px;overflow-wrap:anywhere}
#tabs{gap:6px}#tabs button{border:1px solid var(--line);border-radius:23px;padding:7px 16px;overflow-wrap:anywhere}#tabs [aria-pressed=true]{background:var(--ink);color:white;border-color:var(--ink)}.controls{margin:22px 0 14px}
.kpis{display:grid;grid-template-columns:repeat(4,1fr);padding:21px 0}.stat{padding:0 22px;border-left:1px solid var(--line);min-width:0}.stat:first-child{border-left:none}.num{font-size:clamp(23px,2.25vw,32px);font-weight:650;letter-spacing:-.048em;margin:6px 0 2px;line-height:1.26}.stat .small{display:block}.stat:first-child .num{color:var(--accent)}
.charts{display:grid;gap:18px;grid-template-columns:minmax(0,2.1fr) minmax(265px,1fr)}.charts .panel{min-width:0}
#grid{display:grid;grid-template-columns:33px repeat(24,minmax(0,1fr));gap:4px;font-size:12px;color:var(--dim);align-items:center;margin:17px 0 12px;min-width:531px}#grid .hour{font-size:11px;text-align:center}
.cell,.swatch{background:#edf0f7;border-radius:5px;border:0;padding:0}.cell{height:22px;width:100%}.cell:hover,.cell.picked{outline:2px solid #19253d;outline-offset:1px}.cell:hover{background-color:var(--v)}.cell{background:var(--v)}.swatch{width:15px;height:13px;display:inline-block}.scale{display:flex;align-items:center;gap:4px;margin-left:auto}.legend{gap:8px}.scroll{overflow:auto;padding:3px 3px 4px;margin:0 -3px}
#by{display:flex;flex-direction:column;gap:15px;margin:18px 0 16px}.barrow{display:block;width:100%;background:transparent;border:none;text-align:left;padding:0}.barrow:hover{background:transparent;color:var(--accent)}.track{height:9px;background:#e9eef5;border-radius:8px;overflow:hidden;margin:7px 0 5px}.track span{height:100%;display:block;border-radius:8px}.barrow small{font-weight:400}.barrow .split{gap:3px;overflow-wrap:anywhere}
#insight{border-top:1px solid var(--line);padding-top:13px;color:var(--dim);font-size:14px}#insight b{color:var(--ink);font-size:17px;display:block;letter-spacing:-.02em;margin-top:4px}
#notice,#filterNote{border-radius:11px;background:#fff1d8;color:#71460d;padding:12px 15px;margin-bottom:15px}#filterNote{background:#eeebff;color:#42348d;margin:15px 0 0}#filterNote button{padding:3px 10px;font-size:13px}.text{color:var(--accent);background:transparent;padding:4px 6px;border:none}
#search{width:210px;font-size:14px}.tablewrap{margin:15px -23px 0;overflow-x:auto}table{border-collapse:collapse;width:100%;text-align:left;font-size:14px}th,td{padding:12px 14px;border-bottom:1px solid #e8ebf1;vertical-align:middle}th{background:#f6f8fb;color:var(--dim);font-size:12px;font-weight:600;white-space:nowrap}th:first-child,td:first-child{padding-left:23px}th:last-child,td:last-child{padding-right:23px}td:first-child{font-weight:600}td{overflow-wrap:anywhere}td.numcol,th.numcol{text-align:right;white-space:nowrap}td.time{white-space:nowrap;line-height:1.45}td small{display:block;font-weight:400;margin-top:2px}.dot{display:inline-block;background:var(--v);border-radius:40px;width:8px;height:8px;margin-right:7px}.empty{padding:29px 8px!important;text-align:center;font-weight:400!important;color:var(--dim)}
#pages{margin-top:16px}.pages button{padding:6px 12px}footer{padding:0 0 30px}.login{min-height:65vh;display:grid;place-items:center}.login article,dialog{width:min(450px,94%);margin:30px auto;padding:30px;background:#fff;border:1px solid var(--line);border-radius:17px;color:var(--ink)}dialog{margin:auto}dialog::backdrop{background:#17233870}dialog p,.login p{margin:12px 0}dialog input,.login input,.login button{display:block;width:100%;margin:10px 0 14px}dialog .flex{justify-content:flex-end}#consent{display:flex;gap:9px;align-items:flex-start;margin:16px 0;color:#7e461a;font-size:14px}#consent input{width:18px;height:18px;flex:none;margin:1px 0}#uploadInfo,#error{color:#8e4027;overflow-wrap:anywhere}#uploaded{margin:0 0 15px;color:var(--green)}
@media(max-width:975px){.charts{grid-template-columns:minmax(0,1fr);gap:0}.stat{padding:0 13px}.panel:not(.kpis){padding:18px}.tablewrap{margin-left:-18px;margin-right:-18px}#by{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(220px,100%),1fr))}.logo em{display:none}.kpis .small{font-size:12px}}
@media(max-width:725px){.kpis{grid-template-columns:1fr 1fr;padding:0}.stat{padding:15px;overflow-wrap:anywhere}.stat:nth-child(3){border-left:none}.stat:nth-child(n+3){border-top:1px solid var(--line)}main{padding-top:21px}.wrap{width:94%}.label{font-size:10px}.controls{margin-top:14px}.flex{gap:7px}select,button,#tabs button{font-size:13px;padding:8px 10px}#search{width:100%}.history-controls{width:100%;display:grid;grid-template-columns:1fr 115px}header .wrap{padding:12px 0}header .logo{font-size:16px}header button{font-size:12px;padding:7px}header .flex{gap:5px}#history table,#history tbody,#history tr{display:block}#history thead{display:none}#history tr{display:grid;grid-template-columns:1fr 1fr;gap:10px 15px;padding:13px 18px;border-bottom:1px solid var(--line)}#history td{padding:0;border:0;white-space:normal;text-align:left}#history td:before{content:attr(data-label);display:block;font-size:11px;color:var(--dim);font-weight:500}#history td.empty{grid-column:span 2}.pages{gap:4px}.pages button{font-size:13px}#grid{min-width:650px;gap:5px}.cell{height:25px}.legend .small{font-size:12px}}
</style>
</head>
<body>
<header><div class="wrap split">
<div class="logo"><svg aria-hidden="true" width="35" height="35" viewBox="0 0 36 36"><rect width="36" height="36" rx="10" fill="#5743ba"/><path d="M7 19v3m5-10v13m6-18v22m6-15v10m5-8v4" stroke="#fff" stroke-width="3" stroke-linecap="round"/></svg>Stream journal <em>Picarto</em></div>
<div class="flex" id="actions" hidden><button id="importBtn">Import history</button><button id="logOut" class="text">Sign out</button></div><span class="badge" id="archive" hidden>Offline snapshot</span>
</div></header>
<div id="gate" class="login" hidden><article><h1>Sign in</h1><p class="sub">Use your dashboard password to open your private stream history.</p>
<form id="login" method="post"><label for="password">Password</label><input id="password" type="password" autocomplete="current-password" required><button class="primary">View streams</button><p role="alert" id="error"></p></form></article></div>
<div id="loading" class="wrap" style="padding:36px 0">Opening stream history… <noscript>Enable JavaScript in a web browser to use this page.</noscript></div>
<main id="app" class="wrap" hidden>
<div id="notice" role="status" hidden></div><div id="uploaded" role="status" hidden></div>
<div class="split"><div><h1>Streaming activity</h1><p class="sub" id="period"></p></div>
<div class="flex"><span class="small" id="sync"></span><button id="refresh">Refresh</button></div></div>
<div id="live" hidden></div>
<div class="controls split">
<div id="tabs" class="flex" role="group" aria-label="Choose a streamer"></div>
<div class="flex">
<select id="days" aria-label="Date range"><option value="0">All time</option><option value="7">Last 7 days</option><option value="30">Last 30 days</option><option value="90">Last 90 days</option></select>
<select id="zone" aria-label="Time zone"></select>
</div></div>
<div id="stats" class="panel kpis"></div>
<div class="charts">
<section class="panel">
<h2>When streams start</h2><p class="sub">Select an hour to see the sessions that started then.</p>
<div class="scroll"><div id="grid" role="group" aria-label="Starts per weekday and hour"></div></div>
<div class="split legend"><span id="hover" class="small" aria-live="polite"></span><div id="scale" class="small scale"></div></div>
</section>
<section class="panel"><h2>Time by channel</h2><p class="sub">Hours from completed streams</p><div id="by"></div><div id="insight"></div></section>
</div>
<section id="history" class="panel">
<div class="split"><div><h2>Session history</h2><p class="sub" id="result"></p></div>
<div class="flex history-controls"><input id="search" type="search" placeholder="Search sessions" aria-label="Search channel, title or category">
<select id="sort" aria-label="Sort sessions"><option value="new">Newest first</option><option value="old">Oldest first</option><option value="long">Longest first</option><option value="peak">Peak viewers</option></select></div></div>
<div class="split" id="filterNote" hidden><span id="bucket"></span><button id="clear">Clear hour</button></div>
<div class="tablewrap"><table><thead><tr id="head"></tr></thead><tbody id="body"></tbody></table></div>
<div class="split" id="pages"><span class="small" id="page"></span><div class="flex pages"><button id="prev">Previous</button><button id="next">Next</button></div></div>
</section>
<footer class="small" id="foot"></footer>
</main>
<dialog id="import"><h2>Import completed streams</h2>
<p>Select the cleaned workbook <b>Streamtimes-complete.xlsx</b>. The first worksheet must begin with Streamer, Started and Ended in UTC.</p>
<p class="small">Only the streamer and times are imported. Matching starts are skipped. No old live alerts will be sent. The uploaded workbook is not retained. Maximum size 4 MB.</p>
<input id="file" type="file" accept=".xlsx" aria-label="History workbook">
<label id="consent"><input id="confirm" type="checkbox">I understand that the active Discord report will also include this imported history.</label>
<p id="uploadInfo" role="alert"></p>
<div class="flex"><button id="cancel">Cancel</button><button class="primary" id="send">Import sessions</button></div>
</dialog>
<script>
'use strict';
const snapshot = null; // Replaced only in the private, standalone preview.
const $ = id=>document.getElementById(id);
const text = (tag, value, cls='')=>{const el=document.createElement(tag);el.textContent=value;el.className=cls;return el};
const palette=['#6551c6','#079680','#c9773b','#4477c5','#b96282'];
const ramp=['#edf0f7','#e1dbff','#c5baf9','#a293ee','#806cd9','#503cb6'];
const dayNames=['Mon','Tue','Wed','Thu','Fri','Sat','Sun'];
const months=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
const two=n=>String(n).padStart(2,'0');
const count=n=>n.toLocaleString('en-AU');
const unit=n=>n===1?'stream':'streams';
const hours=s=>{const min=Math.round(s/60);return min>=60?count(Math.floor(min/60))+'h '+two(min%60)+'m':min?min+'m':s?Math.round(s)+'s':'0m'};
const exact=s=>Math.floor(s/3600)+':'+two(Math.floor(s/60)%60)+':'+two(s%60);
const hour=h=>two(h)+':00';
const slot=k=>dayNames[Math.floor(k/24)]+' '+hour(k%24)+'–'+hour(k%24+1);
const sum=rows=>rows.reduce((t,r)=>t+(r.ended-r.started),0);
const colour=name=>palette[Math.max(0,names.indexOf(name))%palette.length];
const num=v=>v==null?'—':count(v);
let payload,names=[],rows=[],view=[],selected='',cell=null,page=0,zone='',fmt;
let fetching=false,revision=0,active=false;
const pageSize=12;
function wall(timestamp){
  const p={};for(const part of fmt.formatToParts(timestamp*1000))p[part.type]=part.value;
  const serial=Date.UTC(+p.year,+p.month-1,+p.day)/86400000;
  return {day:serial,date:+p.day+' '+months[p.month-1]+' '+p.year,
    time:p.hour+':'+p.minute+':'+p.second,weekday:(serial+3)%7,hour:+p.hour};
}
function prepare(){
  zone=$('zone').value;
  fmt=new Intl.DateTimeFormat('en-GB',{timeZone:zone,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'});
  const canonical=new Map();
  for(const c of [...payload.channels.map(s=>s.name),...payload.rows.map(r=>r.channel)]){
    if(!canonical.has(c.toLowerCase()))canonical.set(c.toLowerCase(),c);
  }
  names=Array.from(canonical.values()).sort((a,b)=>a.localeCompare(b));
  if(!names.includes(selected))selected='';
  rows=payload.rows.map(r=>{
    const start=wall(r.started);
    return {...r,channel:canonical.get(r.channel.toLowerCase()),start,end:wall(r.ended),key:start.weekday*24+start.hour};
  });
  $('live').hidden=!!snapshot;
  $('refresh').hidden=!!snapshot;
  $('archive').hidden=!snapshot;
  $('sync').textContent=snapshot?'Saved copy · no live updates':'Updated '+wall(payload.now).time+' · refreshes every minute';
  $('live').replaceChildren();
  for(const c of payload.channels){
    const box=text('article','','channel'+(c.state==='Live'?' oncard':''));
    const line=text('div','','split');
    line.append(text('div',c.name,'name'),text('span',c.state,'state '+(c.state==='Live'?'on':c.state==='Offline'?'':'warn')));
    box.append(line);
    const a=c.active;
    if(a && c.state==='Live'){
      box.append(text('p',(a.title||'Untitled stream')+' · '+hours(Math.max(0,payload.now-a.started))+' so far'+(a.viewers==null?'':' · '+count(a.viewers)+' watching'),'small'));
    }
    const last=c.checked?wall(c.checked):null;
    box.append(text('p',last?'Last successful check '+(last.day===wall(payload.now).day?'':last.date+' ')+last.time:'Waiting for the first successful check','small'));
    $('live').append(box);
  }
  const note=snapshot?'This private copy contains previously recorded start and end times. It works offline.':'Times are estimated from successful Picarto checks. Viewer counts are samples. A dash means no data.';
  $('foot').textContent=note+' Totals include only completed streams. Overlapping sessions count separately. Date filters use the start date.';
  render();
}
function select(name){selected=name;reset();render()}
function reset(){cell=null;page=0;$('search').value=''}
function render(){
  const days=+$('days').value;
  const last=wall(payload.now).day;
  view=rows.filter(r=>(!selected||r.channel===selected)&&(!days||(last-r.start.day<days&&r.start.day<=last)));
  const shown=view.length;
  $('period').textContent=shown?view.at(-1).start.date+' – '+view[0].start.date+' · '+zone:
       (rows.length?'No completed sessions for this selection.':'Waiting for the first completed stream. New sessions will appear here automatically.');
  $('tabs').replaceChildren();
  for(const name of ['',...names]){
    const button=text('button',name||'All channels');
    button.setAttribute('aria-pressed',String(selected===name));
    button.onclick=()=>select(name);$('tabs').append(button);
  }
  const total=sum(view);
  const bins=Array(168).fill(0);const weekdays=Array(7).fill(0);
  const hourStarts=Array(24).fill(0);
  for(const r of view){bins[r.key]++;weekdays[r.start.weekday]++;hourStarts[r.start.hour]++}
  const most=Math.max(...hourStarts),h=hourStarts.indexOf(most);
  const winners=hourStarts.filter(n=>n===most).length;
  const longest=view.reduce((best,r)=>Math.max(best,r.ended-r.started),0);
  $('stats').replaceChildren();
  function stat(title,value,detail){
    const d=text('div','','stat');d.append(text('p',title,'label'),text('p',value,'num'),text('span',detail,'small'));$('stats').append(d);
  }
  stat('Streams',count(shown),count(new Set(view.map(r=>r.start.day)).size)+' distinct start dates');
  stat('Total time',hours(total),'Completed sessions');
  stat('Average length',shown?hours(total/shown):'—',shown?'Longest '+hours(longest):'Awaiting data');
  stat('Top start hour',shown?hour(h)+'–'+hour(h+1):'—',shown?count(most)+' starts'+(winners>1?' · tie across '+winners+' hours':' in this hour'):'Awaiting data');
  heat(bins);
  $('by').replaceChildren();
  const included=selected?[selected]:names;
  for(const name of included){
    const subset=view.filter(r=>r.channel===name), seconds=sum(subset);
    const b=text('button','','barrow');
    b.title=selected?'Show all channels':'Filter to '+name;
    b.onclick=()=>select(selected?'':name);
    const line=text('span','','split');
    line.append(text('strong',name),text('span',hours(seconds)));
    const track=text('div','','track'),fill=text('span','');
    const share=total?100*seconds/total:0;
    fill.style.width=share+'%';fill.style.background=colour(name);
    track.append(fill);b.append(line,track,text('small',count(subset.length)+' '+unit(subset.length)+(total?' · '+share.toFixed(1)+'% of time':'')));
    $('by').append(b);
  }
  const top=Math.max(...weekdays);
  const best=weekdays.map((n,i)=>n===top?dayNames[i]:null).filter(Boolean);
  $('insight').replaceChildren(text('span','Most frequent start day','label'),text('b',top?best.join(', '):'—'),text('span',top?top+' starts'+(best.length>1?' each':''):'No completed streams yet'));
  table();
}
function heat(bins){
  const high=Math.max(...bins);
  const grid=$('grid');
  grid.replaceChildren(text('span',''));
  for(let h=0;h<24;h++)grid.append(text('span',h%2?'':two(h),'hour'));
  const caption=k=>slot(k)+' · '+bins[k]+' '+unit(bins[k]);
  const hint=()=>{$('hover').textContent=cell!=null?caption(cell):high?'Busiest slot · '+caption(bins.indexOf(high)):'No start times yet'};
  bins.forEach((n,k)=>{
    if(k%24===0)grid.append(text('span',dayNames[k/24]));
    const b=text('button','','cell'+(cell===k?' picked':''));
    b.style.setProperty('--v',ramp[high?Math.ceil(n/high*(ramp.length-1)):0]);
    b.title=caption(k);b.setAttribute('aria-label',b.title);b.setAttribute('aria-pressed',String(k===cell));
    b.onmouseenter=b.onfocus=()=>{$('hover').textContent=b.title};
    b.onmouseleave=b.onblur=hint;
    b.onclick=()=>{
      cell=cell===k?null:k;page=0;$('search').value='';
      for(const btn of grid.querySelectorAll('button')){
        const pick=cell!==null&&btn===b;btn.classList.toggle('picked',pick);btn.setAttribute('aria-pressed',String(pick));
      }
      hint();table();$('history').scrollIntoView({block:'nearest'});
    };
    grid.append(b);
  });
  hint();$('scale').replaceChildren(text('span','0'));
  for(const c of ramp){const dot=text('span','','swatch');dot.style.background=c;$('scale').append(dot)}
  $('scale').append(text('span',high||'starts'));
}
function table(){
  const query=$('search').value.toLowerCase().trim(), mode=$('sort').value;
  const list=view.filter(r=>(cell==null||r.key===cell)&&(!query||[r.channel,r.title,r.category].some(v=>v&&v.toLowerCase().includes(query))));
  if(mode==='old')list.reverse();
  if(mode==='long')list.sort((a,b)=>(b.ended-b.started)-(a.ended-a.started));
  if(mode==='peak')list.sort((a,b)=>(b.peak??-1)-(a.peak??-1));
  $('filterNote').hidden=cell===null;
  if(cell!==null)$('bucket').textContent='Started on '+slot(cell)+' · '+zone;
  const total=list.length,numpages=Math.max(1,Math.ceil(total/pageSize));
  page=Math.max(0,Math.min(numpages-1,page));
  const first=page*pageSize;
  $('result').textContent=count(total)+' of '+count(view.length)+' sessions · '+zone;
  const metadata=view.some(r=>r.title||r.category);
  const viewers=view.some(r=>r.peak!=null);
  const titles=['Streamer','Started','Ended','Duration'];
  if(metadata)titles.push('Title / category');
  if(viewers)titles.push('Peak','Average');
  $('head').replaceChildren(...titles.map((name,i)=>text('th',name,i===3||i>=4+Number(metadata)?'numcol':'')));
  $('body').replaceChildren();
  for(const r of list.slice(first,first+pageSize)){
    const tr=text('tr','');
    function td(label,cls=''){
      const el=text('td',label,cls);el.dataset.label=titles[tr.children.length];tr.append(el);return el;
    }
    const channel=td(r.channel);
    const dot=text('span','','dot');dot.style.setProperty('--v',colour(r.channel));channel.prepend(dot);
    if(r.notes&&r.notes!=='Imported UTC times')channel.append(text('small',r.notes));
    for(const d of [r.start,r.end]){td(d.date,'time').append(text('small',d.time))}
    td(exact(r.ended-r.started),'numcol');
    if(metadata){const title=td(r.title||'—');if(r.category)title.append(text('small',r.category))}
    if(viewers){td(num(r.peak),'numcol');td(r.average==null?'—':r.average.toFixed(1),'numcol')}
    $('body').append(tr);
  }
  if(!total){const tr=text('tr',''),td=text('td',rows.length?'No sessions match these filters.':'Your completed streams will appear here.','empty');td.colSpan=titles.length;tr.append(td);$('body').append(tr)}
  $('page').textContent='Page '+(page+1)+' of '+numpages;
  $('prev').disabled=!page;$('next').disabled=page>=numpages-1;
}

function show(result){
  payload=result;
  if(!$('zone').options.length){
    for(const z of new Set([payload.zone,'UTC']))$('zone').add(new Option(z,z));
  }
  $('gate').hidden=$('loading').hidden=$('notice').hidden=true;
  $('actions').hidden=!!snapshot;
  $('app').hidden=false;
  active=true;prepare();
}
function gate(message=''){
  revision++;active=false;payload=null;rows=[];view=[];names=[];selected='';reset();
  $('loading').hidden=$('app').hidden=$('actions').hidden=true;
  $('gate').hidden=false;$('error').textContent=message;
  if($('import').open)$('import').close();
  for(const id of ['live','body','stats','by','grid','insight','tabs','period','result','uploaded'])$(id).replaceChildren();
  $('password').value='';
}
function post(path,body='',headers={}){
  return fetch(path,{method:'POST',body,credentials:'same-origin',cache:'no-store',
    headers:{'X-Picarto':'1',...headers}});
}
async function refresh(){
  if(snapshot||fetching)return;
  const current=revision;fetching=true;$('refresh').disabled=true;
  try{
    const resp=await fetch('/api/streams',{cache:'no-store',credentials:'same-origin'});
    if(current!==revision)return;
    if(resp.status===401){gate(active?'Your session ended. Please sign in again.':'');return}
    if(!resp.ok)throw Error();
    const data=await resp.json();
    if(current===revision)show(data);
  }catch{
    if(current!==revision)return;
    if(!active){gate('Cannot load the dashboard. Check the connection and use the HTTPS address.');return}
    $('notice').textContent='Refresh failed. Showing the last successful update. Retrying automatically.';
    $('notice').hidden=false;
  }finally{fetching=false;$('refresh').disabled=false}
}
$('login').onsubmit=async e=>{
  e.preventDefault();
  const value=$('password').value;$('password').value='';$('error').textContent='';
  try{
    const r=await post('/login',value);
    if(!r.ok){$('error').textContent=r.status===429?'Too many attempts. Wait a minute.':'Check your dashboard password.';return}
    await refresh();
    if(!active&&!$('error').textContent)$('error').textContent='Use the HTTPS address and allow cookies.';
  }catch{$('error').textContent='Could not sign in. Check your connection.'}
};
$('logOut').onclick=async()=>{
  gate();
  try{const r=await post('/logout');if(!r.ok&&r.status!==401)throw Error()}
  catch{$('error').textContent='Sign-out could not be confirmed. Clear site cookies on a shared device.'}
};
$('importBtn').onclick=()=>{
  $('file').value='';$('confirm').checked=false;$('uploadInfo').textContent='';
  $('consent').hidden=!payload.report;$('import').showModal();
};
$('cancel').onclick=()=>$('import').close();
$('send').onclick=async()=>{
  const file=$('file').files[0],info=$('uploadInfo');
  if(!file||!file.name.toLowerCase().endsWith('.xlsx')||file.size>4194304){info.textContent='Choose an .xlsx file up to 4 MB.';return}
  if(payload.report&&!$('confirm').checked){info.textContent='Please confirm who will receive this history.';return}
  $('send').disabled=true;info.textContent='Checking workbook…';
  try{
    const r=await post('/api/import',file,{'X-Report-Confirmed':$('confirm').checked?'yes':'no'});
    if(r.status===401){gate('Please sign in again.');return}
    if(!r.ok){info.textContent=({409:'Refresh and review the Discord report setting.',413:'This file is too large.',422:'Check the first sheet for Streamer, Started and Ended columns with completed UTC times. No rows were added.'})[r.status]||'Could not import. Please try again.';return}
    const data=await r.json();
    $('import').close();$('days').value='0';selected='';reset();
    $('uploaded').textContent=data.added?'Imported '+count(data.added)+' sessions. No old alerts were sent.':'No new sessions to add.';
    $('uploaded').hidden=false;await refresh();
  }catch{info.textContent='Connection interrupted. Refresh to check the total before trying again.'}
  finally{$('send').disabled=false}
};
$('refresh').onclick=refresh;
$('zone').onchange=()=>{reset();prepare()};
$('days').onchange=()=>{reset();render()};
$('sort').onchange=$('search').oninput=()=>{page=0;table()};
$('clear').onclick=()=>{cell=null;page=0;render()};
for(const [id,change] of [['prev',-1],['next',1]])$(id).onclick=()=>{page+=change;table();$('history').scrollIntoView({block:'start'})};
if(snapshot){show(snapshot)}
else{
  refresh();
  setInterval(()=>{if(active&&!document.hidden)refresh()},60000);
  document.addEventListener('visibilitychange',()=>{if(active&&!document.hidden)refresh()});
  window.addEventListener('pageshow',e=>{if(e.persisted)refresh()});
}
</script></body></html>
"""


if __name__ == "__main__":
    main()
