"""Picarto stream logger for a single Railway worker. See README.md for setup."""
import argparse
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
            while not stop.is_set():
                start = time.monotonic()
                watcher.tick()
                stop.wait(max(1, cfg.interval - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
