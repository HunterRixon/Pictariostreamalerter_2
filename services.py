"""Read Picarto status and publish Discord alerts and optional workbook snapshots."""
import json
import math
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlsplit

import httpx

from history import Status
from workbook import INVALID

XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


class ServiceError(Exception):
    """Short diagnostic that never contains a webhook URL or response body."""
    def __init__(self, message, delay=0):
        super().__init__(message)
        self.delay = delay


def _seconds(value):
    try:
        return max(0, math.ceil(float(value)))
    except (ValueError, TypeError, OverflowError):
        return 0


def _json(response):
    try:
        obj = response.json()
        return obj if isinstance(obj, dict) else {}
    except (ValueError, RecursionError):
        return {}


def _check(response, service):
    if response.is_success:
        return
    retry = _seconds(response.headers.get("Retry-After"))
    if response.status_code == 429:
        retry = max(retry, _seconds(_json(response).get("retry_after")), 1)
    elif response.status_code in (400, 401, 403, 404, 413):
        retry = max(retry, 900)
    raise ServiceError(f"{service} HTTP {response.status_code}", retry)


def _flag(value):
    if type(value) is bool:
        return value
    if type(value) is int and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        return {"true": True, "false": False, "1": True, "0": False}.get(value.strip().lower())
    return None


def _text(value):
    if isinstance(value, str):
        return " ".join(INVALID.sub("", value).split())[:2000] or None


def _image(value):
    if isinstance(value, str) and re.fullmatch(r"https?://[^\s<>]{1,1900}", value):
        return value


def picarto(client, channel):
    response = client.get(f"https://api.picarto.tv/api/v1/channel/name/{channel}")
    _check(response, "Picarto")
    data = _json(response)
    online = _flag(data.get("online"))
    if online is None or data.get("error"):
        raise ServiceError("Picarto returned no valid online status")
    if not online:
        return Status(False)
    v = data.get("viewers")
    if isinstance(v, str) and re.fullmatch(r"[0-9]{1,10}", v):
        v = int(v)
    if type(v) is not int or not 0 <= v <= 10**10:
        v = None
    category = data.get("category")
    if isinstance(category, dict):
        category = category.get("name")
    images = data.get("thumbnails")
    preview = None
    if isinstance(images, dict):
        preview = (_image(images.get("web")) or _image(images.get("mobile"))
                   or _image(images.get("thumbnail")))
    return Status(True, _text(data.get("title")), _text(category), v,
                  _flag(data.get("adult")), _image(data.get("avatar")), preview)


@dataclass(frozen=True)
class Webhook:
    url: str = field(repr=False)
    destination: str
    thread: str | None = None

    @classmethod
    def parse(cls, value):
        # Use only HTTPS Discord endpoints. Never store the token in SQLite.
        parts = urlsplit(value.strip())
        path = re.fullmatch(r"/api(?:/v[0-9]+)?/webhooks/([0-9]+)/([A-Za-z0-9_.-]+)/?", parts.path)
        host = re.fullmatch(r"(?:(?:canary|ptb)\.)?discord(?:app)?\.com", parts.netloc.lower())
        thread = parse_qs(parts.query).get("thread_id", [None])[0]
        if not (parts.scheme == "https" and host and path and (not thread or thread.isdecimal())):
            raise ValueError("Expected a Discord webhook URL")
        hook_id, token = path.groups()
        return cls(f"https://discord.com/api/v10/webhooks/{hook_id}/{token}",
                   hook_id + "/" + (thread or ""), thread)

    def publish(self, client, payload, message_id=None, book=None):
        params = {"thread_id": self.thread} if self.thread else {}
        url, method = self.url, "POST"
        if message_id:
            url += "/messages/" + message_id
            method = "PATCH"
        else:
            params["wait"] = "true"
        payload = {**payload, "allowed_mentions": {"parse": []}}
        if book is None:
            body = {"json": payload}
        else:
            name = "Streamtimes.xlsx"
            payload["attachments"] = [{"id": 0, "filename": name}]
            body = {"data": {"payload_json": json.dumps(payload)},
                    "files": {"files[0]": (name, book, XLSX)}}
        response = client.request(method, url, params=params, **body)
        obj = _json(response)
        if message_id and response.status_code == 404 and obj.get("code") == 10008:
            # Recreate a deleted message, never loop on a deleted webhook.
            return self.publish(client, payload, book=book)
        if response.status_code == 400 and "embeds" in payload:
            embed = payload["embeds"][0]
            if "thumbnail" in embed or "image" in embed:
                plain = {k: v for k, v in embed.items() if k not in ("image", "thumbnail")}
                return self.publish(client, {"embeds": [plain]}, message_id)
        _check(response, "Discord")
        result = obj.get("id")
        if not isinstance(result, str) or not result.isdecimal():
            raise ServiceError("Discord returned no message ID")
        return result


def duration(seconds):
    hours, rest = divmod(seconds, 3600)
    mins, secs = divmod(rest, 60)
    return f"{hours}h {mins:02}m {secs:02}s"


def alert(row):
    name = row["channel"]
    ended = row["ended"]
    fields = []

    def add(label, value):
        fields.append({"name": label, "value": str(value)[:500], "inline": True})

    add("Category", row["category"] or "Unknown")
    if ended is None:
        add("Viewers", row["viewers"] if row["viewers"] is not None else "Unknown")
        add("Adult", {None: "Unknown", 0: "No", 1: "Yes"}[row["adult"]])
    else:
        add("Streamed for", duration(ended - row["started"]))
        if row["peak"] is not None:
            add("Peak viewers", row["peak"])
    add("First seen live", f"<t:{row['started']}:F>")
    if ended is not None:
        add("Ended (estimated)", f"<t:{ended}:F>")
    if row["notes"]:
        add("Timing", row["notes"])
    embed = {
        "title": f"{name} is LIVE on Picarto" if ended is None else f"{name} is no longer streaming",
        "url": f"https://picarto.tv/{name}",
        "description": row["title"] or "Untitled stream",
        "color": 0x18876D if ended is None else 0x486378,
        "fields": fields,
        "timestamp": datetime.fromtimestamp(ended or row["started"], timezone.utc).isoformat(),
        "footer": {"text": "Picarto stream alert"},
    }
    if row["avatar"]:
        embed["thumbnail"] = {"url": row["avatar"]}
    if row["preview"] and ended is None:
        embed["image"] = {"url": row["preview"]}
    return {"embeds": [embed]}
