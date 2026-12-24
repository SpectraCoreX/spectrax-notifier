"""Sends a Telegram message when SpectraX detects something or a camera goes offline.

Delivery is at least once: the position in the event stream is saved only after an
event is handled, so a crash can repeat a message but not lose one.
"""

import json
import logging
import os
import re
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from http.client import HTTPException
from pathlib import Path
from time import monotonic
from urllib.error import HTTPError
from urllib.request import Request, urlopen

READ_TIMEOUT = 45.0  # SpectraX sends a keepalive every 15 s; allow two to go missing
TELEGRAM_TIMEOUT = 30.0
MAX_BACKOFF = 60
DEFAULT_COOLDOWN = 300.0
DEFAULT_OFFLINE_GRACE = 30.0
TELEGRAM_API = "https://api.telegram.org"

log = logging.getLogger("spectrax_notifier")


@dataclass(frozen=True)
class Config:
    spectrax_url: str
    api_key: str = field(repr=False)
    bot_token: str = field(repr=False)
    chat_id: str
    state_file: Path
    cooldown: float
    offline_grace: float


class MessageRejected(Exception):
    """Telegram will never accept this request; retrying is pointless."""


def _seconds(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name) or default)
    except ValueError:
        value = -1
    if not value >= 0:  # also catches nan
        raise SystemExit(f"{name} must be a number, 0 or more")
    return value


def load_config() -> Config:
    """Read the environment, or exit naming every variable that is missing or invalid."""
    names = (
        "SPECTRAX_URL",
        "SPECTRAX_API_KEY",
        "TELEGRAM_BOT_TOKEN",
        "TELEGRAM_CHAT_ID",
        "NOTIFIER_STATE_FILE",
    )
    values = {name: os.environ.get(name, "").strip() for name in names}
    if missing := [name for name, value in values.items() if not value]:
        raise SystemExit(f"Missing environment variables: {', '.join(missing)}")
    if not values["SPECTRAX_URL"].startswith(("http://", "https://")):
        raise SystemExit("SPECTRAX_URL must start with http:// or https://")
    # http.client quotes the whole header or URL in its error if it holds such characters.
    for name in ("SPECTRAX_API_KEY", "TELEGRAM_BOT_TOKEN"):
        if not re.fullmatch(r"[!-~]+", values[name]):
            raise SystemExit(f"{name} contains spaces or non-ASCII characters")
    return Config(
        spectrax_url=values["SPECTRAX_URL"].rstrip("/"),
        api_key=values["SPECTRAX_API_KEY"],
        bot_token=values["TELEGRAM_BOT_TOKEN"],
        chat_id=values["TELEGRAM_CHAT_ID"],
        state_file=Path(values["NOTIFIER_STATE_FILE"]).expanduser(),
        cooldown=_seconds("NOTIFIER_COOLDOWN_SECONDS", DEFAULT_COOLDOWN),
        offline_grace=_seconds("NOTIFIER_OFFLINE_GRACE_SECONDS", DEFAULT_OFFLINE_GRACE),
    )


def backoff() -> Iterator[int]:
    delay = 1
    while True:
        yield delay
        delay = min(delay * 2, MAX_BACKOFF)


# --- state file -----------------------------------------------------------


def load_state(path: Path) -> tuple[int | None, dict[str, str]]:
    """Return the last handled event ID and the pending offline alerts (camera -> time)."""
    try:
        state = json.loads(path.read_text())
        return int(state["last_id"]), dict(state["pending"])
    except FileNotFoundError:
        return None, {}
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise SystemExit(f"Cannot read the notifier state from {path}: {e!r}") from e


def save_state(path: Path, last_id: int, pending: dict[str, str]) -> None:
    """Replace the file atomically. Exits on failure, or the same events would be resent."""
    temporary = path.with_name(path.name + ".tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(temporary, "w") as f:
            json.dump({"last_id": last_id, "pending": pending}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary, path)
    except OSError as e:
        raise SystemExit(f"Cannot save the notifier state to {path}: {e}") from e


# --- Telegram -------------------------------------------------------------


def call_telegram(config: Config, method: str, **payload: str) -> None:
    """Call a Bot API method, retrying until Telegram accepts or permanently rejects it."""
    request = Request(
        f"{TELEGRAM_API}/bot{config.bot_token}/{method}",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    for delay in backoff():
        try:
            with urlopen(request, timeout=TELEGRAM_TIMEOUT):
                return
        except HTTPError as e:
            if e.code in (401, 404):
                raise SystemExit(f"Telegram rejected TELEGRAM_BOT_TOKEN (HTTP {e.code})") from None
            body = _error_body(e)
            reason = f"HTTP {e.code} {body.get('description', '')}".strip()
            if e.code == 429:
                delay = (body.get("parameters") or {}).get("retry_after") or delay
            elif e.code < 500:
                raise MessageRejected(reason) from None
        except (OSError, HTTPException) as e:
            reason = str(e) or type(e).__name__
        log.warning("Telegram %s failed: %s; retrying in %s s", method, reason, delay)
        time.sleep(delay)


def _error_body(error: HTTPError) -> dict:
    with error:
        try:
            body = json.loads(error.read())
        except (OSError, HTTPException, ValueError):  # a proxy's HTML page, for example
            return {}
    return body if isinstance(body, dict) else {}


# --- SpectraX -------------------------------------------------------------


def stream_events(config: Config, last_id: int | None) -> Iterator[dict | None]:
    """Yield events after ``last_id`` (only new ones if None), and None for each keepalive."""
    request = Request(
        f"{config.spectrax_url}/api/v1/events/stream", headers={"Accept": "text/event-stream"}
    )
    # "Unredirected" keeps the key from following a redirect to another host.
    request.add_unredirected_header("Authorization", f"Bearer {config.api_key}")
    if last_id is not None:
        request.add_header("Last-Event-ID", str(last_id))
    with urlopen(request, timeout=READ_TIMEOUT) as response:
        data = None
        for line in response:
            if line.startswith(b":"):
                yield None
            elif line.startswith(b"data:"):  # always a single line, holding the id and type
                data = line[len(b"data:") :]
            elif line == b"\n" and data is not None:
                yield json.loads(data)
                data = None


# --- notifier -------------------------------------------------------------


def _local_time(ts: str) -> str:
    return datetime.fromisoformat(ts).astimezone().strftime("%Y-%m-%d %H:%M:%S")


class Notifier:
    """Turns events into messages and tracks what a restart needs to continue."""

    def __init__(self, config: Config):
        self.config = config
        self.last_id, self.pending = load_state(config.state_file)
        self.last_sent: dict[str, datetime] = {}  # last detection message per stream ID
        # Seconds spent waiting for events on this connection, and that value when each
        # pending alert started. Time spent sending to Telegram does not count, because a
        # stream.online may be queued behind it. Reconnecting restarts every grace period.
        self.waited = 0.0
        self.held_from: dict[str, float] = {}

    def save(self) -> None:
        save_state(self.config.state_file, self.last_id, self.pending)

    def send(self, text: str) -> bool:
        """Send a message; False if Telegram refused it for good."""
        try:
            call_telegram(self.config, "sendMessage", chat_id=self.config.chat_id, text=text)
        except MessageRejected as e:
            log.error("Skipping message %r, Telegram rejected it: %s", text, e)
            return False
        log.info("Sent: %s", text)
        return True

    def handle(self, event: dict) -> None:
        data = event["data"]
        # Stream IDs change whenever SpectraX starts, so alerts are matched by camera name.
        camera = data.get("stream_name") or data.get("name") or event["stream_id"]
        if event["type"] in ("detection.started", "detection.updated"):
            self.handle_detection(camera, event)
        elif event["type"] == "stream.offline":
            self.pending = {camera: event["ts"], **self.pending}
            self.held_from = {camera: self.waited, **self.held_from}
        elif event["type"] == "stream.online":
            self.drop_pending(camera)

    def handle_detection(self, camera: str, event: dict) -> None:
        # Event time, so that replayed events are thinned out like live ones.
        happened = datetime.fromisoformat(event["ts"])
        if previous := self.last_sent.get(event["stream_id"]):
            elapsed = (happened - previous).total_seconds()
            if 0 <= elapsed < self.config.cooldown:
                return
        objects = event["data"].get("objects") or []
        classes = ", ".join(dict.fromkeys(o.get("class", "object") for o in objects))
        if self.send(f"{camera}: {classes or 'object'} detected at {_local_time(event['ts'])}"):
            self.last_sent = {**self.last_sent, event["stream_id"]: happened}

    def drop_pending(self, camera: str) -> None:
        self.pending = {c: ts for c, ts in self.pending.items() if c != camera}
        self.held_from = {c: start for c, start in self.held_from.items() if c != camera}

    def send_due_alerts(self) -> None:
        for camera, ts in self.pending.items():
            if self.waited - self.held_from[camera] >= self.config.offline_grace:
                self.send(f"{camera}: camera offline since {_local_time(ts)}")
                self.drop_pending(camera)
                self.save()

    def follow(self) -> Iterator[None]:
        """Process one connection until it ends, yielding whenever the server sent something."""
        self.waited = 0.0
        self.held_from = dict.fromkeys(self.pending, 0.0)
        waiting_since = None  # the time to the first item is mostly connecting, so not counted
        for event in stream_events(self.config, self.last_id):
            if waiting_since is not None:
                self.waited += monotonic() - waiting_since
            if event is not None:
                event_id = int(event["id"])
                if self.last_id is None:  # so a crash during the very first event repeats it
                    self.last_id = event_id - 1
                    self.save()
                self.handle(event)
                self.last_id = event_id
                self.save()
            self.send_due_alerts()
            yield
            waiting_since = monotonic()

    def run(self) -> None:
        """Follow the event stream forever. Exits only when retrying cannot help."""
        if self.last_id is None:
            log.info("No saved position: only events from now on will be sent")
        else:
            self.save()  # find out now if the file is not writable
        try:
            call_telegram(self.config, "getChat", chat_id=self.config.chat_id)
        except MessageRejected as e:
            raise SystemExit(f"Telegram rejected TELEGRAM_CHAT_ID: {e}") from None

        delays = backoff()
        while True:
            try:
                for _ in self.follow():
                    delays = backoff()
                reason = "connection closed"
            except HTTPError as e:
                e.close()
                if e.code in (401, 403):
                    raise SystemExit(
                        f"SpectraX rejected SPECTRAX_API_KEY (HTTP {e.code})"
                    ) from None
                reason = f"HTTP {e.code}"
            except (OSError, HTTPException) as e:
                reason = str(e) or type(e).__name__
            delay = next(delays)
            log.warning("SpectraX event stream: %s; reconnecting in %s s", reason, delay)
            time.sleep(delay)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        Notifier(load_config()).run()
    except KeyboardInterrupt:
        raise SystemExit(0) from None


if __name__ == "__main__":
    main()
