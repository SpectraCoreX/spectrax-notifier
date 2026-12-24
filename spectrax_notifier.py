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
from urllib.error import HTTPError
from urllib.request import Request, urlopen

READ_TIMEOUT = 45.0  # SpectraX sends a keepalive every 15 s; allow two to go missing
TELEGRAM_TIMEOUT = 30.0
MAX_BACKOFF = 60
DEFAULT_COOLDOWN = 300.0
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


class MessageRejected(Exception):
    """Telegram will never accept this request; retrying is pointless."""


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
    try:
        cooldown = float(os.environ.get("NOTIFIER_COOLDOWN_SECONDS") or DEFAULT_COOLDOWN)
    except ValueError:
        cooldown = -1
    if not cooldown >= 0:  # also catches nan
        raise SystemExit("NOTIFIER_COOLDOWN_SECONDS must be a number, 0 or more")
    return Config(
        spectrax_url=values["SPECTRAX_URL"].rstrip("/"),
        api_key=values["SPECTRAX_API_KEY"],
        bot_token=values["TELEGRAM_BOT_TOKEN"],
        chat_id=values["TELEGRAM_CHAT_ID"],
        state_file=Path(values["NOTIFIER_STATE_FILE"]).expanduser(),
        cooldown=cooldown,
    )


def backoff() -> Iterator[int]:
    delay = 1
    while True:
        yield delay
        delay = min(delay * 2, MAX_BACKOFF)


# --- state file -----------------------------------------------------------


def load_last_id(path: Path) -> int | None:
    try:
        return int(path.read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        raise SystemExit(f"Cannot read the last event ID from {path}: {e}") from e


def save_last_id(path: Path, last_id: int) -> None:
    """Replace the file atomically. Exits on failure, or the same events would be resent."""
    temporary = path.with_name(path.name + ".tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(temporary, "w") as f:
            f.write(str(last_id))
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary, path)
    except OSError as e:
        raise SystemExit(f"Cannot save the last event ID to {path}: {e}") from e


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


def handle(config: Config, event: dict, last_sent: dict[str, datetime]) -> None:
    """Send a message if the event deserves one. ``last_sent`` tracks the cooldown."""
    data, camera = event["data"], event["stream_id"]
    is_detection = event["type"] in ("detection.started", "detection.updated")
    if not is_detection and event["type"] != "stream.offline":
        return
    # Event time, so that replayed events are thinned out like live ones.
    happened = datetime.fromisoformat(event["ts"])
    if is_detection and (previous := last_sent.get(camera)):
        elapsed = (happened - previous).total_seconds()
        if 0 <= elapsed < config.cooldown:
            return

    label = data.get("stream_name") or data.get("name") or camera
    when = happened.astimezone().strftime("%Y-%m-%d %H:%M:%S")
    if is_detection:
        classes = dict.fromkeys(o.get("class", "object") for o in data.get("objects") or [])
        text = f"{label}: {', '.join(classes) or 'object'} detected at {when}"
    else:
        text = f"{label}: camera offline since {when}"
    try:
        call_telegram(config, "sendMessage", chat_id=config.chat_id, text=text)
    except MessageRejected as e:
        log.error("Skipping event %s, Telegram rejected the message: %s", event["id"], e)
        return
    log.info("Sent event %s: %s", event["id"], text)
    if is_detection:
        last_sent[camera] = happened


def run(config: Config) -> None:
    """Follow the event stream forever. Exits only when retrying cannot help."""
    last_id = load_last_id(config.state_file)
    if last_id is None:
        log.info("No saved position: only events from now on will be sent")
    else:
        save_last_id(config.state_file, last_id)  # find out now if the file is not writable
    try:
        call_telegram(config, "getChat", chat_id=config.chat_id)
    except MessageRejected as e:
        raise SystemExit(f"Telegram rejected TELEGRAM_CHAT_ID: {e}") from None

    last_sent: dict[str, datetime] = {}
    delays = backoff()
    while True:
        try:
            for event in stream_events(config, last_id):
                delays = backoff()
                if event is None:
                    continue
                event_id = int(event["id"])
                if last_id is None:  # so a crash during the very first event repeats it
                    save_last_id(config.state_file, event_id - 1)
                handle(config, event, last_sent)
                last_id = event_id
                save_last_id(config.state_file, last_id)
            reason = "connection closed"
        except HTTPError as e:
            e.close()
            if e.code in (401, 403):
                raise SystemExit(f"SpectraX rejected SPECTRAX_API_KEY (HTTP {e.code})") from None
            reason = f"HTTP {e.code}"
        except (OSError, HTTPException) as e:
            reason = str(e) or type(e).__name__
        delay = next(delays)
        log.warning("SpectraX event stream: %s; reconnecting in %s s", reason, delay)
        time.sleep(delay)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        run(load_config())
    except KeyboardInterrupt:
        raise SystemExit(0) from None


if __name__ == "__main__":
    main()
