"""Runs ``main()`` against a fake SpectraX and a fake Telegram, both on 127.0.0.1.

A test scripts the SSE connections SpectraX will accept. Once they are used up the
fake answers 401, which makes the notifier exit, so no test needs to stop it.
"""

import json
import logging
import threading
from datetime import datetime
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import spectrax_notifier

API_KEY = "sx_secret-api-key"
BOT_TOKEN = "123456:secret-bot-token"
KEEPALIVE = ": keepalive\n\n"
JPEG = b"\xff\xd8\xff\xe0" + bytes(range(256)) + b"\r\n--\r\n\n\r\xff\xd9\r\n"


def event(id_, type_="detection.started", ts="2026-12-24T10:00:00+00:00", stream="uuid-1", **data):
    """An SSE frame as written by ``_sse`` in spectrax/events.py."""
    if type_.startswith("detection"):
        data.setdefault("objects", [{"class": "person", "confidence": 0.9, "bbox": [1, 2, 3, 4]}])
    envelope = {
        "v": 1, "id": str(id_), "type": type_, "ts": ts, "stream_id": stream, "data": data,
    }  # fmt: skip
    return f"id: {id_}\nevent: {type_}\ndata: {json.dumps(envelope)}\n\n"


def offline(id_, **kwargs):
    return event(id_, "stream.offline", **kwargs)


class Hang:
    """Marks a connection that stays open and silent after its frames."""


class Fakes:
    def __init__(self):
        self.connections = []  # each: an HTTP status, or a list of frames
        self.stream_requests = []  # headers of each SSE request
        self.telegram_replies = []  # (status, body) for the next sendMessage calls
        self.chat_reply = (200, {"ok": True})
        self.telegram_requests = []  # (path, payload)
        self.snapshot = (200, JPEG)  # or Hang
        self.snapshot_requests = []  # (path, headers)
        self.release = threading.Event()

    @property
    def texts(self):
        """Text of every sendMessage attempt, including failed ones."""
        return [p["text"] for path, p in self.telegram_requests if path.endswith("/sendMessage")]

    @property
    def attempts(self):
        """(method, text) of every message attempt, with or without a picture."""
        return [
            (path.rsplit("/", 1)[1], p.get("text") or p.get("caption"))
            for path, p in self.telegram_requests
            if not path.endswith("/getChat")
        ]

    @property
    def methods(self):
        return [method for method, _ in self.attempts]

    @property
    def resumed_from(self):
        return [headers.get("Last-Event-ID") for headers in self.stream_requests]


def parse_multipart(content_type, body):
    """Decode a form with the standard library's MIME parser."""
    message = BytesParser().parsebytes(f"Content-Type: {content_type}\r\n\r\n".encode() + body)
    assert message.is_multipart()
    assert not message.defects
    form = {}
    for part in message.get_payload():
        assert part.get_content_disposition() == "form-data"
        name = part.get_param("name", header="Content-Disposition")
        value = part.get_payload(decode=True)
        if part.get_filename():
            assert part.get_content_type() == "image/jpeg"
            form[name] = value
        else:
            form[name] = value.decode()
    return form


def make_handler(fakes):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # chunked, like uvicorn

        def log_message(self, *args):
            pass

        def reply(self, status, body):
            if isinstance(body, dict):
                body = json.dumps(body)
            raw = body.encode() if isinstance(body, str) else body
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "/elsewhere.jpg")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path.endswith(".jpg"):
                fakes.snapshot_requests.append((self.path, self.headers))
                if fakes.snapshot is Hang:
                    self.close_connection = True
                    return fakes.release.wait(5)
                if self.path == "/elsewhere.jpg":
                    return self.reply(200, "<html>Login</html>")
                return self.reply(*fakes.snapshot)
            assert self.path == "/api/v1/events/stream"
            fakes.stream_requests.append(self.headers)
            script = fakes.connections.pop(0) if fakes.connections else 401
            if isinstance(script, int):
                return self.reply(script, {"error": {"code": "x", "message": "x"}})
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.close_connection = True
            for frame in script:
                if frame is Hang:
                    fakes.release.wait(5)
                    return None
                self.wfile.write(f"{len(frame.encode()):x}\r\n{frame}\r\n".encode())
            return None  # closed without the final chunk, like a killed server

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            content_type = self.headers["Content-Type"]
            if content_type == "application/json":
                payload = json.loads(body)
            else:
                payload = parse_multipart(content_type, body)
            fakes.telegram_requests.append((self.path, payload))
            if self.path.endswith("/getChat"):
                return self.reply(*fakes.chat_reply)
            replies = fakes.telegram_replies
            return self.reply(*(replies.pop(0) if replies else (200, {"ok": True})))

    return Handler


@pytest.fixture
def fakes():
    return Fakes()


@pytest.fixture
def server(fakes):
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(fakes))
    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.01}).start()
    yield f"http://127.0.0.1:{httpd.server_port}"
    fakes.release.set()
    httpd.shutdown()
    httpd.server_close()


@pytest.fixture
def state(tmp_path):
    return tmp_path / "state" / "last-event-id"


@pytest.fixture
def sleeps(monkeypatch):
    recorded = []
    monkeypatch.setattr(spectrax_notifier.time, "sleep", recorded.append)
    return recorded


@pytest.fixture(autouse=True)
def environment(monkeypatch, server, state, sleeps):
    monkeypatch.setattr(spectrax_notifier, "TELEGRAM_API", server)
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("SPECTRAX_URL", server + "/")
    monkeypatch.setenv("SPECTRAX_API_KEY", API_KEY)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", BOT_TOKEN)
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-100200")
    monkeypatch.setenv("NOTIFIER_STATE_FILE", str(state))
    monkeypatch.delenv("NOTIFIER_COOLDOWN_SECONDS", raising=False)
    monkeypatch.delenv("NOTIFIER_SEND_PHOTOS", raising=False)
    # Most tests are not about the grace period; those that are call use_default_grace().
    monkeypatch.setenv("NOTIFIER_OFFLINE_GRACE_SECONDS", "0")


def run():
    """Run until the notifier exits; return its error message."""
    with pytest.raises(SystemExit) as exit_:
        spectrax_notifier.main()
    return str(exit_.value)


def save(state, last_id):
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text(json.dumps({"last_id": last_id, "pending": {}}))


def saved_id(state):
    return json.loads(state.read_text())["last_id"]


@pytest.fixture
def use_default_grace(monkeypatch):
    """Default grace period on a fake clock: a keepalive takes 15 s, a sleep its own length."""
    monkeypatch.delenv("NOTIFIER_OFFLINE_GRACE_SECONDS")
    now = 1000.0
    stream_events = spectrax_notifier.stream_events

    def advance(seconds):
        nonlocal now
        now += seconds

    def timed_events(*args):
        for item in stream_events(*args):
            if item is None:
                advance(15)
            yield item

    monkeypatch.setattr(spectrax_notifier, "monotonic", lambda: now, raising=False)
    monkeypatch.setattr(spectrax_notifier, "stream_events", timed_events)
    monkeypatch.setattr(spectrax_notifier.time, "sleep", advance)


# --- what gets sent -------------------------------------------------------


def test_notifies_on_detections_and_offline_only(fakes, state):
    fakes.connections = [[
        event(1, "stream.online", stream_name="Door"),
        event(2, stream_name="Door"),
        event(3, "recording.completed", stream_name="Door"),
        KEEPALIVE,
        offline(4, stream_name="Door"),
        event(5, "stream.online", stream_name="Door"),
    ]]  # fmt: skip
    run()
    assert len(fakes.texts) == 2
    assert fakes.texts[0].startswith("Door: person detected at 2026-12-24 ")
    assert fakes.texts[1].startswith("Door: camera offline since 2026-12-24 ")
    assert saved_id(state) == 5  # ignored events advance the position too


@pytest.mark.parametrize(
    ("data", "label"),
    [
        ({"stream_name": "Door", "name": "x"}, "Door"),
        ({"name": "cam1"}, "cam1"),  # stream events stored before stream_name existed
        ({}, "uuid-1"),
    ],
)
def test_camera_label_falls_back_to_the_stream_id(fakes, data, label):
    fakes.connections = [[offline(1, **data)]]
    run()
    assert fakes.texts[0].startswith(f"{label}: ")


def test_each_object_class_is_listed_once(fakes):
    objects = [{"class": "person"}, {"class": "dog"}, {"class": "person"}]
    fakes.connections = [[event(1, objects=objects), event(2, stream="uuid-2", objects=[])]]
    run()
    assert ": person, dog detected at" in fakes.texts[0]
    assert ": object detected at" in fakes.texts[1]


def test_message_is_plain_text(fakes):
    name = '*Dör* <a href="x">_[é](y)'
    fakes.connections = [[offline(1, stream_name=name)]]
    run()
    path, payload = fakes.telegram_requests[-1]
    assert path == f"/bot{BOT_TOKEN}/sendMessage"
    assert set(payload) == {"chat_id", "text"}  # no parse_mode
    assert payload["chat_id"] == "-100200"
    assert payload["text"].startswith(name)


# --- cooldown -------------------------------------------------------------


def test_cooldown_is_per_camera_and_offline_bypasses_it(fakes):
    fakes.connections = [[
        event(1, ts="2026-12-24T10:00:00+00:00", stream_name="A"),
        event(2, "detection.updated", ts="2026-12-24T10:00:05+00:00", stream_name="A"),
        event(3, ts="2026-12-24T10:00:06+00:00", stream="uuid-2", stream_name="B"),
        offline(4, ts="2026-12-24T10:00:07+00:00", stream_name="A"),
        event(5, ts="2026-12-24T10:04:59+00:00", stream_name="A"),
        event(6, "detection.updated", ts="2026-12-24T10:05:00+00:00", stream_name="A"),
    ]]  # fmt: skip
    run()
    assert [t.split(" at ")[0].split(" since ")[0] for t in fakes.texts] == [
        "A: person detected",
        "B: person detected",
        "A: camera offline",
        "A: person detected",
    ]


def test_cooldown_can_be_turned_off(fakes, monkeypatch):
    monkeypatch.setenv("NOTIFIER_COOLDOWN_SECONDS", "0")
    fakes.connections = [[event(1), event(2, "detection.updated")]]
    run()
    assert len(fakes.texts) == 2


# --- offline grace period -------------------------------------------------


def online(id_, **kwargs):
    return event(id_, "stream.online", **kwargs)


@pytest.mark.usefixtures("use_default_grace")
def test_flap_within_the_grace_period_sends_nothing(fakes):
    fakes.connections = [[
        offline(1, stream_name="Door"), KEEPALIVE,
        online(2, stream_name="Door"), *[KEEPALIVE] * 5,
    ]]  # fmt: skip
    run()
    assert fakes.texts == []


@pytest.mark.usefixtures("use_default_grace")
def test_real_outage_sends_one_alert_after_the_grace_period(fakes):
    fakes.connections = [[offline(1, stream_name="Door"), KEEPALIVE]]
    run()
    assert fakes.texts == []  # 15 s so far
    fakes.connections = [[
        online(2, stream_name="Garden"), *[KEEPALIVE] * 5, online(3, stream_name="Door"),
    ]]  # fmt: skip
    run()
    assert len(fakes.texts) == 1
    assert fakes.texts[0].startswith("Door: camera offline since 2026-12-24 ")


@pytest.mark.usefixtures("use_default_grace")
def test_spectrax_restart_sends_nothing(fakes):
    # Down for minutes; the cameras return under new stream IDs, one of them before the other.
    fakes.connections = [
        [offline(1, stream_name="A"), offline(2, stream="uuid-2", stream_name="B"), KEEPALIVE],
        *[503] * 6,
        [
            online(3, stream="uuid-3", stream_name="A"), KEEPALIVE,
            online(4, stream="uuid-4", stream_name="B"), *[KEEPALIVE] * 5,
        ],
    ]  # fmt: skip
    run()
    assert fakes.texts == []


@pytest.mark.usefixtures("use_default_grace")
def test_camera_that_does_not_return_after_a_spectrax_restart_is_reported(fakes):
    fakes.connections = [[offline(1, stream_name="A")], 503, [KEEPALIVE] * 5]
    run()
    assert len(fakes.texts) == 1


@pytest.mark.usefixtures("use_default_grace")
def test_notifier_restart_keeps_a_pending_alert(fakes, state):
    fakes.connections = [[offline(1, stream_name="Door")]]
    run()
    assert fakes.texts == []
    assert saved_id(state) == 1
    fakes.connections = [[KEEPALIVE] * 5]
    run()
    assert [t.split(" since ")[0] for t in fakes.texts] == ["Door: camera offline"]
    fakes.connections = [[KEEPALIVE] * 5]
    run()
    assert len(fakes.texts) == 1


@pytest.mark.usefixtures("use_default_grace")
def test_alert_is_repeated_if_stopped_before_it_was_sent(fakes):
    fakes.connections = [[offline(1, stream_name="Door"), KEEPALIVE, KEEPALIVE]]
    fakes.telegram_replies = [(401, {})]
    assert "TELEGRAM_BOT_TOKEN" in run()
    fakes.connections = [[KEEPALIVE] * 5]
    run()
    assert len(fakes.texts) == 2  # the failed attempt and the repeat


@pytest.mark.usefixtures("use_default_grace")
def test_waiting_for_telegram_does_not_use_up_the_grace_period(fakes):
    # The camera is already back online, but that event is still queued behind the detection.
    fakes.connections = [[
        offline(1, stream_name="Door"),
        event(2, stream="uuid-2", stream_name="Garden"),
        event(3, "recording.completed", stream="uuid-2", stream_name="Garden"),
        online(4, stream_name="Door"),
    ]]  # fmt: skip
    fakes.telegram_replies = [(429, {"parameters": {"retry_after": 300}})]
    run()
    assert [t.split(":")[0] for t in fakes.texts] == ["Garden", "Garden"]


# --- pictures -------------------------------------------------------------


@pytest.fixture
def now(monkeypatch):
    """Freeze the wall clock 1 s after the default event time, which makes events fresh.

    In every other test the events are old, so they are sent as text.
    """

    def set_age(seconds):
        happened = datetime.fromisoformat("2026-12-24T10:00:00+00:00").timestamp()
        monkeypatch.setattr(spectrax_notifier.time, "time", lambda: happened + seconds)

    set_age(1)
    return set_age


@pytest.mark.usefixtures("now")
def test_fresh_detection_is_sent_once_as_a_picture_with_the_text_as_caption(fakes, state):
    fakes.connections = [[event(1, stream_name="Dör")]]
    run()
    assert fakes.methods == ["sendPhoto"]
    path, form = fakes.telegram_requests[-1]
    assert path == f"/bot{BOT_TOKEN}/sendPhoto"
    assert set(form) == {"chat_id", "caption", "photo"}  # no parse_mode
    assert form["chat_id"] == "-100200"
    assert form["caption"].startswith("Dör: person detected at 2026-12-24 ")
    assert form["photo"] == JPEG
    ((path, headers),) = fakes.snapshot_requests
    assert path == "/api/v1/streams/uuid-1/snapshot.jpg"
    assert headers["Authorization"] == f"Bearer {API_KEY}"
    assert saved_id(state) == 1


@pytest.mark.usefixtures("now")
def test_picture_is_fetched_after_the_wait(fakes, monkeypatch):
    fakes.snapshot = (200, b"\xff\xd8\xfffirst glimpse")

    def sleep(_):
        fakes.snapshot = (200, JPEG)

    monkeypatch.setattr(spectrax_notifier.time, "sleep", sleep)
    fakes.connections = [[event(1)]]
    run()
    assert fakes.telegram_requests[-1][1]["photo"] == JPEG


@pytest.mark.parametrize(("age", "wait"), [(0, 3), (1, 2), (5, 0), (-2, 3)])
def test_picture_is_taken_3_seconds_after_the_detection(fakes, now, sleeps, age, wait):
    now(age)
    fakes.connections = [[event(1)]]
    run()
    assert fakes.methods == ["sendPhoto"]
    assert sleeps[0] == wait


def test_cameras_detecting_together_share_the_wait(fakes, now, monkeypatch):
    slept = []

    def sleep(seconds):
        slept.append(seconds)
        now(sum(slept))

    now(0)
    monkeypatch.setattr(spectrax_notifier.time, "sleep", sleep)
    fakes.telegram_replies = [(429, {"parameters": {"retry_after": 1}})]
    fakes.connections = [[event(1, stream_name="A"), event(2, stream="uuid-2", stream_name="B")]]
    run()
    assert [(method, text[0]) for method, text in fakes.attempts] == [
        ("sendPhoto", "A"),
        ("sendPhoto", "A"),
        ("sendPhoto", "B"),
    ]
    assert sum(slept) <= 5  # one wait of 3 s, the retry and the reconnect


@pytest.mark.usefixtures("now")
def test_no_snapshot_is_fetched_for_offline_or_cooled_down_events(fakes):
    fakes.connections = [[event(1), event(2, "detection.updated"), offline(3)]]
    run()
    assert fakes.methods == ["sendPhoto", "sendMessage"]
    assert len(fakes.snapshot_requests) == 1


@pytest.mark.parametrize(
    ("age", "method"), [(10, "sendPhoto"), (11, "sendMessage"), (-11, "sendMessage")]
)
def test_only_a_fresh_event_gets_a_picture(fakes, now, age, method):
    now(age)
    fakes.connections = [[event(1)]]
    run()
    assert fakes.methods == [method]
    assert len(fakes.snapshot_requests) == (method == "sendPhoto")


@pytest.mark.usefixtures("now")
@pytest.mark.parametrize(
    "snapshot",
    [
        (404, {"error": {"code": "not_found", "message": "x"}}),
        (401, {}),
        (500, {}),
        (302, ""),
        (200, b""),
        (200, "<html>not a picture</html>"),
        (200, JPEG + bytes(10_000_000)),
        Hang,
    ],
    ids=["404", "401", "500", "redirect", "empty", "not-jpeg", "oversized", "timeout"],
)
def test_without_a_usable_snapshot_the_text_is_sent_once(fakes, state, monkeypatch, snapshot):
    monkeypatch.setattr(spectrax_notifier, "SNAPSHOT_TIMEOUT", 0.2, raising=False)
    fakes.snapshot = snapshot
    fakes.connections = [[event(1)]]
    run()
    assert fakes.methods == ["sendMessage"]
    assert ": person detected at" in fakes.texts[0]
    assert [path for path, _ in fakes.snapshot_requests].count(
        "/api/v1/streams/uuid-1/snapshot.jpg"
    ) == 1  # no retries
    assert all(h["Authorization"] is None for _, h in fakes.snapshot_requests[1:])  # redirected
    assert saved_id(state) == 1


@pytest.mark.usefixtures("now")
@pytest.mark.parametrize("status", [400, 413])
def test_rejected_picture_is_replaced_by_the_text(fakes, status):
    fakes.telegram_replies = [(status, {"description": "Bad Request: IMAGE_PROCESS_FAILED"})]
    fakes.connections = [[event(1), event(2, "detection.updated")]]
    run()
    assert fakes.methods == ["sendPhoto", "sendMessage"]  # and the cooldown has started
    assert fakes.attempts[0][1] == fakes.attempts[1][1]


@pytest.mark.usefixtures("now")
def test_transient_errors_retry_the_same_picture_without_a_text(fakes, sleeps):
    fakes.telegram_replies = [(429, {"parameters": {"retry_after": 37}}), (502, "")]
    fakes.connections = [[event(1)]]
    run()
    assert fakes.methods == ["sendPhoto"] * 3
    assert {form["photo"] for _, form in fakes.telegram_requests[1:]} == {JPEG}
    assert 37 in sleeps
    assert len(fakes.snapshot_requests) == 1


@pytest.mark.usefixtures("now")
def test_text_too_long_for_a_caption_is_sent_without_a_picture(fakes, sleeps):
    fakes.connections = [[event(1, stream_name="x" * 1024)]]
    run()
    assert fakes.methods == ["sendMessage"]
    assert sleeps == [1]  # only the reconnect


@pytest.mark.usefixtures("now")
@pytest.mark.parametrize(
    ("value", "method"),
    [("0", "sendMessage"), ("False", "sendMessage"), ("1", "sendPhoto"), ("", "sendPhoto")],
)
def test_pictures_can_be_turned_off(fakes, monkeypatch, sleeps, value, method):
    monkeypatch.setenv("NOTIFIER_SEND_PHOTOS", value)
    fakes.connections = [[event(1)]]
    run()
    assert fakes.methods == [method]
    assert sleeps == ([2, 1] if method == "sendPhoto" else [1])  # the last is the reconnect
    assert len(fakes.snapshot_requests) == (method == "sendPhoto")


@pytest.mark.usefixtures("now")
def test_picture_failures_do_not_log_secrets_or_the_picture(fakes, caplog, capfd, monkeypatch):
    caplog.set_level(logging.DEBUG)
    monkeypatch.setenv("NOTIFIER_COOLDOWN_SECONDS", "0")
    fakes.telegram_replies = [(429, {}), (500, {}), (400, {}), (400, {})]
    fakes.connections = [[event(1), event(2)]]
    messages = [run()]
    for snapshot in [(404, {}), (302, ""), (200, "PRIVATE")]:
        fakes.snapshot = snapshot
        fakes.connections = [[event(3)]]
        messages.append(run())
    fakes.snapshot = (200, JPEG)
    fakes.telegram_replies = [(401, {})]
    fakes.connections = [[event(4)]]
    messages.append(run())
    output = "".join([caplog.text, *capfd.readouterr(), *messages])
    assert "without a picture" in output
    for private in (API_KEY, BOT_TOKEN, "secret", "PRIVATE", "xff"):
        assert private not in output


# --- position and reconnecting --------------------------------------------


def test_first_run_asks_for_live_events_only(fakes):
    fakes.connections = [[KEEPALIVE]]
    run()
    assert fakes.resumed_from[0] is None


def test_reconnects_with_last_event_id(fakes):
    fakes.connections = [[offline(7)], [offline(8)]]
    run()
    assert fakes.resumed_from == [None, "7", "8"]
    assert len(fakes.texts) == 2
    assert {h["Authorization"] for h in fakes.stream_requests} == {f"Bearer {API_KEY}"}


def test_restart_resumes_from_the_state_file(fakes, state):
    fakes.connections = [[offline(7)]]
    run()
    fakes.stream_requests.clear()
    fakes.connections = [[offline(8)]]
    run()
    assert fakes.resumed_from == ["7", "8"]
    assert saved_id(state) == 8
    assert [p.name for p in state.parent.iterdir()] == [state.name]  # no temp file left


def test_event_cut_off_mid_frame_is_not_handled(fakes, state):
    save(state, 6)
    fakes.connections = [[offline(7)[:-1]]]
    run()
    assert fakes.texts == []
    assert fakes.resumed_from == ["6", "6"]


@pytest.mark.parametrize("saved", [None, 6])
def test_event_is_redelivered_if_stopped_before_it_was_sent(fakes, state, saved):
    if saved is not None:
        save(state, saved)
    fakes.connections = [[event(7)]]
    fakes.telegram_replies = [(401, {"ok": False, "description": "Unauthorized"})]
    run()
    assert saved_id(state) == 6
    fakes.stream_requests.clear()
    run()
    assert fakes.resumed_from == ["6"]


def test_dead_connection_times_out_and_reconnects(fakes, monkeypatch):
    monkeypatch.setattr(spectrax_notifier, "READ_TIMEOUT", 0.2)
    fakes.connections = [[offline(7), Hang]]
    run()
    assert fakes.resumed_from == [None, "7"]


def test_read_timeout_allows_for_a_missed_keepalive():
    assert spectrax_notifier.READ_TIMEOUT > 2 * 15  # KEEPALIVE_SECONDS in spectrax/events.py


def test_backoff_is_capped_and_resets_once_data_arrives(fakes, sleeps):
    fakes.connections = [503] * 8 + [[KEEPALIVE], 503]
    run()
    assert sleeps == [1, 2, 4, 8, 16, 32, 60, 60, 1, 2]


def test_unreachable_spectrax_is_retried(fakes, monkeypatch, sleeps):
    monkeypatch.setenv("SPECTRAX_URL", "http://127.0.0.1:1")  # nothing listens there

    def stop_after_three(delay):
        sleeps.append(delay)
        if len(sleeps) == 3:
            raise SystemExit("stopped by the test")

    monkeypatch.setattr(spectrax_notifier.time, "sleep", stop_after_three)
    assert run() == "stopped by the test"
    assert sleeps == [1, 2, 4]


@pytest.mark.parametrize("status", [401, 403])
def test_rejected_api_key_exits(fakes, status):
    fakes.connections = [status]
    assert "SPECTRAX_API_KEY" in run()
    assert len(fakes.stream_requests) == 1


# --- Telegram failures ----------------------------------------------------


def test_429_waits_for_retry_after(fakes, state, sleeps):
    fakes.connections = [[offline(1)]]
    fakes.telegram_replies = [(429, {"ok": False, "parameters": {"retry_after": 37}})]
    run()
    assert sleeps[0] == 37
    assert len(fakes.texts) == 2
    assert saved_id(state) == 1


def test_5xx_is_retried_until_it_works(fakes, state, sleeps):
    fakes.connections = [[offline(1)]]
    fakes.telegram_replies = [(502, "<html>Bad Gateway</html>"), (500, {"ok": False})]
    run()
    assert sleeps[:2] == [1, 2]
    assert len(fakes.texts) == 3
    assert saved_id(state) == 1


@pytest.mark.parametrize("status", [400, 403])
def test_permanently_rejected_message_is_skipped(fakes, state, caplog, status):
    fakes.connections = [[offline(1, stream_name="A"), offline(2, stream_name="B")]]
    fakes.telegram_replies = [(status, {"ok": False, "description": "Bad Request: nope"})]
    run()
    assert [t[0] for t in fakes.texts] == ["A", "B"]
    assert saved_id(state) == 2
    assert "Bad Request: nope" in caplog.text


@pytest.mark.parametrize("status", [401, 404])  # 404: Telegram does not recognise the token
def test_invalid_bot_token_exits_before_reading_events(fakes, status):
    fakes.chat_reply = (status, {"ok": False, "description": "Unauthorized"})
    assert "TELEGRAM_BOT_TOKEN" in run()
    assert fakes.stream_requests == []


def test_unknown_chat_exits_before_reading_events(fakes):
    fakes.chat_reply = (400, {"ok": False, "description": "Bad Request: chat not found"})
    message = run()
    assert "TELEGRAM_CHAT_ID" in message
    assert "chat not found" in message
    assert fakes.stream_requests == []


# --- configuration and state file -----------------------------------------


def test_missing_variables_are_all_named(monkeypatch):
    monkeypatch.delenv("SPECTRAX_API_KEY")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", " ")
    message = run()
    assert "SPECTRAX_API_KEY" in message
    assert "TELEGRAM_CHAT_ID" in message
    assert "TELEGRAM_BOT_TOKEN" not in message


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("SPECTRAX_URL", "localhost:8080"),
        ("SPECTRAX_API_KEY", "secret\nkey"),
        ("TELEGRAM_BOT_TOKEN", "secret token"),
        ("TELEGRAM_BOT_TOKEN", "secret’token"),
        ("NOTIFIER_COOLDOWN_SECONDS", "soon"),
        ("NOTIFIER_COOLDOWN_SECONDS", "-1"),
        ("NOTIFIER_COOLDOWN_SECONDS", "nan"),
        ("NOTIFIER_OFFLINE_GRACE_SECONDS", "-1"),
        ("NOTIFIER_SEND_PHOTOS", "nope"),
    ],
)
def test_invalid_values_exit_naming_the_variable(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    message = run()
    assert name in message
    assert "secret" not in message


@pytest.mark.parametrize("content", ["", "garbage", "[]", "{}", '{"last_id": "x", "pending": {}}'])
def test_corrupt_state_file_exits(fakes, state, content):
    state.parent.mkdir()
    state.write_text(content)
    assert str(state) in run()
    assert fakes.stream_requests == []


@pytest.mark.parametrize("saved", [None, 6])
def test_unwritable_state_exits_before_sending(fakes, state, saved):
    # Otherwise each restart would replay and resend the same events.
    if saved is not None:
        save(state, saved)
        state.parent.chmod(0o500)
    else:
        state.parent.write_text("a file where the directory should be")
    fakes.connections = [[offline(7)]]
    try:
        assert str(state) in run()
    finally:
        state.parent.chmod(0o700)
    assert fakes.texts == []


# --- secrets --------------------------------------------------------------


def test_secrets_never_reach_logs_or_errors(fakes, caplog, capfd, monkeypatch, server):
    caplog.set_level(logging.DEBUG)
    fakes.connections = [503, [offline(1), offline(2), offline(3)]]
    fakes.telegram_replies = [(429, {}), (500, {}), (400, {"description": "no"}), (403, {})]
    messages = [run()]
    fakes.chat_reply = (401, {})
    messages.append(run())

    def stop(_):
        raise SystemExit("stopped by the test")

    monkeypatch.setattr(spectrax_notifier.time, "sleep", stop)
    monkeypatch.setattr(spectrax_notifier, "TELEGRAM_API", "http://127.0.0.1:1")
    messages.append(run())  # connection refused by Telegram
    output = "".join([caplog.text, *capfd.readouterr(), *messages])
    assert "retrying" in output
    for secret in (API_KEY, BOT_TOKEN, "secret"):
        assert secret not in output
