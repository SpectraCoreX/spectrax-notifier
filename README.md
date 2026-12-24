# spectrax-notifier

Sends a Telegram message when a SpectraX camera detects something or goes offline. It runs next to SpectraX, reads its event stream (`/api/v1/events/stream`) and needs only Python 3.11 or newer.

Messages look like this:

    front_door: person detected at 2026-12-24 18:03:11
    front_door: camera offline since 2026-12-24 18:20:45

Detection messages include a picture from the camera with the detected objects marked. **These pictures are uploaded to Telegram's servers.** Set `NOTIFIER_SEND_PHOTOS=0` to send text only.

## Setup

Install it in its own environment:

```bash
python3 -m venv venv
venv/bin/pip install -e .
```

Create the bot. In Telegram, open a chat with `@BotFather`, send `/newbot` and follow the prompts. BotFather replies with the bot token. Anyone who has it can control the bot, so treat it like a password.

Create the SpectraX API key, in the environment where SpectraX is installed. Read scope is enough. The key is printed once:

```bash
spectrax apikey create --name notifier --scope read
```

Create a file named `.env` in this directory, which git ignores, and make it readable only by you with `chmod 600 .env`:

```bash
SPECTRAX_URL=http://127.0.0.1:8080
SPECTRAX_API_KEY='sx_...'
TELEGRAM_BOT_TOKEN='123456:...'
TELEGRAM_CHAT_ID='...'
NOTIFIER_STATE_FILE=state/last-event-id
```

Find the chat ID. Send any message to your new bot, because a bot cannot write to you first. For a group, add the bot and send `/start` there. Then run this and look for `"chat":{"id":...}`. Group IDs are negative.

```bash
(. ./.env; curl -s "https://api.telegram.org/bot$TELEGRAM_BOT_TOKEN/getUpdates")
```

## Running

```bash
set -a; . ./.env; set +a
venv/bin/spectrax-notifier
```

It checks the bot token and chat when it starts, then runs until you stop it with Ctrl-C.

| Variable | Meaning |
|----------|---------|
| `SPECTRAX_URL` | Address of SpectraX, port 8080 unless you changed it |
| `SPECTRAX_API_KEY` | Read-scope API key |
| `TELEGRAM_BOT_TOKEN` | Token from BotFather |
| `TELEGRAM_CHAT_ID` | Chat that receives the messages |
| `NOTIFIER_STATE_FILE` | File holding the ID of the last handled event and any offline alerts still waiting |
| `NOTIFIER_COOLDOWN_SECONDS` | Optional, default 300. Minimum gap between detection messages from one camera; 0 sends them all |
| `NOTIFIER_OFFLINE_GRACE_SECONDS` | Optional, default 30. How long a camera must stay offline before a message is sent |
| `NOTIFIER_SEND_PHOTOS` | Optional, default 1. Set to 0 to send detections without a picture, so that no camera image goes to Telegram |

SpectraX serves plain HTTP. If the notifier runs on another machine, the API key crosses the network unencrypted.

## Behaviour

On the first run there is no saved position, so only events that happen from then on are sent. After that the notifier resumes where it stopped and sends what it missed, as far back as SpectraX keeps events (30 days by default). Each message shows when the event happened. If the notifier is stopped at the wrong moment, a message can arrive twice.

SpectraX reports a detection every 5 seconds while something is in view, which is why detections have a cooldown.

The picture is the camera's current frame, fetched about 0.1 seconds after the detection is reported. It can differ slightly from the frame that triggered the message, and may miss something that moves very fast. The message is sent as text only if the detection is more than 3 seconds old, if SpectraX does not return a picture within a few seconds, or if Telegram refuses it. Pictures are never saved to disk or logged by the notifier.

SpectraX also reports a camera as offline after a single failed read. The notifier waits for the grace period and sends nothing if the camera comes back. It checks when SpectraX sends something, at least every 15 seconds, so an alert can come up to 15 seconds after the grace period ends. A waiting alert survives a restart of the notifier.

Some outages produce no message:

- SpectraX itself stopping or crashing. Its shutdown looks the same as every camera going offline, so alerts wait while the notifier is disconnected, and the grace period starts again after it reconnects. Cameras that do not come back are reported then.
- A camera that was already unreachable when SpectraX started. SpectraX only reports a change.

SpectraX names a camera after the last part of its path. Two cameras with paths `front/cam` and `back/cam` are both called `cam`: their messages look the same, and one coming online cancels a waiting offline alert for the other.

If SpectraX or Telegram is unreachable, the notifier retries, waiting up to 60 seconds between attempts, or as long as Telegram asks. A message Telegram refuses is logged and skipped. The notifier exits with an error if SpectraX rejects the API key or Telegram rejects the token, or if the chat is unknown at startup.

If you delete the SpectraX recordings database, delete the state file too. Event IDs restart from 1, and SpectraX sends nothing until they pass the saved one.

## Development

```bash
venv/bin/pip install -e ".[dev]"
venv/bin/pytest --cov=spectrax_notifier
venv/bin/ruff check .
```

The tests use fake SpectraX and Telegram servers on 127.0.0.1.
