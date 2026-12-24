# spectrax-notifier

Telegram alerts for [SpectraX](https://github.com/SpectraCoreX/SpectraX), the local surveillance system. You get a message when a camera detects something or goes offline:

    front_door: person detected at 2026-12-24 18:03:11
    front_door: camera offline since 2026-12-24 18:20:45

Detection messages include a picture from the camera with the detected objects marked. **These pictures are uploaded to Telegram's servers.** You can turn them off during setup.

## Setup

You need SpectraX installed ([instructions](https://github.com/SpectraCoreX/SpectraX#quick-start)) and a Telegram account. Run these in the SpectraX folder:

```bash
source venv/bin/activate
pip install -e ".[notifier]"     # 1. install the notifier
spectrax notifier setup          # 2. connect your Telegram bot
spectrax                         # 3. start everything
```

Step 2 tells you how to create a bot with `@BotFather`, then asks for its token, finds your chat and creates the API key. From then on, `spectrax` starts and stops the notifier too.

| To | Do this |
|----|---------|
| Check that alerts are on | `spectrax doctor` |
| Change the bot, the chat or the pictures | Run `spectrax notifier setup` again, then restart SpectraX |
| Turn alerts off | Delete `notifier.env` in the SpectraX state folder, then restart SpectraX |

The state folder is `~/Library/Application Support/spectrax` on macOS and `~/.local/share/spectrax` on Linux.

## Instructions for AI agents

To have an AI coding agent do the setup, give it this repository's address and ask it to follow this section.

Agent, follow these steps in order. Stop and tell the user if a check fails.

1. Find the SpectraX checkout. If there is none, first follow "Instructions for AI agents" in the [SpectraX README](https://github.com/SpectraCoreX/SpectraX#instructions-for-ai-agents), which also covers this notifier.
2. In that folder, run `venv/bin/pip install -e ".[notifier]"`. Check: `venv/bin/spectrax-notifier` exists.
3. Ask the user to run `venv/bin/spectrax notifier setup` in their own terminal and answer its questions. You cannot run it: it needs a terminal and asks for a secret.
4. Run `venv/bin/spectrax doctor`. Check: the output contains `Telegram alerts: on`.
5. If SpectraX is already running, ask the user to restart it. Do not stop it yourself, because it may be recording.

Rules:

- Never ask the user to paste the bot token or an API key into the chat.
- Never print, read aloud or commit `notifier.env` or `.env`. They hold secrets.
- Do not start `spectrax-notifier` by hand when SpectraX starts it. Two copies send every alert twice.

## Running it without SpectraX starting it

Use this to run the notifier on another computer or as its own service. It needs only Python 3.11 or newer.

```bash
git clone https://github.com/SpectraCoreX/spectrax-notifier.git
cd spectrax-notifier
python3 -m venv venv
venv/bin/pip install -e .
```

Create a bot with `@BotFather` in Telegram. Create the API key where SpectraX is installed. It is printed once:

```bash
spectrax apikey create --name notifier --scope read
```

Create a file named `.env` in this folder, which git ignores, and run `chmod 600 .env`:

```bash
SPECTRAX_URL=http://127.0.0.1:8080
SPECTRAX_API_KEY='sx_...'
TELEGRAM_BOT_TOKEN='123456:...'
TELEGRAM_CHAT_ID='...'
NOTIFIER_STATE_FILE=state/last-event-id
```

To find the chat ID, send your bot any message, then run this and look for `"chat":{"id":...}`. Group IDs are negative.

```bash
(. ./.env; curl -s "https://api.telegram.org/bot$TELEGRAM_BOT_TOKEN/getUpdates")
```

Start it. Press Ctrl+C to stop:

```bash
set -a; . ./.env; set +a
venv/bin/spectrax-notifier
```

SpectraX serves plain HTTP. If the notifier runs on another computer, the API key crosses the network unencrypted.

## Settings

Set these in `notifier.env` when SpectraX starts the notifier, or in `.env` otherwise.

| Variable | Meaning |
|----------|---------|
| `SPECTRAX_URL` | Address of SpectraX. Filled in when SpectraX starts the notifier |
| `SPECTRAX_API_KEY` | Read-scope API key |
| `TELEGRAM_BOT_TOKEN` | Token from BotFather. Anyone who has it can control the bot |
| `TELEGRAM_CHAT_ID` | Chat that receives the messages |
| `NOTIFIER_STATE_FILE` | File holding the ID of the last handled event and any offline alerts still waiting. Filled in when SpectraX starts the notifier |
| `NOTIFIER_COOLDOWN_SECONDS` | Optional, default 300. Minimum gap between detection messages from one camera; 0 sends them all |
| `NOTIFIER_OFFLINE_GRACE_SECONDS` | Optional, default 30. How long a camera must stay offline before a message is sent |
| `NOTIFIER_SEND_PHOTOS` | Optional, default 1. Set to 0 to send detections without a picture, so that no camera image goes to Telegram |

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

## License

Apache License 2.0. See [LICENSE](LICENSE).
