# Telegram File Share Bot

A small Telegram bot that turns any file you DM it into a shareable link.

## How it works

1. You DM the bot a file — document, photo, video, audio, voice, GIF, sticker, or video note — with or without a caption. Plain text messages are rejected.
2. The bot **copies** that message into a private storage group (permanent backup).
3. The bot replies with:
   - a deep link of the form `https://t.me/<your_bot>?start=<token>`,
   - the unique **token** for that upload (2 letters + 4 digits, e.g. `AB1234`),
   - and a hint that anyone can run `/get <token>` to retrieve it.
4. When anyone opens the link (or runs `/get <token>`), the bot copies the file into their chat and shows a live countdown (`Auto-deletes in 14s · downloads: 3`) that ticks every second.
5. **15 seconds later** the bot deletes that copy from their chat. The copy in the storage group is kept forever, so the link can be reused — and the download counter increments each time someone fetches it.

The "15 seconds" is configurable via the `AUTO_DELETE_SECONDS` environment variable.

## One-time setup

### 1. Create the bot

Talk to [@BotFather](https://t.me/BotFather) on Telegram:

```
/newbot
```

Follow the prompts and copy the API token it gives you. **Also run** `/setprivacy` → choose your bot → `Disable` so the bot can read all messages it receives in groups (only matters if you ever decide to use it inside a group; not strictly required for DM-only usage).

### 2. Create the storage group

1. In Telegram, create a new **private group**.
2. Add your bot as a member, then promote it to **admin** with at least these permissions:
   - Delete Messages (not strictly needed, but useful)
   - Post Messages / send messages
3. Forward any message from the storage group to [@userinfobot](https://t.me/userinfobot) or [@RawDataBot](https://t.me/RawDataBot) to find the chat ID. Supergroup IDs look like `-1001234567890`.

### 3. Configure environment

```bash
cp .env.example .env
# edit .env and fill in TELEGRAM_BOT_TOKEN, TELEGRAM_STORAGE_CHAT_ID, and TELEGRAM_ADMIN_IDS
```

`TELEGRAM_ADMIN_IDS` is a comma-separated list of numeric Telegram user IDs allowed to **upload** files and run `/pre`. Everyone else can still open share links and run `/get <token>`, but cannot create new uploads. Find your own user ID by messaging [@userinfobot](https://t.me/userinfobot).

### 4. Install and run

Requires Python 3.10+.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python bot.py
```

You should see logs like `Application started`. DM your bot a file to test.

## Hosting

The bot must run somewhere 24/7 to receive Telegram updates. Cheap options:

- **Fly.io** — deploy as a long-running app; free tier covers a single tiny VM.
- **Railway / Render** — push the repo, set the env vars, `python bot.py` as the start command.
- **Your own VPS** — run under `systemd` or `tmux`. Sample unit:

  ```ini
  [Unit]
  Description=Telegram file share bot
  After=network.target

  [Service]
  WorkingDirectory=/opt/telegram-file-bot
  EnvironmentFile=/opt/telegram-file-bot/.env
  ExecStart=/opt/telegram-file-bot/.venv/bin/python bot.py
  Restart=always

  [Install]
  WantedBy=multi-user.target
  ```

## Persistent storage (important)

The bot keeps two kinds of state:

1. **The actual file bytes** — stored permanently in your private storage group on Telegram's servers via `copyMessage`. The bot never deletes them, and they survive every restart, redeploy, and reinstall on its own.
2. **The token → message-ID map (`bot.db`)** — a small SQLite file on the bot's local disk. **If `bot.db` is wiped, every existing share link breaks.** The files in the storage group are still there, but the bot no longer knows which token points to which message, so users get *"That token is invalid or unknown."*

This matters in practice on container hosts that wipe local disk on every redeploy:

- **Fly.io** — create a volume and mount it, e.g. `fly volumes create bot_data --size 1`, then in `fly.toml`:

  ```toml
  [[mounts]]
    source = "bot_data"
    destination = "/data"
  ```

  and set `DATABASE_PATH=/data/bot.db`.

- **Railway / Render** — attach a persistent disk to the service and set `DATABASE_PATH` to a path inside it (e.g. `/var/data/bot.db`). Without a disk, every redeploy invalidates every share link you have ever sent.
- **Docker** — bind-mount or volume-mount the directory holding `bot.db` (e.g. `-v telegram_bot_data:/data` plus `DATABASE_PATH=/data/bot.db`).
- **VPS / systemd** — point `DATABASE_PATH` at a stable location like `/var/lib/telegram-file-bot/bot.db`. The bot creates the parent directory on first boot.

On startup the bot logs the absolute path of the SQLite file plus the current row counts so you can confirm at a glance that it's pointing at the persistent location and that previous data is still there:

```
SQLite store at /data/bot.db — files=124, known_users=88, downloads=973
```

The database runs in **WAL mode with `synchronous=FULL`**, so writes survive process kills and OS crashes; you do not need to do anything special to flush it.

## Commands

- `/start` — short usage help (anyone).
- `/start <token>` — open via deep link to fetch a file by token (anyone).
- `/get <token>` — fetch a file by token directly without using a link (anyone).
- `/pre` — view a personal history (anyone):
  - **Admins** see every file uploaded to the bot, with upload time, total download count, token, and share link.
  - **Regular users** see their own download history — every file they fetched, with the timestamp, token, and share link.
- `/reset` — clear your own `/pre` listing (anyone). Storage files, share links, and download counters are **not** affected; existing tokens keep working.
- `/broadcast <text>` — admins only; send a message to every known user. You can also reply to any message and run `/broadcast` to broadcast that message (text or file).
- `/help` — show available commands. Admins see all commands; regular users see only the user-facing ones.
- `/price` — anyone; show the saved price list. Admins additionally enter edit mode: their next plain-text DM (any formatting and premium emojis preserved) replaces the saved price list. `/price remove` clears it.
- `/discount` — same flow as `/price` but for a discount message. `/discount remove` clears it.
- DM the bot any file — admins upload it (token + share link returned). Non-admins' messages (text or file) are forwarded to every admin so they can answer.
- Admins reply to a forwarded user message (using Telegram's reply feature) to send a response back through the bot.

## Files

- `bot.py` — handlers, deep links, live countdown, entrypoint.
- `db.py` — tiny SQLite wrapper that maps share tokens to message IDs and tracks per-token download counts.
- `requirements.txt` — `python-telegram-bot[job-queue]` and `python-dotenv`.
- `.env.example` — template for required environment variables.

## Notes / limitations

- The bot uses Telegram's `copyMessage` API, so the file lives entirely on Telegram's servers — nothing is downloaded to disk by the bot itself.
- Telegram's bot API caps regular file uploads at **50 MB**. Files larger than that can't be received via the bot API.
- Tokens are 2 uppercase letters followed by 4 digits, e.g. `AB1234` (6,760,000 possible values). They never expire on the server side; only the *delivered copy* expires. The bot retries up to 32 times if it generates an already-used token, so collisions are handled automatically until the table is mostly full. If you expect hundreds of thousands of files, edit `TOKEN_LETTER_PREFIX_LENGTH` / `TOKEN_DIGIT_SUFFIX_LENGTH` in `db.py`.
- If you ever lose `bot.db`, all existing share links stop working (but the files in the storage group are untouched).
