"""Telegram bot that stores uploaded files in a private group and shares them via expiring links.

Flow:
  1. User sends any message (file, photo, video, text, ...) to the bot in DM.
  2. Bot copies that message into a private storage group (permanent backup).
  3. Bot generates a random short token and stores the mapping
     (token -> storage chat + message id) in SQLite.
  4. Bot replies with a deep link of the form
     https://t.me/<bot_username>?start=<token>.
  5. When anyone opens the deep link and presses START, the bot copies the
     stored message into their chat, then deletes that copy after
     AUTO_DELETE_SECONDS seconds. The copy in the storage group is kept forever.
"""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv
from html import escape as html_escape

from telegram import (
    BotCommand,
    BotCommandScopeChat,
    BotCommandScopeDefault,
    MenuButtonCommands,
    Message,
    MessageEntity,
    Update,
    User,
)
from telegram.constants import ParseMode
from telegram.error import BadRequest, Forbidden
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from db import FileStore, StoredFile

logger = logging.getLogger("telegram-file-bot")

# Strong references to in-flight countdown tasks. asyncio only keeps weak
# references to tasks created with `create_task`, so without holding a
# strong ref here a stray garbage collection on Python 3.11+ can cancel
# the countdown mid-tick and leave the delivered file in the user's chat
# forever. Tasks remove themselves from this set when they finish.
_RUNNING_COUNTDOWNS: set[asyncio.Task] = set()


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


class Config:
    def __init__(self) -> None:
        load_dotenv()
        self.bot_token = _require_env("TELEGRAM_BOT_TOKEN")
        self.storage_chat_id = int(_require_env("TELEGRAM_STORAGE_CHAT_ID"))
        self.auto_delete_seconds = int(os.environ.get("AUTO_DELETE_SECONDS", "15"))
        self.database_path = os.environ.get("DATABASE_PATH", "bot.db")
        self.admin_user_ids = _parse_id_list(_require_env("TELEGRAM_ADMIN_IDS"))

    def is_admin(self, user_id: int) -> bool:
        return user_id in self.admin_user_ids


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(
            f"Missing required environment variable: {name}. "
            f"Copy .env.example to .env and fill it in."
        )
    return value


def _parse_id_list(raw: str) -> frozenset[int]:
    ids: set[int] = set()
    for piece in raw.split(","):
        piece = piece.strip()
        if not piece:
            continue
        try:
            ids.add(int(piece))
        except ValueError as exc:
            raise SystemExit(f"Invalid user ID in TELEGRAM_ADMIN_IDS: {piece!r}") from exc
    if not ids:
        raise SystemExit(
            "TELEGRAM_ADMIN_IDS must contain at least one numeric Telegram user ID."
        )
    return frozenset(ids)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _build_share_link(bot_username: str, token: str) -> str:
    return f"https://t.me/{bot_username}?start={token}"


def _extract_command_args_with_entities(
    message: Message,
) -> tuple[str, list[MessageEntity]]:
    """Return the text after the leading bot command and its preserved entities.

    Used so commands like `/broadcast` can forward the admin's typed text with
    formatting and custom (premium) emoji entities intact, instead of
    flattening it through `context.args`.
    """
    text = message.text or ""
    if not text:
        return "", []

    args_offset = 0
    for ent in message.entities or []:
        if ent.type == MessageEntity.BOT_COMMAND and ent.offset == 0:
            args_offset = ent.length
            break
    while args_offset < len(text) and text[args_offset].isspace():
        args_offset += 1
    if args_offset >= len(text):
        return "", []

    args_text = text[args_offset:]
    args_entities: list[MessageEntity] = []
    for ent in message.entities or []:
        if ent.type == MessageEntity.BOT_COMMAND:
            continue
        if ent.offset < args_offset:
            continue
        args_entities.append(
            MessageEntity(
                type=ent.type,
                offset=ent.offset - args_offset,
                length=ent.length,
                url=ent.url,
                user=ent.user,
                language=ent.language,
                custom_emoji_id=ent.custom_emoji_id,
            )
        )
    return args_text, args_entities


def _has_attachment(message: Message) -> bool:
    """True if the message carries a file/media of any kind (caption optional)."""
    return bool(
        message.document
        or message.photo
        or message.video
        or message.audio
        or message.voice
        or message.video_note
        or message.animation
        or message.sticker
    )


async def _safe_delete(bot, chat_id: int, message_id: int) -> None:
    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
        logger.info("Auto-deleted message %s in chat %s", message_id, chat_id)
    except (BadRequest, Forbidden) as exc:
        # Already deleted, user blocked bot, message too old, etc.
        logger.warning(
            "Could not auto-delete message %s in chat %s: %s",
            message_id,
            chat_id,
            exc,
        )


async def _run_countdown(
    *,
    application: Application,
    bot,
    chat_id: int,
    notice_message_id: int,
    file_message_id: int,
    seconds_left: int,
    downloads: int,
    token: str,
) -> None:
    """Tick the auto-delete countdown once per second using asyncio.

    Edits the notice every second; when the counter reaches zero, deletes
    both the delivered file copy and the countdown notice itself. Runs as
    a background `asyncio` task so it does not depend on PTB's optional
    JobQueue (which silently no-ops if its extras aren't installed).
    """
    try:
        while seconds_left > 1:
            await asyncio.sleep(1)
            seconds_left -= 1
            emojis = _get_countdown_emojis(application)
            text = _format_countdown(
                token=token,
                seconds_left=seconds_left,
                downloads=downloads,
                emojis=emojis,
            )
            try:
                await bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=notice_message_id,
                    text=text,
                    parse_mode=ParseMode.HTML,
                )
            except BadRequest as exc:
                # "Message is not modified" or rate-limit -- log and keep ticking.
                logger.debug("countdown edit failed (%s); continuing", exc)

        # Wait out the final second, then delete both messages.
        await asyncio.sleep(1)
        await _safe_delete(bot, chat_id, file_message_id)
        await _safe_delete(bot, chat_id, notice_message_id)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("countdown task crashed for token %s", token)


# Registry of premium custom_emoji ids the bot embeds in messages.
# `name -> (custom_emoji_id, unicode_fallback)`. Telegram requires the fallback
# unicode to match the premium emoji's underlying glyph -- otherwise it drops
# the entity. Each fallback is overwritten at startup with whatever Telegram
# reports for the id (see `_resolve_premium_emojis`).
PREMIUM_EMOJIS: dict[str, tuple[str, str]] = {
    "countdown_timer":     ("5983150113483134607", "\u23f3"),       # ⏳
    "countdown_downloads": ("6028115612163641653", "\U0001F4E5"),   # 📥
    "countdown_token":     ("5938252440926163756", "\U0001F511"),   # 🔑
    "user_help":           ("6301027265899661025", "\U0001F198"),   # 🆘
    "admin_help":          ("4958900559139570572", "\U0001F6E1"),   # 🛡
    "broadcast":           ("6154631793787015439", "\U0001F4E3"),   # 📣
    "reply":               ("4956475826762679249", "\U0001F4AC"),   # 💬
    "saved":               ("4958610528588008305", "\u2705"),       # ✅
}


def _premium_emoji(application: Application, name: str) -> str:
    """Return an HTML `<tg-emoji>` snippet for a registered premium emoji.

    Premium users see the animated custom emoji; everyone else sees the
    fallback unicode glyph that Telegram reports for the id.
    """
    emoji_id, fallback = PREMIUM_EMOJIS[name]
    glyph = application.bot_data.get(
        f"premium_emoji_glyph::{name}",
        fallback,
    )
    return (
        f'<tg-emoji emoji-id="{emoji_id}">'
        f'{html_escape(glyph)}</tg-emoji>'
    )


def _get_countdown_emojis(application: Application) -> list[tuple[str, str]]:
    cached = application.bot_data.get("countdown_emojis")
    if cached:
        return cached
    return [
        PREMIUM_EMOJIS[name]
        for name in ("countdown_timer", "countdown_downloads", "countdown_token")
    ]


def _format_countdown(
    *,
    token: str,
    seconds_left: int,
    downloads: int,
    emojis: list[tuple[str, str]],
) -> str:
    safe_token = html_escape(token)
    timer_id, timer_em = emojis[0]
    dl_id, dl_em = emojis[1]
    key_id, key_em = emojis[2]
    return (
        f'<tg-emoji emoji-id="{timer_id}">{html_escape(timer_em)}</tg-emoji>'
        f' Auto-deletes in: {seconds_left}s\n'
        f'<tg-emoji emoji-id="{dl_id}">{html_escape(dl_em)}</tg-emoji>'
        f' Downloads: {downloads}\n'
        f'<tg-emoji emoji-id="{key_id}">{html_escape(key_em)}</tg-emoji>'
        f' Token: <code>{safe_token}</code>'
    )


# ---------------------------------------------------------------------------
# Handlers
# ---------------------------------------------------------------------------


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /start and /start <token> deep links."""
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    if message is None or user is None or chat is None:
        return

    store.touch_user(user.id)

    args = context.args or []
    if not args:
        if config.is_admin(user.id):
            await message.reply_text(
                "Hi! Send me a file (document, photo, video, audio, voice, "
                "GIF, sticker, or video note) — with or without a caption — "
                "and I'll give you a shareable link plus a unique token. "
                "Plain text messages aren't saved.\n\n"
                f"Whoever opens the link (or runs /get <token>) will see the "
                f"file for {config.auto_delete_seconds} seconds before it "
                "auto-deletes from their chat. Your original is always kept "
                "safely in the storage group."
            )
        else:
            await message.reply_text(
                "Hello Welcome to Wangling Bot! "
                "Send any message to chat with the admin."
            )
        return

    await _resolve_and_deliver(
        token=args[0].strip(),
        chat_id=chat.id,
        recipient_user_id=user.id,
        context=context,
        reply_to=message,
    )


async def cmd_get(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle `/get <token>` to retrieve a file by its unique token."""
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    if message is None or user is None or chat is None:
        return

    store.touch_user(user.id)

    args = context.args or []
    if not args:
        await message.reply_text("Usage: /get <token>")
        return

    await _resolve_and_deliver(
        token=args[0].strip(),
        chat_id=chat.id,
        recipient_user_id=user.id,
        context=context,
        reply_to=message,
    )


async def cmd_pre(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """`/pre` — admins see every uploaded file, anyone else sees their own download history."""
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    if message is None or user is None:
        return

    store.touch_user(user.id)

    bot_username = (await context.bot.get_me()).username
    since = store.get_reset_time(user.id)

    if config.is_admin(user.id):
        await _send_admin_pre(
            message=message,
            store=store,
            bot_username=bot_username,
            since=since,
        )
    else:
        await _send_user_pre(
            message=message,
            store=store,
            user_id=user.id,
            bot_username=bot_username,
            since=since,
        )


async def _send_admin_pre(
    *,
    message: Message,
    store: FileStore,
    bot_username: str,
    since: int,
) -> None:
    records = store.list_all_files(since=since)
    if not records:
        if since:
            await message.reply_text(
                "No new uploads since your last /reset. "
                "Existing share links and tokens still work."
            )
        else:
            await message.reply_text("No files have been uploaded yet.")
        return

    header = f"<b>All uploads ({len(records)})</b>\n\n"
    entries: list[str] = []
    for idx, record in enumerate(records, start=1):
        link = _build_share_link(bot_username, record.token)
        safe_token = html_escape(record.token)
        safe_link = html_escape(link)
        entries.append(
            f"{idx}. Token: <code>{safe_token}</code>\n"
            f"   Uploaded: {_format_timestamp(record.created_at)}\n"
            f"   Downloads: {record.download_count}\n"
            f"   Link: <a href=\"{safe_link}\">{safe_link}</a>"
        )

    await _send_chunked(message, [header, *entries])


async def _send_user_pre(
    *,
    message: Message,
    store: FileStore,
    user_id: int,
    bot_username: str,
    since: int,
) -> None:
    events = store.list_downloads_by_user(user_id, since=since)
    if not events:
        if since:
            await message.reply_text(
                "No new downloads since your last /reset."
            )
        else:
            await message.reply_text(
                "You haven't downloaded any files yet. Open a share link or run "
                "<code>/get &lt;token&gt;</code> to download a file.",
                parse_mode=ParseMode.HTML,
            )
        return

    header = f"<b>Your downloads ({len(events)})</b>\n\n"
    entries: list[str] = []
    for idx, event in enumerate(events, start=1):
        link = _build_share_link(bot_username, event.token)
        safe_token = html_escape(event.token)
        safe_link = html_escape(link)
        entries.append(
            f"{idx}. Token: <code>{safe_token}</code>\n"
            f"   Downloaded: {_format_timestamp(event.downloaded_at)}\n"
            f"   Link: <a href=\"{safe_link}\">{safe_link}</a>"
        )

    await _send_chunked(message, [header, *entries])


async def cmd_reset(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """`/reset` — clear the calling user's `/pre` view.

    For everyone (admins and regular users) this only hides existing entries
    from the user's personal `/pre` listing. Storage files, share links, and
    download counters are not touched.
    """
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    if message is None or user is None:
        return

    store.touch_user(user.id)
    store.set_reset_time(user.id)

    if config.is_admin(user.id):
        await message.reply_text(
            "✅ Your /pre view is cleared. Storage files and share links are "
            "untouched — existing tokens still work and new uploads will "
            "appear in /pre going forward."
        )
    else:
        await message.reply_text(
            "✅ Your download history is cleared. New downloads will appear "
            "in /pre going forward."
        )


def _build_user_help(application: Application) -> str:
    return (
        f"{_premium_emoji(application, 'user_help')} <b>Available commands</b>"
        "\n\n"
        "/start \u2014 open the bot\n"
        "/start &lt;token&gt; \u2014 open a share link\n"
        "/get &lt;token&gt; \u2014 fetch a file by token\n"
        "/pre \u2014 your download history\n"
        "/price \u2014 see the current price list\n"
        "/discount \u2014 see the current discount\n"
        "/reset \u2014 clear your /pre history\n"
        "/help \u2014 show this help\n\n"
        "Send any message (text or file) to chat with the admin."
    )


def _build_admin_help(application: Application) -> str:
    return (
        f"{_premium_emoji(application, 'admin_help')} <b>Admin commands</b>"
        "\n\n"
        "/start, /start &lt;token&gt;\n"
        "/get &lt;token&gt; \u2014 fetch a file by token\n"
        "/pre \u2014 every uploaded file (admins) or your downloads (others)\n"
        "/reset \u2014 clear your /pre view (storage and links untouched)\n"
        "/price \u2014 see / edit the price list (admins are prompted to "
        "replace it; the next text DM becomes the new price list, or send "
        "/price remove to clear it)\n"
        "/discount \u2014 see / edit the discount message (same flow as "
        "/price; /discount remove clears it)\n"
        "/help \u2014 show this help\n\n"
        "\U0001F4E4 <b>Upload</b> \u2014 DM the bot any file to save it; you get "
        "a token and a share link.\n"
        f"{_premium_emoji(application, 'reply')} <b>Reply</b> \u2014 reply "
        "(Telegram\u2019s reply feature) to a relayed user message to respond to "
        "them through the bot. Files attached to a reply are also saved to /pre."
        "\n"
        f"{_premium_emoji(application, 'broadcast')} <b>/broadcast &lt;text&gt;"
        "</b> \u2014 send a message to every known user. Or reply to any message "
        "and run /broadcast to broadcast that message (text, photo, file, "
        "premium emoji, etc.)."
    )


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """`/help` — admins see every command; everyone else sees the user view."""
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    if message is None or user is None:
        return

    store.touch_user(user.id)
    if config.is_admin(user.id):
        text = _build_admin_help(context.application)
    else:
        text = _build_user_help(context.application)
    await message.reply_text(
        text,
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


_AWAITING_TEXT_KEY = "awaiting_text_slots"
_RESET_WORDS = {"remove", "reset", "delete", "clear"}


def _awaiting_text_slots(application: Application) -> dict[int, str]:
    """admin_user_id -> slot name they were just prompted to fill."""
    bag = application.bot_data.get(_AWAITING_TEXT_KEY)
    if not isinstance(bag, dict):
        bag = {}
        application.bot_data[_AWAITING_TEXT_KEY] = bag
    return bag


async def _cmd_text_slot(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    *,
    slot: str,
    label: str,
    empty_user_msg: str,
) -> None:
    """Shared `/price` and `/discount` handler.

    - Regular users: see whatever the admin saved for `slot`.
    - Admins: see the current value and are prompted to replace it. Their
      next plain-text DM is captured as the new value (`handle_dm` does the
      actual save). `/<slot> remove|reset|delete|clear` wipes the value.
    """
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    if message is None or user is None:
        return

    store.touch_user(user.id)

    saved = store.get_text_block(slot)

    if not config.is_admin(user.id):
        if saved is None:
            await message.reply_text(empty_user_msg)
            return
        text_html, _ = saved
        await message.reply_text(
            text_html,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        return

    args = context.args or []
    if args and args[0].lower() in _RESET_WORDS:
        cleared = store.clear_text_block(slot)
        _awaiting_text_slots(context.application).pop(user.id, None)
        if cleared:
            await message.reply_text(
                f"{label.capitalize()} cleared. Users will now see "
                f'"No {label} set yet."'
            )
        else:
            await message.reply_text(f"There was no {label} to clear.")
        return

    # Arm the capture for this admin's next plain-text DM.
    _awaiting_text_slots(context.application)[user.id] = slot

    if saved is None:
        await message.reply_text(
            f"No {label} set yet.\n\n"
            f"Send the new {label} text now (any text, formatting, and "
            f"premium emojis are kept). Send /{slot} remove to clear it later, "
            f"or /{slot} again to restart."
        )
        return

    text_html, updated_at = saved
    await message.reply_text(
        f"<b>Current {html_escape(label)}</b> "
        f"(last updated {_format_timestamp(updated_at)}):\n\n"
        f"{text_html}\n\n"
        f"<i>Send a new message to replace it (formatting and premium emojis "
        f"kept). Send /{slot} remove to clear it, or /{slot} again to "
        f"restart.</i>",
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


async def cmd_price(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """`/price` — show or edit the saved price list."""
    await _cmd_text_slot(
        update,
        context,
        slot="price",
        label="price list",
        empty_user_msg="No price list set yet.",
    )


async def cmd_discount(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """`/discount` — show or edit the saved discount message."""
    await _cmd_text_slot(
        update,
        context,
        slot="discount",
        label="discount",
        empty_user_msg="No discount set yet.",
    )


async def _save_admin_text_block(
    *,
    context: ContextTypes.DEFAULT_TYPE,
    message: Message,
    user_id: int,
    slot: str,
) -> None:
    """Persist the admin's just-sent text into `slot`."""
    store: FileStore = context.application.bot_data["store"]

    text_html = message.text_html
    if not text_html:
        await message.reply_text(
            f"I need some text to save. Send the {slot} as a text message, "
            f"or send /{slot} again to restart."
        )
        return

    store.set_text_block(slot, text_html)
    _awaiting_text_slots(context.application).pop(user_id, None)
    await message.reply_text(
        f"Saved. Users will see this when they run /{slot}."
    )


async def cmd_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """`/broadcast` — admin-only broadcast to every known user.

    Two forms:
      - `/broadcast <text>` — send the given text to all users.
      - Reply to any message and send `/broadcast` — broadcast the replied
        message (text or file) via copy_message.
    """
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    if message is None or user is None or chat is None:
        return

    store.touch_user(user.id)

    if not config.is_admin(user.id):
        await message.reply_text("Only admins can /broadcast.")
        return

    # Pull text + entities (incl. premium custom_emoji) directly from the
    # admin's message so formatting and custom emojis survive the broadcast.
    text, entities = _extract_command_args_with_entities(message)
    source_message = message.reply_to_message

    if not text and source_message is None:
        await message.reply_text(
            "Usage:\n"
            "  /broadcast <text>  — send text to all users\n"
            "  Reply to a message with /broadcast — send that message to all users"
        )
        return

    recipients = [
        uid for uid in store.list_user_ids() if not config.is_admin(uid)
    ]
    if not recipients:
        await message.reply_text("No known users to broadcast to yet.")
        return

    status = await message.reply_text(
        f"Broadcasting to {len(recipients)} users…"
    )

    send_entities = entities or None
    sent = 0
    blocked = 0
    failed = 0
    for uid in recipients:
        try:
            if source_message is not None:
                await context.bot.copy_message(
                    chat_id=uid,
                    from_chat_id=chat.id,
                    message_id=source_message.message_id,
                )
                if text:
                    await context.bot.send_message(
                        chat_id=uid,
                        text=text,
                        entities=send_entities,
                    )
            else:
                await context.bot.send_message(
                    chat_id=uid,
                    text=text,
                    entities=send_entities,
                )
            sent += 1
        except Forbidden:
            # User blocked the bot or never started a chat.
            blocked += 1
        except BadRequest as exc:
            logger.warning("Broadcast to %s failed: %s", uid, exc)
            failed += 1

        # Stay well under Telegram's per-bot rate limit (~30 msg/s).
        await asyncio.sleep(0.05)

    summary = (
        f"Broadcast finished.\n"
        f"Sent: {sent}\n"
        f"Blocked: {blocked}\n"
        f"Failed: {failed}\n"
        f"Total recipients: {len(recipients)}"
    )
    try:
        await status.edit_text(summary)
    except BadRequest:
        await message.reply_text(summary)


async def _send_chunked(message: Message, blocks: list[str]) -> None:
    # Telegram caps a single message at 4096 chars; chunk conservatively.
    for chunk in _chunk_lines(blocks, max_chars=3800):
        await message.reply_text(
            chunk,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )


def _format_timestamp(epoch_seconds: int) -> str:
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M UTC"
    )


def _chunk_lines(blocks: list[str], *, max_chars: int) -> list[str]:
    """Pack `blocks` (already-formatted strings) into messages of <= max_chars."""
    chunks: list[str] = []
    current = ""
    for block in blocks:
        candidate = block if not current else f"{current}\n\n{block}"
        if len(candidate) > max_chars and current:
            chunks.append(current)
            current = block
        else:
            current = candidate
    if current:
        chunks.append(current)
    return chunks


async def _resolve_and_deliver(
    *,
    token: str,
    chat_id: int,
    recipient_user_id: int,
    context: ContextTypes.DEFAULT_TYPE,
    reply_to: Message,
) -> None:
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    # Tokens are generated as upper-case letters + digits, so accept any
    # case from the user (e.g. `/get ab1234` should work just like AB1234).
    normalized = token.strip().upper()
    if not normalized:
        await reply_to.reply_text("Please include a token, e.g. /get AB1234.")
        return

    record = store.get(normalized)
    if record is None:
        await reply_to.reply_text("That token is invalid or unknown.")
        return

    await _deliver_file(
        record=record,
        chat_id=chat_id,
        recipient_user_id=recipient_user_id,
        context=context,
        ttl_seconds=config.auto_delete_seconds,
    )


async def handle_dm(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Dispatch a non-command DM to the upload, admin-reply, or user-relay flow.

    - Admin replying to a relayed user message  -> deliver the reply back.
    - Admin sending a fresh file                -> upload to storage.
    - Admin sending plain text                  -> friendly hint.
    - Non-admin sending anything                -> relay to all admins.
    """
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    message = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    if message is None or user is None or chat is None:
        return

    if chat.type != chat.PRIVATE:
        # Ignore messages in groups -- the bot is meant to be DM-only.
        return

    store.touch_user(user.id)

    if config.is_admin(user.id):
        # If the admin is replying to a previously-relayed user message,
        # remember who the reply should go to. The reply (if any) is sent
        # AFTER the file is saved so every admin file lands in /pre.
        replied = message.reply_to_message
        relay_target: Optional[int] = None
        if replied is not None:
            relay_target = store.get_relay_target(
                chat_id=chat.id,
                relay_message_id=replied.message_id,
            )

        has_attachment = _has_attachment(message)

        # Capture-on-next-text: if the admin just ran /price or /discount,
        # the next plain text DM (no attachment, no relay reply) is saved as
        # that slot's value.
        awaiting = _awaiting_text_slots(context.application)
        slot_for_user = awaiting.get(user.id)
        if (
            slot_for_user is not None
            and message.text
            and not has_attachment
            and relay_target is None
        ):
            await _save_admin_text_block(
                context=context,
                message=message,
                user_id=user.id,
                slot=slot_for_user,
            )
            return

        if has_attachment:
            # Save every file the admin sends -- uploads, forwards, and
            # files attached to a reply -- so /pre shows the full history.
            await _upload_admin_file(
                context=context,
                message=message,
                chat_id=chat.id,
                user_id=user.id,
            )
            if relay_target is not None:
                await _deliver_admin_reply(
                    context=context,
                    admin_message=message,
                    target_user_id=relay_target,
                )
            return

        if relay_target is not None:
            # Plain-text reply to a relayed user message -- just relay.
            await _deliver_admin_reply(
                context=context,
                admin_message=message,
                target_user_id=relay_target,
            )
            return

        await message.reply_text(
            "Send a file to upload (document, photo, video, audio, voice, "
            "GIF, sticker, or video note), or reply to a forwarded user "
            "message to send them a reply."
        )
        return

    # Non-admin: relay the message to every admin.
    await _relay_user_to_admins(
        context=context,
        message=message,
        sender=user,
    )


async def _upload_admin_file(
    *,
    context: ContextTypes.DEFAULT_TYPE,
    message: Message,
    chat_id: int,
    user_id: int,
) -> None:
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    try:
        copied = await context.bot.copy_message(
            chat_id=config.storage_chat_id,
            from_chat_id=chat_id,
            message_id=message.message_id,
        )
    except (BadRequest, Forbidden) as exc:
        logger.exception("Failed to copy message to storage chat")
        detail = getattr(exc, "message", str(exc))
        await message.reply_text(
            "Sorry, I couldn't save that to the storage group. "
            "Make sure I'm still a member of the storage chat and have "
            f"permission to post there. ({detail})"
        )
        return

    record = store.create(
        storage_chat_id=config.storage_chat_id,
        storage_message_id=copied.message_id,
        owner_user_id=user_id,
    )
    bot_username = (await context.bot.get_me()).username
    share_link = _build_share_link(bot_username, record.token)

    safe_token = html_escape(record.token)
    safe_link = html_escape(share_link)
    saved_emoji = _premium_emoji(context.application, "saved")
    await message.reply_text(
        f"{saved_emoji} <b>Saved.</b>\n\n"
        f"Token: <code>{safe_token}</code>\n"
        f"Link: <a href=\"{safe_link}\">{safe_link}</a>\n\n"
        f"Open the link or run <code>/get {safe_token}</code> to download. "
        f"Each download is counted, and the delivered copy auto-deletes "
        f"after {config.auto_delete_seconds} seconds.",
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


async def _relay_user_to_admins(
    *,
    context: ContextTypes.DEFAULT_TYPE,
    message: Message,
    sender: User,
) -> None:
    config: Config = context.application.bot_data["config"]
    store: FileStore = context.application.bot_data["store"]

    name = sender.full_name or sender.username or str(sender.id)
    safe_name = html_escape(name)
    handle = f"@{sender.username}" if sender.username else "no username"
    safe_handle = html_escape(handle)
    header = (
        f"\U0001F4E8 <b>Message from {safe_name}</b>\n"
        f"User ID: <code>{sender.id}</code> ({safe_handle})\n"
        f"Reply to this message to send them a response."
    )

    delivered_to_any = False
    for admin_id in config.admin_user_ids:
        try:
            header_msg = await context.bot.send_message(
                chat_id=admin_id,
                text=header,
                parse_mode=ParseMode.HTML,
            )
            relayed = await context.bot.copy_message(
                chat_id=admin_id,
                from_chat_id=message.chat_id,
                message_id=message.message_id,
            )
        except (BadRequest, Forbidden) as exc:
            logger.warning(
                "Could not relay message from user %s to admin %s: %s",
                sender.id,
                admin_id,
                exc,
            )
            continue

        # Both the header and the copied body should map back to the sender,
        # so the admin can reply to either.
        store.record_relay(
            chat_id=admin_id,
            relay_message_id=header_msg.message_id,
            sender_user_id=sender.id,
        )
        store.record_relay(
            chat_id=admin_id,
            relay_message_id=relayed.message_id,
            sender_user_id=sender.id,
        )
        delivered_to_any = True

    if not delivered_to_any:
        await message.reply_text(
            "Sorry, I couldn't reach the admin right now. Please try again later."
        )


async def _deliver_admin_reply(
    *,
    context: ContextTypes.DEFAULT_TYPE,
    admin_message: Message,
    target_user_id: int,
) -> None:
    try:
        await context.bot.copy_message(
            chat_id=target_user_id,
            from_chat_id=admin_message.chat_id,
            message_id=admin_message.message_id,
        )
    except (BadRequest, Forbidden) as exc:
        logger.warning(
            "Could not deliver admin reply to user %s: %s",
            target_user_id,
            exc,
        )
        await admin_message.reply_text(
            f"Couldn't deliver the reply (user may have blocked the bot). "
            f"Telegram error: {exc}"
        )
        return

    await admin_message.reply_text("\U0001F4E4 Sent.")


# ---------------------------------------------------------------------------
# File delivery
# ---------------------------------------------------------------------------


async def _deliver_file(
    *,
    record: StoredFile,
    chat_id: int,
    recipient_user_id: int,
    context: ContextTypes.DEFAULT_TYPE,
    ttl_seconds: int,
) -> Optional[Message]:
    """Copy a stored message into chat_id, log the download event,
    and schedule a live countdown that deletes the copy when it hits zero."""
    store: FileStore = context.application.bot_data["store"]

    try:
        delivered = await context.bot.copy_message(
            chat_id=chat_id,
            from_chat_id=record.storage_chat_id,
            message_id=record.storage_message_id,
        )
    except BadRequest as exc:
        logger.exception("Failed to copy stored message to recipient")
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"Sorry, I couldn't fetch that file. ({exc.message})",
        )
        return None

    # Log the download event (token, user_id, timestamp) and atomically
    # bump the global counter for this file.
    downloads = store.record_download(token=record.token, user_id=recipient_user_id)

    emojis = _get_countdown_emojis(context.application)

    # Send a short notice so the recipient knows the file will disappear.
    notice = await context.bot.send_message(
        chat_id=chat_id,
        text=_format_countdown(
            token=record.token,
            seconds_left=ttl_seconds,
            downloads=downloads,
            emojis=emojis,
        ),
        parse_mode=ParseMode.HTML,
    )

    # Run the countdown as a background asyncio task. We deliberately do
    # not use PTB's JobQueue here because it silently no-ops when its
    # optional `apscheduler`/`tzdata` dependencies fail to load, which
    # would leave the file lingering forever in the recipient's chat.
    task = asyncio.create_task(
        _run_countdown(
            application=context.application,
            bot=context.bot,
            chat_id=chat_id,
            notice_message_id=notice.message_id,
            file_message_id=delivered.message_id,
            seconds_left=ttl_seconds,
            downloads=downloads,
            token=record.token,
        ),
        name=f"countdown-{chat_id}-{delivered.message_id}",
    )
    _RUNNING_COUNTDOWNS.add(task)
    task.add_done_callback(_RUNNING_COUNTDOWNS.discard)
    return delivered


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


async def _resolve_premium_emojis(application: Application) -> None:
    """Look up unicode glyphs for every premium custom emoji id we use.

    Telegram requires the fallback char in `<tg-emoji>` to match the premium
    emoji's underlying glyph -- otherwise it silently drops the entity. We
    cache the mapping in `application.bot_data` so banners and help text
    render correctly the first time they fire after startup.
    """
    all_ids = [emoji_id for emoji_id, _ in PREMIUM_EMOJIS.values()]
    try:
        stickers = await application.bot.get_custom_emoji_stickers(
            custom_emoji_ids=all_ids
        )
    except (BadRequest, Forbidden) as exc:
        logger.warning(
            "get_custom_emoji_stickers failed (%s); using unicode fallbacks",
            exc,
        )
        stickers = []

    by_id: dict[str, str] = {}
    for sticker in stickers:
        if sticker.custom_emoji_id and sticker.emoji:
            by_id[sticker.custom_emoji_id] = sticker.emoji

    for name, (emoji_id, fallback) in PREMIUM_EMOJIS.items():
        glyph = by_id.get(emoji_id) or fallback
        application.bot_data[f"premium_emoji_glyph::{name}"] = glyph
        logger.info(
            "premium emoji %r: id=%s glyph=%r (telegram-reported=%s)",
            name,
            emoji_id,
            glyph,
            "yes" if emoji_id in by_id else "no",
        )

    application.bot_data["countdown_emojis"] = [
        (
            PREMIUM_EMOJIS[name][0],
            application.bot_data[f"premium_emoji_glyph::{name}"],
        )
        for name in ("countdown_timer", "countdown_downloads", "countdown_token")
    ]


USER_BOT_COMMANDS: list[BotCommand] = [
    BotCommand("start", "Open the bot"),
    BotCommand("get", "Fetch a file by token"),
    BotCommand("pre", "Your download history"),
    BotCommand("price", "View the price list"),
    BotCommand("discount", "View the discount"),
    BotCommand("reset", "Clear your /pre history"),
    BotCommand("help", "Show help"),
]

ADMIN_BOT_COMMANDS: list[BotCommand] = [
    BotCommand("start", "Open the bot"),
    BotCommand("get", "Fetch a file by token"),
    BotCommand("pre", "All uploads (admin) / your downloads"),
    BotCommand("price", "Show or edit the price list"),
    BotCommand("discount", "Show or edit the discount"),
    BotCommand("broadcast", "Broadcast to all known users"),
    BotCommand("reset", "Clear your /pre view"),
    BotCommand("help", "Show help"),
]


async def _set_commands_menu(application: Application) -> None:
    """Register the menu-button command list with Telegram.

    - Default scope: regular-user commands seen by everyone.
    - Per-admin chat scope: admin commands (overrides default for that chat).
    Also pin the chat menu button to the commands menu so the "menu" affordance
    next to the message bar is visible.
    """
    config: Config = application.bot_data["config"]
    bot = application.bot

    try:
        await bot.set_my_commands(
            USER_BOT_COMMANDS,
            scope=BotCommandScopeDefault(),
        )
    except (BadRequest, Forbidden) as exc:
        logger.warning("set_my_commands (default scope) failed: %s", exc)

    for admin_id in config.admin_user_ids:
        try:
            await bot.set_my_commands(
                ADMIN_BOT_COMMANDS,
                scope=BotCommandScopeChat(chat_id=admin_id),
            )
        except (BadRequest, Forbidden) as exc:
            logger.warning(
                "set_my_commands for admin %s failed: %s", admin_id, exc
            )

    try:
        await bot.set_chat_menu_button(menu_button=MenuButtonCommands())
    except (BadRequest, Forbidden) as exc:
        logger.warning("set_chat_menu_button failed: %s", exc)


async def _post_init(application: Application) -> None:
    """Run all post-init startup tasks in order."""
    await _resolve_premium_emojis(application)
    await _set_commands_menu(application)


def _count_store_rows(
    store: FileStore, tables: tuple[str, ...]
) -> Optional[dict[str, int]]:
    """Return row counts for `tables`, or None if the FileStore can't report them.

    Falls back gracefully if the bot is being run against an older `db.py`
    that predates `FileStore.count_rows`, or if the SQLite file is somehow
    unreadable. We still want the bot to come up either way.
    """
    counter = getattr(store, "count_rows", None)
    if counter is None:
        logger.warning(
            "FileStore is missing `count_rows`; you're likely running a new "
            "bot.py against an older db.py. Update db.py to get startup "
            "row-count diagnostics."
        )
        return None
    try:
        return {t: int(counter(t)) for t in tables}
    except Exception as exc:
        logger.warning("Could not read row counts (%s); continuing", exc)
        return None


def build_application(config: Config) -> Application:
    application = (
        Application.builder()
        .token(config.bot_token)
        .concurrent_updates(True)
        .connection_pool_size(32)
        .pool_timeout(10.0)
        .post_init(_post_init)
        .build()
    )

    store = FileStore(Path(config.database_path))
    # Surface where state actually lives so the operator can verify the
    # file is on a persistent volume (Fly.io, Railway, Render, etc. wipe
    # the container filesystem on every redeploy if no volume is mounted).
    db_abs = Path(store.db_path).resolve()
    counts = _count_store_rows(store, ("files", "known_users", "downloads"))
    if counts is not None:
        logger.info(
            "SQLite store at %s — files=%d, known_users=%d, downloads=%d",
            db_abs,
            counts["files"],
            counts["known_users"],
            counts["downloads"],
        )
    else:
        logger.info("SQLite store at %s", db_abs)
    backfilled = store.backfill_known_users()
    if backfilled:
        logger.info(
            "Backfilled %d historical user(s) into known_users for /broadcast",
            backfilled,
        )
    application.bot_data["config"] = config
    application.bot_data["store"] = store

    application.add_handler(CommandHandler("start", cmd_start))
    application.add_handler(CommandHandler("get", cmd_get))
    application.add_handler(CommandHandler("pre", cmd_pre))
    application.add_handler(CommandHandler("reset", cmd_reset))
    application.add_handler(CommandHandler("broadcast", cmd_broadcast))
    application.add_handler(CommandHandler("help", cmd_help))
    application.add_handler(CommandHandler("price", cmd_price))
    application.add_handler(CommandHandler("discount", cmd_discount))
    application.add_handler(
        MessageHandler(
            filters.ChatType.PRIVATE & ~filters.COMMAND,
            handle_dm,
        )
    )
    return application


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    # python-telegram-bot pulls in httpx, which logs every API call at INFO.
    logging.getLogger("httpx").setLevel(logging.WARNING)

    config = Config()
    application = build_application(config)
    application.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
