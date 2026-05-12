"""SQLite-backed storage that maps share tokens to message IDs in the storage chat."""

from __future__ import annotations

import secrets
import sqlite3
import string
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional

# Tokens are 2 uppercase letters followed by 4 digits (e.g. "AB1234"),
# giving 26*26*10**4 = 6,760,000 possible values. We rely on the
# (token PRIMARY KEY) unique constraint plus a small retry loop in
# `create()` to handle the rare collision.
TOKEN_LETTER_PREFIX_LENGTH = 2
TOKEN_DIGIT_SUFFIX_LENGTH = 4


@dataclass(frozen=True)
class StoredFile:
    token: str
    storage_chat_id: int
    storage_message_id: int
    owner_user_id: int
    created_at: int
    download_count: int = 0


@dataclass(frozen=True)
class DownloadEvent:
    token: str
    user_id: int
    downloaded_at: int


class FileStore:
    def __init__(self, db_path: str | Path) -> None:
        path = Path(db_path).expanduser()
        # Ensure the parent directory exists so the bot doesn't crash if
        # `DATABASE_PATH` points at a fresh volume mount or nested folder.
        if path.parent and not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = str(path)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        # `isolation_level=None` puts us in autocommit mode -- we manage
        # transactions explicitly via BEGIN/commit below, which avoids
        # sqlite3's surprising implicit-transaction behaviour and makes
        # commit timing predictable.
        conn = sqlite3.connect(
            self.db_path,
            timeout=30.0,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        # Per-connection durability + concurrency knobs.
        #
        # journal_mode=WAL: enables concurrent readers + 1 writer and is
        #   persisted in the DB header (so this is a cheap re-set after the
        #   very first connection).
        # synchronous=NORMAL: the recommended setting for WAL. Still safe
        #   across application crashes; only loses the last unflushed
        #   transaction on an OS-level crash, which is an acceptable
        #   trade-off for a multi-x write throughput improvement.
        # temp_store=MEMORY: keep temporary indexes/sorts off disk.
        # cache_size=-20000: ~20MB page cache (negative = KB).
        # mmap_size=268435456: up to 256MB memory-mapped IO for cheap reads.
        # busy_timeout=5000: wait up to 5s for a writer to release the lock
        #   instead of immediately failing with SQLITE_BUSY.
        # foreign_keys=ON: enforce FK constraints even though we don't
        #   currently declare any -- future migrations get it for free.
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-20000")
        conn.execute("PRAGMA mmap_size=268435456")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("BEGIN")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS files (
                    token TEXT PRIMARY KEY,
                    storage_chat_id INTEGER NOT NULL,
                    storage_message_id INTEGER NOT NULL,
                    owner_user_id INTEGER NOT NULL,
                    created_at INTEGER NOT NULL,
                    download_count INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            # Best-effort migration for databases created before download_count
            # was added. SQLite raises if the column already exists, which we
            # ignore.
            try:
                conn.execute(
                    "ALTER TABLE files ADD COLUMN download_count INTEGER NOT NULL DEFAULT 0"
                )
            except sqlite3.OperationalError:
                pass

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS downloads (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    token TEXT NOT NULL,
                    user_id INTEGER NOT NULL,
                    downloaded_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_downloads_user "
                "ON downloads (user_id, downloaded_at DESC)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_downloads_token "
                "ON downloads (token, downloaded_at DESC)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS user_resets (
                    user_id INTEGER PRIMARY KEY,
                    last_reset_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS relay_messages (
                    chat_id INTEGER NOT NULL,
                    relay_message_id INTEGER NOT NULL,
                    sender_user_id INTEGER NOT NULL,
                    created_at INTEGER NOT NULL,
                    PRIMARY KEY (chat_id, relay_message_id)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS known_users (
                    user_id INTEGER PRIMARY KEY,
                    first_seen_at INTEGER NOT NULL,
                    last_seen_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS price_message (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    text_html TEXT NOT NULL,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS text_blocks (
                    slot TEXT PRIMARY KEY,
                    text_html TEXT NOT NULL,
                    updated_at INTEGER NOT NULL
                )
                """
            )
            # Migrate the old single-row `price_message` storage into the
            # generic `text_blocks` table the first time we boot with the
            # new schema. Idempotent thanks to INSERT OR IGNORE.
            conn.execute(
                "INSERT OR IGNORE INTO text_blocks (slot, text_html, updated_at) "
                "SELECT 'price', text_html, updated_at "
                "FROM price_message WHERE id = 1"
            )


    @staticmethod
    def _generate_token() -> str:
        letters = "".join(
            secrets.choice(string.ascii_uppercase)
            for _ in range(TOKEN_LETTER_PREFIX_LENGTH)
        )
        digits = "".join(
            secrets.choice(string.digits)
            for _ in range(TOKEN_DIGIT_SUFFIX_LENGTH)
        )
        return letters + digits

    def create(
        self,
        *,
        storage_chat_id: int,
        storage_message_id: int,
        owner_user_id: int,
    ) -> StoredFile:
        # Loop on the chance of a token collision; with 6-digit tokens this
        # is unlikely until you have many tens of thousands of stored files.
        with self._connect() as conn:
            for _ in range(32):
                token = self._generate_token()
                try:
                    now = int(time.time())
                    conn.execute(
                        """
                        INSERT INTO files (
                            token, storage_chat_id, storage_message_id,
                            owner_user_id, created_at
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (token, storage_chat_id, storage_message_id, owner_user_id, now),
                    )
                    return StoredFile(
                        token=token,
                        storage_chat_id=storage_chat_id,
                        storage_message_id=storage_message_id,
                        owner_user_id=owner_user_id,
                        created_at=now,
                    )
                except sqlite3.IntegrityError:
                    continue
            raise RuntimeError("Failed to allocate a unique share token after 32 attempts")

    def get(self, token: str) -> Optional[StoredFile]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM files WHERE token = ?", (token,)
            ).fetchone()
        if row is None:
            return None
        return StoredFile(
            token=row["token"],
            storage_chat_id=row["storage_chat_id"],
            storage_message_id=row["storage_message_id"],
            owner_user_id=row["owner_user_id"],
            created_at=row["created_at"],
            download_count=row["download_count"],
        )

    def record_download(self, *, token: str, user_id: int) -> int:
        """Record a single download event and return the new total count.

        Logs (token, user_id, timestamp) into the `downloads` table and
        atomically increments `files.download_count`.
        """
        now = int(time.time())
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE files SET download_count = download_count + 1 "
                "WHERE token = ? RETURNING download_count",
                (token,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"Unknown token: {token}")
            conn.execute(
                "INSERT INTO downloads (token, user_id, downloaded_at) "
                "VALUES (?, ?, ?)",
                (token, user_id, now),
            )
        return int(row[0])

    def list_by_owner(self, owner_user_id: int) -> list[StoredFile]:
        """Return every file uploaded by `owner_user_id`, newest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM files WHERE owner_user_id = ? ORDER BY created_at DESC",
                (owner_user_id,),
            ).fetchall()
        return [self._row_to_stored_file(row) for row in rows]

    def list_all_files(self, *, since: int = 0) -> list[StoredFile]:
        """Return every uploaded file with `created_at > since`, newest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM files WHERE created_at > ? ORDER BY created_at DESC",
                (since,),
            ).fetchall()
        return [self._row_to_stored_file(row) for row in rows]

    def list_downloads_by_user(
        self, user_id: int, *, since: int = 0
    ) -> list[DownloadEvent]:
        """Return every download recorded for `user_id` with `downloaded_at > since`."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT token, user_id, downloaded_at FROM downloads "
                "WHERE user_id = ? AND downloaded_at > ? "
                "ORDER BY downloaded_at DESC",
                (user_id, since),
            ).fetchall()
        return [
            DownloadEvent(
                token=row["token"],
                user_id=row["user_id"],
                downloaded_at=row["downloaded_at"],
            )
            for row in rows
        ]

    def get_reset_time(self, user_id: int) -> int:
        """Return the user's last `/reset` timestamp, or 0 if they've never reset."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT last_reset_at FROM user_resets WHERE user_id = ?",
                (user_id,),
            ).fetchone()
        return int(row["last_reset_at"]) if row is not None else 0

    def set_reset_time(self, user_id: int, *, when: Optional[int] = None) -> int:
        """Mark the user's `/pre` history as cleared up to `when` (default: now)."""
        ts = int(time.time()) if when is None else int(when)
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO user_resets (user_id, last_reset_at) VALUES (?, ?) "
                "ON CONFLICT(user_id) DO UPDATE SET last_reset_at = excluded.last_reset_at",
                (user_id, ts),
            )
        return ts

    def record_relay(
        self,
        *,
        chat_id: int,
        relay_message_id: int,
        sender_user_id: int,
    ) -> None:
        """Remember that `relay_message_id` in `chat_id` originated from `sender_user_id`.

        Used so the admin can reply to the bot's relayed message and have the
        reply routed back to the original sender.
        """
        with self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO relay_messages "
                "(chat_id, relay_message_id, sender_user_id, created_at) "
                "VALUES (?, ?, ?, ?)",
                (chat_id, relay_message_id, sender_user_id, int(time.time())),
            )

    def get_relay_target(
        self,
        *,
        chat_id: int,
        relay_message_id: int,
    ) -> Optional[int]:
        """Return the user id that the relay message corresponds to, or None."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT sender_user_id FROM relay_messages "
                "WHERE chat_id = ? AND relay_message_id = ?",
                (chat_id, relay_message_id),
            ).fetchone()
        return int(row["sender_user_id"]) if row is not None else None

    def touch_user(self, user_id: int) -> None:
        """Insert or refresh the `last_seen_at` for a user we've heard from."""
        now = int(time.time())
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO known_users (user_id, first_seen_at, last_seen_at) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(user_id) DO UPDATE SET last_seen_at = excluded.last_seen_at",
                (user_id, now, now),
            )

    def list_user_ids(self) -> list[int]:
        """Return every user id we've ever seen, ordered by first contact."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT user_id FROM known_users ORDER BY first_seen_at ASC"
            ).fetchall()
        return [int(row["user_id"]) for row in rows]

    def count_rows(self, table: str) -> int:
        """Return the number of rows in `table`. Used for startup health logs."""
        # Restrict to a hard-coded allow-list of known tables so this can never
        # be turned into a SQL-injection vector through a stray caller.
        allowed = {
            "files",
            "downloads",
            "known_users",
            "relay_messages",
            "text_blocks",
            "user_resets",
        }
        if table not in allowed:
            raise ValueError(f"Unknown table: {table!r}")
        with self._connect() as conn:
            row = conn.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()
        return int(row["n"]) if row is not None else 0

    def backfill_known_users(self) -> int:
        """Seed `known_users` from any user ids already present elsewhere.

        Pulls user ids from `downloads`, `relay_messages`, and `files` so that
        users who interacted with the bot before `known_users` existed (or
        before the bot started touching every handler) still receive
        broadcasts. Idempotent. Returns the number of rows newly inserted.
        """
        now = int(time.time())
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO known_users "
                "(user_id, first_seen_at, last_seen_at) "
                "SELECT DISTINCT user_id, ?, ? FROM ("
                "  SELECT user_id FROM downloads "
                "  UNION SELECT sender_user_id AS user_id FROM relay_messages "
                "  UNION SELECT owner_user_id AS user_id FROM files"
                ")",
                (now, now),
            )
            return cur.rowcount or 0

    def set_text_block(self, slot: str, text_html: str) -> int:
        """Save `text_html` for the given `slot` (e.g. 'price', 'discount').

        Returns the `updated_at` timestamp. Replaces any existing value.
        """
        now = int(time.time())
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO text_blocks (slot, text_html, updated_at) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(slot) DO UPDATE SET "
                "text_html = excluded.text_html, "
                "updated_at = excluded.updated_at",
                (slot, text_html, now),
            )
        return now

    def get_text_block(self, slot: str) -> Optional[tuple[str, int]]:
        """Return (text_html, updated_at) for `slot`, or None if unset."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT text_html, updated_at FROM text_blocks WHERE slot = ?",
                (slot,),
            ).fetchone()
        if row is None:
            return None
        return str(row["text_html"]), int(row["updated_at"])

    def clear_text_block(self, slot: str) -> bool:
        """Remove the saved text for `slot`. Returns True iff a row was removed."""
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM text_blocks WHERE slot = ?", (slot,))
        return (cur.rowcount or 0) > 0

    @staticmethod
    def _row_to_stored_file(row: sqlite3.Row) -> StoredFile:
        return StoredFile(
            token=row["token"],
            storage_chat_id=row["storage_chat_id"],
            storage_message_id=row["storage_message_id"],
            owner_user_id=row["owner_user_id"],
            created_at=row["created_at"],
            download_count=row["download_count"],
        )
