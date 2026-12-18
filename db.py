"""SQLite ledger.

One connection, serialised by aiosqlite. Every write that could be repeated
carries a uniqueness guarantee so a redelivered webhook cannot double-charge.

Three things keep the queue honest:

* a busy timeout, so a second process touching the file waits instead of
  failing instantly with "database is locked";
* exponential backoff with jitter, so a failing transfer is retried later and
  later instead of hammering Stripe every poll;
* a reclaim sweep, so a row left in 'sending' by a crashed or killed worker
  goes back in the queue instead of sitting there forever.
"""

from __future__ import annotations

import random
import time
import uuid
from typing import Any, Iterable

import aiosqlite

#: How long SQLite waits for a lock before giving up, in milliseconds.
DEFAULT_BUSY_TIMEOUT_MS = 5000

#: How long a row may sit in 'sending' before it is assumed abandoned.
DEFAULT_STALE_AFTER_SECONDS = 300

#: Backoff shape: 5s, 10s, 20s ... capped at an hour, plus up to 25% jitter.
BACKOFF_BASE_SECONDS = 5
BACKOFF_CAP_SECONDS = 3600
BACKOFF_JITTER = 0.25

SCHEMA = """
CREATE TABLE IF NOT EXISTS transactions (
    id              TEXT PRIMARY KEY,
    source          TEXT NOT NULL,
    external_id     TEXT NOT NULL,
    amount_minor    INTEGER NOT NULL,
    currency        TEXT NOT NULL,
    skim_minor      INTEGER NOT NULL,
    net_minor       INTEGER NOT NULL,
    status          TEXT NOT NULL,
    charge_id       TEXT,
    transfer_group  TEXT,
    transfer_id     TEXT,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_transactions_dedupe
    ON transactions (source, external_id);

CREATE INDEX IF NOT EXISTS idx_transactions_pending
    ON transactions (status, next_attempt_at);

CREATE INDEX IF NOT EXISTS idx_transactions_sending
    ON transactions (status, updated_at);
"""


def _now_iso() -> str:
    return _iso_from_epoch(time.time())


def _iso_from_epoch(epoch: float) -> str:
    """Format a unix timestamp the same way as every other stored timestamp.

    The fixed-width UTC format sorts correctly as plain text, which is what
    lets the reclaim sweep compare ``updated_at`` with a plain ``<=``.
    """
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


def _backoff_seconds(attempts: int) -> int:
    """Delay before the next try, growing with the number of attempts made."""
    exponent = max(0, attempts - 1)
    delay = min(BACKOFF_BASE_SECONDS * (2**exponent), BACKOFF_CAP_SECONDS)
    jitter = random.uniform(0.0, delay * BACKOFF_JITTER)
    return int(delay + jitter)


class Database:
    """Thin async wrapper around the ledger file."""

    def __init__(
        self,
        path: str,
        *,
        busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
        stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS,
    ) -> None:
        self._path = path
        self._busy_timeout_ms = max(0, int(busy_timeout_ms))
        self._stale_after = max(1, int(stale_after_seconds))
        self._conn: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        # The timeout argument is what sqlite3 itself honours while waiting for
        # a lock; the PRAGMA below makes the same value explicit to the engine.
        self._conn = await aiosqlite.connect(
            self._path, timeout=self._busy_timeout_ms / 1000
        )
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms}")
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA foreign_keys=ON")
        await self._conn.executescript(SCHEMA)
        await self._conn.commit()

        # Anything the previous process left mid-flight goes back in the queue.
        await self.reclaim_stale()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database.connect() was never awaited")
        return self._conn

    async def record(
        self,
        *,
        source: str,
        external_id: str,
        amount_minor: int,
        currency: str,
        skim_minor: int,
        net_minor: int,
        charge_id: str | None = None,
        transfer_group: str | None = None,
    ) -> tuple[dict[str, Any] | None, bool]:
        """Insert a transaction.

        Returns ``(row, created)``. ``created`` is False when the same
        ``(source, external_id)`` pair was already on file.
        """
        now = _now_iso()
        row_id = str(uuid.uuid4())
        status = "pending" if skim_minor > 0 else "skipped"

        cursor = await self.conn.execute(
            """
            INSERT INTO transactions (
                id, source, external_id, amount_minor, currency, skim_minor,
                net_minor, status, charge_id, transfer_group, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (source, external_id) DO NOTHING
            """,
            (
                row_id,
                source,
                external_id,
                amount_minor,
                currency,
                skim_minor,
                net_minor,
                status,
                charge_id,
                transfer_group,
                now,
                now,
            ),
        )
        await self.conn.commit()

        if cursor.rowcount == 0:
            existing = await self.get_by_external(source, external_id)
            return existing, False

        return await self.get(row_id), True

    async def get(self, row_id: str) -> dict[str, Any] | None:
        cursor = await self.conn.execute(
            "SELECT * FROM transactions WHERE id = ?", (row_id,)
        )
        row = await cursor.fetchone()
        await cursor.close()
        return dict(row) if row else None

    async def get_by_external(
        self, source: str, external_id: str
    ) -> dict[str, Any] | None:
        cursor = await self.conn.execute(
            "SELECT * FROM transactions WHERE source = ? AND external_id = ?",
            (source, external_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return dict(row) if row else None

    async def reclaim_stale(self, *, older_than: int | None = None) -> int:
        """Return abandoned 'sending' rows to the queue.

        A worker that is killed between ``claim`` and ``mark_sent`` leaves the
        row stuck. Anything older than the stale window is assumed dead and
        made pending again, due immediately. Returns how many rows moved.
        """
        window = self._stale_after if older_than is None else max(1, int(older_than))
        cutoff = _iso_from_epoch(time.time() - window)
        cursor = await self.conn.execute(
            """
            UPDATE transactions
            SET status = 'pending', next_attempt_at = ?, updated_at = ?
            WHERE status = 'sending' AND updated_at <= ?
            """,
            (int(time.time()), _now_iso(), cutoff),
        )
        await self.conn.commit()
        return cursor.rowcount

    async def due(self, limit: int = 25) -> list[dict[str, Any]]:
        """Pending rows whose backoff has expired."""
        await self.reclaim_stale()
        cursor = await self.conn.execute(
            """
            SELECT * FROM transactions
            WHERE status = 'pending' AND next_attempt_at <= ?
            ORDER BY created_at ASC
            LIMIT ?
            """,
            (int(time.time()), limit),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [dict(r) for r in rows]

    async def recent(self, limit: int = 50) -> list[dict[str, Any]]:
        cursor = await self.conn.execute(
            "SELECT * FROM transactions ORDER BY created_at DESC LIMIT ?", (limit,)
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [dict(r) for r in rows]

    async def claim(self, row_id: str) -> bool:
        """Flip a row to 'sending' so a second worker skips it."""
        cursor = await self.conn.execute(
            """
            UPDATE transactions
            SET status = 'sending', attempts = attempts + 1, updated_at = ?
            WHERE id = ? AND status = 'pending'
            """,
            (_now_iso(), row_id),
        )
        await self.conn.commit()
        return cursor.rowcount == 1

    async def mark_sent(self, row_id: str, transfer_id: str) -> None:
        await self.conn.execute(
            """
            UPDATE transactions
            SET status = 'sent', transfer_id = ?, last_error = NULL, updated_at = ?
            WHERE id = ?
            """,
            (transfer_id, _now_iso(), row_id),
        )
        await self.conn.commit()

    async def mark_failed(
        self, row_id: str, error: str, *, retry_in: int | None, give_up: bool
    ) -> None:
        """Record a failure.

        ``give_up`` parks the row as 'failed'. Otherwise it goes back to
        'pending' with a delay: ``retry_in`` if the caller supplied one,
        otherwise an exponential backoff based on how many attempts the row
        has already had.
        """
        if give_up:
            status = "failed"
            next_at = 0
        else:
            status = "pending"
            if retry_in is not None:
                delay = max(0, int(retry_in))
            else:
                cursor = await self.conn.execute(
                    "SELECT attempts FROM transactions WHERE id = ?", (row_id,)
                )
                row = await cursor.fetchone()
                await cursor.close()
                attempts = int(row["attempts"]) if row is not None else 1
                delay = _backoff_seconds(attempts)
            next_at = int(time.time()) + delay

        await self.conn.execute(
            """
            UPDATE transactions
            SET status = ?, last_error = ?, next_attempt_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (status, error[:500], next_at, _now_iso(), row_id),
        )
        await self.conn.commit()

    async def release(self, row_ids: Iterable[str]) -> None:
        """Put claimed rows back in the queue (used on shutdown)."""
        ids = list(row_ids)
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        await self.conn.execute(
            f"""
            UPDATE transactions SET status = 'pending', updated_at = ?
            WHERE id IN ({placeholders}) AND status = 'sending'
            """,
            (_now_iso(), *ids),
        )
        await self.conn.commit()
