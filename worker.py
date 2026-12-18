"""Payout worker.

Claims due transactions from the ledger and pushes the skim to Stripe.

Design notes:

* One row at a time, claimed in the database first, so two copies of the bot
  running side by side can never send the same transfer twice.
* Every transfer carries a stable idempotency key derived from the row id, so
  even a retry after a crash is safe on Stripe's side.
* Failures are classified. A bad request is parked as 'failed'; a network
  blip goes back in the queue with the backoff the database applies.
* Rows still in flight when the process is asked to stop are released back to
  'pending' so the next start picks them up instead of leaving them stuck.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from config import Config
from db import Database
from stripe_client import StripeClient, TransferError

log = logging.getLogger("skim.worker")

#: How many due rows to pull from the ledger per pass.
BATCH_SIZE = 25

#: Shortest pause between passes, even if POLL_SECONDS is set very low.
MIN_IDLE_SECONDS = 0.5


class Worker:
    """Drains the pending queue, one claimed row at a time."""

    def __init__(
        self,
        config: Config,
        database: Database,
        client: StripeClient,
    ) -> None:
        self._config = config
        self._db = database
        self._client = client
        self._in_flight: set[str] = set()
        self._stopping = asyncio.Event()

    # ------------------------------------------------------------- lifecycle

    def stop(self) -> None:
        """Ask the loop to finish the current row and come back."""
        self._stopping.set()

    async def run(self) -> None:
        """Main loop. Returns when ``stop()`` is called or the task is cancelled."""
        log.info(
            "worker started (dry_run=%s, poll=%ss, max_attempts=%s)",
            self._config.dry_run,
            self._config.poll_seconds,
            self._config.max_attempts,
        )
        try:
            while not self._stopping.is_set():
                try:
                    handled = await self._pass()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # A broken pass must not kill the loop.
                    log.exception("worker pass failed")
                    handled = 0

                if handled == 0:
                    await self._idle(self._config.poll_seconds)
        except asyncio.CancelledError:
            log.info("worker cancelled")
            raise
        finally:
            await self._release_in_flight()
            log.info("worker stopped")

    # ------------------------------------------------------------------ loop

    async def _pass(self) -> int:
        """Handle every row that is currently due. Returns how many were tried."""
        rows = await self._db.due(BATCH_SIZE)
        handled = 0

        for row in rows:
            if self._stopping.is_set():
                break
            await self._handle(row)
            handled += 1

        return handled

    async def _handle(self, row: dict[str, Any]) -> None:
        row_id = str(row["id"])

        if int(row["skim_minor"]) <= 0:
            # Nothing to send; park it so it stops coming back.
            await self._db.mark_failed(
                row_id, "nothing to skim", retry_in=None, give_up=True
            )
            return

        if not await self._db.claim(row_id):
            # Someone else got there first.
            return

        self._in_flight.add(row_id)
        # claim() already bumped the counter in the database.
        attempts = int(row["attempts"]) + 1

        try:
            transfer_id = await self._send(row)
        except TransferError as exc:
            give_up = (not exc.retryable) or attempts >= self._config.max_attempts
            log.warning(
                "transfer failed for %s (attempt %s/%s, retryable=%s): %s",
                row_id,
                attempts,
                self._config.max_attempts,
                exc.retryable,
                exc,
            )
            await self._db.mark_failed(
                row_id, str(exc), retry_in=None, give_up=give_up
            )
        except asyncio.CancelledError:
            # Leave it claimed; the finally block below releases it.
            raise
        except Exception as exc:  # noqa: BLE001 - never lose a row to a surprise
            log.exception("unexpected error sending %s", row_id)
            await self._db.mark_failed(
                row_id,
                f"{type(exc).__name__}: {exc}",
                retry_in=None,
                give_up=attempts >= self._config.max_attempts,
            )
        else:
            await self._db.mark_sent(row_id, transfer_id)
            log.info("sent %s minor units for %s (transfer %s)",
                     row["skim_minor"], row_id, transfer_id)
        finally:
            self._in_flight.discard(row_id)

    async def _send(self, row: dict[str, Any]) -> str:
        """Push one transfer to Stripe. Returns the transfer id."""
        if self._config.dry_run:
            await asyncio.sleep(0)
            return f"dry_{str(row['id'])[:8]}"

        payload: dict[str, Any] = {
            "skim_minor": int(row["skim_minor"]),
            "currency": row["currency"],
            "destination": self._config.destination_account,
            "transfer_group": row["transfer_group"] or f"skim-{row['id']}",
            "description": f"Skim for {row['source']} {row['external_id']}",
        }

        # The Stripe SDK is blocking, so keep it off the event loop.
        return await asyncio.to_thread(
            self._client.send_skim, payload, f"skim-{row['id']}"
        )

    # ------------------------------------------------------------------ misc

    async def _idle(self, seconds: float) -> None:
        """Sleep, but wake immediately if stop() is called."""
        delay = max(MIN_IDLE_SECONDS, float(seconds))
        try:
            await asyncio.wait_for(self._stopping.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass

    async def _release_in_flight(self) -> None:
        """Hand any half-done rows back to the queue."""
        if not self._in_flight:
            return
        ids = list(self._in_flight)
        self._in_flight.clear()
        try:
            await self._db.release(ids)
            log.info("released %s in-flight row(s)", len(ids))
        except Exception:  # noqa: BLE001 - shutdown must not explode
            log.exception("could not release in-flight rows")


async def run_forever(
    config: Config,
    database: Database,
    client: StripeClient,
) -> None:
    """Entry point used by main.py."""
    await Worker(config, database, client).run()
