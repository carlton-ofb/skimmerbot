"""Thin wrapper around the Stripe SDK.

Only the bits the payout worker needs. ``send_skim`` takes an idempotency key
and hands it straight to Stripe so retries are safe.
"""

from __future__ import annotations

import logging
from typing import Any, Mapping

import stripe

log = logging.getLogger(__name__)


class TransferError(Exception):
    """Raised when a transfer fails.

    ``retryable`` tells the worker whether it is worth trying again.
    """

    def __init__(self, message: str, *, retryable: bool) -> None:
        super().__init__(message)
        self.retryable = retryable


# Stripe error classes that are worth retrying.
_RETRYABLE = (
    stripe.error.APIConnectionError,
    stripe.error.RateLimitError,
    stripe.error.APIError,
)

# These mean "the request was bad" - retrying the same payload won't help.
_FATAL = (
    stripe.error.InvalidRequestError,
    stripe.error.AuthenticationError,
    stripe.error.PermissionError,
    stripe.error.IdempotencyError,
)


class StripeClient:
    def __init__(self, api_key: str, *, timeout: float = 30.0) -> None:
        self._api_key = api_key
        self._timeout = timeout

    def send_skim(self, tx: Mapping[str, Any], idempotency_key: str) -> str:
        """Create a transfer for ``tx``. Returns the Stripe transfer id.

        Blocking - call it through ``asyncio.to_thread``.
        """
        params: dict[str, Any] = {
            "amount": tx["skim_minor"],
            "currency": tx["currency"],
            "destination": tx["destination"],
            "transfer_group": tx["transfer_group"],
        }
        if tx.get("description"):
            params["description"] = tx["description"]

        try:
            transfer = stripe.Transfer.create(
                api_key=self._api_key,
                idempotency_key=idempotency_key,
                timeout=self._timeout,
                **params,
            )
        except _FATAL as exc:
            raise TransferError(str(exc), retryable=False) from exc
        except _RETRYABLE as exc:
            raise TransferError(str(exc), retryable=True) from exc
        except stripe.error.StripeError as exc:
            # Unknown Stripe failure - assume it is worth another go.
            raise TransferError(str(exc), retryable=True) from exc

        return transfer["id"]
