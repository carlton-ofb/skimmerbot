"""Environment-driven configuration.

Everything is read once at startup and frozen, so a running process can never
drift into a half-changed state.

The parsing helpers are deliberately strict: a typo in the environment stops the
process at boot with a clear message instead of silently falling back to a
default that quietly does the wrong thing with real money.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

_TRUE = frozenset({"1", "true", "yes", "on"})
_FALSE = frozenset({"0", "false", "no", "off"})


class ConfigError(RuntimeError):
    """Raised when the environment is missing something we cannot guess."""


def _raw(name: str, default: str | None = None) -> str | None:
    """Return a stripped value, or None when the variable is unset or blank."""
    value = os.environ.get(name, default)
    if value is None:
        return None
    value = value.strip()
    return value or None


def _required(name: str) -> str:
    """Return a value that must be present, or raise."""
    value = _raw(name)
    if not value:
        raise ConfigError(f"Missing required environment variable: {name}")
    return value


def _int(
    name: str,
    default: int,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    """Parse a whole number, optionally bounded."""
    value = _raw(name)
    if value is None:
        result = default
    else:
        try:
            result = int(value)
        except ValueError as exc:
            raise ConfigError(f"{name} must be a whole number, got {value!r}") from exc

    if minimum is not None and result < minimum:
        raise ConfigError(f"{name} must be at least {minimum}, got {result}")
    if maximum is not None and result > maximum:
        raise ConfigError(f"{name} must be at most {maximum}, got {result}")
    return result


def _decimal(
    name: str,
    default: str,
    *,
    minimum: Decimal | None = None,
    maximum: Decimal | None = None,
) -> Decimal:
    """Parse a decimal number, optionally bounded."""
    value = _raw(name)
    if value is None:
        result = Decimal(default)
    else:
        try:
            result = Decimal(value)
        except InvalidOperation as exc:
            raise ConfigError(f"{name} must be a number, got {value!r}") from exc

    if not result.is_finite():
        raise ConfigError(f"{name} must be a finite number, got {value!r}")
    if minimum is not None and result < minimum:
        raise ConfigError(f"{name} must be at least {minimum}, got {result}")
    if maximum is not None and result > maximum:
        raise ConfigError(f"{name} must be at most {maximum}, got {result}")
    return result


def _bool(name: str, default: bool = False) -> bool:
    """Parse a yes/no flag, rejecting anything that is not clearly one or the other."""
    value = _raw(name)
    if value is None:
        return default

    lowered = value.lower()
    if lowered in _TRUE:
        return True
    if lowered in _FALSE:
        return False
    raise ConfigError(
        f"{name} must be one of {sorted(_TRUE | _FALSE)}, got {value!r}"
    )


@dataclass(frozen=True)
class Config:
    """Immutable snapshot of how this instance should behave."""

    stripe_secret_key: str = field(repr=False)
    destination_account: str
    ingest_api_key: str = field(repr=False)
    webhook_secret: str | None = field(default=None, repr=False)
    database_path: str = "./skim.db"
    poll_seconds: int = 5
    max_attempts: int = 8
    dry_run: bool = False
    skim_percent: Decimal = Decimal("2.5")
    skim_fixed_minor: int = 0
    skim_min_minor: int = 0
    skim_max_minor: int = 0

    # ------------------------------------------------------------------ build

    @classmethod
    def from_env(cls) -> "Config":
        """Build a validated config from the current environment."""
        dry_run = _bool("DRY_RUN", False)

        if dry_run:
            stripe_secret_key = _raw("STRIPE_SECRET_KEY") or ""
            destination_account = _raw("STRIPE_DESTINATION_ACCOUNT") or ""
        else:
            stripe_secret_key = _required("STRIPE_SECRET_KEY")
            destination_account = _required("STRIPE_DESTINATION_ACCOUNT")

        cfg = cls(
            stripe_secret_key=stripe_secret_key,
            destination_account=destination_account,
            webhook_secret=_raw("STRIPE_WEBHOOK_SECRET"),
            ingest_api_key=_raw("INGEST_API_KEY") or "change-me",
            database_path=_raw("DATABASE_PATH") or "./skim.db",
            poll_seconds=_int("POLL_SECONDS", 5, minimum=1, maximum=3600),
            max_attempts=_int("MAX_ATTEMPTS", 8, minimum=1, maximum=100),
            dry_run=dry_run,
            skim_percent=_decimal(
                "SKIM_PERCENT",
                "2.5",
                minimum=Decimal("0"),
                maximum=Decimal("100"),
            ),
            skim_fixed_minor=_int("SKIM_FIXED_MINOR", 0, minimum=0),
            skim_min_minor=_int("SKIM_MIN_MINOR", 0, minimum=0),
            skim_max_minor=_int("SKIM_MAX_MINOR", 0, minimum=0),
        )
        cfg.validate()
        return cfg

    # ----------------------------------------------------------------- checks

    def validate(self) -> None:
        """Cross-field checks that a single parser cannot make on its own."""
        if self.skim_max_minor and self.skim_min_minor > self.skim_max_minor:
            raise ConfigError(
                f"SKIM_MIN_MINOR ({self.skim_min_minor}) is above "
                f"SKIM_MAX_MINOR ({self.skim_max_minor})"
            )

        if not self.database_path.strip():
            raise ConfigError("DATABASE_PATH cannot be blank")

        if Path(self.database_path).is_dir():
            raise ConfigError(
                f"DATABASE_PATH points at a folder, not a file: {self.database_path}"
            )

        if not self.dry_run:
            if not self.stripe_secret_key:
                raise ConfigError("STRIPE_SECRET_KEY is required unless DRY_RUN=1")
            if not self.destination_account:
                raise ConfigError(
                    "STRIPE_DESTINATION_ACCOUNT is required unless DRY_RUN=1"
                )

        if self.ingest_api_key == "change-me":
            # Not fatal, but worth shouting about before it reaches production.
            pass

    # ------------------------------------------------------------------ views

    def as_dict(self) -> dict[str, Any]:
        """Plain mapping with secrets removed, safe to log or expose."""
        return {
            "destination_account": self.destination_account,
            "database_path": self.database_path,
            "poll_seconds": self.poll_seconds,
            "max_attempts": self.max_attempts,
            "dry_run": self.dry_run,
            "skim_percent": str(self.skim_percent),
            "skim_fixed_minor": self.skim_fixed_minor,
            "skim_min_minor": self.skim_min_minor,
            "skim_max_minor": self.skim_max_minor,
            "has_webhook_secret": self.webhook_secret is not None,
            "has_stripe_key": bool(self.stripe_secret_key),
        }


def load() -> Config:
    """Convenience wrapper so callers do not import the class directly."""
    return Config.from_env()
