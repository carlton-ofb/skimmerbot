"""The arithmetic. Pure functions, no I/O, easy to test."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP

try:  # normal case: imported as part of the package
    from .config import Config
except ImportError:  # lets the file be run on its own
    from config import Config


def _as_decimal(value: object) -> Decimal:
    """Turn a config number into a Decimal without dragging float noise along.

    ``Decimal(0.1)`` actually gives 0.1000000000000000055511151231257827, so we
    go through ``str()`` first to keep the number the user really typed.
    """
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def calculate_skim(amount_minor: int, cfg: Config) -> int:
    """Work out how much of a transaction to keep.

    ``amount_minor`` is in the smallest currency unit (pence, cents). The result
    is the same unit, always a whole number, never more than the transaction
    itself and never negative.
    """
    amount_minor = int(amount_minor)
    if amount_minor <= 0:
        return 0

    percent = _as_decimal(cfg.skim_percent)
    fixed = _as_decimal(cfg.skim_fixed_minor)

    exact = (Decimal(amount_minor) * percent / Decimal(100)) + fixed
    skim = int(exact.quantize(Decimal("1"), rounding=ROUND_HALF_UP))

    if cfg.skim_min_minor:
        skim = max(skim, int(cfg.skim_min_minor))
    if cfg.skim_max_minor:
        skim = min(skim, int(cfg.skim_max_minor))

    return max(0, min(skim, amount_minor))


def split(amount_minor: int, cfg: Config) -> tuple[int, int]:
    """Return ``(skim, remainder)`` for a transaction."""
    amount_minor = int(amount_minor)
    skim = calculate_skim(amount_minor, cfg)
    return skim, amount_minor - skim
