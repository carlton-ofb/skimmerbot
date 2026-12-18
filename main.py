"""HTTP entry point for the skim bot.

Run it from inside this folder:

    python main.py

It serves three things:

* ``POST /ingest``      - your website tells it about a sale
* ``GET  /``            - a plain page listing recent transactions
* ``GET  /health``      - a one-word "ok" for uptime checkers
* ``GET  /transactions``- the same list as raw JSON

The payout worker runs as a background task for as long as the server is up.
"""

from __future__ import annotations

import asyncio
import contextlib
import html
import logging
import os
import secrets
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

# Make "import config" work no matter where the process was started from.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from dotenv import load_dotenv

# A .env file next to this script is loaded before anything reads the environment.
load_dotenv(Path(__file__).resolve().parent / ".env")

import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

import worker
from arithmetic import split
from config import Config, ConfigError
from db import Database
from stripe_client import StripeClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("skim")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Open the database, start the worker, and tidy both up on shutdown."""
    try:
        config = Config.from_env()
    except ConfigError as exc:
        log.error("configuration problem: %s", exc)
        raise

    database = Database(config.database_path)
    await database.connect()
    stripe_client = StripeClient(config.stripe_secret_key)

    app.state.cfg = config
    app.state.db = database
    app.state.client = stripe_client

    task = asyncio.create_task(worker.run_forever(config, database, stripe_client))
    log.info("skim bot up: %s", config.as_dict())

    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        await database.close()
        log.info("skim bot down")


app = FastAPI(title="Skim bot", version="1.0.0", lifespan=lifespan)


# --------------------------------------------------------------------- auth


async def require_key(
    request: Request, x_api_key: str | None = Header(default=None)
) -> None:
    """Reject anything that does not carry the shared ingest key."""
    expected = request.app.state.cfg.ingest_api_key
    if not x_api_key or not secrets.compare_digest(x_api_key, expected):
        raise HTTPException(status_code=401, detail="bad or missing X-API-Key")


# -------------------------------------------------------------------- models


class Ingest(BaseModel):
    """One sale, as posted by the website."""

    source: str = Field(min_length=1, max_length=64)
    external_id: str = Field(min_length=1, max_length=128)
    amount_minor: int = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    charge_id: str | None = Field(default=None, max_length=128)
    transfer_group: str | None = Field(default=None, max_length=128)


# ----------------------------------------------------------------- endpoints


@app.get("/health")
async def health() -> dict[str, bool]:
    return {"ok": True}


@app.post("/ingest", dependencies=[Depends(require_key)])
async def ingest(body: Ingest, request: Request) -> dict[str, Any]:
    """Record a sale and queue the skim for payout.

    Safe to call twice with the same ``source`` + ``external_id``: the second
    call returns the row already on file instead of charging twice.
    """
    database: Database = request.app.state.db
    config: Config = request.app.state.cfg

    skim, net = split(body.amount_minor, config)
    row, created = await database.record(
        source=body.source,
        external_id=body.external_id,
        amount_minor=body.amount_minor,
        currency=body.currency.lower(),
        skim_minor=skim,
        net_minor=net,
        charge_id=body.charge_id,
        transfer_group=body.transfer_group,
    )
    if row is None:
        raise HTTPException(status_code=500, detail="could not store transaction")

    return {
        "created": created,
        "id": row["id"],
        "status": row["status"],
        "skim_minor": row["skim_minor"],
        "net_minor": row["net_minor"],
    }


@app.get("/transactions")
async def transactions(request: Request, limit: int = 50) -> list[dict[str, Any]]:
    limit = max(1, min(int(limit), 200))
    return await request.app.state.db.recent(limit)


@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request) -> str:
    """A deliberately plain page so a human can see the queue moving."""
    rows = await request.app.state.db.recent(50)
    config: Config = request.app.state.cfg

    body = "".join(
        "<tr>"
        f"<td>{html.escape(str(r['created_at']))}</td>"
        f"<td>{html.escape(str(r['source']))}</td>"
        f"<td>{html.escape(str(r['amount_minor']))}</td>"
        f"<td>{html.escape(str(r['skim_minor']))}</td>"
        f"<td>{html.escape(str(r['status']))}</td>"
        f"<td>{html.escape(str(r['last_error'] or ''))}</td>"
        "</tr>"
        for r in rows
    ) or "<tr><td colspan='6'>Nothing yet.</td></tr>"

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Skim bot</title>
<style>
  body {{ font: 14px/1.5 system-ui, sans-serif; margin: 2rem; color: #222; }}
  table {{ border-collapse: collapse; width: 100%; }}
  th, td {{ border-bottom: 1px solid #ddd; padding: .4rem .6rem; text-align: left; }}
  th {{ background: #f4f4f4; }}
  .note {{ color: #666; }}
</style>
</head>
<body>
<h1>Skim bot</h1>
<p class="note">
  Dry run: <strong>{config.dry_run}</strong> &middot;
  Skim: <strong>{config.skim_percent}%</strong> plus {config.skim_fixed_minor} minor units
</p>
<table>
<thead><tr><th>When</th><th>Source</th><th>Amount</th><th>Skim</th><th>Status</th><th>Last error</th></tr></thead>
<tbody>{body}</tbody>
</table>
</body>
</html>"""


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8000")),
        log_level="info",
    )
