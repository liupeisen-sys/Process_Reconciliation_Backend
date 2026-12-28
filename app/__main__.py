from __future__ import annotations

import argparse
import os

import uvicorn

from .main import create_app
from .store import DEFAULT_DB_PATH


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the workflow reconciliation API")
    parser.add_argument("--db", default=os.getenv("RECON_DB", str(DEFAULT_DB_PATH)))
    parser.add_argument("--database-url", default=os.getenv("RECON_DATABASE_URL"))
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--identity-file", default=os.getenv("RECON_IDENTITY_FILE"))
    args = parser.parse_args()
    if not args.identity_file and args.host not in {"127.0.0.1", "::1"}:
        parser.error("a custom identity file is required for a non-loopback listener")
    uvicorn.run(
        create_app(args.db, args.identity_file, args.database_url),
        host=args.host,
        port=args.port,
        access_log=False,
    )


if __name__ == "__main__":
    main()
