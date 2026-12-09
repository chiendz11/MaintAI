"""CLI entrypoint for the MaintAI UI Backend-for-Frontend server."""

from __future__ import annotations

import argparse
import logging

import uvicorn

from .app import create_app
from .config import BffSettings


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="MaintAI UI Backend-for-Frontend proxy")
    parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = BffSettings.from_env()
    uvicorn.run(
        create_app(settings),
        host=settings.host,
        port=settings.port,
        proxy_headers=True,
        forwarded_allow_ips="*",
    )


if __name__ == "__main__":
    main()
