from __future__ import annotations

import logging

from dotenv import load_dotenv

load_dotenv()

def run() -> None:
    from .bot import run_bot
    run_bot()


__all__ = ["run"]
