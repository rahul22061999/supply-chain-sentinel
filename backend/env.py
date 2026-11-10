"""Env root for all backend functions"""

from __future__ import annotations

from pathlib import Path

from dotenv import load_dotenv

_repo_root = Path(__file__).parent[2]


def load_env() -> None:
    """.env for the process environment"""
    load_dotenv(_repo_root / ".env")