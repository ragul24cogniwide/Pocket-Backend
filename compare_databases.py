"""
Compares two Postgres databases table by table (row counts, and the bytes of the stored photos),
to check a copy before switching the backend to it: Neon (old) -> Railway (new).

    1. Put the two URLs in Backend/.env.migrate (git ignores .env.*; never paste them in a chat):
           OLD_DATABASE_URL=postgresql://...   (Neon, direct = not "-pooler")
           NEW_DATABASE_URL=postgresql://...   (Railway Postgres: DATABASE_PUBLIC_URL)
    2. venv/bin/python compare_databases.py

Only reads. Prints each table with both counts; exits 1 if anything differs. The URLs themselves
are never printed (only the host names).
"""

import asyncio
import os
import sys
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg
from dotenv import dotenv_values

HERE = os.path.dirname(os.path.abspath(__file__))


def clean_url(url: str) -> str:
    """A plain postgresql:// URL asyncpg accepts (Neon adds channel_binding, asyncpg doesn't know it)."""
    url = (url or "").strip().strip("\"'").replace("postgresql+asyncpg://", "postgresql://", 1)
    parts = urlsplit(url)
    query = [(k, v) for k, v in parse_qsl(parts.query) if k != "channel_binding"]
    return urlunsplit(parts._replace(query=urlencode(query)))


def host_of(url: str) -> str:
    return urlsplit(url).hostname or "?"


async def snapshot(url: str) -> dict:
    conn = await asyncpg.connect(clean_url(url), timeout=30)
    try:
        tables = [
            r["table_name"]
            for r in await conn.fetch(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY table_name"
            )
        ]
        counts = {}
        for t in tables:
            counts[t] = await conn.fetchval(f'SELECT count(*) FROM public."{t}"')
        media = None
        if "media_files" in tables:
            media = await conn.fetchval("SELECT coalesce(sum(length(data)), 0) FROM public.media_files")
        version = await conn.fetchval("SHOW server_version")
        return {"counts": counts, "media_bytes": media, "version": version}
    finally:
        await conn.close()


async def main() -> int:
    env = {**dotenv_values(os.path.join(HERE, ".env.migrate")), **os.environ}
    old_url, new_url = env.get("OLD_DATABASE_URL"), env.get("NEW_DATABASE_URL")
    if not old_url or not new_url:
        print("Put OLD_DATABASE_URL and NEW_DATABASE_URL in Backend/.env.migrate first.")
        return 2

    print(f"Old: {host_of(clean_url(old_url))}")
    print(f"New: {host_of(clean_url(new_url))}\n")
    old, new = await asyncio.gather(snapshot(old_url), snapshot(new_url))
    print(f"Postgres version  old {old['version']}  |  new {new['version']}\n")

    tables = sorted(set(old["counts"]) | set(new["counts"]))
    width = max(len(t) for t in tables) if tables else 10
    problems = 0
    print(f"{'table':<{width}}  {'old':>9}  {'new':>9}")
    for t in tables:
        a, b = old["counts"].get(t), new["counts"].get(t)
        same = a == b
        problems += not same
        show = lambda n: "missing" if n is None else str(n)  # noqa: E731
        print(f"{t:<{width}}  {show(a):>9}  {show(b):>9}  {'OK' if same else '<-- different'}")

    a, b = old["media_bytes"], new["media_bytes"]
    if a is not None or b is not None:
        same = a == b
        problems += not same
        mb = lambda n: "missing" if n is None else f"{n / 1_000_000:.1f} MB"  # noqa: E731
        print(f"\nPhotos and files stored in the database: old {mb(a)}  |  new {mb(b)}  {'OK' if same else '<-- different'}")

    print("\nEverything matches." if not problems else f"\n{problems} difference(s). Messages sent after the dump also show here.")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
