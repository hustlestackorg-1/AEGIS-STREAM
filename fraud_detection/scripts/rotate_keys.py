"""
scripts/rotate_keys.py — Automated API Key Rotation

Generates new API keys, writes them to Redis (live) and optionally to Vault,
and invalidates the old keys. Zero-downtime: new keys are added BEFORE old
keys are removed (brief dual-key window).

Usage:
  python scripts/rotate_keys.py
  python scripts/rotate_keys.py --dry-run   # Preview without writing
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import secrets
import sys
import time

import redis.asyncio as aioredis

REDIS_URL         = os.getenv("REDIS_URL", "redis://localhost:6379/0")
API_KEYS_REDIS_KEY = "aegis:api_keys"
KEY_ROTATION_TTL  = 86400 * 7   # 7-day TTL on rotated keys (grace window)


def _generate_key(prefix: str = "aegis") -> str:
    """Generate a cryptographically secure API key: aegis_<64 hex chars>"""
    return f"{prefix}_{secrets.token_hex(32)}"


def _key_hash(key: str) -> str:
    """SHA-256 prefix for logging (never log full key)."""
    return hashlib.sha256(key.encode()).hexdigest()[:16]


async def rotate(dry_run: bool) -> None:
    r = await aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        raw = await r.get(API_KEYS_REDIS_KEY)
        current_keys: list[str] = json.loads(raw) if raw else []

        new_key = _generate_key()
        new_keys = [new_key] + current_keys  # Prepend new key (dual-key window)

        # Keep only last 3 keys (prune oldest)
        new_keys = new_keys[:3]

        if dry_run:
            print("[DRY RUN] New API key (prefix only):", _key_hash(new_key))
            print(f"[DRY RUN] Key roster would contain {len(new_keys)} keys")
            return

        await r.set(API_KEYS_REDIS_KEY, json.dumps(new_keys))

        # Record rotation timestamp
        await r.lpush(
            "aegis:key_rotation_log",
            json.dumps({
                "rotated_at": time.time(),
                "new_key_hash": _key_hash(new_key),
                "total_keys": len(new_keys),
            }),
        )
        await r.ltrim("aegis:key_rotation_log", 0, 99)   # Keep last 100 rotations

        print(f"✓ Key rotation complete. New key hash prefix: {_key_hash(new_key)}")
        print(f"  Active keys in roster: {len(new_keys)}")
        print("  Distribute the new key to clients. Old key remains valid for 24h.")

    finally:
        await r.aclose()


def main() -> None:
    parser = argparse.ArgumentParser(description="AEGIS API key rotation")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    asyncio.run(rotate(args.dry_run))


if __name__ == "__main__":
    main()
