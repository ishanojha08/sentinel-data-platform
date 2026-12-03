"""Simple service API keys with constant-time comparison and enforced team ownership.

Development-only auth: replace with OIDC/mTLS for publicly exposed deployments.
"""
from __future__ import annotations

import hmac

from fastapi import Header, HTTPException

from sentinel_platform.settings import Settings


def resolve_team(key: str | None, settings: Settings) -> str:
    if not key:
        raise HTTPException(status_code=401, detail="API key required")
    matches = [team for candidate, team in settings.api_keys.items() if hmac.compare_digest(candidate, key)]
    if not matches:
        raise HTTPException(status_code=401, detail="Invalid API key")
    return matches[0]


def auth_header(x_api_key: str | None = Header(None)) -> str | None:
    return x_api_key
