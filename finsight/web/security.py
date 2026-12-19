"""Process-local role tokens, account pseudonyms and audit metadata."""
import hashlib
import hmac
import json
import os
import secrets
import threading
from datetime import datetime, timezone
from pathlib import Path

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from .demo import ROLES

bearer = HTTPBearer(auto_error=False)
mask_key = secrets.token_bytes(32)
lock = threading.Lock()


def mask(value):
    return "AC-" + hmac.new(mask_key, value.encode(), "sha256").hexdigest()[:10].upper()


def authorize(minimum="viewer"):
    def check(request: Request, auth: HTTPAuthorizationCredentials | None = Depends(bearer)):
        supplied = hashlib.sha256((auth.credentials if auth else "").encode()).digest()
        role = None
        for name, expected in request.app.state.roles.items():
            if hmac.compare_digest(supplied, expected):
                role = name
        if not role:
            raise HTTPException(401, "Sign in with a valid session token")
        request.state.role = role
        if ROLES.index(role) < ROLES.index(minimum):
            raise HTTPException(403, "Your role does not permit this operation")
        return role
    return check


def role_hashes(keys=None):
    if keys is None:
        keys = {r: os.getenv(f"FINSIGHT_{r.upper()}_TOKEN") for r in ROLES}
    configured = {r: v for r, v in keys.items() if v}
    if any(r not in ROLES or len(v) < 32 for r, v in configured.items()) or len(set(configured.values())) != len(configured):
        raise ValueError("Role tokens must be distinct and at least 32 characters")
    return {r: hashlib.sha256(v.encode()).digest() for r, v in configured.items()}


def record(path: Path, request, status):
    route = request.scope.get("route")
    event = dict(at=datetime.now(timezone.utc).isoformat(), request_id=request.state.rid,
                 role=getattr(request.state, "role", "anonymous"), method=request.method,
                 endpoint=getattr(route, "path", "unmatched"), status=status)
    with lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf8") as file:
            file.write(json.dumps(event) + "\n")


def recent(path):
    if not path.exists():
        return []
    with lock, path.open("rb") as file:
        start = max(0, path.stat().st_size - 256000)
        file.seek(start)
        if start:
            file.readline()
        return [json.loads(line) for line in file.readlines()[-500:][::-1]]
