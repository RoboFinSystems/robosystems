"""Device fingerprinting for token binding security."""

import hashlib
import json
from typing import Any

from fastapi import Request


def extract_device_fingerprint(request: Request) -> dict[str, Any]:
  """Extract device fingerprint components from a request.

  The client IP is deliberately excluded: it changes too often to bind to.
  """
  fingerprint = {
    "user_agent": request.headers.get("user-agent", ""),
    "accept_language": request.headers.get("accept-language", ""),
    "accept_encoding": request.headers.get("accept-encoding", ""),
    "sec_ch_ua": request.headers.get("sec-ch-ua", ""),
    "sec_ch_ua_platform": request.headers.get("sec-ch-ua-platform", ""),
  }

  return fingerprint


def create_device_hash(fingerprint: dict[str, Any]) -> str:
  fingerprint_json = json.dumps(fingerprint, sort_keys=True)
  return hashlib.sha256(fingerprint_json.encode()).hexdigest()
