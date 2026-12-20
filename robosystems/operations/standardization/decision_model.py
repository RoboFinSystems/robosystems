"""A client for a decision model: typed questions about a state, answered with
probabilities.

One request is a ``state`` and named ``questions``. A request the server finds
too large is halved and sent again; a rate limit or an overloaded server is
waited out. A failed call raises: it is never read as an answer.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import httpx

_TOO_LARGE = 413
_WAIT = (429, 529)


class DecisionModelError(RuntimeError):
  """The decision model did not answer."""


@dataclass
class Asked:
  """What came back for one set of questions over one state."""

  answers: dict[str, Any] = field(default_factory=dict)
  model: str | None = None  # the versioned model that answered
  input_tokens: int = 0
  requests: int = 0


def ask(
  client: httpx.Client,
  endpoint: str,
  model: str,
  state: Mapping[str, Any],
  questions: Mapping[str, Mapping[str, Any]],
  *,
  group: int = 2,
  retries: int = 6,
  sleep=time.sleep,
) -> Asked:
  """Ask every question, in as few requests as the server takes.

  ``group`` keeps questions that belong together (the two asked of each line)
  in the same request when one has to be split.
  """
  names = list(questions)
  pending = [names]
  out = Asked()
  while pending:
    part = pending.pop(0)
    body = {
      "model": model,
      "state": dict(state),
      "questions": {name: questions[name] for name in part},
    }
    response = _post(client, endpoint, body, retries, sleep)
    if _too_large(response) and len(part) > group:
      half = max(group, (len(part) // 2) // group * group)
      pending[:0] = [part[:half], part[half:]]
      continue
    if response.status_code != 200:
      raise DecisionModelError(f"HTTP {response.status_code}: {response.text[:500]}")
    payload = response.json()
    missing = [name for name in part if name not in payload.get("answers", {})]
    if missing:
      raise DecisionModelError(f"no answer for {missing[:5]}")
    out.answers.update(payload["answers"])
    out.model = payload.get("model") or out.model
    out.input_tokens += int((payload.get("usage") or {}).get("input_tokens", 0))
    out.requests += 1
  return out


def _too_large(response: httpx.Response) -> bool:
  """Over the server's size or context limit for one request."""
  return response.status_code == _TOO_LARGE or (
    response.status_code == 400 and "max_tokens_exceeded" in response.text
  )


def _post(
  client: httpx.Client, endpoint: str, body: dict[str, Any], retries: int, sleep
) -> httpx.Response:
  for attempt in range(retries + 1):
    response = client.post(endpoint, json=body)
    if response.status_code not in _WAIT or attempt == retries:
      return response
    try:
      wait = float(response.headers.get("retry-after", ""))
    except ValueError:
      wait = float(2**attempt)
    sleep(min(wait, 60.0))
  raise AssertionError("unreachable")
