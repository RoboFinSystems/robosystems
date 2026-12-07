"""Types for the Event Block Python handler registry."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel
from sqlalchemy.orm import Session

from robosystems.models.api.event_block import CreateEventBlockRequest
from robosystems.models.extensions.roboledger.event import Event


@dataclass
class HandlerResult:
  """What rows the handler created — used for audit + envelope."""

  entry_ids: list[str] = field(default_factory=list)
  transaction_ids: list[str] = field(default_factory=list)


@dataclass
class HandlerPreview:
  """Dry-run result from a Python handler."""

  would_succeed: bool
  planned_entries: list[dict] = field(default_factory=list)
  computed_values: dict = field(default_factory=dict)
  validation_errors: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class EventBlockPythonHandler:
  """A platform-defined Python handler for one event_type.

  - `metadata_schema` validates event.metadata before dispatch.
  - `target_status` is the event status after a successful dispatch.
  - `dispatch_preview` computes the plan without writing.
  - `validate_classification` (optional) refuses a ``captured → classified``
    transition the later commit could not honour.
  """

  event_type: str
  display_name: str
  metadata_schema: type[BaseModel]
  target_status: str
  dispatch: Callable[[Session, Event, Any, str], HandlerResult]
  dispatch_preview: Callable[
    [Session, CreateEventBlockRequest, Any, str | None], HandlerPreview
  ]
  validate_classification: Callable[[Session, Event, Any], None] | None = None


class HandlerMetadataValidationError(Exception):
  """Raised when event.metadata doesn't match the handler's metadata_schema."""
