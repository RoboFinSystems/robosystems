"""Event Block commands: create, update, preview, and execute (publish to source)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from pydantic import ValidationError
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from robosystems.db.integrity import violates
from robosystems.logger import logger
from robosystems.models.api.event_block import (
  OBLIGATION_EVENT_TYPES,
  CreateEventBlockRequest,
  EventBlockEnvelope,
  ExecuteEventBlockRequest,
  ExecuteEventBlockResponse,
  UpdateEventBlockRequest,
)
from robosystems.models.api.event_handler import (
  PreviewEventBlockResponse,
  TransactionPreview,
)
from robosystems.models.extensions.roboledger.dimension_junctions import (
  event_dimensions,
)
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.event_discharge import EventDischarge
from robosystems.models.extensions.roboledger.transaction import Transaction
from robosystems.operations.locking import (
  RowLockedError,
  bounded_lock_wait,
  lock_by_id,
  ordered_lock_column,
)
from robosystems.operations.roboledger.commands._guards import (
  AccountOutsideEntityChartError,
  ClosedPeriodError,
  InactiveAccountError,
  UnknownAccountError,
  assert_accounts_postable,
  assert_period_not_closed,
  assert_within_calendar,
)
from robosystems.operations.roboledger.entity_scope import (
  ensure_entity_id,
  find_entity_id,
)
from robosystems.operations.roboledger.entry_status import (
  LANDED_ENTRY_STATUSES,
  SUPERSEDED_ENTRY_STATUS,
)
from robosystems.operations.roboledger.line_dimensions import (
  inherit_event_dimensions,
  validate_line_dimensions,
)
from robosystems.operations.roboledger.reads.event_block import (
  _load_dimension_ids,
  _to_envelope,
)
from robosystems.operations.roboledger.supersede import (
  record_replacements,
  supersede_entries,
)

from . import discharges
from .engine import (
  EngineValidationError,
  apply_handler,
  plan_template_entry,
  posting_date_for_event,
  resolve_agent_type,
)
from .python_handlers import get_python_handler
from .python_handlers.types import (
  EventBlockPythonHandler,
  HandlerMetadataValidationError,
)
from .registry import (
  HandlerAmbiguousError,
  HandlerNotFoundError,
  resolve_handler,
)
from .reserved import refuse_reserved_event_type
from .template import (
  TemplateInterpolationError,
  build_event_context,
  build_handler_context,
)


class EventNotFoundError(Exception):
  pass


class EventDocumentNotFoundError(LookupError):
  """The document an event names is not one of this graph's."""

  def __init__(self, document_id: str) -> None:
    super().__init__(f"Document {document_id!r} not found on this graph.")
    self.document_id = document_id


def _check_event_document(graph_id: str, document_id: str | None) -> None:
  """An event can only name a document on its own graph: they live in two
  databases, so this check is all that holds the reference."""
  from robosystems.operations.document_service import document_exists

  if document_id and not document_exists(graph_id, document_id):
    raise EventDocumentNotFoundError(document_id)


class InvalidEventTransitionError(Exception):
  pass


class EventNotPublishableError(Exception):
  """Raised when execute is asked to publish a retracted event.

  Terminal states have no outbound transitions. Publishing one would
  overwrite ``voided`` / ``superseded`` with ``fulfilled`` and post a
  JournalEntry for work the books already retracted.
  """

  def __init__(self, event_id: str, status: str, reason: str | None = None) -> None:
    super().__init__(
      f"Event {event_id} cannot be published: {reason}."
      if reason
      else f"Event {event_id} is {status!r} and cannot be published."
    )
    self.event_id = event_id
    self.status = status


class EventEffectsAlreadyLandedError(Exception):
  """Raised when a retraction would orphan effects the books already hold.

  Retracting drops the event from `is_live`, which every downstream read
  filters on. Once a row has posted or published to QuickBooks, the effect
  would outlive the event that explains it, so the correction is a reversal.
  """

  def __init__(self, event_id: str, status: str, reason: str) -> None:
    super().__init__(
      f"Event {event_id} cannot be retracted from {status!r}: {reason}. "
      "Reverse the posted entries instead — `create-event-block("
      "event_type='journal_entry_reversed', metadata={entry_id: ...})`."
    )
    self.event_id = event_id
    self.status = status
    self.reason = reason


class DuplicateEventError(Exception):
  """Raised when (source, external_id) already names an event on this graph.

  `idx_events_source_external` is the dedup key that makes re-delivering an
  upstream record safe; this lets a retrying connector tell "already
  ingested" from a real fault.
  """

  def __init__(self, source: str, external_id: str) -> None:
    super().__init__(
      f"Event already exists for source={source} external_id={external_id}"
    )
    self.source = source
    self.external_id = external_id


# Valid outbound transitions from each status. The retracted states
# (`voided`, `superseded`) are final. `fulfilled` can still be retracted
# because a handler may reach it with its rows still draft (they post at
# close). This table decides reachability; `_assert_retractable` decides
# whether a retraction is safe. `captured → classified` records an inbox
# choice ahead of the commit that fires the handler.
_VALID_TRANSITIONS: dict[str, frozenset[str]] = {
  "captured": frozenset({"classified", "committed", "voided", "superseded"}),
  "classified": frozenset(
    {"committed", "pending", "fulfilled", "voided", "superseded"}
  ),
  "committed": frozenset({"pending", "fulfilled", "voided", "superseded"}),
  "pending": frozenset({"fulfilled", "voided", "superseded"}),
  "fulfilled": frozenset({"voided", "superseded"}),
  "voided": frozenset(),
  "superseded": frozenset(),
}

# Retracted statuses — `Event.is_live` is `status NOT IN` this set.
_RETRACTED_STATUSES = frozenset({"voided", "superseded"})

# Entry/Transaction statuses that mean the effect is in the books to stay
# (`reversed` included: retracting would strand both halves of the pair).
# Shared with the balance reads so the two can't disagree.
_LANDED_ENTRY_STATUSES = LANDED_ENTRY_STATUSES
_LANDED_TRANSACTION_STATUSES = frozenset({"posted"})


def _has_linked_entries(session: Session, event_id: str) -> bool:
  """Whether any journal entry, draft or posted, already points at the event."""
  return bool(
    session.execute(
      select(func.count())
      .select_from(Entry)
      .where(Entry.triggered_by_event_id == event_id)
    ).scalar_one()
  )


def _retraction_fence_dates(session: Session, event_id: str) -> list[date]:
  """Posting dates of every ledger row a retraction of this event would strand.

  Read before the event row lock so the caller can take the shared period
  fence in the order the rest of the module uses — fence, then rows.
  """
  entry_dates = session.execute(
    select(Entry.posting_date).where(Entry.triggered_by_event_id == event_id).distinct()
  ).scalars()
  transaction_dates = session.execute(
    select(Transaction.date)
    .where(Transaction.triggered_by_event_id == event_id)
    .distinct()
  ).scalars()
  return sorted({d for d in (*entry_dates, *transaction_dates) if d is not None})


def _assert_retractable(session: Session, event: Event) -> None:
  """Refuse a retraction that would orphan posted or published effects.

  Decided by what landed, never by status: a `committed` event can sit
  across a close and collect posted entries.

  The caller must hold the shared period fence (`_retraction_fence_dates` →
  `assert_period_not_closed`) before the event row lock. Close promotes
  drafts with a bulk `UPDATE` that never locks the `Event` row, so the fence
  is the only thing serializing the two.
  """
  if event.metadata_ and event.metadata_.get("qb_external_id"):
    raise EventEffectsAlreadyLandedError(
      str(event.id),
      str(event.status),
      "it has published to QuickBooks",
    )

  posted_entries = session.execute(
    select(func.count())
    .select_from(Entry)
    .where(
      Entry.triggered_by_event_id == event.id,
      Entry.status.in_(_LANDED_ENTRY_STATUSES),
    )
  ).scalar_one()
  if posted_entries:
    raise EventEffectsAlreadyLandedError(
      str(event.id),
      str(event.status),
      f"{posted_entries} of its journal entries have posted",
    )

  posted_transactions = session.execute(
    select(func.count())
    .select_from(Transaction)
    .where(
      Transaction.triggered_by_event_id == event.id,
      Transaction.status.in_(_LANDED_TRANSACTION_STATUSES),
    )
  ).scalar_one()
  if posted_transactions:
    raise EventEffectsAlreadyLandedError(
      str(event.id),
      str(event.status),
      f"{posted_transactions} of its transactions have posted",
    )


# Execute refuses these; a repeat execute of a ``fulfilled`` event is an
# idempotent no-op instead.
_UNPUBLISHABLE_STATUSES = frozenset({"voided", "superseded"})


# Platform-emitted sources — always valid, no registration involved. Adapter
# and external sources validate against the graph's registered Connections
# instead: registering a connection is what opens a source name.
_STATIC_EVENT_SOURCES = frozenset({"manual", "system", "schedule"})


def _already_ingested(session: Session, body: CreateEventBlockRequest) -> Event | None:
  """The event an earlier delivery of this (source, external_id) pair made.

  Mirrors the partial unique index, which only applies when external_id is
  not null — events without one are not deduplicated and are skipped here too.
  """
  if not body.external_id:
    return None
  return (
    session.query(Event)
    .filter(Event.source == body.source, Event.external_id == body.external_id)
    .first()
  )


# The revision of its record a source last sent, kept on the event.
SOURCE_VERSION_KEY = "source_version"

# The only event a ledger of record corrects by sending it again: its
# handler rebuilds the entries from the payload alone.
_SOURCE_CORRECTED_EVENT_TYPE = "journal_entry_recorded"


class SourceCorrectionError(ValueError):
  """A ledger's correction of its own record that cannot be applied."""


def _sent_by_the_books_keeper(session: Session, event: Event) -> bool:
  """Whether the event came from the external ledger that keeps its
  entity's books. A synced ledger corrects through its own sync."""
  from robosystems.operations.roboledger.commands.connections import (
    SEVERABLE_SOURCES,
  )
  from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
    books_keeper_source,
  )

  source = str(event.source or "").lower()
  return (
    bool(source)
    and source not in SEVERABLE_SOURCES
    and source == books_keeper_source(session, str(event.entity_id))
  )


def _is_a_later_version(
  session: Session, held: Event, body: CreateEventBlockRequest
) -> bool:
  """Whether a repeat delivery is its source's correction of ``held`` rather
  than a retry: a higher version of a journal entry, from the ledger that
  keeps the entity's books."""
  if (
    body.source_version is None
    or not body.apply_handlers
    or body.event_type != _SOURCE_CORRECTED_EVENT_TYPE
    or held.event_type != body.event_type
    or not _sent_by_the_books_keeper(session, held)
  ):
    return False
  version = (held.metadata_ or {}).get(SOURCE_VERSION_KEY)
  return not isinstance(version, int) or body.source_version > version


def _take_out_of_the_books(
  session: Session, event: Event, *, op: str, actor: str, reason: str
) -> list[str]:
  """Supersede the entries a ledger's event posted, as its correction asks.
  The caller holds the period fence on their dates."""
  live = session.execute(
    select(Entry.id, Entry.status).where(
      Entry.triggered_by_event_id == event.id,
      Entry.status != SUPERSEDED_ENTRY_STATUS,
    )
  ).all()
  unposted = sorted(str(entry_id) for entry_id, status in live if status != "posted")
  if unposted:
    raise SourceCorrectionError(
      f"Event {event.id} holds entries that are not posted "
      f"({', '.join(unposted)}), so its source cannot correct it."
    )
  return supersede_entries(
    session,
    [str(entry_id) for entry_id, _ in live],
    op=op,
    actor=actor,
    reason=reason,
    event_id=str(event.id),
  )


def _replace_with_later_version(
  session: Session,
  held: Event,
  body: CreateEventBlockRequest,
  created_by: str,
  *,
  entity_id: str,
) -> tuple[Event, EventBlockEnvelope]:
  """Apply a ledger's later version of a journal entry it already sent: the
  entries it posted leave the books and the handler posts the new ones, the
  event keeping its id. Both the old dates and the new must be open.

  The later version is the whole record: its dimensions replace the ones
  first sent. What a journal entry never carries (its category, its links
  to other events, its document) stays as first sent."""
  if str(held.entity_id) != entity_id:
    raise SourceCorrectionError(
      f"Event {held.id} is in entity {held.entity_id}'s books; a later version "
      "cannot move it to another entity."
    )
  handler = get_python_handler(body.event_type)
  if handler is None:
    raise SourceCorrectionError(f"{body.event_type} has no handler to rebuild from.")
  try:
    typed_metadata = handler.metadata_schema.model_validate(body.metadata)
  except ValidationError as e:
    raise HandlerMetadataValidationError(
      f"event_type='{body.event_type}' metadata validation failed: {e}"
    )

  if body.metadata.get("resolves_reconciling_items"):
    raise SourceCorrectionError(
      "A later version of a ledger's entry cannot settle reconciling items; "
      "send the entry that settles them as its own event."
    )

  # Fence, then the row: the order close takes them in. The dates the
  # entries leave and the dates they move to, in one sorted pass.
  entries = getattr(typed_metadata, "entries", None) or [typed_metadata]
  fence_dates = {
    *_retraction_fence_dates(session, held.id),
    *(d for e in entries if (d := getattr(e, "posting_date", None))),
  }
  if fence_dates:
    assert_period_not_closed(session, *sorted(fence_dates), entity_id=entity_id)
  with bounded_lock_wait(
    session,
    f"Event {held.id} is being written by another process. Retry in a moment.",
  ):
    event = (
      session.query(Event)
      .filter(Event.id == held.id)
      .populate_existing()
      .with_for_update()
      .one()
    )
  # Decided again under the lock: two deliveries of one version would
  # otherwise both replace.
  if not _is_a_later_version(session, event, body):
    raise DuplicateEventError(body.source, str(body.external_id))
  if event.status in _RETRACTED_STATUSES:
    raise SourceCorrectionError(
      f"Event {event.id} is {event.status}; a later version cannot bring it "
      "back. Send the record under a new external_id."
    )

  superseded = _take_out_of_the_books(
    session,
    event,
    op="source_replaced",
    actor=created_by,
    reason=f"{body.source} sent version {body.source_version}",
  )
  event.occurred_at = body.occurred_at
  event.effective_at = body.effective_at
  event.amount = body.amount
  event.currency = body.currency
  event.description = body.description
  event.external_url = body.external_url
  event.agent_id = body.agent_id
  event.metadata_ = _metadata_with_version(body)
  session.execute(
    event_dimensions.delete().where(event_dimensions.c.event_id == event.id)
  )
  _tag_event(session, event, body.dimension_ids)
  handler.dispatch(session, event, typed_metadata, created_by)
  inherit_event_dimensions(session, str(event.id))
  session.flush()
  record_replacements(
    session,
    superseded,
    [
      str(entry_id)
      for entry_id in session.scalars(
        select(Entry.id).where(
          Entry.triggered_by_event_id == event.id,
          Entry.status != SUPERSEDED_ENTRY_STATUS,
        )
      )
    ],
  )
  return event, _to_envelope(event, _load_dimension_ids(session, event.id))


def _metadata_with_version(body: CreateEventBlockRequest) -> dict[str, Any]:
  if body.source_version is None:
    return body.metadata
  return {**body.metadata, SOURCE_VERSION_KEY: body.source_version}


def _flush_new_event(
  session: Session, event: Event, body: CreateEventBlockRequest
) -> None:
  """Flush a new Event, mapping the ``(source, external_id)`` unique index to
  ``DuplicateEventError`` for posts that race past ``_assert_not_duplicate``.
  """
  try:
    session.flush()
  except IntegrityError as exc:
    if body.external_id and violates(exc, "idx_events_source_external"):
      raise DuplicateEventError(body.source, body.external_id) from exc
    raise


class EventNotOnSourceBooksError(ValueError):
  """The event's entity is not the one the source connection books for.

  QuickBooks keeps the group parent's books only; a subsidiary's entries
  post here at close and are never published, whichever connection the
  event names.
  """


class ConnectionNotOnGraphError(ValueError):
  """A ``connection_id`` that is not one of this graph's connections.

  Connection ids are platform-wide; every place an event names one must
  resolve on the calling graph, or a publish would post into another
  tenant's source-of-truth system.
  """


def _require_connection_on_graph(connection_id: str, graph_id: str) -> None:
  from robosystems.database import SessionFactory as _PlatformSessionFactory
  from robosystems.models.core.connection.connection import Connection

  with _PlatformSessionFactory() as platform_session:
    connection = Connection.get_by_id(connection_id, platform_session)
    if connection is None or str(connection.graph_id) != str(graph_id):
      raise ConnectionNotOnGraphError(
        f"Connection {connection_id!r} is not registered on this graph."
      )


def _validate_routed_connection(metadata: dict | None, graph_id: str) -> None:
  """Validate ``metadata.connection_id`` when an event carries one."""
  connection_id = (metadata or {}).get("connection_id")
  if connection_id:
    _require_connection_on_graph(str(connection_id), graph_id)


def _validate_event_source(source: str, graph_id: str) -> None:
  """A source is valid iff it's platform-emitted or registered on the graph.

  Registered means a Connection whose ``provider`` matches, or an
  ``external`` connection whose ``source_name`` matches.
  """
  if source in _STATIC_EVENT_SOURCES:
    return

  from robosystems.database import SessionFactory as _PlatformSessionFactory
  from robosystems.models.core.connection.connection import Connection

  with _PlatformSessionFactory() as platform_session:
    connections = Connection.get_all_for_graph(graph_id, platform_session)
    for connection in connections:
      if connection.provider == source or (
        connection.provider == "external" and connection.source_name == source
      ):
        return
    registered = sorted(
      {
        name
        for c in connections
        if (name := c.source_name if c.provider == "external" else c.provider)
      }
    )
  raise ValueError(
    f"Unknown event source {source!r}. Valid sources are "
    f"{sorted(_STATIC_EVENT_SOURCES)} plus this graph's registered "
    f"connections ({registered or 'none registered'}). Register an external "
    "source via POST /v1/graphs/{graph_id}/connections with "
    "provider='external'."
  )


def _build_event_row(
  body: CreateEventBlockRequest,
  created_by: str,
  status: str,
  entity_id: str | None,
) -> Event:
  """The row a create writes. ``entity_id`` is None only for a preview on a
  graph with no entity yet, which never saves the row."""
  return Event(
    entity_id=entity_id,
    event_type=body.event_type,
    event_category=body.event_category,
    event_class=body.event_class,
    event_action=body.event_action,
    agent_id=body.agent_id,
    resource_type=body.resource_type,
    resource_element_id=body.resource_element_id,
    occurred_at=body.occurred_at,
    effective_at=body.effective_at,
    due_date=body.resolved_due_date(),
    source=body.source,
    external_id=body.external_id,
    external_url=body.external_url,
    amount=body.amount,
    currency=body.currency,
    description=body.description,
    metadata_=_metadata_with_version(body),
    status=status,
    obligated_by_event_id=body.obligated_by_event_id,
    discharges_event_id=body.discharges_event_id,
    document_id=body.document_id,
    created_at=datetime.now(UTC),
    created_by=created_by,
  )


def create_event_block(
  session: Session,
  body: CreateEventBlockRequest,
  created_by: str,
  *,
  graph_id: str,
  entity_id: str | None = None,
) -> EventBlockEnvelope:
  """Persist an event block and commit, optionally firing its handler.

  The event lands on ``entity_id``, default the group parent, and every GL
  row its handler writes inherits that entity.

  ``apply_handlers=False`` captures the row (``status='captured'``, no GL
  rows). ``apply_handlers=True`` resolves a handler (Python registry first,
  then the DSL ``event_handlers`` table) and fires it atomically with the
  row. Any validation failure persists nothing.

  Use :func:`create_event_block_in_session` when the event is one step of a
  larger unit of work.
  """
  # The keys write-back and the sync maintain; the in-session path is for
  # internal callers that set their own.
  _refuse_system_metadata(body.metadata)
  _event, envelope = create_event_block_in_session(
    session, body, created_by, graph_id=graph_id, entity_id=entity_id or body.entity_id
  )
  session.commit()
  return envelope


def _acknowledge_settled_items(
  session: Session,
  event: Event,
  metadata: Any,
  created_by: str,
  *,
  graph_id: str,
) -> None:
  """Acknowledge each reconciling item the entry names against it. Anything
  that is not an open reconciling item on this entity's books, or one flagged
  again since the preview its stamp names, refuses the whole write."""
  named = getattr(metadata, "resolves_reconciling_items", None) or []
  if not named:
    return
  from robosystems.models.api.extensions.reconciling_items import (
    ResolveReconcilingItemRequest,
  )
  from robosystems.operations.roboledger.commands.reconciling_items import (
    InvalidSettlementReferenceError,
    NotAReconcilingItemError,
    ReconcilingItemNotFoundError,
    resolve_reconciling_item,
    settlement_scope_refusal,
  )

  item_ids: list[str] = []
  stamps: dict[str, Any] = {}
  for entry in named:
    if isinstance(entry, str):
      item_id = entry
    else:
      item_id = entry.event_id
      if "expected_drift_detected_at" in entry.model_fields_set:
        stamp = entry.expected_drift_detected_at
        if item_id in stamps and stamps[item_id] != stamp:
          raise HandlerMetadataValidationError(
            f"resolves_reconciling_items: {item_id} is named twice with "
            "different stamps."
          )
        stamps[item_id] = stamp
    if item_id not in item_ids:
      item_ids.append(item_id)

  for item_id in item_ids:
    item = session.get(Event, item_id)
    if item is None or str(item.entity_id) != str(event.entity_id):
      raise HandlerMetadataValidationError(
        f"resolves_reconciling_items: {item_id} is not an event on this entity's books."
      )
    pinned = (
      {"expected_drift_detected_at": stamps[item_id]} if item_id in stamps else {}
    )
    try:
      resolve_reconciling_item(
        session,
        ResolveReconcilingItemRequest(
          event_id=item_id,
          disposition="acknowledge",
          reference_event_id=str(event.id),
          note=f"Settled by {event.id}",
          **pinned,
        ),
        created_by,
        graph_id=graph_id,
        check_scope=False,
      )
    except (
      NotAReconcilingItemError,
      ReconcilingItemNotFoundError,
      InvalidSettlementReferenceError,
    ) as exc:
      raise HandlerMetadataValidationError(
        f"resolves_reconciling_items: {item_id}: {exc}"
      ) from exc

  # Once every named item is counted: one entry may settle several.
  refusal = settlement_scope_refusal(session, event)
  if refusal:
    raise HandlerMetadataValidationError(
      f"resolves_reconciling_items: Event {event.id} cannot settle them: {refusal}."
    )


def create_event_block_in_session(
  session: Session,
  body: CreateEventBlockRequest,
  created_by: str,
  *,
  graph_id: str,
  entity_id: str | None = None,
) -> tuple[Event, EventBlockEnvelope]:
  """:func:`create_event_block` without the commit; returns row and envelope.

  The envelope is built here because ``commit()`` expires the instance, and
  reading attributes afterwards can raise on a write that succeeded.
  """
  refuse_reserved_event_type(body.event_type)
  # Only a journal entry's handler acts on it; anywhere else the items would
  # stay flagged while the author believed them settled.
  if (body.metadata or {}).get("resolves_reconciling_items") and not (
    body.apply_handlers and body.event_type == "journal_entry_recorded"
  ):
    raise HandlerMetadataValidationError(
      "resolves_reconciling_items is acted on only by a journal_entry_recorded "
      "event created with apply_handlers=true."
    )
  _validate_event_source(body.source, graph_id)
  _validate_routed_connection(body.metadata, graph_id)
  _check_event_document(graph_id, body.document_id)
  # The entity the caller names, else the body's (a bank feed stamps each
  # line with its account's entity), else the group parent.
  entity_id = ensure_entity_id(session, entity_id or body.entity_id)
  held = _already_ingested(session, body)
  if held is not None:
    if not _is_a_later_version(session, held, body):
      raise DuplicateEventError(body.source, str(body.external_id))
    return _replace_with_later_version(
      session, held, body, created_by, entity_id=entity_id
    )
  if body.discharges_event_id:
    payment = Event(
      event_type=body.event_type,
      amount=body.amount,
      entity_id=entity_id,
      source=body.source,
    )
    discharges.refuse_a_link_with_no_amount(payment)
    discharges.check_settlement(session, payment, [body.discharges_event_id])

  if body.apply_handlers:
    python_handler = get_python_handler(body.event_type)
    if python_handler is not None:
      try:
        typed_metadata = python_handler.metadata_schema.model_validate(body.metadata)
      except ValidationError as e:
        raise HandlerMetadataValidationError(
          f"event_type='{body.event_type}' metadata validation failed: {e}"
        )

      event = _build_event_row(
        body, created_by, python_handler.target_status, entity_id
      )
      session.add(event)
      _flush_new_event(session, event, body)

      _tag_event(session, event, body.dimension_ids)

      python_handler.dispatch(session, event, typed_metadata, created_by)
      inherit_event_dimensions(session, str(event.id))
      discharges.check_posted_settlement(session, event)
      _acknowledge_settled_items(
        session, event, typed_metadata, created_by, graph_id=graph_id
      )
      _resuggest_after_obligation(session, event)

      envelope = _to_envelope(event, body.dimension_ids)
      return event, envelope

    agent_type = resolve_agent_type(session, body.agent_id)
    handler = resolve_handler(
      session,
      event_type=body.event_type,
      event_category=body.event_category,
      source=body.source,
      agent_type=agent_type,
      resource_type=body.resource_type,
      metadata=body.metadata,
    )

    event = _build_event_row(body, created_by, "classified", entity_id)
    session.add(event)
    _flush_new_event(session, event, body)

    _tag_event(session, event, body.dimension_ids)

    apply_handler(session, event, handler, created_by=created_by)
    inherit_event_dimensions(session, str(event.id))
    discharges.check_posted_settlement(session, event)
    _resuggest_after_obligation(session, event)

    envelope = _to_envelope(event, body.dimension_ids)
    return event, envelope

  body = _with_learned_suggestion(session, body, entity_id)
  event = _build_event_row(body, created_by, "captured", entity_id)
  session.add(event)
  _flush_new_event(session, event, body)

  _tag_event(session, event, body.dimension_ids)

  envelope = _to_envelope(event, body.dimension_ids)
  return event, envelope


def _settle_the_suggested_item(session: Session, event: Event) -> bool:
  """Taking a suggestion that names an open item settles that item, unless
  the line already settles something. True when it did: the item is the
  line's now, so the caller works the counterparty's other lines out again."""
  from robosystems.operations.roboledger.classification import (
    SOURCE_OPEN_ITEM,
    SUGGESTED_SETTLES,
    SUGGESTION_SOURCE,
  )

  metadata = event.metadata_ or {}
  obligation_id = metadata.get(SUGGESTED_SETTLES)
  if (
    obligation_id
    and metadata.get(SUGGESTION_SOURCE) == SOURCE_OPEN_ITEM
    and not event.discharges_event_id
  ):
    _refuse_an_item_no_longer_open(session, event, str(obligation_id))
    discharges.set_settlement_link(session, event, str(obligation_id))
    return True
  return False


def _refuse_an_item_no_longer_open(
  session: Session, event: Event, obligation_id: str
) -> None:
  """A suggestion is as old as the last time it was worked out. The item it
  names may since have been paid, or taken by another waiting line; settling
  it again would pay one bill twice and book the second cost nowhere. The
  item's row is locked first, so of two lines taking it at once the second
  waits and then sees the first's claim."""
  from robosystems.operations.roboledger.reads.ar_ap import item_is_unsettled_at

  item = lock_by_id(
    session, Event, obligation_id, "the open item this line settles", key_share=True
  )
  issued_at = item.occurred_at if item is not None else None
  if (
    issued_at is None
    or not event.amount
    or not item_is_unsettled_at(
      session,
      obligation_id=obligation_id,
      entity_id=str(event.entity_id),
      amount=event.amount,
      issued_on=issued_at.date(),
      excluding_payment=str(event.id),
    )
  ):
    raise HandlerMetadataValidationError(
      f"Event {event.id}: the open item this line was suggested to settle is no "
      "longer open at this amount. Classify the line to its own account, or "
      "settle another item with discharges_event_id."
    )


def _took_the_suggested_item(event: Event) -> bool:
  from robosystems.operations.roboledger.classification import (
    SOURCE_OPEN_ITEM,
    SUGGESTED_SETTLES,
    SUGGESTION_SOURCE,
  )

  metadata = event.metadata_ or {}
  return (
    bool(event.discharges_event_id)
    and metadata.get(SUGGESTION_SOURCE) == SOURCE_OPEN_ITEM
    and event.discharges_event_id == metadata.get(SUGGESTED_SETTLES)
  )


# Says a line suggested as an open item's settlement is a separate purchase.
NOT_A_SETTLEMENT = "not_a_settlement"


def _refuse_overlooking_the_open_item(session: Session, event: Event) -> bool:
  """A line suggested as the settlement of an open bill or invoice is not
  classified to another account unless the caller says it settles nothing:
  that would leave the item open and count it a second time. Saying so on a
  line that had taken the suggestion gives the item back; True when it did,
  so the caller works the counterparty's other lines out again."""
  from robosystems.operations.roboledger.classification import (
    SOURCE_OPEN_ITEM,
    SUGGESTED_ELEMENT_ID,
    SUGGESTED_SETTLES,
    SUGGESTION_BASIS,
    SUGGESTION_SOURCE,
  )

  # The line's account after the patch, not the patch's: taking the
  # suggestion on a line already classified elsewhere changes no account.
  metadata = event.metadata_ or {}
  chosen = {metadata.get("classified_element_id")} | {
    allocation.get("element_id")
    for allocation in metadata.get("classified_allocations") or []
    if isinstance(allocation, dict)
  }
  chosen.discard(None)
  suggested_item = metadata.get(SUGGESTED_SETTLES)
  if (
    not chosen
    or metadata.get(SUGGESTION_SOURCE) != SOURCE_OPEN_ITEM
    or not suggested_item
    or metadata.get(SUGGESTED_ELEMENT_ID) in chosen
  ):
    return False
  # A link to some other item is the caller's own settlement, made by hand.
  took_the_suggestion = event.discharges_event_id == suggested_item
  if event.discharges_event_id and not took_the_suggestion:
    return False
  if metadata.get(NOT_A_SETTLEMENT) is True:
    # A posted line's entry has already cleared the item: its link stands.
    if took_the_suggestion and not _has_linked_entries(session, str(event.id)):
      discharges.set_settlement_link(session, event, "")
      return True
    return False
  basis = metadata.get(SUGGESTION_BASIS) or "This line matches an open item."
  raise HandlerMetadataValidationError(
    f"Event {event.id}: {basis} Classifying it to another account would leave "
    "that item open and count it twice. Take the suggestion with "
    "metadata_patch={accept_suggestion: true}, or, if this is a separate "
    f"transaction, add {NOT_A_SETTLEMENT}: true to the metadata_patch."
  )


def _lets_go_of_an_offered_item(
  before: dict, event: Event, before_status: str | None
) -> bool:
  """A waiting line offered an open item it never took has given the item
  up: it was voided or classified, or called a separate transaction. The
  item is then for the counterparty's other waiting lines."""
  from robosystems.operations.roboledger.classification import (
    SOURCE_OPEN_ITEM,
    SUGGESTED_SETTLES,
    SUGGESTION_SOURCE,
  )

  offered = before.get(SUGGESTED_SETTLES)
  if (
    before_status != "captured"
    or before.get(SUGGESTION_SOURCE) != SOURCE_OPEN_ITEM
    or not offered
    or event.discharges_event_id == offered
  ):
    return False
  if event.status != "captured":
    return True
  return (event.metadata_ or {}).get(NOT_A_SETTLEMENT) is True and (
    before.get(NOT_A_SETTLEMENT) is not True
  )


def _withdraws_not_a_settlement(
  before: dict, event: Event, before_status: str | None
) -> bool:
  """The update takes back ``not_a_settlement`` on a line still waiting,
  by itself or by taking the suggestion: the later answer stands."""
  return (
    before_status == "captured"
    and before.get(NOT_A_SETTLEMENT) is True
    and (event.metadata_ or {}).get(NOT_A_SETTLEMENT) is not True
  )


def _offer_the_line_again(session: Session, event: Event) -> None:
  """A line no longer called separate is offered an open item again, the way
  re-suggesting hands items out: oldest line first, so an item an older
  waiting line is offered stays that line's."""
  from robosystems.operations.roboledger.classification import (
    LEARNED_EVENT_TYPES,
    apply_ladder,
  )
  from robosystems.operations.roboledger.reads.ar_ap import (
    items_offered_to_waiting_lines,
  )

  if event.event_type not in LEARNED_EVENT_TYPES or not event.agent_id:
    return
  session.flush()
  event.metadata_ = apply_ladder(
    session,
    dict(event.metadata_ or {}),
    str(event.agent_id),
    str(event.entity_id),
    amount=event.amount,
    occurred_at=event.occurred_at,
    event_id=str(event.id),
    offered_elsewhere=items_offered_to_waiting_lines(
      session,
      entity_id=str(event.entity_id),
      agent_id=str(event.agent_id),
      excluding=[str(event.id)],
      older_than=event,
    ),
  )


def _refuse_taking_a_suggestion_with_no_item(event: Event) -> None:
  """Taking the suggestion after calling the line separate means the line
  settles an item. If its item went to another line meanwhile, posting it to
  whatever else is suggested would happen without the caller seeing it."""
  from robosystems.operations.roboledger.classification import (
    SOURCE_OPEN_ITEM,
    SUGGESTION_SOURCE,
  )

  if (event.metadata_ or {}).get(SUGGESTION_SOURCE) != SOURCE_OPEN_ITEM:
    raise HandlerMetadataValidationError(
      f"Event {event.id}: the line was called {NOT_A_SETTLEMENT} and its "
      "item has since been taken, settled, or offered to an older waiting "
      "line, so there is no open item for it to settle. Classify it to an "
      f"account (keeping {NOT_A_SETTLEMENT}: true), or link the item it pays "
      "with discharges_event_id."
    )


def _resuggest_counterparty_lines(session: Session, event: Event) -> None:
  """What ``event`` settles has changed, so what is on offer to its
  counterparty's other waiting lines has too."""
  from robosystems.operations.roboledger.classification import (
    LEARNED_EVENT_TYPES,
    resuggest_open_lines,
  )

  if event.event_type in LEARNED_EVENT_TYPES and event.agent_id:
    session.flush()
    resuggest_open_lines(session, str(event.agent_id), str(event.entity_id))


def _resuggest_after_obligation(session: Session, event: Event) -> None:
  """A new bill or invoice may be what a waiting bank line pays, so the
  counterparty's open lines get their suggestion worked out again."""
  from robosystems.operations.roboledger.classification import resuggest_open_lines

  if event.event_type in discharges.OBLIGATION_EVENT_TYPES and event.agent_id:
    session.flush()
    resuggest_open_lines(session, str(event.agent_id), str(event.entity_id))


def _with_learned_suggestion(
  session: Session, body: CreateEventBlockRequest, entity_id: str
) -> CreateEventBlockRequest:
  """A captured bank line that names its counterparty gets the suggestion a
  line from a bank feed gets at capture: an open item it pays exactly, else
  the account the counterparty has learned."""
  from robosystems.operations.roboledger.classification import (
    LEARNED_EVENT_TYPES,
    apply_ladder,
  )

  if body.event_type not in LEARNED_EVENT_TYPES or not body.agent_id:
    return body
  metadata = apply_ladder(
    session,
    dict(body.metadata or {}),
    body.agent_id,
    entity_id,
    amount=body.amount,
    occurred_at=body.occurred_at,
  )
  return body.model_copy(update={"metadata": metadata})


def _tag_event(session: Session, event: Event, dimension_ids: list[str]) -> None:
  """Record the event's management dimension members, checked as a line's
  are: live members, one per axis. Its handler's lines inherit them."""
  if not dimension_ids:
    return
  (checked,) = validate_line_dimensions(session, [dimension_ids])
  session.execute(
    event_dimensions.insert(),
    [{"event_id": event.id, "dimension_id": d} for d in checked],
  )


def fire_handler_on_commit(
  session: Session,
  event: Event,
  created_by: str,
) -> Any:
  """Fire the event's handler against its captured metadata, and return that
  metadata as a Python handler typed it.

  Called on ``captured``/``classified`` → ``committed``. With no Python
  handler, the matching DSL handler's template runs; with neither, the event
  is capture-only and nothing is written. Errors propagate so the transaction
  rolls back rather than leave a ``committed`` event with no GL rows.
  """
  python_handler = get_python_handler(event.event_type)
  if python_handler is None:
    dsl_handler = _matching_dsl_handler(session, event)
    if dsl_handler is not None:
      apply_handler(session, event, dsl_handler, created_by=created_by)
      inherit_event_dimensions(session, str(event.id))
    return None

  raw_metadata = dict(event.metadata_ or {})
  try:
    typed_metadata = python_handler.metadata_schema.model_validate(raw_metadata)
  except ValidationError as e:
    raise HandlerMetadataValidationError(
      f"Event {event.id} (type={event.event_type}): captured metadata fails "
      f"handler validation — cannot commit. {e}"
    )

  python_handler.dispatch(session, event, typed_metadata, created_by)
  inherit_event_dimensions(session, str(event.id))
  return typed_metadata


def _matching_dsl_handler(session: Session, event: Event) -> Any:
  """The DSL handler that would fire for the event, or None when none matches
  (a capture-only event). A tie raises, as at creation."""
  try:
    return resolve_handler(
      session,
      event_type=event.event_type,
      event_category=event.event_category,
      source=event.source,
      agent_type=resolve_agent_type(session, event.agent_id),
      resource_type=event.resource_type,
      metadata=dict(event.metadata_ or {}),
    )
  except HandlerNotFoundError:
    return None


def _writes_ledger_rows(session: Session, event: Event) -> bool:
  """Whether committing the event would write ledger rows: it has a Python
  handler or a DSL handler matches it. An event with neither is meant to have
  none (capture-only, an operational event)."""
  if get_python_handler(event.event_type) is not None:
    return True
  try:
    return _matching_dsl_handler(session, event) is not None
  except HandlerAmbiguousError:
    return True


def _retags_lines(event_type: str, patch: dict) -> bool:
  """Whether a metadata patch re-tags a bank line's flows or dimensions."""
  from robosystems.operations.event_block.python_handlers.bank_feed import (
    BANK_EVENT_TYPES,
    DIMENSION_KEYS,
    FLOW_KEYS,
  )

  return event_type in BANK_EVENT_TYPES and any(
    key in patch for key in (*FLOW_KEYS, *DIMENSION_KEYS)
  )


# The metadata keys that choose where a classified line posts.
_CLASSIFICATION_KEYS = (
  "classified_element_id",
  "classified_allocations",
  "classified_dimension_ids",
  "accept_suggestion",
  "from_element_id",
  "to_element_id",
)


def _validate_classification(session: Session, event: Event) -> None:
  """Let the event's Python handler refuse a ``classified`` it could not post.

  Runs after the metadata patch, so the handler sees the caller's choice.
  Handlers without the hook (most) accept the transition as before.
  """
  python_handler = get_python_handler(event.event_type)
  if python_handler is None or python_handler.validate_classification is None:
    return
  raw_metadata = dict(event.metadata_ or {})
  try:
    typed_metadata = python_handler.metadata_schema.model_validate(raw_metadata)
  except ValidationError as e:
    raise HandlerMetadataValidationError(
      f"Event {event.id} (type={event.event_type}): metadata fails handler "
      f"validation — cannot classify. {e}"
    )
  python_handler.validate_classification(session, event, typed_metadata)


def _refuse_system_metadata(patch: dict | None) -> None:
  """Written by write-back and the sync; a caller-supplied value would misstate
  what reached QuickBooks (a fake `qb_external_id` stops write-back). Applies
  to a create's metadata and an update's metadata_patch alike."""
  from .qb_writeback import QB_ENTRY_IDS_KEY, ROUND_TRIP_BASELINE_KEY

  system_keys = {
    QB_ENTRY_IDS_KEY,
    ROUND_TRIP_BASELINE_KEY,
    "qb_sync_confirmed_at",
    "reconciles_event_id",
    "round_trip_duplicate_of",
    "qb_external_id",
    "routed_via",
    "last_outbound_error",
    "qb_sync_token",
    "drift_detected_at",
    "drift_payload",
    SOURCE_VERSION_KEY,
    "reconciliation_history",
    # The suggestion ladder's and the commit's own record.
    "suggestion_source",
    "suggestion_basis",
    "suggestion_outcome",
    "feed_suggested_element_id",
    "feed_suggested_account_name",
    "suggested_discharges_event_id",
    "suggestion_caution",
  }
  reserved = sorted(
    key for key in (patch or {}) if key in system_keys or key.startswith("dispatch_")
  )
  if reserved:
    raise InvalidEventTransitionError(
      f"metadata cannot set system-maintained keys: {', '.join(reserved)}."
    )


def _has_field_corrections(body: UpdateEventBlockRequest) -> bool:
  return any(
    value is not None
    for value in (
      body.description,
      body.effective_at,
      body.due_date,
      body.metadata_patch or None,
      body.obligated_by_event_id,
      body.discharges_event_id,
      body.discharge_allocations,
      body.document_id,
      body.event_action,
    )
  )


def update_event_block(
  session: Session,
  body: UpdateEventBlockRequest,
  created_by: str,
  *,
  graph_id: str,
) -> EventBlockEnvelope:
  """Apply a status transition and/or field corrections to an event block.

  ``captured``/``classified`` → ``committed`` fires the event's Python
  handler unless it already wrote rows at creation; handler errors roll back
  the whole update. ``captured → classified`` gives the handler a veto.
  """
  # The transition check is read-decide-write and several paths (inbox
  # approval, the sync's auto-commit) can advance the same event, so it is
  # decided under a row lock.
  session.flush()  # pairs with populate_existing below; autoflush is off here
  peek = session.get(Event, body.event_id)
  if peek is None:
    raise EventNotFoundError(f"Event not found: {body.event_id}")
  refuse_reserved_event_type(str(peek.event_type))
  _refuse_system_metadata(body.metadata_patch)
  # Before the row lock: it reads the platform database.
  _check_event_document(graph_id, body.document_id)
  # Period fence before the event row lock, matching close's order. A commit
  # fences its current date; a re-date fences the date it moves to and the
  # rows it already wrote, but not the date it leaves, so an event with no rows
  # captured in a closed month stays movable out of it.
  fence_dates: set[date] = set()
  if body.transition_to == "committed":
    fence_dates.add(
      posting_date_for_event(
        effective_at=peek.effective_at,
        occurred_at=peek.occurred_at,
      )
    )
  if body.effective_at is not None:
    fence_dates.add(
      posting_date_for_event(
        effective_at=body.effective_at,
        occurred_at=peek.occurred_at,
      )
    )
    fence_dates.update(_retraction_fence_dates(session, peek.id))
  if fence_dates:
    assert_period_not_closed(session, *sorted(fence_dates), entity_id=peek.entity_id)
  # Nothing is moved to a date before the entity's calendar. A commit is
  # checked where its rows are written, on the date the entry posts on, which
  # can differ from the event's own (`metadata.posting_date`, a bank's
  # restated date); the preview checks that same date.
  if body.effective_at is not None:
    assert_within_calendar(
      session,
      posting_date_for_event(
        effective_at=body.effective_at,
        occurred_at=peek.occurred_at,
      ),
      entity_id=peek.entity_id,
    )
  # A posted bank line's flow or dimension re-tag corrects its months'
  # statements (`retag_restamp`): fenced exclusive here, re-stamped after.
  retag_dates: list[date] = []
  if body.metadata_patch and _retags_lines(str(peek.event_type), body.metadata_patch):
    from robosystems.operations.roboledger.commands.retag_restamp import (
      fence_retag_months,
    )

    retag_dates = _retraction_fence_dates(session, peek.id)
    fence_retag_months(session, retag_dates)
  # Retraction fence (see `_assert_retractable`), on the rows' own posting
  # dates: an event with no ledger rows stays retractable in a closed period.
  if body.transition_to in _RETRACTED_STATUSES:
    retraction_dates = _retraction_fence_dates(session, peek.id)
    if retraction_dates:
      assert_period_not_closed(session, *retraction_dates, entity_id=peek.entity_id)
  with bounded_lock_wait(
    session,
    f"Event {body.event_id} is being written by another process "
    "(most likely a running sync). Retry in a moment.",
  ):
    # Lock every row this operation writes (the supersede successor too) in
    # one ordered statement, so opposing supersedes cannot deadlock.
    # `populate_existing` so a reused session can't hold the lock over a
    # stale status.
    wanted = {body.event_id}
    if body.transition_to == "superseded" and body.superseded_by_id:
      wanted.add(body.superseded_by_id)
    locked = {
      row.id: row
      for row in session.query(Event)
      .filter(Event.id.in_(wanted))
      .order_by(ordered_lock_column())
      .populate_existing()
      .with_for_update()
      .all()
    }
  event = locked.get(body.event_id)
  if event is None:
    raise EventNotFoundError(f"Event not found: {body.event_id}")
  before_status = str(event.status)

  if event.status in _RETRACTED_STATUSES and _has_field_corrections(body):
    raise InvalidEventTransitionError(
      f"Event is {event.status}; its fields can no longer be corrected."
    )

  fire_handler = False
  if body.transition_to is not None:
    allowed = _VALID_TRANSITIONS.get(event.status, frozenset())
    if body.transition_to not in allowed:
      raise InvalidEventTransitionError(
        f"Cannot transition event from '{event.status}' to '{body.transition_to}'. "
        f"Allowed transitions: {sorted(allowed) if allowed else 'none (terminal state)'}."
      )

    if body.source_retracted:
      # The fence on these entries' dates is held already (a retraction's).
      # Runs before `_assert_retractable`, which then finds nothing landed:
      # a superseded entry is not, and its transaction was voided with it.
      if not _sent_by_the_books_keeper(session, event):
        raise InvalidEventTransitionError(
          "source_retracted is for an event from the external ledger that "
          "keeps the entity's books; this one is not."
        )
      try:
        _take_out_of_the_books(
          session,
          event,
          op="source_retracted",
          actor=created_by,
          reason=f"{event.source} no longer holds this record",
        )
      except SourceCorrectionError as e:
        raise InvalidEventTransitionError(str(e)) from e

    if body.transition_to in _RETRACTED_STATUSES:
      _assert_retractable(session, event)

    # Past `committed` without committing: a financial event would leave the
    # inbox and the close's unposted gate with no rows ever written.
    if (
      body.transition_to in ("pending", "fulfilled")
      and event.status in ("captured", "classified")
      and not _has_linked_entries(session, str(event.id))
      and _writes_ledger_rows(session, event)
    ):
      raise InvalidEventTransitionError(
        f"Event {event.id} has written no ledger rows; commit it "
        "(transition_to='committed') so its handler posts them, or void it."
      )

    if body.transition_to == "superseded":
      if body.superseded_by_id is None:
        raise InvalidEventTransitionError(
          "transition_to='superseded' requires superseded_by_id."
        )
      if body.superseded_by_id == event.id:
        raise InvalidEventTransitionError("An event cannot supersede itself.")
      successor = locked.get(body.superseded_by_id)
      if successor is None:
        raise EventNotFoundError(
          f"Superseding event not found: {body.superseded_by_id}"
        )
      # Set both sides of the correction chain atomically so the backward
      # link query ("which event does B replace?") resolves.
      event.replaced_by_event_id = successor.id
      successor.replaces_event_id = event.id

    # A handler that ran at creation already wrote its entry (often a draft,
    # arriving `classified`); firing again would duplicate it. Drafts must
    # count here.
    fire_handler = (
      body.transition_to == "committed"
      and event.status in ("captured", "classified")
      and not _has_linked_entries(session, str(event.id))
    )

    event.status = body.transition_to

  # Only the commit that fires a journal entry's handler acts on the items it
  # names; on any other update they would stay flagged while the author
  # believed them settled.
  names_items = bool((body.metadata_patch or {}).get("resolves_reconciling_items"))
  if names_items and not (
    fire_handler and event.event_type == "journal_entry_recorded"
  ):
    raise HandlerMetadataValidationError(
      "resolves_reconciling_items is acted on only by the update that commits "
      "a captured journal_entry_recorded event."
    )

  if body.transition_to in _RETRACTED_STATUSES:
    from robosystems.operations.roboledger.commands.reconciling_items import (
      move_items_settled_by,
      reopen_items_settled_by,
    )

    if body.transition_to == "superseded" and body.superseded_by_id:
      # A correction: the successor carries what this entry settled.
      move_items_settled_by(
        session, str(event.id), str(body.superseded_by_id), created_by
      )
    else:
      reopen_items_settled_by(
        session, str(event.id), created_by, reason=str(body.transition_to)
      )

  if body.description is not None:
    event.description = body.description

  if body.effective_at is not None:
    event.effective_at = body.effective_at

  if body.due_date is not None:
    if event.event_type not in OBLIGATION_EVENT_TYPES:
      raise InvalidEventTransitionError(
        f"A due date belongs to an invoice_issued or a bill_received, not a "
        f"{event.event_type}."
      )
    event.due_date = body.due_date
    # The obligation's transaction carries it too; a voided one is history.
    session.execute(
      update(Transaction)
      .where(
        Transaction.triggered_by_event_id == event.id, Transaction.status != "void"
      )
      .values(due_date=body.due_date)
    )

  before_patch = dict(event.metadata_ or {})
  if body.metadata_patch:
    _validate_routed_connection(body.metadata_patch, graph_id)
    if body.metadata_patch.get("accept_suggestion") is True and _has_linked_entries(
      session, str(event.id)
    ):
      raise HandlerMetadataValidationError(
        f"Event {event.id} is posted: its entry already says where it went, so "
        "a suggestion can no longer be taken on it."
      )
    merged = dict(event.metadata_ or {})
    merged.update(body.metadata_patch)
    # Taking the suggestion and calling the line a separate purchase are two
    # answers to one question: the later one replaces the earlier.
    if body.metadata_patch.get("accept_suggestion") is True and not (
      {"classified_element_id", "classified_allocations"} & body.metadata_patch.keys()
    ):
      for key in ("classified_element_id", "classified_allocations", NOT_A_SETTLEMENT):
        merged.pop(key, None)
    elif body.metadata_patch.get(NOT_A_SETTLEMENT) is True:
      merged.pop("accept_suggestion", None)
    event.metadata_ = merged
    if "publish_to_source" in body.metadata_patch:
      from robosystems.operations.roboledger.commands.reconciling_items import (
        refuse_publishing_a_settlement,
      )

      refuse_publishing_a_settlement(session, event)

  if body.obligated_by_event_id is not None:
    event.obligated_by_event_id = body.obligated_by_event_id

  if body.discharges_event_id is not None:
    discharges.set_settlement_link(session, event, body.discharges_event_id)

  if body.discharge_allocations is not None:
    discharges.allocate(session, event, body.discharge_allocations, created_by)

  # What this line settles changed, or it was withdrawn while naming an
  # item: what is on offer to its counterparty's other waiting lines did too.
  # Worked out once, after the update's last change to what the line settles.
  resuggest = (
    body.discharges_event_id is not None
    or body.discharge_allocations is not None
    or (body.transition_to in _RETRACTED_STATUSES and bool(event.discharges_event_id))
  )

  takes_suggestion = (
    body.discharges_event_id is None
    and body.discharge_allocations is None
    and (body.metadata_patch or {}).get("accept_suggestion") is True
  )
  if _withdraws_not_a_settlement(before_patch, event, before_status):
    _offer_the_line_again(session, event)
    if takes_suggestion:
      _refuse_taking_a_suggestion_with_no_item(event)
    resuggest = True

  if takes_suggestion and _settle_the_suggested_item(session, event):
    resuggest = True

  if body.metadata_patch and body.discharge_allocations is None:
    resuggest = _refuse_overlooking_the_open_item(session, event) or resuggest

  if _lets_go_of_an_offered_item(before_patch, event, before_status):
    resuggest = True

  if body.document_id is not None:
    # Checked before the lock; an empty string detaches the document.
    event.document_id = body.document_id or None

  if body.event_action is not None:
    event.event_action = body.event_action

  # Classified → classified is no transition, so a line already classified is
  # re-pointed by a bare patch, and is checked the same way. A patch that
  # leaves the choice alone (a memo, a document) is not re-checked.
  if body.transition_to == "classified" or (
    body.transition_to is None
    and event.status == "classified"
    and any(key in (body.metadata_patch or {}) for key in _CLASSIFICATION_KEYS)
  ):
    _validate_classification(session, event)

  if body.metadata_patch:
    from robosystems.operations.event_block.python_handlers.bank_feed import (
      BANK_EVENT_TYPES,
      DIMENSION_KEYS,
      FLOW_KEYS,
      apply_dimension_patch,
      apply_flow_patch,
    )

    if event.event_type in BANK_EVENT_TYPES and any(
      key in body.metadata_patch for key in FLOW_KEYS
    ):
      apply_flow_patch(session, event, before_patch, created_by)
    if event.event_type in BANK_EVENT_TYPES and any(
      key in body.metadata_patch for key in DIMENSION_KEYS
    ):
      apply_dimension_patch(session, event, before_patch, created_by)
    if retag_dates:
      from robosystems.operations.roboledger.commands.retag_restamp import (
        restamp_retagged_months,
      )

      session.flush()
      restamp_retagged_months(
        session, retag_dates, entity_id=str(event.entity_id), actor_id=created_by
      )

  # Allocation rows are the caller's own statement of what the line settles,
  # and may apply part of it to an item partly paid already.
  if (
    fire_handler
    and _took_the_suggested_item(event)
    and not session.execute(
      select(EventDischarge.payment_event_id)
      .where(EventDischarge.payment_event_id == event.id)
      .limit(1)
    ).first()
  ):
    # Linked on a suggestion, perhaps long ago: posting is the last moment to
    # find the item paid or claimed by another line since.
    _refuse_an_item_no_longer_open(session, event, str(event.discharges_event_id))

  if fire_handler:
    # After the metadata patch so the handler sees the final shape.
    typed_metadata = fire_handler_on_commit(session, event, created_by)
    if names_items:
      _acknowledge_settled_items(
        session, event, typed_metadata, created_by, graph_id=graph_id
      )

  if fire_handler or body.discharges_event_id or body.discharge_allocations:
    discharges.check_posted_settlement(session, event)

  if body.transition_to == "committed":
    from robosystems.operations.roboledger.classification import learn_from_commit

    learn_from_commit(session, event, created_by)
    # A committed line that settled an item has used it up.
    resuggest = resuggest or bool(event.discharges_event_id)

  if resuggest:
    _resuggest_counterparty_lines(session, event)

  # Before commit, which expires `event`.
  envelope = _to_envelope(event, _load_dimension_ids(session, event.id))
  session.commit()
  return envelope


def _python_preview_to_response(
  preview, handler: EventBlockPythonHandler
) -> PreviewEventBlockResponse:
  """Map a Python HandlerPreview to the public PreviewEventBlockResponse shape.

  ``matched_handler`` is the DSL row shape and stays empty for a Python
  handler; the handler's name rides in ``handler_metadata`` instead so a
  reader can see that one matched.
  """

  def _line_element_ref(li: dict) -> str:
    # Each line carries exactly one of element_id or element_external_id.
    return li.get("element_id") or li.get("element_external_id") or ""

  planned: list[TransactionPreview] = []
  for entry_idx, entry in enumerate(preview.planned_entries):
    line_items = entry.get("line_items", [])
    # Multi-leg entries are summarized by their first debit and first credit.
    first_debit = next((li for li in line_items if li.get("debit_amount", 0) > 0), None)
    first_credit = next(
      (li for li in line_items if li.get("credit_amount", 0) > 0), None
    )
    if first_debit and first_credit:
      debit_amount = first_debit.get("debit_amount", 0)
      credit_amount = first_credit.get("credit_amount", 0)
      planned.append(
        TransactionPreview(
          entry_index=entry_idx,
          debit_element_id=_line_element_ref(first_debit),
          credit_element_id=_line_element_ref(first_credit),
          amount_cents=debit_amount,
          interpolated_debit_amount=str(debit_amount),
          interpolated_credit_amount=str(credit_amount),
        )
      )
  return PreviewEventBlockResponse(
    matched_handler=None,  # Python handlers aren't rows in event_handlers
    planned_transactions=planned,
    validation_errors=preview.validation_errors,
    would_succeed=preview.would_succeed,
    handler_metadata={
      "handler": handler.display_name,
      **(preview.computed_values or {}),
    },
  )


def preview_event_block(
  session: Session,
  body: CreateEventBlockRequest,
  created_by: str,
  *,
  entity_id: str | None = None,
) -> PreviewEventBlockResponse:
  """Dry-run handler resolution and template evaluation; writes nothing.
  Checked against ``entity_id``'s calendar and chart, default the group
  parent's."""
  from robosystems.operations.roboledger.reads.event_handler import handler_to_response

  entity_id = find_entity_id(session, entity_id or body.entity_id)
  python_handler = get_python_handler(body.event_type)
  if python_handler is not None:
    try:
      typed_metadata = python_handler.metadata_schema.model_validate(body.metadata)
    except ValidationError as e:
      return PreviewEventBlockResponse(
        matched_handler=None,
        planned_transactions=[],
        validation_errors=[f"metadata validation: {e}"],
        would_succeed=False,
      )
    preview = python_handler.dispatch_preview(session, body, typed_metadata, entity_id)
    return _python_preview_to_response(preview, python_handler)

  errors: list[str] = []
  matched_handler_response = None
  planned: list[TransactionPreview] = []
  agent_type = resolve_agent_type(session, body.agent_id)

  try:
    handler = resolve_handler(
      session,
      event_type=body.event_type,
      event_category=body.event_category,
      source=body.source,
      agent_type=agent_type,
      resource_type=body.resource_type,
      metadata=body.metadata,
    )
    matched_handler_response = handler_to_response(handler)
  except HandlerNotFoundError as e:
    errors.append(str(e))
    return PreviewEventBlockResponse(
      matched_handler=None,
      planned_transactions=[],
      validation_errors=errors,
      would_succeed=False,
    )
  except HandlerAmbiguousError as e:
    errors.append(str(e))
    return PreviewEventBlockResponse(
      matched_handler=None,
      planned_transactions=[],
      validation_errors=errors,
      would_succeed=False,
    )

  try:
    preview_date = posting_date_for_event(
      effective_at=body.effective_at,
      occurred_at=body.occurred_at,
    )
    assert_period_not_closed(session, preview_date, entity_id=entity_id)
    assert_within_calendar(session, preview_date, entity_id=entity_id)
  except (ClosedPeriodError, RowLockedError) as e:
    errors.append(str(e))

  template = handler.transaction_template or {}
  # The context the write builds, from the row the create would write.
  event_ctx = build_event_context(
    _build_event_row(body, created_by, "captured", entity_id)
  )
  event_ctx["id"] = "preview"
  context = {
    "event": event_ctx,
    "handler": build_handler_context(handler),
  }

  for i, entry_spec in enumerate(template.get("transactions", [])):
    try:
      debit_element_id, credit_element_id, cents = plan_template_entry(
        i, entry_spec, handler.name, context
      )
    except (TemplateInterpolationError, EngineValidationError) as e:
      errors.append(str(e))
      continue
    planned.append(
      TransactionPreview(
        entry_index=i,
        debit_element_id=debit_element_id,
        credit_element_id=credit_element_id,
        amount_cents=cents,
        interpolated_debit_amount=str(cents),
        interpolated_credit_amount=str(cents),
      )
    )

  try:
    assert_accounts_postable(
      session,
      (
        element_id
        for txn in planned
        for element_id in (txn.debit_element_id, txn.credit_element_id)
      ),
      entity_id=entity_id,
    )
  except (
    InactiveAccountError,
    UnknownAccountError,
    AccountOutsideEntityChartError,
  ) as e:
    errors.append(str(e))

  return PreviewEventBlockResponse(
    matched_handler=matched_handler_response,
    planned_transactions=planned,
    validation_errors=errors,
    would_succeed=len(errors) == 0,
  )


def execute_event_block(
  session: Session,
  body: ExecuteEventBlockRequest,
  created_by: str,
  *,
  graph_id: str,
  acquire_period_fence: bool = True,
  entry_ids: list[str] | None = None,
  qb_clients: dict[str, Any] | None = None,
) -> ExecuteEventBlockResponse:
  """Publish an event to its connection's source-of-truth system.

  ``entry_ids`` limits the publish to those draft entries; close passes the
  ones in the period it is closing, so an event whose entries span periods
  publishes each with its own period.

  A ``native`` or ``shadow`` connection (or none) is a no-op. Otherwise each
  unpublished draft Entry posts as its own QB JournalEntry, recorded in
  ``metadata.qb_entry_ids`` and promoted to ``posted``; once no draft
  remains the event goes ``fulfilled``. On rejection what landed is kept,
  ``metadata.last_outbound_error`` is stamped, and the status is unchanged.

  Idempotent: each POST carries the entry id as its RequestId, and an entry
  already in ``qb_entry_ids`` is never re-posted. ``voided``/``superseded``
  raise :class:`EventNotPublishableError` before any external write.

  Close passes ``acquire_period_fence=False``: it already holds the
  exclusive fence, and taking the shared side would deadlock on it.

  ``qb_clients`` is a per-caller cache keyed by connection id. Close passes
  one dict for the whole run, so it builds one client (one token refresh)
  rather than one per entry; a failed build is cached and re-raised too.
  """
  # Local imports keep the QB SDK and platform DB out of create/update callers.
  from robosystems.adapters.quickbooks.client.api import QBAuthFailedError, QBClient
  from robosystems.database import SessionFactory as _PlatformSessionFactory
  from robosystems.models.core.connection.connection import Connection
  from robosystems.models.core.connection.connection_credentials import (
    ConnectionCredentials,
  )
  from robosystems.models.extensions.roboledger.entry import Entry
  from robosystems.models.extensions.roboledger.transaction import Transaction
  from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
    PUBLISH_TO_SOURCE_KEY,
    WRITEBACK_EVENT_SOURCES,
    WRITEBACK_PROVIDERS,
  )

  from .qb_writeback import (
    PUBLISHED_TO_KEY,
    QB_ENTRY_IDS_KEY,
    QBWritebackError,
    post_event_to_qb,
    published_entry_ids,
  )

  # Locked: a QB POST sits between this read and the status write, and a
  # concurrent void must not be overwritten by `fulfilled` afterwards.
  # `populate_existing` is required because close calls this on a shared
  # session that already loaded the event; the flush first keeps the re-read
  # from discarding unflushed changes (autoflush is off).
  session.flush()
  peek = session.get(Event, body.event_id)
  if peek is None:
    raise EventNotFoundError(f"Event {body.event_id} not found")
  if acquire_period_fence:
    assert_period_not_closed(
      session,
      posting_date_for_event(
        effective_at=peek.effective_at,
        occurred_at=peek.occurred_at,
      ),
      entity_id=peek.entity_id,
    )
  with bounded_lock_wait(
    session,
    f"Event {body.event_id} is being written by another process. Retry in a moment.",
  ):
    event = (
      session.query(Event)
      .filter(Event.id == body.event_id)
      .populate_existing()
      .with_for_update()
      .first()
    )
  if event is None:
    raise EventNotFoundError(f"Event {body.event_id} not found")

  metadata = dict(event.metadata_ or {})
  existing_qb_id = metadata.get("qb_external_id")
  # Published before per-entry tracking: the whole event is in QuickBooks.
  if existing_qb_id and QB_ENTRY_IDS_KEY not in metadata:
    primary = str(existing_qb_id).split(",", 1)[0]
    return ExecuteEventBlockResponse(
      event_id=str(event.id),
      status=str(event.status),
      qb_external_id=primary,
      qb_error=None,
    )
  if event.status in _UNPUBLISHABLE_STATUSES:
    raise EventNotPublishableError(str(event.id), str(event.status))
  if event.status == "fulfilled":
    return ExecuteEventBlockResponse(
      event_id=str(event.id),
      status="fulfilled",
      qb_external_id=None,
      qb_error=None,
    )
  # Same rule as close's `writeback_source_clause`: an explicit
  # publish_to_source decides, else only RL-originated sources publish. It
  # outranks the caller's connection, or a synced-in QB event would be sent
  # back to QB.
  publish_flag = metadata.get(PUBLISH_TO_SOURCE_KEY)
  publishes = (
    publish_flag is True
    if publish_flag is not None
    else event.source in WRITEBACK_EVENT_SOURCES
  )
  if not publishes:
    logger.debug(
      f"Event {event.id} (source={event.source}, publish_to_source="
      f"{publish_flag}) stays local — no QB write."
    )
    return ExecuteEventBlockResponse(
      event_id=str(event.id),
      status=str(event.status),
      qb_external_id=None,
      qb_error=None,
    )

  # Caller can override the connection (used by the close-period batch
  # where schedule events don't carry connection_id in metadata).
  connection_id = body.connection_id or metadata.get("connection_id")

  if not connection_id:
    logger.debug(
      f"Event {event.id} has no connection_id in metadata — native path, no QB write."
    )
    return ExecuteEventBlockResponse(
      event_id=str(event.id),
      status=str(event.status),
      qb_external_id=None,
      qb_error=None,
    )

  with _PlatformSessionFactory() as platform_session:
    connection = Connection.get_by_id(connection_id, platform_session)
    if connection is None:
      logger.warning(
        f"Event {event.id} references connection {connection_id} which is "
        f"missing or soft-deleted — skipping QB write."
      )
      return ExecuteEventBlockResponse(
        event_id=str(event.id),
        status=str(event.status),
        qb_external_id=None,
        qb_error=None,
      )
    # The id came from the request or from client-editable metadata; only a
    # connection registered on *this* graph may be published to.
    if str(connection.graph_id) != str(graph_id):
      raise ConnectionNotOnGraphError(
        f"Connection {connection_id!r} is not registered on this graph."
      )
    # And only the connection that keeps the event's own entity's books:
    # another entity's ledger must never receive it.
    if not connection.keeps_books or str(connection.entity_id) != str(event.entity_id):
      raise EventNotOnSourceBooksError(
        f"Event {event.id} belongs to entity {event.entity_id}, whose books "
        f"connection {connection_id!r} does not keep; its entries post here "
        "at close and are never published to it."
      )

    from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
      WRITEBACK_WRITE_POLICIES,
    )

    # ``native`` and ``shadow`` alike: nothing is written to QuickBooks.
    if connection.write_policy not in WRITEBACK_WRITE_POLICIES:
      return ExecuteEventBlockResponse(
        event_id=str(event.id),
        status=str(event.status),
        qb_external_id=None,
        qb_error=None,
      )

    provider = (connection.provider or "").lower()
    if provider not in WRITEBACK_PROVIDERS:
      logger.debug(
        f"Event {event.id} on provider {connection.provider} — "
        f"write-back not implemented; status unchanged."
      )
      return ExecuteEventBlockResponse(
        event_id=str(event.id),
        status=str(event.status),
        qb_external_id=None,
        qb_error=None,
      )

    cred = ConnectionCredentials.get_by_connection_id(connection_id, platform_session)
    if cred is None:
      raise ValueError(
        f"Connection {connection_id} has no credentials — cannot write to QB."
      )
    realm_id = connection.realm_id
    credentials = cred.get_credentials()

  if not realm_id:
    raise ValueError(
      f"Connection {connection_id} has no realm_id — cannot write to QB."
    )

  if provider == "netsuite":
    # NetSuite builds its client lazily, so nothing is asked of
    # it before the rows check below.
    from robosystems.adapters.netsuite.writeback import (
      post_event_to_netsuite,
    )

    def _publish() -> dict[str, str]:
      return post_event_to_netsuite(
        session,
        event,
        account_id=str(realm_id),
        stored_credentials=credentials,
        connection_id=str(connection_id),
        entry_ids=entry_ids,
        clients=qb_clients,
      )

  else:
    # Constructing QBClient runs the auth path (persists rotated tokens, flags
    # needs_reauth on auth failure).
    qb_client = qb_clients.get(str(connection_id)) if qb_clients is not None else None
    if isinstance(qb_client, QBAuthFailedError):
      # This run already failed to authenticate; asking Intuit again per entry
      # would repeat the same refresh (and, for invalid_grant, a dead token).
      # Fresh traceback: re-raising one object keeps growing its frames.
      raise qb_client.with_traceback(None)
    if qb_client is None:
      try:
        qb_client = QBClient(
          realm_id=str(realm_id),
          qb_credentials=credentials,
          connection_id=str(connection_id),
        )
      except QBAuthFailedError as e:
        if qb_clients is not None:
          qb_clients[str(connection_id)] = e
        raise
      if qb_clients is not None:
        qb_clients[str(connection_id)] = qb_client

    def _publish() -> dict[str, str]:
      return post_event_to_qb(
        session,
        event,
        qb_client.client,
        entry_ids=entry_ids,
        connection_id=str(connection_id),
      )

  # Only ledger rows publish; without them QB would get an entry the ledger
  # never holds.
  has_rows = (
    session.query(Entry.id).filter(Entry.triggered_by_event_id == event.id).first()
    is not None
  )
  if not has_rows:
    raise EventNotPublishableError(
      str(event.id),
      str(event.status),
      reason="it has no drafted ledger entries; commit it first",
    )

  error_payload: dict[str, Any] | None = None
  try:
    newly_published = _publish()
  except QBWritebackError as e:
    newly_published = e.published
    error_payload = e.payload

  now = datetime.now(UTC)
  published = {**published_entry_ids(event.metadata_), **newly_published}
  new_meta = dict(event.metadata_ or {})
  if published:
    new_meta[QB_ENTRY_IDS_KEY] = published
    # Comma-joined for the cross-source matcher in the extensions loader,
    # which compares incoming external_ids against this key.
    new_meta["qb_external_id"] = ",".join(published.values())
    if provider != "quickbooks":
      # The ids above are this ledger's, not QuickBooks'.
      new_meta[PUBLISHED_TO_KEY] = provider
  if newly_published:
    new_meta["routed_via"] = {
      "connection_id": str(connection_id),
      "sent_at": now.isoformat(),
    }
    session.query(Entry).filter(Entry.id.in_(list(newly_published))).update(
      {Entry.status: "posted", Entry.posted_at: now},
      synchronize_session=False,
    )

  if error_payload is not None:
    # The status stays: a `classified` obligation moved to `pending` would
    # block the retried close on `pending_obligations`, which no override
    # clears. The error is the record.
    new_meta["last_outbound_error"] = error_payload
    event.metadata_ = new_meta
    session.flush()
    return ExecuteEventBlockResponse(
      event_id=str(event.id),
      status=str(event.status),
      qb_external_id=None,
      qb_entry_ids=published or None,
      qb_error=error_payload,
    )

  new_meta.pop("last_outbound_error", None)
  event.metadata_ = new_meta

  # Fulfilled once no draft of the event is left to publish; an entry in a
  # later period keeps it open until that period closes.
  remaining = (
    session.query(Entry.id)
    .filter(Entry.triggered_by_event_id == event.id, Entry.status == "draft")
    .first()
  )
  if remaining is None:
    event.status = "fulfilled"
    # A superseded entry's transaction stays void.
    session.query(Transaction).filter(
      Transaction.triggered_by_event_id == event.id, Transaction.status != "void"
    ).update(
      {Transaction.status: "posted", Transaction.posted_at: now},
      synchronize_session=False,
    )

  session.flush()
  logger.info(
    f"Event {event.id} published to {provider} via connection {connection_id}: "
    f"{len(newly_published)} entr(y/ies), status={event.status}"
  )

  return ExecuteEventBlockResponse(
    event_id=str(event.id),
    status=str(event.status),
    qb_external_id=next(iter(newly_published.values()), None),
    qb_entry_ids=published or None,
    qb_error=None,
  )
