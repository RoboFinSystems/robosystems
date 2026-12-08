"""Read operations for agents (counterparties)."""

from __future__ import annotations

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from robosystems.models.api.extensions import cents_to_dollars
from robosystems.models.api.extensions.agent import (
  AgentActivityResponse,
  AgentClassification,
  LedgerAgentResponse,
  TransactionSummary,
)
from robosystems.models.extensions.roboledger.agent import Agent
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.transaction import Transaction
from robosystems.operations.roboledger.entity_scope import (
  find_entity_id,
  resolve_entity_id,
)


def _classifications(agent: Agent) -> list[AgentClassification]:
  from sqlalchemy.orm import object_session

  from robosystems.models.extensions.element import Element
  from robosystems.operations.roboledger.classification import read_defaults

  session = object_session(agent)
  if session is None:
    return []
  out = []
  for entity_id, default in sorted(read_defaults(session, agent.metadata_).items()):
    element = session.get(Element, default.element_id)
    out.append(
      AgentClassification(
        entity_id=entity_id,
        element_id=default.element_id,
        account_name=element.name if element is not None else None,
        mode=default.mode,
        confirmations=default.confirmations,
        overrides=default.overrides,
        set_by=default.set_by,
        set_at=default.set_at,
        learned_from=default.learned_from,
      )
    )
  return out


def agent_to_response(agent: Agent) -> LedgerAgentResponse:
  from sqlalchemy.orm import object_session

  classifications = _classifications(agent)
  session = object_session(agent)
  parent_id = resolve_entity_id(session) if classifications and session else None
  return LedgerAgentResponse(
    id=agent.id,
    agent_type=agent.agent_type,
    name=agent.name,
    legal_name=agent.legal_name,
    tax_id=agent.tax_id,
    registration_number=agent.registration_number,
    duns=agent.duns,
    lei=agent.lei,
    email=agent.email,
    phone=agent.phone,
    address=agent.address,
    source=agent.source,
    external_id=agent.external_id,
    is_active=agent.is_active,
    is_1099_recipient=agent.is_1099_recipient,
    classification=next((c for c in classifications if c.entity_id == parent_id), None),
    classifications=classifications,
    created_at=agent.created_at,
    updated_at=agent.updated_at,
    created_by=agent.created_by,
  )


def get_agent(session: Session, agent_id: str) -> LedgerAgentResponse | None:
  agent = session.get(Agent, agent_id)
  if agent is None:
    return None
  return agent_to_response(agent)


def list_agents(
  session: Session,
  *,
  agent_type: str | None = None,
  source: str | None = None,
  is_active: bool | None = True,
  limit: int = 50,
  offset: int = 0,
) -> list[LedgerAgentResponse]:
  query = select(Agent)
  if agent_type is not None:
    query = query.where(Agent.agent_type == agent_type)
  if source is not None:
    query = query.where(Agent.source == source)
  if is_active is not None:
    query = query.where(Agent.is_active.is_(is_active))
  query = query.order_by(Agent.name).limit(limit).offset(offset)
  agents = session.execute(query).scalars().all()
  return [agent_to_response(a) for a in agents]


def get_agent_activity(
  session: Session,
  agent_id: str,
  *,
  limit: int = 100,
  entity_id: str | None = None,
) -> AgentActivityResponse | None:
  """One entity's dealings with a counterparty, default the group parent's.

  The group shares the counterparty; the events with it, and the transactions
  they triggered, belong to the entity whose books recorded them.
  """
  agent = session.get(Agent, agent_id)
  if agent is None:
    return None

  entity_id = find_entity_id(session, entity_id)
  scope = [Event.agent_id == agent_id]
  if entity_id is not None:
    scope.append(Event.entity_id == entity_id)

  events = (
    session.execute(
      select(Event).where(*scope).order_by(Event.occurred_at.desc()).limit(limit)
    )
    .scalars()
    .all()
  )

  event_ids = [e.id for e in events]
  transactions = []
  if event_ids:
    txns = (
      session.execute(
        select(Transaction)
        .where(
          Transaction.triggered_by_event_id.in_(event_ids),
          # A superseded entry's transaction, left beside its replacement.
          Transaction.status != "void",
        )
        .order_by(Transaction.date.desc())
        .limit(limit)
      )
      .scalars()
      .all()
    )
    transactions = [
      TransactionSummary(
        id=t.id,
        type=t.type,
        date=str(t.date),
        amount=cents_to_dollars(t.amount),
        currency=t.currency,
        status=t.status,
        description=t.description,
        triggered_by_event_id=t.triggered_by_event_id,
      )
      for t in txns
    ]

  event_count = session.execute(
    select(func.count()).select_from(Event).where(*scope)
  ).scalar_one()

  txn_count = session.execute(
    select(func.count(Transaction.id))
    .select_from(Transaction)
    .join(Event, Transaction.triggered_by_event_id == Event.id)
    .where(*scope, Transaction.status != "void")
  ).scalar_one()

  from robosystems.operations.roboledger.reads.event_block import list_event_blocks

  recent_events = list_event_blocks(
    session,
    agent_id=agent_id,
    limit=limit,
    offset=0,
    entity_id=entity_id,
  )

  return AgentActivityResponse(
    agent=agent_to_response(agent),
    entity_id=entity_id,
    recent_events=[e.model_dump(mode="json") for e in recent_events],
    recent_transactions=transactions,
    event_count=event_count,
    transaction_count=txn_count,
  )
