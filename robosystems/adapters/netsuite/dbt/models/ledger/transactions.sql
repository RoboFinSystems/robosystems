-- Loaded transactions as ledger events. A zero void is left out here: the
-- load retracts it from the change plan. The amount is the base-currency
-- total of the entry's debits. Types the seed doesn't name load as journal
-- entries, as QuickBooks' unmapped types do.

with txns as (
  select * from {{ ref('stg_ns_transactions') }}
  where is_loaded
),
totals as (
  select entry_external_id, sum(debit_amount) as amount
  from {{ ref('line_items') }}
  group by entry_external_id
),
types as (
  select * from {{ ref('ns_transaction_types') }}
),
agents as (
  select id, agent_type from {{ ref('agents') }}
)

select
  t.id                                               as external_id,
  t.tranid                                           as number,
  t.type                                             as type,
  null                                               as category,
  coalesce(tot.amount, 0)                            as amount,
  'USD'                                              as currency,
  t.trandate                                         as date,
  t.duedate                                          as due_date,
  null                                               as merchant_name,
  t.tranid                                           as reference_number,
  t.memo                                             as description,
  'netsuite'                                         as source,
  t.id                                               as source_id,
  'posted'                                           as status,
  '{}'::json                                         as metadata,
  coalesce(ty.event_type, 'journal_entry_recorded')  as event_type,
  coalesce(ty.event_category, 'adjustment')          as event_category,
  ty.event_action                                    as event_action,
  a.id                                               as agent_external_id,
  a.agent_type                                       as agent_type,
  '[]'                                               as linked_txns,
  t.sync_token                                       as sync_token
from txns t
left join totals tot on tot.entry_external_id = t.id
left join types ty on ty.type = t.type
left join agents a on a.id = t.entity
