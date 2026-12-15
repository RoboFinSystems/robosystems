-- One journal entry per loaded transaction: posting, and not a zero void.

select
  id                                         as external_id,
  id                                         as external_transaction_id,
  tranid                                     as number,
  'standard'                                 as type,
  trandate                                   as posting_date,
  memo,
  'posted'                                   as status,
  '{}'::json                                 as metadata
from {{ ref('stg_ns_transactions') }}
where is_loaded
