-- Transaction headers. ``sync_token`` is NetSuite's last-modified stamp as
-- digits, so the loader's freshness gate orders versions by it.
--
-- A void keeps posting either way. Voided by reversing journal, it keeps its
-- amounts and links the journal that undoes it (``reversal``); both load. A
-- zero void has its amounts set to zero and no link: it is not loaded, and
-- the load retracts what an earlier sync loaded for it.

select
  id,
  nullif(trim(tranid), '') as tranid,
  type,
  cast(trandate as date) as trandate,
  try_cast(nullif(duedate, '') as date) as duedate,
  nullif(entity, '') as entity,
  nullif(trim(memo), '') as memo,
  coalesce(posting, 'F') = 'T' as is_posting,
  coalesce(voided, 'F') = 'T' as is_voided,
  nullif(reversal, '') as reversal_id,
  coalesce(posting, 'F') = 'T'
    and not (coalesce(voided, 'F') = 'T' and nullif(reversal, '') is null)
    as is_loaded,
  status,
  externalid as netsuite_external_id,
  lastmodifieddate,
  strftime(strptime(lastmodifieddate, '%Y-%m-%d %H:%M:%S'), '%Y%m%d%H%M%S')
    as sync_token
from {{ ns_raw('raw_transactions') }}
