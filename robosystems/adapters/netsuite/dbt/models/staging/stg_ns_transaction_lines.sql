-- Posting GL lines in base currency, one per accounting line.

select
  transaction_id,
  cast(line_id as integer) as line_id,
  accountingbook as accounting_book,
  account,
  {{ ns_cents('debit') }} as debit_cents,
  {{ ns_cents('credit') }} as credit_cents,
  nullif(subsidiary, '') as subsidiary,
  nullif(department, '') as department_id,
  nullif(class_id, '') as class_id,
  nullif(location, '') as location_id,
  nullif(entity, '') as entity,
  nullif(trim(memo), '') as memo
from {{ ns_raw('raw_transaction_lines') }}
