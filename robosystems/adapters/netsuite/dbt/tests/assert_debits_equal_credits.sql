{#
  Every entry balances: debits equal credits, in cents. Returns the entries
  that do not.
#}

{# A warning, not a failure, as for QuickBooks: the loader drops an
   unbalanced entry and counts it. #}
{{ config(severity='warn') }}

select
  entry_external_id,
  sum(debit_amount) as debits,
  sum(credit_amount) as credits
from {{ ref('line_items') }}
group by entry_external_id
having sum(debit_amount) <> sum(credit_amount)
