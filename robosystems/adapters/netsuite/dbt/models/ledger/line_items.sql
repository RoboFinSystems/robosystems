-- One line item per posting GL line. A negative amount belongs on the other
-- side; dropped, it would unbalance its entry.

with lines as (
  select l.*
  from {{ ref('stg_ns_transaction_lines') }} l
  inner join {{ ref('stg_ns_transactions') }} t
    on t.id = l.transaction_id and t.is_loaded
),

sided as (
  select
    *,
    greatest(debit_cents, 0) + greatest(-credit_cents, 0)  as debit_side,
    greatest(credit_cents, 0) + greatest(-debit_cents, 0)  as credit_side
  from lines
)

select
  transaction_id                             as entry_external_id,
  account                                    as element_external_id,
  debit_side                                 as debit_amount,
  credit_side                                as credit_amount,
  memo                                       as description,
  line_id                                    as line_order,
  '{}'::json                                 as metadata,
  -- The line's segments by id; dimensions.sql holds their names.
  case
    when class_id is null and department_id is null and location_id is null
      then null
    else to_json(list_filter(
      [
        case when class_id is not null
          then {'type': 'class', 'value': class_id} end,
        case when department_id is not null
          then {'type': 'department', 'value': department_id} end,
        case when location_id is not null
          then {'type': 'location', 'value': location_id} end
      ],
      lambda x: x is not null
    ))
  end                                        as dimension_refs
from sided
where debit_side > 0 or credit_side > 0
