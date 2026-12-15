{% macro ns_cents(amount_expr) %}
{#- A SuiteQL amount (text, base currency) in whole cents; NULL is 0.
    Decimal, not double, so 0.1 + 0.2 stays 30 cents. -#}
coalesce(cast(round(cast(nullif(trim({{ amount_expr }}), '') as decimal(38, 6)) * 100, 0) as bigint), 0)
{%- endmacro %}
