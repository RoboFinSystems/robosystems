{% macro ns_raw(table) %}
{#- A raw table the extract wrote; every column is text. -#}
read_parquet('{{ var("ns_extract_path") }}/{{ table }}.parquet')
{%- endmacro %}
