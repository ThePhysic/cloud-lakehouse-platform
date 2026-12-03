{% macro field(key, datatype='varchar') -%}
cast(nullif(
  {% if target.type == 'redshift' %}json_extract_path_text(payload_json, '{{ key }}')
  {% else %}json_extract_string(payload_json, '$.{{ key }}'){% endif %}
, '') as {{ datatype }})
{%- endmacro %}

{% macro cutoff() -%}
cast('{{ var("as_of") }}' as date) + interval '1 day'
{%- endmacro %}

{% macro source_facts(kind) -%}
from {{ ref('entity_current') }} where entity_type = '{{ kind }}'
{%- endmacro %}
