{% macro field(key, datatype='varchar') -%}
cast(nullif(
  {% if target.type == 'redshift' %}json_extract_path_text(payload_json, '{{ key }}')
  {% else %}json_extract_string(payload_json, '$.{{ key }}'){% endif %}
, '') as {% if datatype == 'varchar' and target.type == 'redshift' %}varchar({{ 256 if key.endswith('_id') else 65535 }}){% else %}{{ datatype }}{% endif %})
{%- endmacro %}

{% macro cutoff() -%}
cast('{{ var("as_of") }} 23:59:59.999999' as timestamp)
{%- endmacro %}

{% macro source_facts(kind) -%}
from {{ ref('entity_current') }} where entity_type = '{{ kind }}'
{%- endmacro %}
