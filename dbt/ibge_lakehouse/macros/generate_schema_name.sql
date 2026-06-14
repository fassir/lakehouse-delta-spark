-- Override do macro padrão do dbt para geração de nome de schema.
-- Usa o custom_schema_name diretamente, sem prefixo do target schema.
-- Isso garante que os modelos sejam criados nos schemas corretos (bronze/silver/gold)
-- independentemente do ambiente (dev/prod).

{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set default_schema = target.schema -%}

    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}

{%- endmacro %}
