{#- dbt's own selects comparisons as columns, which WCOL refuses. -#}
{% macro wcol__get_test_sql(main_sql, fail_calc, warn_if, error_if, limit) -%}
    select
      {{ fail_calc }} as failures,
      case when {{ fail_calc }} {{ warn_if }} then 1 else 0 end as should_warn,
      case when {{ fail_calc }} {{ error_if }} then 1 else 0 end as should_error
    from (
      {{ main_sql }}
      {{ "limit " ~ limit if limit != none }}
    ) dbt_internal_test
{%- endmacro %}

{#- `store_failures` creates a table through this. -#}
{% macro wcol__create_table_as(temporary, relation, compiled_code, language='sql') %}
  {% do wcol__unsupported("`store_failures`", "it is not implemented, and the failing rows of a `relationships` test come from a join, which WCOL cannot write as Parquet") %}
{% endmacro %}

{% macro wcol__create_view_as(relation, sql) %}
  {% do wcol__unsupported("views", "WCOL has no catalogue to keep a view's query in") %}
{% endmacro %}

{% macro wcol__collect_freshness(source, loaded_at_field, filter) %}
  {% do wcol__unsupported("source freshness", "WCOL has no current_timestamp") %}
{% endmacro %}

{% macro wcol__get_catalog(information_schema, schemas) %}
  {% do wcol__unsupported("the catalogue of `dbt docs generate`", "WCOL has no information schema. Use `dbt docs generate --empty-catalog`") %}
{% endmacro %}

{% macro wcol__current_timestamp() %}
  {% do wcol__unsupported("current_timestamp", "WCOL has no such function") %}
{% endmacro %}

{#- Unit tests make their fixtures before their materialization runs, so refuse there too. -#}
{% macro get_fixture_sql(rows, column_name_to_data_types) %}
  {% do wcol__unsupported("unit tests", "their fixtures are queries without a table, which WCOL does not run") %}
{% endmacro %}
