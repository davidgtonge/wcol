{#- A table is a Parquet export (`session.build`). Its relation is replaced in one step. -#}
{% materialization table, adapter='wcol' %}
  {%- set target_relation = this.incorporate(type='table') -%}
  {% do wcol__check_table_config() %}
  {% set response = adapter.build_table(target_relation, sql) %}
  {% do store_result('main', response=response) %}
  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}

{#- Configs that would change what is built. Ignoring one would pass for doing it. -#}
{% macro wcol__check_table_config() %}
  {% for name in ['pre_hook', 'post_hook', 'pre-hook', 'post-hook', 'grants', 'sql_header', 'persist_docs', 'partition_by'] %}
    {% if config.get(name) %}
      {% do wcol__unsupported("the `" ~ name ~ "` config", "WCOL runs queries only and has no statements for it") %}
    {% endif %}
  {% endfor %}
  {% if config.get('contract') and config.get('contract').enforced %}
    {% do wcol__unsupported("an enforced contract", "a WCOL answer carries no column types to check against") %}
  {% endif %}
  {% if config.get('table_format') == 'iceberg' or config.get('catalog_name') %}
    {% do wcol__unsupported("writing a model as an Iceberg table", "WCOL reads Iceberg tables but cannot write them") %}
  {% endif %}
{% endmacro %}

{% macro wcol__unsupported(what, why) %}
  {% do exceptions.raise_compiler_error("dbt-wcol does not support " ~ what ~ ": " ~ why ~ ".") %}
{% endmacro %}

{% materialization view, adapter='wcol' %}
  {% do wcol__unsupported("views", "WCOL has no catalogue to keep a view's query in. Set `+materialized: table` or `ephemeral`; dbt's default is `view`") %}
{% endmaterialization %}

{% materialization materialized_view, adapter='wcol' %}
  {% do wcol__unsupported("materialized views", "WCOL has no catalogue and refreshes nothing by itself") %}
{% endmaterialization %}

{% materialization incremental, adapter='wcol' %}
  {% do wcol__unsupported("incremental models", "WCOL cannot append to or change a table. Use `table`") %}
{% endmaterialization %}

{% materialization snapshot, adapter='wcol' %}
  {% do wcol__unsupported("snapshots", "they change rows of a table, which WCOL cannot") %}
{% endmaterialization %}

{#- WCOL reads the file itself. dbt reads it for `dbt seed --show`, and for the header. -#}
{% materialization seed, adapter='wcol' %}
  {%- set target_relation = this.incorporate(type='table') -%}
  {% do wcol__check_table_config() %}
  {% set seed = load_agate_table() %}
  {% do store_result('agate_table', response='OK', agate_table=seed) %}
  {% set response = adapter.build_seed(target_relation, seed, config.get('column_types') or {}) %}
  {% do store_result('main', response=response) %}
  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}

{% materialization clone, adapter='wcol' %}
  {% do wcol__unsupported("dbt clone", "it is not implemented") %}
{% endmaterialization %}

{% materialization unit, adapter='wcol' %}
  {% do wcol__unsupported("unit tests", "their fixtures are queries without a table, which WCOL does not run") %}
{% endmaterialization %}

{% materialization function, adapter='wcol' %}
  {% do wcol__unsupported("functions", "WCOL has no user-defined functions") %}
{% endmaterialization %}
