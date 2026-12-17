{#
  Simplify Macro Gem
  ==================

  Simplifies per-row geometry (Douglas-Peucker-style tolerance in Web
  Mercator meters) and returns the result as WKT in WGS84. Use to reduce vertex
  count for lighter maps or downstream spatial joins.

  Parameters:
    - relation_name (list): One-element list naming the relation used in FROM (same
      role as relation_name elsewhere), e.g. ['boundaries']; default__ uses that
      name passed through to SQL.
    - schema (list): Upstream columns as [{"name": ..., "dataType": ...}], written by the
      gem; not used by the SQL.
    - geom_column_name (string): WKT column; ST_GeomFromText(..., 4326);
      required (empty → compiler error).
    - tolerance (numeric): Simplification tolerance, must be greater than 0.
    - unit (string): case-insensitive, whitespace trimmed. KM, KMS, KILOMETER,
      KILOMETERS → tolerance×1000 meters; MI, MILE, MILES → tolerance×1609.34
      meters; anything else is a compiler error.

  Adapter Support:
    - Default (Spark/Databricks-style ST_Simplify / ST_Transform 4326↔3857)

  Depends on schema parameter:
    No

  Macro Call Examples:
    {{ prophecy_spatial.Simplify(['boundaries'], [{"name": "geom_wkt", "dataType": "String"}], 'geom_wkt', 0.1, 'kms') }}

  CTE Usage Example:
    Macro call (example above):
      {{ prophecy_spatial.Simplify(['boundaries'], [{"name": "geom_wkt", "dataType": "String"}], 'geom_wkt', 0.1, 'kms') }}

    Resolved query (default__):
      SELECT
        geom_wkt as input,
        ST_AsText(
          ST_Transform(
            ST_Simplify(
              ST_Transform(
                ST_GeomFromText(geom_wkt, 4326),
                3857
              ),
              100
            ),
            4326
          )
        ) as output
      FROM
        boundaries
#}
{% macro Simplify(relation_name, schema, geom_column_name, tolerance, unit) -%}
    {{ return(adapter.dispatch('Simplify', 'prophecy_spatial')(relation_name, schema, geom_column_name, tolerance, unit)) }}
{% endmacro %}

{%- macro default__Simplify(relation_name, schema, geom_column_name, tolerance, unit) -%}
  {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

  {%- if (geom_column_name or '') | trim == '' %}
    {{ exceptions.raise_compiler_error("Simplify: Please select the geometry column.") }}
  {%- endif %}

  {%- set geom = '`' ~ (geom_column_name | replace('`', '``')) ~ '`' -%}

  {%- set tolerance_value = tolerance | float(default=none) -%}
  {%- if tolerance_value is none -%}
    {{ exceptions.raise_compiler_error("Simplify: tolerance must be a number, got '" ~ tolerance ~ "'.") }}
  {%- endif -%}

  {%- if tolerance_value <= 0 -%}
    {{ exceptions.raise_compiler_error("Simplify: tolerance must be greater than 0, got '" ~ tolerance ~ "'.") }}
  {%- endif -%}

  {%- set unit_name = (unit | trim | upper) -%}
  {%- if unit_name in ['KM', 'KMS', 'KILOMETER', 'KILOMETERS'] -%}
    {%- set tolerance_meters = tolerance_value * 1000 -%}
  {%- elif unit_name in ['MI', 'MILE', 'MILES'] -%}
    {%- set tolerance_meters = tolerance_value * 1609.34 -%}
  {%- else -%}
    {{ exceptions.raise_compiler_error("Simplify: unit must be kilometers or miles, got '" ~ unit ~ "'.") }}
  {%- endif -%}

  {%- set tolerance_is_finite = tolerance_meters * 0 == 0 -%}
  {%- if not tolerance_is_finite -%}
    {{ exceptions.raise_compiler_error("Simplify: tolerance must be a finite number, got '" ~ tolerance ~ "'.") }}
  {%- endif -%}

  SELECT
    {{ geom }} as input,
    ST_AsText(
      ST_Transform(
        ST_Simplify(
          ST_Transform(
            ST_GeomFromText({{ geom }}, 4326),
            3857
          ),
          {{tolerance_meters}}
        ),
        4326
      )
    ) as output
  FROM
    {{ relation_list | join(', ') }}

{%- endmacro -%}
