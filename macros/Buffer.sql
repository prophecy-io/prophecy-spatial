{#
  Buffer Macro Gem
  ================

  Expands per-row geometry by a fixed distance around the shape (computed in
  Web Mercator, then returned as WKT in WGS84). Use for proximity zones,
  search radii, or thickened boundaries around lines and polygons.

  Parameters:
    - relation_name (list): One-element list naming the relation used in FROM (same
      role as relation_name elsewhere), e.g. ['roads']; default__ uses that name
      passed through to SQL (add quoting/qualifiers as required by your warehouse).
    - schema (string): Logged in default__ only; does not affect generated SQL.
    - geometryColumnName (string): Column holding WKT text; fed to ST_GeomFromText(..., 4326);
      required (empty → compiler error).
    - distance (numeric): Buffer distance in kilometers when unit is
      "kilometers", otherwise treated as miles and converted to meters
      (×1609.34).
    - unit (string): "kilometers" or "kms" (case-insensitive, whitespace
      trimmed) uses distance×1000 as meters; any other value uses
      miles-to-meters conversion.

  Adapter Support:
    - Default (Spark/Databricks-style ST_*; ST_Transform 4326↔3857, ST_Buffer in meters)

  Depends on schema parameter:
    No

  Macro Call Examples:
    {{ prophecy_spatial.Buffer(['roads'], 'staging', 'geom_wkt', 0.5, 'kilometers') }}

  CTE Usage Example:
    Macro call (example above):
      {{ prophecy_spatial.Buffer(['roads'], 'staging', 'geom_wkt', 0.5, 'kilometers') }}

    Resolved query (default__):
      SELECT
        geom_wkt as input,
        ST_AsText(
          ST_Transform(
            ST_Buffer(
              ST_Transform(
                ST_GeomFromText(geom_wkt, 4326),
                3857
              ),
              500
            ),
            4326
          )
        ) as output
      FROM
        roads
#}
{% macro Buffer(relation_name, schema, geometryColumnName, distance, unit) -%}
    {{ return(adapter.dispatch('Buffer', 'prophecy_spatial')(relation_name, schema, geometryColumnName, distance, unit)) }}
{% endmacro %}


{%- macro default__Buffer(
        relation_name, schema, geometryColumnName, distance, unit
) -%}
  {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

  {%- if (geometryColumnName or '') | trim == '' %}
    {{ exceptions.raise_compiler_error("Buffer: Please select the geometry column.") }}
  {%- endif %}

  {%- set trimmed_column = geometryColumnName | trim -%}
  {%- if trimmed_column.startswith('`') and trimmed_column.endswith('`') and trimmed_column | length > 1 -%}
    {%- set geometry_column = trimmed_column -%}
  {%- else -%}
    {%- set geometry_column = '`' ~ (trimmed_column | replace('`', '``')) ~ '`' -%}
  {%- endif -%}

  {%- if (unit | trim | upper) in ['KILOMETERS', 'KMS'] -%}
    {%- set distance_meters = distance * 1000 -%}
  {%- else -%}
    {%- set distance_meters = distance * 1609.34 -%}
  {%- endif -%}

  SELECT
    {{ geometry_column }} as input,
    ST_AsText(
      ST_Transform(
        ST_Buffer(
          ST_Transform(
            ST_GeomFromText({{ geometry_column }}, 4326),
            3857
          ),
          {{distance_meters}}
        ),
        4326
      )
    ) as output
  FROM
    {{ relation_list | join(', ') }}

{%- endmacro -%}