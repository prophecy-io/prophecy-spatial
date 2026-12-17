{#
  Buffer Macro Gem
  ================

  Expands per-row geometry by a fixed distance around the shape (computed in
  Web Mercator, then returned as WKT in WGS84). Use for proximity zones,
  search radii, or thickened boundaries around lines and polygons.

  Parameters:
    - relation_name (list): One-element list naming the relation used in FROM, e.g. ['roads'].
    - schema (string): Not used by the SQL; accepted for compatibility with saved calls.
    - geometryColumnName (string): Column holding WKT text in longitude/latitude (EPSG:4326);
      required (empty -> compiler error).
    - distance (numeric): Buffer distance, applied in Web Mercator (EPSG:3857) metres, so the
      buffer on the ground is smaller away from the equator (about distance x cos(latitude)).
    - unit (string): "miles", or "kms"/"kilometers" (case-insensitive, whitespace trimmed).
      Anything else is treated as miles (distance x 1609.34); kilometers use distance x 1000.

  Adapter Support:
    - Default (Databricks ST_* functions)

  Macro Call Example:
    {{ prophecy_spatial.Buffer(['roads'], [], 'geom_wkt', 2, 'kms') }}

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
            2000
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

  {%- if (unit | trim | upper) in ['KILOMETERS', 'KMS'] -%}
    {%- set distance_meters = distance * 1000 -%}
  {%- else -%}
    {%- set distance_meters = distance * 1609.34 -%}
  {%- endif -%}

  SELECT
    {{geometryColumnName}} as input,
    ST_AsText(
      ST_Transform(
        ST_Buffer(
          ST_Transform(
            ST_GeomFromText({{geometryColumnName}}, 4326),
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