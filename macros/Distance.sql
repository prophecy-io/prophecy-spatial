{#
  Distance Macro Gem
  ==================

  For point-to-point rows, parses WKT POINT columns, computes great-circle
  distance (and optionally cardinal direction and bearing in degrees). When
  column names are blank, types are not both point, or no distance/direction
  outputs are requested, compilation fails with a dbt compiler error.

  Parameters:
    - relation_name (list): One-element list of table/relation identifiers (e.g.
      ['pairs']); default__ inserts it into FROM as given.
    - schema (list): Input schema metadata as objects containing at least `name`.
      default__ passes these columns through to the output SELECT.
    - sourceColumnNames (string): Single column name whose values are POINT WKT.
    - destinationColumnNames (string): Same for the destination point column.
    - sourceType / destinationType (string): Both must be 'point'; otherwise
      compiler error.
    - outputDistance (bool): Emit a distance column (name varies by units).
    - units (string): 'kms' | 'mls' | 'mtr' | 'feet' | other (defaults radius
      naming to generic distance column and km-based earth radius).
    - outputCardDirection (bool): Emit cardinal_direction (N/NE/…).
    - outputDirectionDegrees (bool): Emit direction_degrees (0–360 bearing).

  Adapter Support:
    - Default (backtick-quoted columns; substring parsing of POINT WKT;
      haversine distance; optional bearing via ATAN2/LN)

  Depends on schema parameter:
    Yes (its names are the pass-through columns)

  Internal helper columns are prefixed __distance_ so they cannot clash with
  input columns.

  Macro Call Examples:
    {{ prophecy_spatial.Distance(
         ['pairs'],
         [{"name": "id", "dataType": "string"}, {"name": "origin_pt", "dataType": "string"}, {"name": "dest_pt", "dataType": "string"}],
         'origin_pt',
         'dest_pt',
         'point',
         'point',
         true,
         'kms',
         false,
         false
       ) }}

  CTE Usage Example:
    Macro call (example above):
      {{ prophecy_spatial.Distance(
           ['pairs'],
           [{"name": "id", "dataType": "string"}, {"name": "origin_pt", "dataType": "string"}, {"name": "dest_pt", "dataType": "string"}],
           'origin_pt',
           'dest_pt',
           'point',
           'point',
           true,
           'kms',
           false,
           false
         ) }}

    Resolved query (default__, illustrative fragment — full SQL includes _coords CTE):
      WITH _coords AS (
        SELECT
          `id`,`origin_pt`,`dest_pt`,
          CAST(substring_index(substring_index(`origin_pt`, '(', -1), ' ', 1) AS DOUBLE) AS __distance_lon1,
          ...
        FROM pairs
      )
      SELECT
        `id`,`origin_pt`,`dest_pt`,
        6371 * 2 * ASIN(...) AS distanceKilometers
      FROM _coords

    For bearing + distance, compile in-project to see _with_bearing and CASE for
    cardinal letters.
#}
{% macro Distance(relation_name,
    schema,
    sourceColumnNames,
    destinationColumnNames,
    sourceType,
    destinationType,
    outputDistance,
    units,
    outputCardDirection,
    outputDirectionDegrees) -%}
    {{ return(adapter.dispatch('Distance', 'prophecy_spatial')(relation_name,
    schema,
    sourceColumnNames,
    destinationColumnNames,
    sourceType,
    destinationType,
    outputDistance,
    units,
    outputCardDirection,
    outputDirectionDegrees)) }}
{% endmacro %}


{%- macro default__Distance(
    relation_name,
    schema,
    sourceColumnNames,
    destinationColumnNames,
    sourceType,
    destinationType,
    outputDistance,
    units,
    outputCardDirection,
    outputDirectionDegrees
) -%}
  {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
  {% set cols_str -%}
    {%- for field in schema -%}
      `{{ field["name"] | replace('`', '``') }}`{{ "," if not loop.last }}
    {%- endfor -%}
  {%- endset %}

  {#–– required configuration ––#}
  {%- if (sourceColumnNames or '') | trim == '' %}
    {{ exceptions.raise_compiler_error("Distance: Please select a source column.") }}
  {%- endif %}
  {%- if (destinationColumnNames or '') | trim == '' %}
    {{ exceptions.raise_compiler_error("Distance: Please select a destination column.") }}
  {%- endif %}
  {%- if sourceType != 'point' or destinationType != 'point' %}
    {{ exceptions.raise_compiler_error("Distance: Only 'point' source and destination types are supported.") }}
  {%- endif %}
  {%- if not (outputDistance or outputCardDirection or outputDirectionDegrees) %}
    {{ exceptions.raise_compiler_error("Distance: Please select at least one output column option.") }}
  {%- endif %}

    {#–– radius & distance alias ––#}
    {%- if units == 'kms' -%}
      {%- set distance_col = 'distanceKilometers' -%}
      {%- set radius        = 6371 -%}
    {%- elif units == 'mls' -%}
      {%- set distance_col = 'distanceMiles' -%}
      {%- set radius        = 3958.8 -%}
    {%- elif units == 'mtr' -%}
      {%- set distance_col = 'distanceMeters' -%}
      {%- set radius        = 6371000 -%}
    {%- elif units == 'feet' -%}
      {%- set distance_col = 'distanceFeet' -%}
      {%- set radius        = 6371000 * 3.28084 -%}
    {%- else -%}
      {%- set distance_col = 'distance' -%}
      {%- set radius        = 6371 -%}
    {%- endif -%}

    {%- set direction_col = 'cardinal_direction' -%}
    {%- set degrees_col   = 'direction_degrees'   -%}
    {%- set distance_expr -%}
      {{ radius }} * 2 * ASIN(
        SQRT(
          POWER(SIN(RADIANS((__distance_lat2 - __distance_lat1) / 2)), 2)
          + COS(RADIANS(__distance_lat1)) * COS(RADIANS(__distance_lat2))
          * POWER(SIN(RADIANS((__distance_lon2 - __distance_lon1) / 2)), 2)
        )
      ) AS {{ distance_col }}
    {%- endset -%}
    {%- set needs_bearing = outputCardDirection or outputDirectionDegrees -%}

    WITH _coords AS (
      SELECT
        {{ cols_str }},
        CAST(
          substring_index(substring_index(`{{ sourceColumnNames | replace('`', '``') }}`, '(', -1), ' ', 1)
        AS DOUBLE) AS __distance_lon1,
        CAST(
          substring_index(
            substring_index(substring_index(`{{ sourceColumnNames | replace('`', '``') }}`, '(', -1), ')', 1),
          ' ', -1)
        AS DOUBLE) AS __distance_lat1,
        CAST(
          substring_index(substring_index(`{{ destinationColumnNames | replace('`', '``') }}`, '(', -1), ' ', 1)
        AS DOUBLE) AS __distance_lon2,
        CAST(
          substring_index(
            substring_index(substring_index(`{{ destinationColumnNames | replace('`', '``') }}`, '(', -1), ')', 1),
          ' ', -1)
        AS DOUBLE) AS __distance_lat2
      FROM {{ relation_list | join(', ') }}
    )

    {%- if needs_bearing %}
    , _with_bearing AS (
      SELECT
        *,
        MOD(
          DEGREES(
            ATAN2(
              RADIANS(MOD(__distance_lon2 - __distance_lon1 + 540, 360) - 180),
              LN(
                try_divide(
                  TAN(RADIANS(__distance_lat2)/2 + PI()/4),
                  TAN(RADIANS(__distance_lat1)/2 + PI()/4)
                )
              )
            )
          ) + 360,
          360
        ) AS __distance_bearing
      FROM _coords
    )

    SELECT
      {{ cols_str }}
      {%- if outputDistance %},
      {{ distance_expr }}{%- endif %}
      {%- if outputCardDirection %},
      CASE
        WHEN __distance_bearing < 22.5 OR __distance_bearing >= 337.5 THEN 'N'
        WHEN __distance_bearing < 67.5 THEN 'NE'
        WHEN __distance_bearing < 112.5 THEN 'E'
        WHEN __distance_bearing < 157.5 THEN 'SE'
        WHEN __distance_bearing < 202.5 THEN 'S'
        WHEN __distance_bearing < 247.5 THEN 'SW'
        WHEN __distance_bearing < 292.5 THEN 'W'
        WHEN __distance_bearing < 337.5 THEN 'NW'
      END AS {{ direction_col }}{%- endif %}
      {%- if outputDirectionDegrees %},
      __distance_bearing AS {{ degrees_col }}{%- endif %}
    FROM _with_bearing

    {%- else %}

      -- only distance requested
      SELECT
        {{ cols_str }},
        {{ distance_expr }}
      FROM _coords

    {%- endif %}

{% endmacro %}
