{#
  FindNearest Macro Gem
  =====================

  Cross-joins two point tables, ranks targets by haversine distance per source
  row, filters by max distance, and returns the top N neighbors with optional
  column disambiguation. If types are not point-to-point or column names are
  missing, compilation fails with a dbt compiler error.

  Parameters:
    - relation_name (list of two strings): [source_table, target_table]; both
      backtick-quoted in default__.
    - source_schema / target_schema (list): Input schema metadata objects
      containing at least `name`; used to project and alias source/target fields.
    - sourceColumnName / destinationColumnName (string): WKT POINT columns on
      source and target; required (empty → compiler error).
    - sourceType / targetType (string): Must both be 'point' (else compiler error).
    - nearestPoints (int, required): ROW_NUMBER cutoff (rn <= nearestPoints).
    - maxDistance (numeric, required): Keep pairs with distance <= maxDistance;
      use 0 to disable the upper bound (WHERE 1=1 on distance).
    - units (string, default 'kms'): Same distance column naming as Distance
      ('kms', 'mls', 'mtr', 'feet', else generic).
    - ignoreZeroDistance (bool, default false): When true, excludes distance = 0.

  Adapter Support:
    - Default (backticks; UUID row id on source; haversine; ROW_NUMBER ordered by distance)

  Depends on schema parameter:
    No

  Macro Call Examples:
    {{ prophecy_spatial.FindNearest(
         ['src_pts', 'tgt_pts'],
         [{"name": "id", "dataType": "string"}, {"name": "geom_src", "dataType": "string"}],
         [{"name": "id", "dataType": "string"}, {"name": "geom_tgt", "dataType": "string"}],
         'geom_src',
         'geom_tgt',
         'point',
         'point',
         3,
         50,
         'kms',
         false
       ) }}

  CTE Usage Example:
    Macro call (example above):
      {{ prophecy_spatial.FindNearest(
           ['src_pts', 'tgt_pts'],
           [{"name": "id", "dataType": "string"}, {"name": "geom_src", "dataType": "string"}],
           [{"name": "id", "dataType": "string"}, {"name": "geom_tgt", "dataType": "string"}],
           'geom_src',
           'geom_tgt',
           'point',
           'point',
           3,
           50,
           'kms',
           false
         ) }}

    Resolved query (default__, illustrative — multiple CTEs; ORDER BY tail):
      ...
      SELECT
        ranked.`id` AS source_id, ranked.target_id,
        rn AS rank_number,
        distanceKilometers,
        CASE ... END AS cardinal_direction
      FROM ranked
      WHERE rn <= 3
      ORDER BY lat1, lon1, rn

    Compile in-project for the full WITH _src, _dst, cross_pts, coords, … chain.
#}
{% macro FindNearest(relation_name,
    source_schema,
    target_schema,
    sourceColumnName,
    destinationColumnName,
    sourceType,
    targetType,
    nearestPoints,
    maxDistance,
    units='kms',
    ignoreZeroDistance=false) -%}
    {{ return(adapter.dispatch('FindNearest', 'prophecy_spatial')(relation_name,
    source_schema,
    target_schema,
    sourceColumnName,
    destinationColumnName,
    sourceType,
    targetType,
    nearestPoints,
    maxDistance,
    units,
    ignoreZeroDistance)) }}
{% endmacro %}

{% macro default__FindNearest(
    relation_name,
    source_schema,
    target_schema,
    sourceColumnName,
    destinationColumnName,
    sourceType,
    targetType,
    nearestPoints,
    maxDistance,
    units='kms',
    ignoreZeroDistance=false
) -%}
  {% set source_column_names = [] -%}
  {% for field in source_schema -%}
    {% do source_column_names.append(field["name"]) %}
  {%- endfor %}
  {% set target_column_names = [] -%}
  {% for field in target_schema -%}
    {% do target_column_names.append(field["name"]) %}
  {%- endfor %}

  {#— Validate required arguments —#}
  {%- if (sourceColumnName or '') | trim == '' %}
    {{ exceptions.raise_compiler_error("FindNearest: Please select a source column.") }}
  {%- endif %}
  {%- if (destinationColumnName or '') | trim == '' %}
    {{ exceptions.raise_compiler_error("FindNearest: Please select a destination column.") }}
  {%- endif %}
  {%- if sourceType != 'point' or targetType != 'point' %}
    {{ exceptions.raise_compiler_error("FindNearest: Only 'point' source and target types are supported.") }}
  {%- endif %}
  {%- if nearestPoints is none %}
    {{ exceptions.raise_compiler_error("FindNearest: 'nearestPoints' must be supplied.") }}
  {%- endif %}
  {%- if maxDistance is none %}
    {{ exceptions.raise_compiler_error("FindNearest: 'maxDistance' must be supplied.") }}
  {%- endif %}

  {#— Determine radius & distance column name —#}
  {%- if units == 'kms' -%}
    {%- set radius = 6371 -%}
    {%- set distance_col = 'distanceKilometers' -%}
  {%- elif units == 'mls' -%}
    {%- set radius = 3958.8 -%}
    {%- set distance_col = 'distanceMiles' -%}
  {%- elif units == 'mtr' -%}
    {%- set radius = 6371000 -%}
    {%- set distance_col = 'distanceMeters' -%}
  {%- elif units == 'feet' -%}
    {%- set radius = 6371000 * 3.28084 -%}
    {%- set distance_col = 'distanceFeet' -%}
  {%- else -%}
    {%- set radius = 6371 -%}
    {%- set distance_col = 'distance' -%}
  {%- endif -%}

  {%- set reserved = ['s_rowid', 'src_point', 'dst_point', 'lon1', 'lat1', 'lon2', 'lat2', 'bearing_deg', distance_col | lower, 'rn', 'rank_number', 'cardinal_direction'] -%}
  {%- set source_lower = source_column_names | map('lower') | list -%}
  {%- set target_lower = target_column_names | map('lower') | list -%}

  {%- set src_out = [] -%}
  {%- for c in source_column_names %}
    {%- if c | lower in target_lower or c | lower in reserved %}
      {%- do src_out.append('source_' ~ c) -%}
    {%- else %}
      {%- do src_out.append(c) -%}
    {%- endif %}
  {%- endfor %}
  {%- set tgt_out = [] -%}
  {%- for c in target_column_names %}
    {%- if c | lower in source_lower or c | lower in reserved %}
      {%- do tgt_out.append('target_' ~ c) -%}
    {%- else %}
      {%- do tgt_out.append(c) -%}
    {%- endif %}
  {%- endfor %}

  {%- set src_cols = [] -%}
  {%- set src_refs = [] -%}
  {%- set final_src = [] -%}
  {%- for c in source_column_names %}
    {%- set quoted_in = '`' ~ (c | replace('`', '``')) ~ '`' -%}
    {%- set quoted_out = '`' ~ (src_out[loop.index0] | replace('`', '``')) ~ '`' -%}
    {%- do src_cols.append(quoted_in ~ ' AS ' ~ quoted_out) -%}
    {%- do src_refs.append('s.' ~ quoted_out) -%}
    {%- do final_src.append('ranked.' ~ quoted_out) -%}
  {%- endfor %}
  {%- set tgt_cols = [] -%}
  {%- set tgt_refs = [] -%}
  {%- set final_tgt = [] -%}
  {%- for c in target_column_names %}
    {%- set quoted_in = '`' ~ (c | replace('`', '``')) ~ '`' -%}
    {%- set quoted_out = '`' ~ (tgt_out[loop.index0] | replace('`', '``')) ~ '`' -%}
    {%- do tgt_cols.append(quoted_in ~ ' AS ' ~ quoted_out) -%}
    {%- do tgt_refs.append('d.' ~ quoted_out) -%}
    {%- do final_tgt.append('ranked.' ~ quoted_out) -%}
  {%- endfor %}
  {%- set src_select_str = src_refs | join(', ') -%}
  {%- set tgt_select_str = tgt_refs | join(', ') -%}
  {%- set src_point_ref = src_refs[source_lower.index(sourceColumnName | lower)] if sourceColumnName | lower in source_lower else 's.`' ~ (sourceColumnName | replace('`', '``')) ~ '`' -%}
  {%- set dst_point_ref = tgt_refs[target_lower.index(destinationColumnName | lower)] if destinationColumnName | lower in target_lower else 'd.`' ~ (destinationColumnName | replace('`', '``')) ~ '`' -%}

    WITH
    _src AS (
      SELECT UUID() AS s_rowid, {{ src_cols | join(', ') }}
      FROM `{{ relation_name[0] | replace('`', '``') }}`
    ),
    _dst AS (
      SELECT {{ tgt_cols | join(', ') }}
      FROM `{{ relation_name[1] | replace('`', '``') }}`
    ),

    cross_pts AS (
      SELECT
        s_rowid,
        {{ src_select_str }}{% if src_select_str and tgt_select_str %}, {% endif %}{{ tgt_select_str }},
        {{ src_point_ref }}   AS src_point,
        {{ dst_point_ref }} AS dst_point
      FROM _src s
      CROSS JOIN _dst d
    ),

    coords AS (
      SELECT
        *,
        CAST(
          SUBSTRING_INDEX(SUBSTRING_INDEX(src_point, '(', -1), ' ', 1)
        AS DOUBLE) AS lon1,
        CAST(
          SUBSTRING_INDEX(
            SUBSTRING_INDEX(SUBSTRING_INDEX(src_point, '(', -1), ')', 1),
            ' ', -1
          )
        AS DOUBLE) AS lat1,
        CAST(
          SUBSTRING_INDEX(SUBSTRING_INDEX(dst_point, '(', -1), ' ', 1)
        AS DOUBLE) AS lon2,
        CAST(
          SUBSTRING_INDEX(
            SUBSTRING_INDEX(SUBSTRING_INDEX(dst_point, '(', -1), ')', 1),
            ' ', -1
          )
        AS DOUBLE) AS lat2
      FROM cross_pts
    ),

    with_bearing AS (
      SELECT
        *,
        MOD(
          DEGREES(
            ATAN2(
              RADIANS(lon2 - lon1),
              LN(
                TAN(RADIANS(lat2) / 2 + PI() / 4)
                / TAN(RADIANS(lat1) / 2 + PI() / 4)
              )
            )
          ) + 360,
          360
        ) AS bearing_deg
      FROM coords
    ),

    distances AS (
      SELECT
        *,
        {{ radius }} * 2 * ASIN(
          SQRT(
            POWER(SIN(RADIANS((lat2 - lat1) / 2)), 2)
            + COS(RADIANS(lat1)) * COS(RADIANS(lat2))
            * POWER(SIN(RADIANS((lon2 - lon1) / 2)), 2)
          )
        ) AS {{ distance_col }}
      FROM with_bearing
    ),

    ranked AS (
      SELECT
        *,
        ROW_NUMBER() OVER (
          PARTITION BY s_rowid
          ORDER BY {{ distance_col }} ASC
        ) AS rn
      FROM distances
      WHERE
        {%- if maxDistance == 0 %}
        1=1
        {%- else %}
        {{ distance_col }} <= {{ maxDistance }}
        {%- endif -%}
        {%- if ignoreZeroDistance %} AND {{ distance_col }} <> 0{%- endif -%}
    )

    SELECT
      {{ final_src | join(', ') }}{% if final_src and final_tgt %}, {% endif %}{{ final_tgt | join(', ') }},
      rn AS rank_number,
      {{ distance_col }},
      CASE
        WHEN bearing_deg < 22.5 OR bearing_deg >= 337.5 THEN 'N'
        WHEN bearing_deg < 67.5 THEN 'NE'
        WHEN bearing_deg < 112.5 THEN 'E'
        WHEN bearing_deg < 157.5 THEN 'SE'
        WHEN bearing_deg < 202.5 THEN 'S'
        WHEN bearing_deg < 247.5 THEN 'SW'
        WHEN bearing_deg < 292.5 THEN 'W'
        ELSE 'NW'
      END AS cardinal_direction
    FROM ranked
    WHERE rn <= {{ nearestPoints }}
    ORDER BY lat1, lon1, rn

{%- endmacro %}
