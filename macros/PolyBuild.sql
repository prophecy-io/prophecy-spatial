{#
  PolyBuild Macro Gem
  ===================

  Builds one WKT polygon or linestring per group. Missing lon/lat names fail
  compilation.

  Output (other input columns are dropped): grouping_column_name (only if
  groupColumnName is set; fixed name) and geometry_wkt (STRING, WKT).

  Vertex order within a group:
    - With a sequence column: sorted by that column's own type (string '10'
      before '2'; NULL first); ties broken by the text "<lon> <lat>".
    - Without one: sorted by the text CONCAT(lon, lat), which does NOT follow
      row order and can self-cross a polygon. Set a sequence column.

  Parameters:
    - relation_name (list): One-element list naming the source, used as-is in FROM.
    - buildMethod (string): Compared lowercased to 'sequencepolygon' vs
      'sequencepolyline' to choose POLYGON vs LINESTRING. Fewer than 3 distinct
      points (polygon) or 2 (polyline) in a group fails at runtime (raise_error).
    - longitudeColumnName / latitudeColumnName (string): Required;
      adapter.quote applied; empty/whitespace → compiler error.
    - groupColumnName (string, default ''): Group by this column; else one group.
    - sequenceColumnName (string, default ''): Replaces the sort key (above).

  Adapter Support:
    - Default (Spark collect_list / sort_array / struct; concat_ws; element_at)

  Depends on schema parameter:
    No

  Macro Call Examples:
    {{ prophecy_spatial.PolyBuild(['tracks'], 'sequencepolyline', 'lon', 'lat', 'route_id', 'seq') }}

  CTE Usage Example:
    Macro call (example above):
      {{ prophecy_spatial.PolyBuild(['tracks'], 'sequencepolyline', 'lon', 'lat', 'route_id', 'seq') }}

    Resolved query (default__, illustrative WITH shape):
      WITH coords AS (
        SELECT
          <quoted route_id> AS grouping_column_name,
          <quoted seq> AS sequencing_column_name,
          CONCAT(CAST(<quoted lon> AS STRING), ' ', CAST(<quoted lat> AS STRING)) AS coord
        FROM tracks
      ),
      ordered AS (...),
      verts AS (...)
      SELECT
        grouping_column_name,
        CASE
          WHEN size(array_distinct(v)) < 2 THEN raise_error(...)
          WHEN 'sequencepolyline' = 'sequencepolygon' THEN
            CONCAT('POLYGON((', concat_ws(', ', v), ', ', element_at(v, 1), '))')
          ELSE
            CONCAT('LINESTRING(', concat_ws(', ', v), ')')
        END AS geometry_wkt
      FROM verts

    Quoting follows adapter.quote; compile in-project for exact SQL.
#}
{% macro PolyBuild(relation_name,
        buildMethod,
        longitudeColumnName,
        latitudeColumnName,
        groupColumnName='',
        sequenceColumnName='') -%}
    {{ return(adapter.dispatch('PolyBuild', 'prophecy_spatial')(relation_name,
        buildMethod,
        longitudeColumnName,
        latitudeColumnName,
        groupColumnName,
        sequenceColumnName)) }}
{% endmacro %}

{% macro default__PolyBuild(
        relation_name,
        buildMethod,
        longitudeColumnName,
        latitudeColumnName,
        groupColumnName='',
        sequenceColumnName=''
) %}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

{# ── 0. required configuration ─────────────────────────────────────────── #}
{%- if (longitudeColumnName or '') | trim == '' -%}
    {{ exceptions.raise_compiler_error("PolyBuild: Please select the longitude column.") }}
{%- endif -%}
{%- if (latitudeColumnName or '') | trim == '' -%}
    {{ exceptions.raise_compiler_error("PolyBuild: Please select the latitude column.") }}
{%- endif %}
    {# ── validate buildMethod ──────────────────────────────────────────────── #}
    {% set method = buildMethod | lower %}
    {% set min_points = 3 if method == 'sequencepolygon' else 2 %}
    {# ── flag presence of group / sequence columns ─────────────────────────── #}
    {% set has_group = groupColumnName   | trim | length > 0 %}
    {% set has_seq   = sequenceColumnName | trim | length > 0 %}
    {% set err_subject = "CONCAT('group ', CAST(grouping_column_name AS STRING))" if has_group else "'input'" %}

    {# ── pre-quote column names once ───────────────────────────────────────── #}
    {% set lon = adapter.quote(longitudeColumnName) %}
    {% set lat = adapter.quote(latitudeColumnName) %}
    {% if has_group %}{% set grp = adapter.quote(groupColumnName) %}{% endif %}
    {% if has_seq  %}{% set seq = adapter.quote(sequenceColumnName) %}{% endif %}

    WITH coords AS (

        SELECT
            {# group key #}
            {% if has_group -%}
                {{ grp }} AS grouping_column_name,
            {%- else -%}
                1 AS grouping_column_name,
            {%- endif %}

            {# sequence key #}
            {% if has_seq -%}
                {{ seq }} AS sequencing_column_name,
            {%- else -%}
                CONCAT({{ lon }}, {{ lat }})            AS sequencing_column_name,
            {%- endif %}

            CONCAT(CAST({{ lon }} AS STRING), ' ', CAST({{ lat }} AS STRING)) AS coord
        FROM {{ relation_list | join(', ') }}

    ), ordered AS (

        SELECT
            grouping_column_name,
            sort_array(collect_list(struct(sequencing_column_name, coord))) AS ordered_coords
        FROM coords
        GROUP BY grouping_column_name

    ), verts AS (

        SELECT
            grouping_column_name,
            transform(ordered_coords, x -> x.coord) AS v
        FROM ordered

    )

    SELECT
        {% if has_group %}
            grouping_column_name,
        {% endif %}
        CASE
            /* min distinct points: 3 for 'sequencepolygon', 2 for 'sequencepolyline' */
            WHEN size(array_distinct(v)) < {{ min_points }} THEN raise_error(CONCAT('PolyBuild: ', {{ err_subject }}, ' has fewer than {{ min_points }} distinct points required for buildMethod {{ buildMethod }}.'))
            /* 'sequencepolygon': repeat first vertex to close the ring */
            WHEN '{{ method }}' = 'sequencepolygon' THEN CONCAT('POLYGON((', concat_ws(', ', v), ', ', element_at(v, 1), '))')
            /* 'sequencepolyline' */
            ELSE CONCAT('LINESTRING(', concat_ws(', ', v), ')')
        END AS geometry_wkt
    FROM verts
{% endmacro %}
