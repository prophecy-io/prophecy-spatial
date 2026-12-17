from macro_harness import make_view, render_macro

POINTS_SCHEMA = "seq int, g string, lon double, lat double"


def polybuild_sql(build_method="SequencePolygon", group="g", sequence="seq"):
    return render_macro("PolyBuild", "PolyBuild", ["points"], build_method, "lon", "lat", group, sequence)


def build(spark, rows, build_method="SequencePolygon", group="g", sequence="seq", schema=POINTS_SCHEMA):
    make_view(spark, "points", schema, rows)
    return [row.asDict() for row in spark.sql(polybuild_sql(build_method, group, sequence)).collect()]
