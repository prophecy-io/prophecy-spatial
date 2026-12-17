import os
import sys

from macro_harness import make_view, render_macro

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


def register_st_stubs(spark):
    spark.udf.register("ST_GeomFromText", lambda wkt, srid: wkt)
    spark.udf.register("ST_Transform", lambda geom, srid: geom)
    spark.udf.register("ST_Buffer", lambda geom, radius: geom)
    spark.udf.register("ST_AsText", lambda geom: geom)


def run_buffer(spark, ddl, rows, column):
    register_st_stubs(spark)
    make_view(spark, "roads", ddl, rows)
    sql = render_macro("Buffer", "Buffer", ["roads"], [], column, 1, "kms")
    return spark.sql(sql)
