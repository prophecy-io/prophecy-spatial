import pytest
from pyspark.sql.types import ArrayType, LongType, StringType


@pytest.fixture(scope="session")
def h3_spark(spark):
    """Spark with stand-ins for the Databricks H3 functions HeatMap calls.

    A cell is round(lon) * 1000 + round(lat); its ring of size k is the cells
    cell-k .. cell+k on one line, and the distance is their difference. This
    keeps densities easy to compute by hand; it is not real H3 geometry.
    The functions are defined here so Spark ships them to its workers by value.
    """

    def cell(lon, lat, resolution):
        if lon is None or lat is None or resolution is None:
            return None
        return round(lon) * 1000 + round(lat)

    def ring(h3_cell, k):
        if h3_cell is None or k is None:
            return None
        if k < 0:
            raise ValueError("k must be non-negative")
        return [h3_cell + step for step in range(-k, k + 1)]

    def distance(a, b):
        if a is None or b is None:
            return None
        return abs(a - b)

    def boundary(h3_cell):
        return None if h3_cell is None else f"CELL({h3_cell})"

    spark.udf.register("h3_longlatash3", cell, LongType())
    spark.udf.register("h3_kring", ring, ArrayType(LongType()))
    spark.udf.register("h3_distance", distance, LongType())
    spark.udf.register("h3_boundaryaswkt", boundary, StringType())
    return spark
