"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from pyspark.sql import functions as F
from pyspark.sql import types as T

from _spark_util import get_spark, stop_spark, print_title


def example_sort_list_using_udf():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Sort List Using UDF.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Sort List Using UDF")
    spark = get_spark("udf-sort-list")
    df = spark.createDataFrame([([3, 1, 2],), ([5, 4],)], ["nums"])

    def sort_list(values):
        return sorted(values) if values is not None else None

    sort_udf = F.udf(sort_list, T.ArrayType(T.IntegerType()))
    df.withColumn("sorted_nums", sort_udf("nums")).show()
    stop_spark(spark)


def example_sort_list_using_builtin():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Sort List Using Built-in array_sort.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Sort List Using Built-in array_sort")
    spark = get_spark("builtin-sort-list")
    df = spark.createDataFrame([([3, 1, 2],), ([5, 4],)], ["nums"])
    df.withColumn("sorted_nums", F.array_sort("nums")).show()
    stop_spark(spark)


def example_maptype_udf():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: MapType in UDF.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: MapType in UDF")
    spark = get_spark("udf-maptype")
    df = spark.createDataFrame(
        [("A", 10), ("A", 20), ("B", 5)], ["key", "value"]
    )

    def to_map(k, v):
        return {k: int(v)}

    map_udf = F.udf(to_map, T.MapType(T.StringType(), T.IntegerType()))
    df.withColumn("kv_map", map_udf("key", "value")).show(truncate=False)
    stop_spark(spark)


def example_maptype_builtin():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: MapType Using Built-in Functions.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: MapType Using Built-in Functions")
    spark = get_spark("maptype-builtin")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["key", "value"])
    df.withColumn("kv_map", F.map_from_arrays(F.array("key"), F.array("value"))).show(
        truncate=False
    )
    stop_spark(spark)


def main():
    example_sort_list_using_udf()
    example_sort_list_using_builtin()
    example_maptype_udf()
    example_maptype_builtin()


if __name__ == "__main__":
    main()
