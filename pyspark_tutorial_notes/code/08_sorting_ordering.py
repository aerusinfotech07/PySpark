"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from pyspark.sql import functions as F
from pyspark.sql import Window

from _spark_util import get_spark, stop_spark, print_title


def example_orderby_and_sort():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: orderBy and sort (same behavior).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: orderBy and sort (same behavior)")
    spark = get_spark("orderby-sort")
    df = spark.createDataFrame(
        [("A", 10), ("C", 5), ("B", 12)], ["item", "qty"]
    )
    df.orderBy("item").show()
    df.sort("qty").show()
    stop_spark(spark)


def example_sort_columns_asc_desc():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Sort Columns Asc/Desc.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Sort Columns Asc/Desc")
    spark = get_spark("sort-asc-desc")
    df = spark.createDataFrame(
        [("A", 10), ("C", 5), ("B", 12)], ["item", "qty"]
    )
    df.orderBy(F.col("qty").desc(), F.col("item").asc()).show()
    stop_spark(spark)


def example_sort_within_groups_row_number():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Sort Within Groups (row_number).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Sort Within Groups (row_number)")
    spark = get_spark("sort-within-groups")
    df = spark.createDataFrame(
        [("A", "x", 10), ("A", "y", 15), ("B", "x", 8), ("B", "y", 20)],
        ["group", "item", "qty"],
    )
    w = Window.partitionBy("group").orderBy(F.col("qty").desc())
    df.withColumn("rn", F.row_number().over(w)).show()
    stop_spark(spark)


def example_sort_within_groups_rank():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Sort Within Groups (rank).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Sort Within Groups (rank)")
    spark = get_spark("sort-within-groups-rank")
    df = spark.createDataFrame(
        [("A", "x", 10), ("A", "y", 10), ("B", "x", 8), ("B", "y", 20)],
        ["group", "item", "qty"],
    )
    w = Window.partitionBy("group").orderBy(F.col("qty").desc())
    df.withColumn("rank", F.rank().over(w)).show()
    stop_spark(spark)


def main():
    example_orderby_and_sort()
    example_sort_columns_asc_desc()
    example_sort_within_groups_row_number()
    example_sort_within_groups_rank()


if __name__ == "__main__":
    main()
