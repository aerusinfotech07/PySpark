"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from pyspark.sql import functions as F

from _spark_util import get_spark, stop_spark, print_title


def example_groupby_sum_count():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: GroupBy + sum + count.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: GroupBy + sum + count")
    spark = get_spark("groupby-sum-count")
    df = spark.createDataFrame(
        [("A", 10), ("A", 12), ("B", 5), ("B", 7)], ["item", "qty"]
    )
    df.groupBy("item").agg(
        F.sum("qty").alias("total_qty"), F.count("*").alias("rows")
    ).show()
    stop_spark(spark)


def example_groupby_multiple_columns():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: GroupBy Multiple Columns.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: GroupBy Multiple Columns")
    spark = get_spark("groupby-multi")
    df = spark.createDataFrame(
        [("A", "north", 10), ("A", "south", 12), ("B", "north", 7)],
        ["item", "region", "qty"],
    )
    df.groupBy("item", "region").agg(F.avg("qty").alias("avg_qty")).show()
    stop_spark(spark)


def example_sum_function_global():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: sum() Function (global).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: sum() Function (global)")
    spark = get_spark("sum-global")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df.agg(F.sum("qty").alias("total_qty")).show()
    stop_spark(spark)


def example_sum_function_by_group():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: sum() Function (grouped).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: sum() Function (grouped)")
    spark = get_spark("sum-grouped")
    df = spark.createDataFrame([("A", 10), ("A", 20), ("B", 5)], ["item", "qty"])
    df.groupBy("item").sum("qty").show()
    stop_spark(spark)


def example_collect_to_driver():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: collect() Function (DataFrame).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: collect() Function (DataFrame)")
    spark = get_spark("collect-df")
    df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "grade"])
    rows = df.collect()
    print("Collected rows:", rows)
    stop_spark(spark)


def example_collect_list_and_set():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: collect_list / collect_set.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: collect_list / collect_set")
    spark = get_spark("collect-list-set")
    df = spark.createDataFrame([("A", 1), ("A", 2), ("A", 1)], ["item", "qty"])
    df.groupBy("item").agg(
        F.collect_list("qty").alias("qty_list"),
        F.collect_set("qty").alias("qty_set"),
    ).show(truncate=False)
    stop_spark(spark)


def main():
    example_groupby_sum_count()
    example_groupby_multiple_columns()
    example_sum_function_global()
    example_sum_function_by_group()
    example_collect_to_driver()
    example_collect_list_and_set()


if __name__ == "__main__":
    main()
