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


def _sample_dfs(spark):
    customers = spark.createDataFrame(
        [(1, "Asha"), (2, "Bala"), (3, "Chin")], ["customer_id", "name"]
    )
    orders = spark.createDataFrame(
        [(101, 1, 250.0), (102, 2, 300.0), (103, 1, 120.0)],
        ["order_id", "customer_id", "amount"],
    )
    profiles = spark.createDataFrame(
        [(1, "Delhi"), (2, "Mumbai"), (4, "Pune")],
        ["customer_id", "city"],
    )
    return customers, orders, profiles


def example_filter_and_map():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Basic Transformations (filter + map).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Basic Transformations (filter + map)")
    spark = get_spark("basic-transformations")
    rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5, 6])
    even = rdd.filter(lambda x: x % 2 == 0)
    squared = even.map(lambda x: x * x)
    print("Even squared:", squared.collect())
    stop_spark(spark)


def example_dataframe_filter():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: DataFrame filter and select.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: DataFrame filter and select")
    spark = get_spark("df-filter")
    df = spark.createDataFrame(
        [("A", 10), ("B", 20), ("C", 5), ("D", 12)], ["item", "qty"]
    )
    df.filter(F.col("qty") >= 10).select("item", "qty").show()
    stop_spark(spark)


def example_join_inner_left():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Join Types (inner, left).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Join Types (inner, left)")
    spark = get_spark("join-inner-left")
    customers, orders, _ = _sample_dfs(spark)
    customers.join(orders, on="customer_id", how="inner").show()
    customers.join(orders, on="customer_id", how="left").show()
    stop_spark(spark)


def example_join_right_full():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Join Types (right, full).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Join Types (right, full)")
    spark = get_spark("join-right-full")
    customers, orders, _ = _sample_dfs(spark)
    customers.join(orders, on="customer_id", how="right").show()
    customers.join(orders, on="customer_id", how="full").show()
    stop_spark(spark)


def example_join_leftsemi_leftanti():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Join Types (leftsemi, leftanti).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Join Types (leftsemi, leftanti)")
    spark = get_spark("join-leftsemi-leftanti")
    customers, orders, _ = _sample_dfs(spark)
    customers.join(orders, on="customer_id", how="leftsemi").show()
    customers.join(orders, on="customer_id", how="leftanti").show()
    stop_spark(spark)


def example_join_multiple_columns_with_list():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Join on Multiple Columns (list).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Join on Multiple Columns (list)")
    spark = get_spark("join-multi-list")
    left = spark.createDataFrame(
        [("A", "2024-01", 10), ("A", "2024-02", 12), ("B", "2024-01", 7)],
        ["store", "month", "sales"],
    )
    right = spark.createDataFrame(
        [("A", "2024-01", "north"), ("A", "2024-02", "north"), ("C", "2024-01", "west")],
        ["store", "month", "region"],
    )
    left.join(right, on=["store", "month"], how="inner").show()
    stop_spark(spark)


def example_join_multiple_columns_with_expression():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: Join on Multiple Columns (expression).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: Join on Multiple Columns (expression)")
    spark = get_spark("join-multi-expression")
    left = spark.createDataFrame(
        [(1, "A", 100), (2, "B", 150)], ["id", "type", "value"]
    )
    right = spark.createDataFrame(
        [(1, "A", "ok"), (2, "C", "mismatch")], ["id", "type", "status"]
    )
    condition = (left["id"] == right["id"]) & (left["type"] == right["type"])
    left.join(right, on=condition, how="inner").show()
    stop_spark(spark)


def main():
    example_filter_and_map()
    example_dataframe_filter()
    example_join_inner_left()
    example_join_right_full()
    example_join_leftsemi_leftanti()
    example_join_multiple_columns_with_list()
    example_join_multiple_columns_with_expression()


if __name__ == "__main__":
    main()
