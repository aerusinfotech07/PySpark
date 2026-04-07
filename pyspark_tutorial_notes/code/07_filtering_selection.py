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


def example_where_filter_expression():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Where Filter (SQL expression).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Where Filter (SQL expression)")
    spark = get_spark("where-filter-sql")
    df = spark.createDataFrame(
        [("A", 10), ("B", 5), ("C", 20)], ["item", "qty"]
    )
    df.where("qty >= 10").show()
    stop_spark(spark)


def example_where_filter_column():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Where Filter (column expression).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Where Filter (column expression)")
    spark = get_spark("where-filter-col")
    df = spark.createDataFrame(
        [("A", 10), ("B", 5), ("C", 20)], ["item", "qty"]
    )
    df.filter(F.col("qty") >= 10).show()
    stop_spark(spark)


def example_groupby_and_filter_having():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: GroupBy and Filter (having-like).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: GroupBy and Filter (having-like)")
    spark = get_spark("groupby-filter-having")
    df = spark.createDataFrame(
        [("A", 10), ("A", 12), ("B", 5), ("B", 7)], ["item", "qty"]
    )
    df.groupBy("item").agg(F.sum("qty").alias("total_qty")).filter(
        F.col("total_qty") >= 15
    ).show()
    stop_spark(spark)


def example_groupby_and_filter_counts():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: GroupBy and Filter (count).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: GroupBy and Filter (count)")
    spark = get_spark("groupby-filter-count")
    df = spark.createDataFrame(
        [("A", 10), ("A", 12), ("B", 5), ("B", 7), ("B", 9)],
        ["item", "qty"],
    )
    df.groupBy("item").count().filter(F.col("count") >= 3).show()
    stop_spark(spark)


def example_count_distinct():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Count Distinct.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Count Distinct")
    spark = get_spark("count-distinct")
    df = spark.createDataFrame(
        [("A", "x"), ("A", "y"), ("A", "x")], ["item", "tag"]
    )
    df.agg(F.countDistinct("tag").alias("distinct_tags")).show()
    stop_spark(spark)


def example_count_distinct_multiple():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Count Distinct (multiple columns).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Count Distinct (multiple columns)")
    spark = get_spark("count-distinct-multi")
    df = spark.createDataFrame(
        [("A", "x"), ("A", "y"), ("B", "x")], ["item", "tag"]
    )
    df.agg(F.countDistinct("item", "tag").alias("distinct_pairs")).show()
    stop_spark(spark)


def example_show_distinct_values():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: Show Distinct Column Values.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: Show Distinct Column Values")
    spark = get_spark("show-distinct")
    df = spark.createDataFrame([("A",), ("B",), ("A",)], ["item"])
    df.select("item").distinct().show()
    stop_spark(spark)


def example_show_distinct_values_dropdup():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 8: Show Distinct Column Values (dropDuplicates).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 8: Show Distinct Column Values (dropDuplicates)")
    spark = get_spark("show-distinct-dropdup")
    df = spark.createDataFrame([("A", 1), ("A", 2), ("B", 1)], ["item", "id"])
    df.dropDuplicates(["item"]).show()
    stop_spark(spark)


def example_select_columns_by_type():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 9: Select Columns by Type.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 9: Select Columns by Type")
    spark = get_spark("select-by-type")
    df = spark.createDataFrame(
        [("A", 10, 1.5)], ["item", "qty", "price"]
    )
    numeric_cols = [
        f.name
        for f in df.schema.fields
        if isinstance(f.dataType, (T.IntegerType, T.DoubleType))
    ]
    df.select(numeric_cols).show()
    stop_spark(spark)


def example_select_columns_by_type_string():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 10: Select Columns by Type (string).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 10: Select Columns by Type (string)")
    spark = get_spark("select-by-type-string")
    df = spark.createDataFrame(
        [("A", 10, 1.5)], ["item", "qty", "price"]
    )
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    df.select(string_cols).show()
    stop_spark(spark)


def example_get_specific_row_first():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 11: Get Specific Row (first).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 11: Get Specific Row (first)")
    spark = get_spark("get-row-first")
    df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "grade"])
    print("First row:", df.first())
    stop_spark(spark)


def example_get_specific_row_by_index():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 12: Get Specific Row (collect index).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 12: Get Specific Row (collect index)")
    spark = get_spark("get-row-index")
    df = spark.createDataFrame([(1, "A"), (2, "B"), (3, "C")], ["id", "grade"])
    row = df.orderBy("id").collect()[1]
    print("Second row:", row)
    stop_spark(spark)


def main():
    example_where_filter_expression()
    example_where_filter_column()
    example_groupby_and_filter_having()
    example_groupby_and_filter_counts()
    example_count_distinct()
    example_count_distinct_multiple()
    example_show_distinct_values()
    example_show_distinct_values_dropdup()
    example_select_columns_by_type()
    example_select_columns_by_type_string()
    example_get_specific_row_first()
    example_get_specific_row_by_index()


if __name__ == "__main__":
    main()
