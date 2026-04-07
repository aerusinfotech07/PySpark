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


def example_string_to_array_split():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: String to Array (split).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: String to Array (split)")
    spark = get_spark("string-to-array-split")
    df = spark.createDataFrame([("red,blue,green",)], ["colors"])
    df.withColumn("colors_arr", F.split(F.col("colors"), ",")).show(truncate=False)
    stop_spark(spark)


def example_string_to_array_from_columns():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: String to Array (array from columns).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: String to Array (array from columns)")
    spark = get_spark("string-to-array-columns")
    df = spark.createDataFrame([("red", "blue"), ("yellow", "green")], ["c1", "c2"])
    df.withColumn("colors_arr", F.array("c1", "c2")).show()
    stop_spark(spark)


def example_union_and_union_by_name():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Union and UnionAll (unionByName).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Union and UnionAll (unionByName)")
    spark = get_spark("union-unionbyname")
    df1 = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "label"])
    df2 = spark.createDataFrame([(3, "C"), (4, "D")], ["id", "label"])
    df1.union(df2).show()
    if hasattr(df1, "unionAll"):
        df1.unionAll(df2).show()
    else:
        print("unionAll is not available in this PySpark version. Use union instead.")
    stop_spark(spark)


def example_union_by_name_with_missing_columns():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Union by Name with Missing Columns.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Union by Name with Missing Columns")
    spark = get_spark("union-by-name-missing")
    df1 = spark.createDataFrame([(1, "A")], ["id", "label"])
    df2 = spark.createDataFrame([(2,)], ["id"])
    df1.unionByName(df2, allowMissingColumns=True).show()
    stop_spark(spark)


def example_pivot_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Pivot Function (basic).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Pivot Function (basic)")
    spark = get_spark("pivot-basic")
    df = spark.createDataFrame(
        [("A", "Jan", 10), ("A", "Feb", 12), ("B", "Jan", 7)],
        ["item", "month", "qty"],
    )
    df.groupBy("item").pivot("month").sum("qty").show()
    stop_spark(spark)


def example_pivot_with_agg():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Pivot Function (custom agg).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Pivot Function (custom agg)")
    spark = get_spark("pivot-agg")
    df = spark.createDataFrame(
        [("A", "Jan", 10), ("A", "Jan", 2), ("B", "Jan", 7)],
        ["item", "month", "qty"],
    )
    df.groupBy("item").pivot("month").agg(F.max("qty").alias("max_qty")).show()
    stop_spark(spark)


def example_add_column_from_other_columns():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: Add Column from Other Columns (concat).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: Add Column from Other Columns (concat)")
    spark = get_spark("add-col-from-cols")
    df = spark.createDataFrame([("A", "001"), ("B", "002")], ["code", "num"])
    df.withColumn("sku", F.concat_ws("-", "code", "num")).show()
    stop_spark(spark)


def example_add_column_from_other_columns_math():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 8: Add Column from Other Columns (math).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 8: Add Column from Other Columns (math)")
    spark = get_spark("add-col-from-cols-math")
    df = spark.createDataFrame([(10, 2), (20, 5)], ["price", "qty"])
    df.withColumn("total", F.col("price") * F.col("qty")).show()
    stop_spark(spark)


def example_show_full_column_content():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 9: Show Full Column Content (truncate=False).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 9: Show Full Column Content (truncate=False)")
    spark = get_spark("show-full-content")
    df = spark.createDataFrame(
        [("A", "this is a long sentence for display")], ["id", "text"]
    )
    df.show(truncate=False)
    stop_spark(spark)


def example_show_full_column_vertical():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 10: Show Full Column Content (vertical=True).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 10: Show Full Column Content (vertical=True)")
    spark = get_spark("show-full-content-vertical")
    df = spark.createDataFrame(
        [("A", "line1\nline2\nline3")], ["id", "text"]
    )
    df.show(truncate=False, vertical=True)
    stop_spark(spark)


def main():
    example_string_to_array_split()
    example_string_to_array_from_columns()
    example_union_and_union_by_name()
    example_union_by_name_with_missing_columns()
    example_pivot_basic()
    example_pivot_with_agg()
    example_add_column_from_other_columns()
    example_add_column_from_other_columns_math()
    example_show_full_column_content()
    example_show_full_column_vertical()


if __name__ == "__main__":
    main()
