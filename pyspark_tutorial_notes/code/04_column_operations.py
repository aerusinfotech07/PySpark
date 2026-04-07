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


def example_add_constant_column():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Add Constant Column (lit).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Add Constant Column (lit)")
    spark = get_spark("add-constant-col")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df.withColumn("source", F.lit("system")).show()
    stop_spark(spark)


def example_add_constant_column_expr():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Add Constant Column (expr).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Add Constant Column (expr)")
    spark = get_spark("add-constant-col-expr")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df.select("*", F.expr("'batch-1'").alias("batch_id")).show()
    stop_spark(spark)


def example_add_new_column():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Add New Column (computed).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Add New Column (computed)")
    spark = get_spark("add-new-col")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df.withColumn("qty_plus_5", F.col("qty") + 5).show()
    stop_spark(spark)


def example_add_new_column_with_when():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Add New Column (when/otherwise).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Add New Column (when/otherwise)")
    spark = get_spark("add-new-col-when")
    df = spark.createDataFrame([("A", 10), ("B", 5)], ["item", "qty"])
    df.withColumn(
        "status", F.when(F.col("qty") >= 10, F.lit("ok")).otherwise("low")
    ).show()
    stop_spark(spark)


def example_add_multiple_columns_chain():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Add Multiple Columns (withColumn chain).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Add Multiple Columns (withColumn chain)")
    spark = get_spark("add-multiple-cols")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df = (
        df.withColumn("qty_x2", F.col("qty") * 2)
        .withColumn("qty_x3", F.col("qty") * 3)
    )
    df.show()
    stop_spark(spark)


def example_add_multiple_columns_selectexpr():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Add Multiple Columns (selectExpr).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Add Multiple Columns (selectExpr)")
    spark = get_spark("add-multiple-cols-selectexpr")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df.selectExpr("*", "qty * 2 as qty_x2", "qty * 4 as qty_x4").show()
    stop_spark(spark)


def example_change_column_names():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: Change Column Names (toDF).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: Change Column Names (toDF)")
    spark = get_spark("change-col-names")
    df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "grade"])
    df.toDF("student_id", "letter_grade").show()
    stop_spark(spark)


def example_change_column_names_rename():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 8: Change Column Names (withColumnRenamed).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 8: Change Column Names (withColumnRenamed)")
    spark = get_spark("change-col-names-rename")
    df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "grade"])
    df.withColumnRenamed("grade", "score").show()
    stop_spark(spark)


def example_rename_columns_for_aggregates():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 9: Rename Columns for Aggregates (alias).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 9: Rename Columns for Aggregates (alias)")
    spark = get_spark("rename-aggregates")
    df = spark.createDataFrame([("A", 10), ("A", 20)], ["item", "qty"])
    df.groupBy("item").agg(F.sum("qty").alias("total_qty")).show()
    stop_spark(spark)


def example_rename_columns_for_aggregates_select():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 10: Rename Columns for Aggregates (select).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 10: Rename Columns for Aggregates (select)")
    spark = get_spark("rename-aggregates-select")
    df = spark.createDataFrame([("A", 10), ("A", 20)], ["item", "qty"])
    agg_df = df.groupBy("item").agg(F.avg("qty").alias("avg_qty"))
    agg_df.select(F.col("item").alias("sku"), "avg_qty").show()
    stop_spark(spark)


def example_rename_column_by_index():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 11: Rename Column by Index.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 11: Rename Column by Index")
    spark = get_spark("rename-by-index")
    df = spark.createDataFrame([(1, "A", 100)], ["c0", "c1", "c2"])
    new_cols = ["id", "grade", "score"]
    df.toDF(*new_cols).show()
    stop_spark(spark)


def example_rename_column_by_index_partial():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 12: Rename Column by Index (partial).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 12: Rename Column by Index (partial)")
    spark = get_spark("rename-by-index-partial")
    df = spark.createDataFrame([(1, "A", 100)], ["c0", "c1", "c2"])
    cols = df.columns
    cols[1] = "letter"
    df.toDF(*cols).show()
    stop_spark(spark)


def main():
    example_add_constant_column()
    example_add_constant_column_expr()
    example_add_new_column()
    example_add_new_column_with_when()
    example_add_multiple_columns_chain()
    example_add_multiple_columns_selectexpr()
    example_change_column_names()
    example_change_column_names_rename()
    example_rename_columns_for_aggregates()
    example_rename_columns_for_aggregates_select()
    example_rename_column_by_index()
    example_rename_column_by_index_partial()


if __name__ == "__main__":
    main()
