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


def _sample_df(spark):
    return spark.createDataFrame(
        [
            (1, "good", 10.0),
            (2, "bad", None),
            (3, None, 12.5),
            (4, "good", None),
            (5, None, None),
        ],
        ["id", "status", "value"],
    )


def example_drop_rows_by_value():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Drop Rows by Value (filter).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Drop Rows by Value (filter)")
    spark = get_spark("drop-rows-by-value")
    df = _sample_df(spark)
    df.filter(F.col("status") != "bad").show()
    stop_spark(spark)


def example_drop_rows_by_value_in():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Drop Rows by Value (isin).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Drop Rows by Value (isin)")
    spark = get_spark("drop-rows-by-value-in")
    df = _sample_df(spark)
    df.filter(~F.col("status").isin(["bad", "unknown"])).show()
    stop_spark(spark)


def example_drop_null_rows_all():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Drop NULL/None Rows (dropna all).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Drop NULL/None Rows (dropna all)")
    spark = get_spark("drop-null-rows-all")
    df = _sample_df(spark)
    df.dropna().show()
    stop_spark(spark)


def example_drop_null_rows_subset():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Drop NULL/None Rows (subset).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Drop NULL/None Rows (subset)")
    spark = get_spark("drop-null-rows-subset")
    df = _sample_df(spark)
    df.dropna(subset=["status"]).show()
    stop_spark(spark)


def example_filter_null_columns():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Filter NULL Columns (show rows with NULL).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Filter NULL Columns (show rows with NULL)")
    spark = get_spark("filter-null-columns")
    df = _sample_df(spark)
    df.filter(F.col("value").isNull()).show()
    stop_spark(spark)


def example_use_is_not_null():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Use isNotNull.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Use isNotNull")
    spark = get_spark("is-not-null")
    df = _sample_df(spark)
    df.filter(F.col("status").isNotNull()).show()
    stop_spark(spark)


def example_clean_data_fillna():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: Clean Data (fillna).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: Clean Data (fillna)")
    spark = get_spark("clean-fillna")
    df = _sample_df(spark)
    df.fillna({"status": "missing", "value": 0.0}).show()
    stop_spark(spark)


def example_clean_using_dropna():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 8: Clean Data Using dropna with threshold.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 8: Clean Data Using dropna with threshold")
    spark = get_spark("clean-dropna-thresh")
    df = _sample_df(spark)
    df.dropna(thresh=2).show()
    stop_spark(spark)


def example_drop_columns_all_nulls():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 9: Drop Columns with All NULLs.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 9: Drop Columns with All NULLs")
    spark = get_spark("drop-columns-all-nulls")
    df = spark.createDataFrame(
        [(1, None, "A"), (2, None, "B")], ["id", "all_null", "grade"]
    )
    counts = df.select([F.count(F.col(c)).alias(c) for c in df.columns]).collect()[0]
    cols_to_keep = [c for c in df.columns if counts[c] > 0]
    df.select(cols_to_keep).show()
    stop_spark(spark)


def example_drop_columns_all_nulls_with_expr():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 10: Drop Columns with All NULLs (expr).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 10: Drop Columns with All NULLs (expr)")
    spark = get_spark("drop-columns-all-nulls-expr")
    df = spark.createDataFrame(
        [(1, None, "A"), (2, None, "B")], ["id", "all_null", "grade"]
    )
    non_null_counts = df.agg(
        *[F.count(F.col(c)).alias(c) for c in df.columns]
    ).collect()[0]
    keep = [c for c in df.columns if non_null_counts[c] > 0]
    df.select(*keep).show()
    stop_spark(spark)


def main():
    example_drop_rows_by_value()
    example_drop_rows_by_value_in()
    example_drop_null_rows_all()
    example_drop_null_rows_subset()
    example_filter_null_columns()
    example_use_is_not_null()
    example_clean_data_fillna()
    example_clean_using_dropna()
    example_drop_columns_all_nulls()
    example_drop_columns_all_nulls_with_expr()


if __name__ == "__main__":
    main()
