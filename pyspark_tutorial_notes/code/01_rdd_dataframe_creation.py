"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from collections import namedtuple

from pyspark.sql import Row
from pyspark.sql import types as T

from _spark_util import get_spark, stop_spark, print_title


def example_rdd_from_list():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Create RDD from List.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Create RDD from List")
    spark = get_spark("rdd-from-list")
    rdd = spark.sparkContext.parallelize([("a", 1), ("b", 2), ("c", 3)])
    print("RDD count:", rdd.count())
    print("RDD collect:", rdd.collect())
    stop_spark(spark)


def example_rdd_from_range_with_partitions():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Create RDD from Range with Partitions.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Create RDD from Range with Partitions")
    spark = get_spark("rdd-from-range")
    rdd = spark.sparkContext.parallelize(range(10), 3)
    print("RDD partitions:", rdd.getNumPartitions())
    print("RDD sum:", rdd.sum())
    stop_spark(spark)


def example_df_from_lists_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: DataFrame from Multiple Lists (Tuples).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: DataFrame from Multiple Lists (Tuples)")
    spark = get_spark("df-from-lists-basic")
    data = [("Alice", 34), ("Bob", 45), ("Cathy", 29)]
    df = spark.createDataFrame(data, ["name", "age"])
    df.show()
    stop_spark(spark)


def example_df_from_lists_with_schema():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: DataFrame from Lists with Custom Schema.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: DataFrame from Lists with Custom Schema")
    spark = get_spark("df-from-lists-schema")
    data = [("Dan", 1000.0), ("Eva", 1200.5)]
    schema = T.StructType(
        [
            T.StructField("name", T.StringType(), nullable=False),
            T.StructField("salary", T.DoubleType(), nullable=True),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)
    df.show()
    stop_spark(spark)


def example_df_from_dicts_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: DataFrame from Dictionary List.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: DataFrame from Dictionary List")
    spark = get_spark("df-from-dicts")
    data = [
        {"id": 1, "city": "Mumbai"},
        {"id": 2, "city": "Pune"},
        {"id": 3, "city": "Delhi"},
    ]
    df = spark.createDataFrame(data)
    df.show()
    stop_spark(spark)


def example_df_from_dicts_with_schema():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: DataFrame from Dicts with Explicit Schema.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: DataFrame from Dicts with Explicit Schema")
    spark = get_spark("df-from-dicts-schema")
    data = [{"id": "1", "score": "88"}, {"id": "2", "score": "92"}]
    schema = T.StructType(
        [
            T.StructField("id", T.IntegerType(), True),
            T.StructField("score", T.IntegerType(), True),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)
    df.show()
    stop_spark(spark)


def example_df_from_row_objects():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: DataFrame from Row Objects.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: DataFrame from Row Objects")
    spark = get_spark("df-from-rows")
    rows = [Row(name="Asha", dept="IT"), Row(name="Ravi", dept="HR")]
    df = spark.createDataFrame(rows)
    df.show()
    stop_spark(spark)


def example_df_from_namedtuple():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 8: DataFrame from NamedTuple.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 8: DataFrame from NamedTuple")
    spark = get_spark("df-from-namedtuple")
    Person = namedtuple("Person", ["name", "age"])
    data = [Person("Isha", 28), Person("Jay", 31)]
    df = spark.createDataFrame(data)
    df.show()
    stop_spark(spark)


def example_apply_custom_schema_structtype():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 9: Apply Custom Schema (StructType).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 9: Apply Custom Schema (StructType)")
    spark = get_spark("custom-schema-structtype")
    data = [("k001", "Keyboard", 10), ("m002", "Mouse", 25)]
    schema = T.StructType(
        [
            T.StructField("sku", T.StringType(), nullable=False),
            T.StructField("item", T.StringType(), nullable=False),
            T.StructField("qty", T.IntegerType(), nullable=False),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)
    df.printSchema()
    df.show()
    stop_spark(spark)


def example_apply_custom_schema_with_nullable():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 10: Custom Schema with Nullable Fields.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 10: Custom Schema with Nullable Fields")
    spark = get_spark("custom-schema-nullable")
    data = [("u1", None), ("u2", "active")]
    schema = T.StructType(
        [
            T.StructField("user_id", T.StringType(), nullable=False),
            T.StructField("status", T.StringType(), nullable=True),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)
    df.show()
    stop_spark(spark)


def example_convert_df_to_rdd():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 11: Convert DataFrame to RDD.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 11: Convert DataFrame to RDD")
    spark = get_spark("df-to-rdd")
    df = spark.createDataFrame([("X", 1), ("Y", 2)], ["letter", "num"])
    rdd = df.rdd.map(lambda row: (row["letter"], row["num"] * 10))
    print("RDD collect:", rdd.collect())
    stop_spark(spark)


def example_convert_rdd_to_df():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 12: Convert RDD to DataFrame.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 12: Convert RDD to DataFrame")
    spark = get_spark("rdd-to-df")
    rdd = spark.sparkContext.parallelize([(1, "A"), (2, "B")])
    df = rdd.toDF(["id", "grade"])
    df.show()
    stop_spark(spark)


def main():
    example_rdd_from_list()
    example_rdd_from_range_with_partitions()
    example_df_from_lists_basic()
    example_df_from_lists_with_schema()
    example_df_from_dicts_basic()
    example_df_from_dicts_with_schema()
    example_df_from_row_objects()
    example_df_from_namedtuple()
    example_apply_custom_schema_structtype()
    example_apply_custom_schema_with_nullable()
    example_convert_df_to_rdd()
    example_convert_rdd_to_df()


if __name__ == "__main__":
    main()
