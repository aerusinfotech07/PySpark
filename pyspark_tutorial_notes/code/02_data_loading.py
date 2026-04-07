"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

import json
import os
import tempfile

from pyspark.sql import types as T

from _spark_util import get_spark, stop_spark, print_title


def _make_temp_dir():
    return tempfile.mkdtemp(prefix="pyspark_io_")


def example_read_csv_with_header():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Read CSV with Header + inferSchema.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Read CSV with Header + inferSchema")
    spark = get_spark("read-csv-header")
    df = spark.createDataFrame([("Alice", 34), ("Bob", 45)], ["name", "age"])
    tmp_dir = _make_temp_dir()
    csv_path = os.path.join(tmp_dir, "people_csv")
    df.write.mode("overwrite").option("header", True).csv(csv_path)

    read_df = (
        spark.read.option("header", True).option("inferSchema", True).csv(csv_path)
    )
    read_df.show()
    stop_spark(spark)


def example_read_csv_with_schema():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Read CSV with Custom Schema.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Read CSV with Custom Schema")
    spark = get_spark("read-csv-schema")
    df = spark.createDataFrame([("A101", "12.5"), ("B205", "9.0")], ["sku", "price"])
    tmp_dir = _make_temp_dir()
    csv_path = os.path.join(tmp_dir, "prices_csv")
    df.write.mode("overwrite").option("header", True).csv(csv_path)

    schema = T.StructType(
        [
            T.StructField("sku", T.StringType(), True),
            T.StructField("price", T.DoubleType(), True),
        ]
    )
    read_df = spark.read.option("header", True).schema(schema).csv(csv_path)
    read_df.show()
    stop_spark(spark)


def example_read_json_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Read JSON (one JSON per line).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Read JSON (one JSON per line)")
    spark = get_spark("read-json-basic")
    tmp_dir = _make_temp_dir()
    json_path = os.path.join(tmp_dir, "events.json")
    records = [{"id": 1, "event": "open"}, {"id": 2, "event": "click"}]
    with open(json_path, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")

    df = spark.read.json(json_path)
    df.show()
    stop_spark(spark)


def example_read_json_multiline():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Read JSON (multiLine).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Read JSON (multiLine)")
    spark = get_spark("read-json-multiline")
    tmp_dir = _make_temp_dir()
    json_path = os.path.join(tmp_dir, "people.json")
    data = [{"name": "Nina", "age": 33}, {"name": "Omar", "age": 41}]
    with open(json_path, "w", encoding="utf-8") as f:
        f.write(json.dumps(data))

    df = spark.read.option("multiLine", True).json(json_path)
    df.show()
    stop_spark(spark)


def example_read_parquet_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Read Parquet.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Read Parquet")
    spark = get_spark("read-parquet-basic")
    df = spark.createDataFrame([("AA", 10), ("BB", 20)], ["code", "qty"])
    tmp_dir = _make_temp_dir()
    pq_path = os.path.join(tmp_dir, "items_parquet")
    df.write.mode("overwrite").parquet(pq_path)

    read_df = spark.read.parquet(pq_path)
    read_df.show()
    stop_spark(spark)


def example_read_parquet_partitioned():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Read Partitioned Parquet.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Read Partitioned Parquet")
    spark = get_spark("read-parquet-partitioned")
    df = spark.createDataFrame(
        [("north", "A", 100), ("south", "B", 150), ("north", "C", 200)],
        ["region", "sku", "sales"],
    )
    tmp_dir = _make_temp_dir()
    pq_path = os.path.join(tmp_dir, "sales_parquet")
    df.write.mode("overwrite").partitionBy("region").parquet(pq_path)

    read_df = spark.read.parquet(pq_path)
    read_df.show()
    stop_spark(spark)


def main():
    example_read_csv_with_header()
    example_read_csv_with_schema()
    example_read_json_basic()
    example_read_json_multiline()
    example_read_parquet_basic()
    example_read_parquet_partitioned()


if __name__ == "__main__":
    main()
