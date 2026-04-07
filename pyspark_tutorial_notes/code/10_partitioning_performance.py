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


def example_partitioning_repartition():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Partitioning Data (repartition).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Partitioning Data (repartition)")
    spark = get_spark("partitioning-repartition")
    df = spark.range(0, 20)
    print("Initial partitions:", df.rdd.getNumPartitions())
    df2 = df.repartition(4)
    print("After repartition(4):", df2.rdd.getNumPartitions())
    stop_spark(spark)


def example_partitioning_by_column():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Partitioning Data by Column.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Partitioning Data by Column")
    spark = get_spark("partitioning-by-column")
    df = spark.createDataFrame(
        [("north", 10), ("south", 12), ("north", 14)], ["region", "value"]
    )
    df2 = df.repartition(2, "region")
    print("Partitions after repartition by region:", df2.rdd.getNumPartitions())
    stop_spark(spark)


def example_show_rdd_partitions():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Show RDD Partitions.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Show RDD Partitions")
    spark = get_spark("show-rdd-partitions")
    rdd = spark.sparkContext.parallelize(range(10), 3)
    print("RDD partitions:", rdd.getNumPartitions())
    print("Partition sizes:", rdd.glom().map(len).collect())
    stop_spark(spark)


def example_coalesce_partitions():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Reduce Partitions (coalesce).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Reduce Partitions (coalesce)")
    spark = get_spark("coalesce-partitions")
    df = spark.range(0, 100).repartition(5)
    print("Before coalesce:", df.rdd.getNumPartitions())
    df2 = df.coalesce(2)
    print("After coalesce:", df2.rdd.getNumPartitions())
    stop_spark(spark)


def example_cache_and_count():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Cache for Performance.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Cache for Performance")
    spark = get_spark("cache-performance")
    df = spark.range(0, 100000).withColumn("value", F.col("id") * 2)
    df.cache()
    print("Count 1:", df.count())
    print("Count 2:", df.count())
    stop_spark(spark)


def main():
    example_partitioning_repartition()
    example_partitioning_by_column()
    example_show_rdd_partitions()
    example_coalesce_partitions()
    example_cache_and_count()


if __name__ == "__main__":
    main()
