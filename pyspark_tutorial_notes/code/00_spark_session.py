"""PySpark step-by-step notes for this program.

Steps used in this program:
1. Example 1 reads the installed PySpark version without starting Spark.
2. The remaining examples start or reuse a SparkSession.
3. Sample data is created in-memory and processed.
4. Results are printed with show() or print().
5. SparkSession is stopped to release resources.
"""

from pyspark.sql import SparkSession
import pyspark

from _spark_util import get_spark, stop_spark, print_title


def example_version_check_with_pyspark():
    """Steps:
    1. Read the installed PySpark version from the library.
    2. Print the version to confirm the client package.
    """
    print_title("Example 1: Check PySpark Version (pyspark.__version__)")
    print("PySpark version:", pyspark.__version__)


def example_version_check_with_spark_session():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Check Spark Version (spark.version).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Check Spark Version (spark.version)")
    spark = get_spark("version-check")
    print("Spark version:", spark.version)
    spark.range(3).show()
    stop_spark(spark)


def example_create_session_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Basic SparkSession + DataFrame.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Basic SparkSession + DataFrame")
    spark = get_spark("basic-session")
    df = spark.createDataFrame(
        [("Alice", 34), ("Bob", 45), ("Cathy", 29)], ["name", "age"]
    )
    df.show()
    stop_spark(spark)


def example_create_session_with_config():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: SparkSession with Custom Config.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: SparkSession with Custom Config")
    spark = (
        SparkSession.builder.appName("custom-config")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.executor.memory", "1g")
        .getOrCreate()
    )
    print("Shuffle partitions:", spark.conf.get("spark.sql.shuffle.partitions"))
    spark.range(5).show()
    stop_spark(spark)


def example_use_spark_context_parallelize():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: SparkContext + RDD (parallelize).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: SparkContext + RDD (parallelize)")
    spark = get_spark("sc-parallelize")
    rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
    print("RDD sum:", rdd.sum())
    stop_spark(spark)


def main():
    example_version_check_with_pyspark()
    example_version_check_with_spark_session()
    example_create_session_basic()
    example_create_session_with_config()
    example_use_spark_context_parallelize()


if __name__ == "__main__":
    main()
