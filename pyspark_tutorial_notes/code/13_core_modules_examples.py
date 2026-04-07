"""PySpark step-by-step notes for this program.

Steps used in this program:
1. Examples 1-6 start or reuse a SparkSession.
2. Sample data is created in-memory for Core, SQL, and MLlib demos.
3. Results are printed with show() or print().
4. SparkSession is stopped to release resources.
5. Examples 7-8 are streaming templates and only print instructions by default.
"""

from pyspark.sql import functions as F
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans

from _spark_util import get_spark, stop_spark, print_title


def example_pyspark_core_rdd_map_filter():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: PySpark Core (RDD map/filter).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: PySpark Core (RDD map/filter)")
    spark = get_spark("core-rdd-map-filter")
    rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
    result = rdd.map(lambda x: x * 2).filter(lambda x: x > 5).collect()
    print("Result:", result)
    stop_spark(spark)


def example_pyspark_core_rdd_reduce():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: PySpark Core (RDD reduce).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: PySpark Core (RDD reduce)")
    spark = get_spark("core-rdd-reduce")
    rdd = spark.sparkContext.parallelize([1, 2, 3, 4])
    print("Sum:", rdd.reduce(lambda a, b: a + b))
    stop_spark(spark)


def example_pyspark_sql_temp_view():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: PySpark SQL (Temp View + SQL).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: PySpark SQL (Temp View + SQL)")
    spark = get_spark("sql-temp-view")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df.createOrReplaceTempView("items")
    spark.sql("SELECT item, qty FROM items WHERE qty >= 15").show()
    stop_spark(spark)


def example_pyspark_sql_dataframe_ops():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: PySpark SQL (DataFrame API).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: PySpark SQL (DataFrame API)")
    spark = get_spark("sql-dataframe-api")
    df = spark.createDataFrame([("A", 10), ("A", 12), ("B", 5)], ["item", "qty"])
    df.groupBy("item").agg(F.sum("qty").alias("total_qty")).show()
    stop_spark(spark)


def example_pyspark_mllib_logistic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: PySpark MLlib (LogisticRegression).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: PySpark MLlib (LogisticRegression)")
    spark = get_spark("mllib-logistic")
    df = spark.createDataFrame(
        [(0, 0.1, 1.0), (0, 0.2, 0.9), (1, 1.2, 0.3), (1, 1.1, 0.4)],
        ["label", "f1", "f2"],
    )
    assembler = VectorAssembler(inputCols=["f1", "f2"], outputCol="features")
    data = assembler.transform(df)
    model = LogisticRegression(featuresCol="features", labelCol="label").fit(data)
    model.transform(data).select("label", "prediction").show()
    stop_spark(spark)


def example_pyspark_mllib_kmeans():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: PySpark MLlib (KMeans).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: PySpark MLlib (KMeans)")
    spark = get_spark("mllib-kmeans")
    df = spark.createDataFrame([(0.1, 0.2), (0.2, 0.1), (9.0, 9.1)], ["f1", "f2"])
    assembler = VectorAssembler(inputCols=["f1", "f2"], outputCol="features")
    data = assembler.transform(df)
    model = KMeans(k=2, seed=1).fit(data)
    model.transform(data).select("f1", "f2", "prediction").show()
    stop_spark(spark)


def example_pyspark_streaming_socket_wordcount():
    """Steps:
    1. Print instructions for running a streaming word count.
    2. Provide commented code that starts a StreamingContext.
    3. Explain that the streaming job is not executed by default.
    """
    print_title("Example 7: PySpark Streaming (socket word count)")
    print("This example is not executed by default to avoid a long-running job.")
    print(
        "Use `nc -lk 9999` in another terminal, then run this function manually."
    )
    # from pyspark import SparkContext
    # from pyspark.streaming import StreamingContext
    #
    # sc = SparkContext.getOrCreate()
    # ssc = StreamingContext(sc, 5)
    # lines = ssc.socketTextStream("localhost", 9999)
    # words = lines.flatMap(lambda line: line.split())
    # pairs = words.map(lambda w: (w, 1))
    # counts = pairs.reduceByKey(lambda a, b: a + b)
    # counts.pprint()
    # ssc.start()
    # ssc.awaitTermination()


def example_pyspark_streaming_window():
    """Steps:
    1. Print instructions for running a windowed streaming count.
    2. Provide commented code for reduceByKeyAndWindow.
    3. Explain that the streaming job is not executed by default.
    """
    print_title("Example 8: PySpark Streaming (windowed counts)")
    print("This example is not executed by default to avoid a long-running job.")
    # from pyspark import SparkContext
    # from pyspark.streaming import StreamingContext
    #
    # sc = SparkContext.getOrCreate()
    # ssc = StreamingContext(sc, 5)
    # lines = ssc.socketTextStream("localhost", 9999)
    # words = lines.flatMap(lambda line: line.split())
    # pairs = words.map(lambda w: (w, 1))
    # windowed = pairs.reduceByKeyAndWindow(lambda a, b: a + b, 30, 10)
    # windowed.pprint()
    # ssc.start()
    # ssc.awaitTermination()


def main():
    example_pyspark_core_rdd_map_filter()
    example_pyspark_core_rdd_reduce()
    example_pyspark_sql_temp_view()
    example_pyspark_sql_dataframe_ops()
    example_pyspark_mllib_logistic()
    example_pyspark_mllib_kmeans()
    example_pyspark_streaming_socket_wordcount()
    example_pyspark_streaming_window()


if __name__ == "__main__":
    main()
