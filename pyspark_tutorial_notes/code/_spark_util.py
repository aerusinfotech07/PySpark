from pyspark.sql import SparkSession


def get_spark(app_name="PySparkExamples"):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def stop_spark(spark):
    spark.stop()


def print_title(title):
    line = "=" * 80
    print("\n" + line)
    print(title)
    print(line)
