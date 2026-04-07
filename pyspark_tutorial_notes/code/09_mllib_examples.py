"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression

from _spark_util import get_spark, stop_spark, print_title


def example_logistic_regression_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: LogisticRegression (basic).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: LogisticRegression (basic)")
    spark = get_spark("logreg-basic")
    df = spark.createDataFrame(
        [
            (0, 0.1, 1.0),
            (0, 0.2, 0.9),
            (1, 1.2, 0.3),
            (1, 1.1, 0.4),
        ],
        ["label", "f1", "f2"],
    )
    assembler = VectorAssembler(inputCols=["f1", "f2"], outputCol="features")
    data = assembler.transform(df)
    lr = LogisticRegression(featuresCol="features", labelCol="label")
    model = lr.fit(data)
    model.transform(data).select("label", "prediction", "probability").show()
    stop_spark(spark)


def example_logistic_regression_with_pipeline():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: LogisticRegression with Pipeline + StringIndexer.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: LogisticRegression with Pipeline + StringIndexer")
    spark = get_spark("logreg-pipeline")
    df = spark.createDataFrame(
        [
            ("low", 0.1, 0),
            ("low", 0.2, 0),
            ("high", 1.1, 1),
            ("high", 1.3, 1),
        ],
        ["level", "value", "label"],
    )
    indexer = StringIndexer(inputCol="level", outputCol="level_idx")
    assembler = VectorAssembler(inputCols=["level_idx", "value"], outputCol="features")
    lr = LogisticRegression(featuresCol="features", labelCol="label")
    pipeline = Pipeline(stages=[indexer, assembler, lr])
    model = pipeline.fit(df)
    model.transform(df).select("level", "value", "label", "prediction").show()
    stop_spark(spark)


def example_linear_regression_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: LinearRegression (basic).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: LinearRegression (basic)")
    spark = get_spark("linreg-basic")
    df = spark.createDataFrame(
        [
            (10.0, 1.0, 1.1),
            (12.0, 2.0, 1.9),
            (14.0, 3.0, 3.2),
            (16.0, 4.0, 3.8),
        ],
        ["label", "f1", "f2"],
    )
    assembler = VectorAssembler(inputCols=["f1", "f2"], outputCol="features")
    data = assembler.transform(df)
    lr = LinearRegression(featuresCol="features", labelCol="label")
    model = lr.fit(data)
    model.transform(data).select("label", "prediction").show()
    stop_spark(spark)


def example_linear_regression_with_eval():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: LinearRegression with Train/Test + Evaluator.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: LinearRegression with Train/Test + Evaluator")
    spark = get_spark("linreg-eval")
    df = spark.createDataFrame(
        [
            (10.0, 1.0),
            (12.0, 2.0),
            (14.0, 3.0),
            (16.0, 4.0),
            (18.0, 5.0),
            (20.0, 6.0),
        ],
        ["label", "f1"],
    )
    assembler = VectorAssembler(inputCols=["f1"], outputCol="features")
    data = assembler.transform(df)
    train, test = data.randomSplit([0.7, 0.3], seed=42)
    lr = LinearRegression(featuresCol="features", labelCol="label")
    model = lr.fit(train)
    predictions = model.transform(test)
    evaluator = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="rmse")
    print("RMSE:", evaluator.evaluate(predictions))
    stop_spark(spark)


def example_kmeans_basic():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: KMeans (basic).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: KMeans (basic)")
    spark = get_spark("kmeans-basic")
    df = spark.createDataFrame(
        [(0.1, 0.2), (0.2, 0.1), (9.0, 9.1), (9.2, 9.0)],
        ["f1", "f2"],
    )
    assembler = VectorAssembler(inputCols=["f1", "f2"], outputCol="features")
    data = assembler.transform(df)
    kmeans = KMeans(k=2, seed=1)
    model = kmeans.fit(data)
    model.transform(data).select("f1", "f2", "prediction").show()
    stop_spark(spark)


def example_kmeans_with_pipeline():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: KMeans with Pipeline.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: KMeans with Pipeline")
    spark = get_spark("kmeans-pipeline")
    df = spark.createDataFrame(
        [(0.1, 0.2), (0.2, 0.1), (3.0, 3.1), (3.2, 3.0), (9.0, 9.1), (9.2, 9.0)],
        ["f1", "f2"],
    )
    assembler = VectorAssembler(inputCols=["f1", "f2"], outputCol="features")
    kmeans = KMeans(k=3, seed=2)
    pipeline = Pipeline(stages=[assembler, kmeans])
    model = pipeline.fit(df)
    model.transform(df).select("f1", "f2", "prediction").show()
    stop_spark(spark)


def example_logistic_regression_evaluator():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: LogisticRegression with Evaluator.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: LogisticRegression with Evaluator")
    spark = get_spark("logreg-eval")
    df = spark.createDataFrame(
        [
            (0, 0.1, 1.0),
            (0, 0.2, 0.9),
            (1, 1.2, 0.3),
            (1, 1.1, 0.4),
            (1, 1.3, 0.2),
        ],
        ["label", "f1", "f2"],
    )
    assembler = VectorAssembler(inputCols=["f1", "f2"], outputCol="features")
    data = assembler.transform(df)
    train, test = data.randomSplit([0.7, 0.3], seed=7)
    lr = LogisticRegression(featuresCol="features", labelCol="label")
    model = lr.fit(train)
    predictions = model.transform(test)
    evaluator = BinaryClassificationEvaluator(labelCol="label")
    print("AUC:", evaluator.evaluate(predictions))
    stop_spark(spark)


def main():
    example_logistic_regression_basic()
    example_logistic_regression_with_pipeline()
    example_linear_regression_basic()
    example_linear_regression_with_eval()
    example_kmeans_basic()
    example_kmeans_with_pipeline()
    example_logistic_regression_evaluator()


if __name__ == "__main__":
    main()
