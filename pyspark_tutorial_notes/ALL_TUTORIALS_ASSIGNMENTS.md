PySpark Tutorials and Assignments
==================================

Tutorial Notes
----------------

**PySpark Tutorial Notes**

PySpark is the Python API for Apache Spark, designed for big data processing and analytics. It lets Python developers use Spark's distributed computing to process large datasets across clusters. It is widely used for data analysis, machine learning, and real-time processing.

Use cases image placeholder: `use_cases_of_pyspark.webp` (not included here).

**Introduction to PySpark | Distributed Computing with Apache Spark**

As data grows rapidly from sources like social media and e‑commerce, traditional systems fall short. Distributed computing, with tools like Apache Spark and PySpark, enables fast, scalable data processing. This section covers the basics, key features, and a hands‑on PySpark example.

**What Is Distributed Computing?**
Distributed computing is a model where large computational tasks are divided and executed across multiple machines (nodes) working in parallel. Think of it as breaking a huge job into smaller parts and assigning each part to a different worker. Key features include:
- Speed: Multiple nodes work simultaneously.
- Scalability: Add more nodes to handle more data.
- Fault tolerance: If one node fails, others continue.

**What Is Apache Spark?**
Apache Spark is an open‑source distributed computing engine developed by the Apache Software Foundation. It is designed to process large datasets quickly and efficiently across a cluster of machines. Key features include:
- High Performance: Much faster than Hadoop, thanks to in‑memory computing.
- Multi‑language Support: Works with Python, Scala, Java, and R.
- All‑in‑One Engine: Handles batch, streaming, ML, and graph processing.
- Easy to Use: Offers simple, high‑level APIs built on the MapReduce model.

**What Is PySpark?**
PySpark is the Python API for Apache Spark, allowing Python developers to use the full power of Spark’s distributed computing framework with familiar Python syntax. It bridges the gap between Python’s ease of use and Spark’s processing power. Key features include:
- Python‑Friendly: Build Spark applications using pure Python, great for data scientists and engineers.
- Handles Big Data: Efficiently process huge datasets across multiple machines.
- Rich Libraries: Includes modules for SQL (`pyspark.sql`), machine learning (`pyspark.ml`), and streaming (`pyspark.streaming`).
- DataFrame & SQL API: Work with structured data using powerful, SQL‑like operations.

**PySpark Modules**
PySpark is built in a modular way, offering specialized libraries for different data processing tasks:

| Module | Description |
| --- | --- |
| `pyspark.sql` | Work with structured data using DataFrames and SQL queries |
| `pyspark.ml` | Build machine learning pipelines (classification, regression, clustering, etc.) |
| `pyspark.streaming` | Process real‑time data streams (e.g., Twitter feed, logs) |
| `pyspark.graphx` | Handle graph computations and social network analysis (Scala/Java primarily) |

**How PySpark Works**
When you run a PySpark application, it follows a structured workflow to process large datasets efficiently across a distributed cluster:
- Driver Program: Your Python script that initiates and controls the Spark job.
- SparkContext: Connects the driver to the Spark cluster and manages job configuration.
- RDDs/DataFrames: Data structures that are distributed and processed in parallel.
- Cluster Manager: Schedules and allocates resources to worker nodes (e.g., YARN, Mesos, Kubernetes).
- Executor Nodes: Run the actual tasks in parallel and return results to the driver.

**Basic Example: Word Count with PySpark**
Here’s a simple PySpark example that reads a text line and counts the frequency of each word:

```python
from pyspark import SparkContext

sc = SparkContext("local", "WordCount")
txt = "Python PySpark makes big data processing fast and easy with Python PySpark"
rdd = sc.parallelize([txt])

counts = rdd.flatMap(lambda x: x.split()) \
            .map(lambda word: (word, 1)) \
            .reduceByKey(lambda a, b: a + b)

print(counts.collect())
sc.stop()
```


```
[('PySpark', 1), ('makes', 1), ('big', 1), ('data', 1), ('processing', 1), ('fast', 1), ('and', 1), ('easy', 1), ('with', 1), ('Python', 1)]
```

Explanation:
- `sc.parallelize()` creates an RDD from the text.
- `flatMap()` splits lines into words, `map()` creates `(word, 1)` pairs, and `reduceByKey()` adds up word counts.
- `collect()` gathers the final word count output from all Spark worker nodes to the driver.
- `sc.stop()` stops the SparkContext to free up system resources.

**Important Facts to Know**
- Distributed Computing: PySpark runs computations in parallel across a cluster, enabling fast data processing.
- Fault Tolerance: Spark recovers lost data using lineage information in resilient distributed datasets (RDDs).
- Lazy Evaluation: Transformations are not executed until an action is called, which allows query optimization.

**What Is PySpark Used For?**
- Perform batch and real-time processing on large datasets.
- Execute SQL queries on distributed data.
- Run scalable machine learning models.
- Stream real-time data from sources like Kafka or TCP sockets.
- Process graph data using GraphFrames.

**Why Learn PySpark?**
- Enables efficient processing of petabyte-scale datasets.
- Integrates seamlessly with the Python ecosystem (pandas, NumPy, scikit-learn).
- Offers unified APIs for batch, streaming, SQL, ML, and graph processing.
- Runs on Hadoop, Kubernetes, Mesos, or standalone clusters.
- Powering companies like Walmart, Trivago, and many more.

**PySpark Basics**
- Introduction to PySpark: See `code/00_spark_session.py` for SparkSession basics.
- Installing PySpark in Jupyter Notebook: `pip install pyspark`, then use a notebook cell with `import pyspark`.
- Installing PySpark in Kaggle: Use `!pip install pyspark` in a Kaggle notebook environment.
- Checking PySpark Version: `pyspark.__version__` and `spark.version` (examples in `code/00_spark_session.py`).
- Working with PySpark: Create a SparkSession and build DataFrames (examples in `code/00_spark_session.py`).

**Working with PySpark (RDDs and DataFrames)**
- Creating RDDs and DataFrames: Multiple creation styles, custom schemas, and RDD<->DataFrame conversion in `code/01_rdd_dataframe_creation.py`.
- Create a DataFrame from multiple lists: `code/01_rdd_dataframe_creation.py`.
- Create a DataFrame from dictionary: `code/01_rdd_dataframe_creation.py`.
- Create a DataFrame using custom row objects: `code/01_rdd_dataframe_creation.py`.
- Apply custom schema: `code/01_rdd_dataframe_creation.py`.
- Convert between RDDs and DataFrames: `code/01_rdd_dataframe_creation.py`.
- Load data from external sources (CSV, JSON, Parquet): Examples in `code/02_data_loading.py`.

**Data Operations**
- Basic Transformations: joins, filters, mappings, and join types in `code/03_basic_transformations_joins.py`.
- Join Types: inner, left, right, full, leftsemi, leftanti in `code/03_basic_transformations_joins.py`.
- Join on Multiple Columns: `code/03_basic_transformations_joins.py`.
- Column Operations: add, rename, and modify columns in `code/04_column_operations.py`.
- Add Constant Column: `code/04_column_operations.py`.
- Add New Column: `code/04_column_operations.py`.
- Add Multiple Columns: `code/04_column_operations.py`.
- Change Column Names: `code/04_column_operations.py`.
- Rename Columns for Aggregates: `code/04_column_operations.py`.
- Rename Column by Index: `code/04_column_operations.py`.
- Data Cleaning and Null Handling: drop, filter, and fill nulls in `code/05_data_cleaning_nulls.py`.
- Drop Rows by Value: `code/05_data_cleaning_nulls.py`.
- Drop NULL/None Rows: `code/05_data_cleaning_nulls.py`.
- Filter NULL Columns: `code/05_data_cleaning_nulls.py`.
- Use isNotNull: `code/05_data_cleaning_nulls.py`.
- Clean Data: `code/05_data_cleaning_nulls.py`.
- Clean Using dropna(): `code/05_data_cleaning_nulls.py`.
- Drop Columns with All Nulls: `code/05_data_cleaning_nulls.py`.
- Transformations and String/Array Ops: split, union, pivot, and full content display in `code/06_string_array_ops.py`.
- String to Array: `code/06_string_array_ops.py`.
- Union and UnionAll: `code/06_string_array_ops.py`.
- Pivot Function: `code/06_string_array_ops.py`.
- Add Column from Other Columns: `code/06_string_array_ops.py`.
- Show Full Column Content: `code/06_string_array_ops.py`.
- Filtering and Selection: where filters, groupBy filters, distinct counts, and row selection in `code/07_filtering_selection.py`.
- Where Filter: `code/07_filtering_selection.py`.
- GroupBy and Filter: `code/07_filtering_selection.py`.
- Count Distinct: `code/07_filtering_selection.py`.
- Show Distinct Column Values: `code/07_filtering_selection.py`.
- Select Columns by Type: `code/07_filtering_selection.py`.
- Get Specific Row: `code/07_filtering_selection.py`.
- Sorting and Ordering: sort, orderBy, and within-group ranking in `code/08_sorting_ordering.py`.
- Sort Within Groups: `code/08_sorting_ordering.py`.
- orderBy() and sort(): `code/08_sorting_ordering.py`.
- Sort Columns Asc/Desc: `code/08_sorting_ordering.py`.

**Machine Learning with PySpark (MLlib)**
- Introduction to MLlib and models: Logistic Regression, Linear Regression, KMeans, and evaluators in `code/09_mllib_examples.py`.
- LogisticRegression with MLlib: `code/09_mllib_examples.py`.
- Linear Regression with MLlib: `code/09_mllib_examples.py`.
- Clustering (KMeans): `code/09_mllib_examples.py`.

**Advanced PySpark Techniques**
- Partitioning and Performance Optimization: repartition, coalesce, cache, and partition inspection in `code/10_partitioning_performance.py`.
- Partitioning data: `code/10_partitioning_performance.py`.
- Show RDD Partitions: `code/10_partitioning_performance.py`.
- Data Manipulation using UDFs: list sorting and MapType examples in `code/11_udfs.py`.
- Sort list using UDF: `code/11_udfs.py`.
- MapType in UDF: `code/11_udfs.py`.
- Aggregation and Collection: groupBy, sum, and collect operations in `code/12_aggregations_collection.py`.
- GroupBy: `code/12_aggregations_collection.py`.
- sum() Function: `code/12_aggregations_collection.py`.
- collect() Function: `code/12_aggregations_collection.py`.

**Core PySpark Modules**
PySpark Core is the foundation for RDDs and low-level distributed operations. PySpark SQL processes structured data using DataFrames and SQL queries. PySpark MLlib provides scalable machine learning algorithms. PySpark Streaming enables micro-batch processing of real-time data streams.

Common PySpark Core Methods:

| Method | Description |
| --- | --- |
| `sc.parallelize(data)` | Creates an RDD from a Python collection |
| `rdd.map(func)` | Applies a function to each RDD element |
| `rdd.filter(func)` | Filters RDD elements based on a condition |
| `rdd.reduce(func)` | Aggregates elements using a specified function |
| `rdd.collect()` | Returns all elements of the RDD to the driver |
| `rdd.count()` | Counts the number of elements in the RDD |

Common PySpark SQL Methods:

| Method | Description |
| --- | --- |
| `spark.read.csv("file.csv")` | Loads a CSV file as a DataFrame |
| `df.select("col1", "col2")` | Selects specific columns |
| `df.filter(df.age > 25)` | Filters rows based on condition |
| `df.groupBy("col").agg(...)` | Groups data and performs aggregations |
| `df.withColumn("new", ...)` | Adds or modifies a column |
| `df.orderBy("col")` | Sorts DataFrame by column |
| `df.show(n)` | Displays the top n rows |

Common PySpark MLlib Methods:

| Method | Description |
| --- | --- |
| `StringIndexer()` | Converts categorical strings into index values |
| `VectorAssembler()` | Combines feature columns into a single vector |
| `LogisticRegression()` | Classification algorithm |
| `KMeans()` | Clustering algorithm |
| `model.fit(df)` | Trains the model on DataFrame |
| `model.transform(df)` | Applies model to make predictions |
| `Pipeline()` | Chains multiple stages into a single workflow |

Common PySpark Streaming Methods:

| Method | Description |
| --- | --- |
| `StreamingContext(sc, batchDuration)` | Initializes the streaming context with a batch interval |
| `ssc.socketTextStream(host, port)` | Connects to a TCP source for real-time data |
| `dstream.map(func)` | Applies a function to each RDD in the stream |
| `dstream.reduce(func)` | Combines elements in each RDD of the stream |
| `dstream.window(windowLength, slide)` | Creates sliding windows on the data stream |
| `ssc.start()` | Starts the streaming computation |
| `ssc.awaitTermination()` | Waits for the streaming to finish |

Module examples are in `code/13_core_modules_examples.py`.

**How To Use The Code Examples**
- From the notes folder, run a file with `python code/01_rdd_dataframe_creation.py`.
- Each file contains multiple, labeled examples. You can comment out parts you do not want to run.

**Detailed Program Explanations**

**Program: `code/00_spark_session.py`**
This program introduces the SparkSession, which is the entry point for DataFrame and SQL operations. It also shows multiple ways to verify the PySpark and Spark versions and demonstrates a minimal DataFrame workflow.

Example 1: Check PySpark Version.  
Reads `pyspark.__version__` directly from the installed library, which is useful for confirming the client-side PySpark package version before running any jobs.

Example 2: Check Spark Version.  
Creates a SparkSession and prints `spark.version`, which reflects the Spark runtime version. A tiny DataFrame (`spark.range(3)`) is executed to confirm the session is active.

Example 3: Basic SparkSession + DataFrame.  
Builds a DataFrame from a list of tuples and displays it with `show()`. This demonstrates the simplest path from Python data to a distributed DataFrame.

Example 4: SparkSession with Custom Config.  
Creates a session with custom settings (shuffle partitions and executor memory). This is a practical example of how to tune Spark behavior at session start.

Example 5: SparkContext + RDD (parallelize).  
Uses `spark.sparkContext.parallelize` to create an RDD and computes a sum. This highlights the low-level RDD API that still powers many Spark internals.

**Program: `code/01_rdd_dataframe_creation.py`**
This program focuses on creating RDDs and DataFrames using different input styles and schemas. It also shows conversions between RDDs and DataFrames, which is a common workflow when mixing low-level and high-level APIs.

Example 1: RDD from List.  
Creates an RDD from a Python list and uses actions (`count`, `collect`) to bring results to the driver. It teaches basic RDD creation and materialization.

Example 2: RDD from Range with Partitions.  
Parallelizes a range into 3 partitions and prints partition count and sum. This demonstrates how partitioning affects parallelism.

Example 3: DataFrame from Multiple Lists (Tuples).  
Builds a DataFrame by passing tuples and column names. This is the most common, lightweight DataFrame creation method.

Example 4: DataFrame from Lists with Custom Schema.  
Uses `StructType` and `StructField` to enforce data types. This prevents Spark from inferring types incorrectly.

Example 5: DataFrame from Dictionary List.  
Creates a DataFrame from a list of dictionaries. Spark aligns dictionary keys with column names automatically.

Example 6: DataFrame from Dicts with Explicit Schema.  
Forces dictionary string values into integer types via schema, showing how schemas control casting.

Example 7: DataFrame from Row Objects.  
Uses `Row` objects to build structured records. This can be helpful when constructing rows programmatically.

Example 8: DataFrame from NamedTuple.  
Creates a DataFrame from a `namedtuple`, which provides both order and names for fields.

Example 9: Apply Custom Schema (StructType).  
Applies a strict schema with non-nullable fields, then prints the schema for verification.

Example 10: Custom Schema with Nullable Fields.  
Demonstrates nullable and non-nullable fields, showing how Spark enforces missing values.

Example 11: Convert DataFrame to RDD.  
Uses `df.rdd` to switch into the RDD API and applies a map transformation.

Example 12: Convert RDD to DataFrame.  
Uses `rdd.toDF` to return to the DataFrame API with explicit column names.

**Program: `code/02_data_loading.py`**
This program demonstrates how to load structured data from CSV, JSON, and Parquet. It writes small sample datasets to temporary folders, then reads them back to simulate real-world file ingestion.

Example 1: Read CSV with Header + inferSchema.  
Writes a CSV with headers, then reads it back with schema inference. This is the quickest way to load CSVs when types are simple.

Example 2: Read CSV with Custom Schema.  
Defines a `StructType` so that the CSV values are parsed with exact data types instead of inference.

Example 3: Read JSON (one JSON per line).  
Writes line-delimited JSON and reads it with `spark.read.json`, the typical format for event logs.

Example 4: Read JSON (multiLine).  
Demonstrates reading a JSON array using the `multiLine` option, which is required for pretty-printed JSON files.

Example 5: Read Parquet.  
Writes a Parquet dataset and reads it back to show schema preservation and efficient storage.

Example 6: Read Partitioned Parquet.  
Writes Parquet partitioned by `region`, then reads it back to show how Spark discovers partition columns automatically.

**Program: `code/03_basic_transformations_joins.py`**
This program covers common transformations and join styles in both RDDs and DataFrames.

Example 1: Basic Transformations (filter + map).  
Filters even numbers and squares them using RDD transformations. It illustrates lazy execution and transformation chaining.

Example 2: DataFrame filter and select.  
Filters rows by a condition and selects columns, which is the core pattern for DataFrame transformations.

Example 3: Join Types (inner, left).  
Shows how inner joins keep only matches and left joins keep all left-side rows.

Example 4: Join Types (right, full).  
Demonstrates right and full outer joins, highlighting how Spark preserves unmatched rows.

Example 5: Join Types (leftsemi, leftanti).  
`leftsemi` returns left rows that match, while `leftanti` returns left rows with no match. These are efficient for existence checks.

Example 6: Join on Multiple Columns (list).  
Uses a list of column names to join, which is the simplest multi-key join approach.

Example 7: Join on Multiple Columns (expression).  
Uses an explicit boolean expression to join on complex conditions or differently named columns.

**Program: `code/04_column_operations.py`**
This program focuses on creating, modifying, and renaming DataFrame columns using both `withColumn` and `selectExpr`.

Example 1: Add Constant Column (lit).  
Adds a fixed value to every row using `F.lit`, useful for tags like batch or source.

Example 2: Add Constant Column (expr).  
Uses `select` and `expr` to attach a constant expression, a concise SQL-like alternative.

Example 3: Add New Column (computed).  
Creates a numeric derived column from an existing one.

Example 4: Add New Column (when/otherwise).  
Shows conditional logic in columns, which is Spark's equivalent of `if/else`.

Example 5: Add Multiple Columns (withColumn chain).  
Creates multiple derived columns in sequence, useful for step-by-step transformations.

Example 6: Add Multiple Columns (selectExpr).  
Creates multiple columns at once using SQL expressions, which can be faster to write.

Example 7: Change Column Names (toDF).  
Renames all columns at once, which is helpful after reading headerless files.

Example 8: Change Column Names (withColumnRenamed).  
Renames a single column without changing the rest.

Example 9: Rename Columns for Aggregates (alias).  
Uses `alias` to give aggregated columns meaningful names.

Example 10: Rename Columns for Aggregates (select).  
Shows a post-aggregation rename pattern, common when you want clean column names.

Example 11: Rename Column by Index.  
Replaces all column names using a list, useful when renaming by position.

Example 12: Rename Column by Index (partial).  
Shows how to rename only specific columns while keeping others intact.

**Program: `code/05_data_cleaning_nulls.py`**
This program covers typical null-handling and cleaning patterns used in data preprocessing.

Example 1: Drop Rows by Value (filter).  
Filters out rows containing a specific string value in a column.

Example 2: Drop Rows by Value (isin).  
Removes multiple bad values in one expression using `isin`.

Example 3: Drop NULL/None Rows (dropna all).  
Drops any row that contains nulls in any column.

Example 4: Drop NULL/None Rows (subset).  
Drops rows where specific columns are null, while allowing nulls elsewhere.

Example 5: Filter NULL Columns.  
Selects rows where a given column is null, useful for error inspection.

Example 6: Use isNotNull.  
Keeps rows where the chosen column has valid values.

Example 7: Clean Data (fillna).  
Fills nulls with default values, a common step before aggregation or modeling.

Example 8: Clean Data Using dropna with threshold.  
Keeps rows that have at least a minimum number of non-null values.

Example 9: Drop Columns with All NULLs.  
Counts non-null values per column and selects only columns with data.

Example 10: Drop Columns with All NULLs (expr).  
Performs the same column-pruning using aggregated counts for efficiency.

**Program: `code/06_string_array_ops.py`**
This program demonstrates string splitting, array operations, unions, pivoting, and display options.

Example 1: String to Array (split).  
Converts comma-separated text into an array column using `split`.

Example 2: String to Array (array from columns).  
Builds an array from multiple columns with `array`, helpful for feature construction.

Example 3: Union and UnionAll (unionByName).  
Stacks DataFrames with matching schema. It shows `union` and attempts `unionAll` if available.

Example 4: Union by Name with Missing Columns.  
Uses `unionByName(..., allowMissingColumns=True)` to align mismatched schemas safely.

Example 5: Pivot Function (basic).  
Turns row values into columns, similar to a spreadsheet pivot table.

Example 6: Pivot Function (custom agg).  
Uses a custom aggregation during pivot, showing flexibility beyond sum.

Example 7: Add Column from Other Columns (concat).  
Creates a new string column by joining existing columns.

Example 8: Add Column from Other Columns (math).  
Computes a numeric derived column using arithmetic.

Example 9: Show Full Column Content (truncate=False).  
Displays full text values without truncation.

Example 10: Show Full Column Content (vertical=True).  
Displays rows vertically for easier inspection of wide columns.

**Program: `code/07_filtering_selection.py`**
This program shows how to filter rows, group and filter aggregated data, count distincts, and extract subsets of rows and columns.

Example 1: Where Filter (SQL expression).  
Filters using a SQL-style string condition, convenient for quick checks.

Example 2: Where Filter (column expression).  
Filters using column objects, which is safer for dynamic logic.

Example 3: GroupBy and Filter (having-like).  
Aggregates and then filters on the aggregate, similar to SQL HAVING.

Example 4: GroupBy and Filter (count).  
Counts rows per group and filters groups by minimum count.

Example 5: Count Distinct.  
Counts unique values in a column using `countDistinct`.

Example 6: Count Distinct (multiple columns).  
Counts unique combinations of multiple columns.

Example 7: Show Distinct Column Values.  
Selects a column and uses `distinct` to list unique values.

Example 8: Show Distinct Column Values (dropDuplicates).  
Uses `dropDuplicates` to keep the first row per unique key.

Example 9: Select Columns by Type.  
Filters the schema to select only numeric columns programmatically.

Example 10: Select Columns by Type (string).  
Selects only string columns based on the schema data types.

Example 11: Get Specific Row (first).  
Uses `first()` to retrieve the first row from a DataFrame.

Example 12: Get Specific Row (collect index).  
Collects ordered data and accesses a specific row by index.

**Program: `code/08_sorting_ordering.py`**
This program highlights ordering techniques, including window functions for within-group sorting.

Example 1: orderBy and sort (same behavior).  
Shows that `orderBy` and `sort` are interchangeable for ordering DataFrames.

Example 2: Sort Columns Asc/Desc.  
Sorts by one column descending and another ascending in the same query.

Example 3: Sort Within Groups (row_number).  
Uses window functions to rank rows within each group.

Example 4: Sort Within Groups (rank).  
Uses `rank` to handle ties, showing how multiple rows can share a rank.

**Program: `code/09_mllib_examples.py`**
This program introduces MLlib pipelines and models for classification, regression, and clustering.

Example 1: LogisticRegression (basic).  
Assembles features into a vector and trains a binary classifier, then shows predictions.

Example 2: LogisticRegression with Pipeline + StringIndexer.  
Adds a categorical indexer and feature assembler to a pipeline before fitting the model.

Example 3: LinearRegression (basic).  
Trains a regression model on numeric features and compares predictions to labels.

Example 4: LinearRegression with Train/Test + Evaluator.  
Splits data and evaluates the model with RMSE to show a real-world training workflow.

Example 5: KMeans (basic).  
Clusters points into two groups and outputs cluster assignments.

Example 6: KMeans with Pipeline.  
Builds a multi-stage pipeline to assemble features and fit a clustering model.

Example 7: LogisticRegression with Evaluator.  
Evaluates classification performance using AUC on a held-out test set.

**Program: `code/10_partitioning_performance.py`**
This program explores partitioning strategies and performance hints like caching.

Example 1: Partitioning Data (repartition).  
Increases or reshuffles partitions, which triggers a shuffle across the cluster.

Example 2: Partitioning Data by Column.  
Repartitions data based on a column to improve join or aggregation locality.

Example 3: Show RDD Partitions.  
Uses `glom()` to inspect how elements are distributed across partitions.

Example 4: Reduce Partitions (coalesce).  
Reduces partitions without a full shuffle, useful for downscaling.

Example 5: Cache for Performance.  
Caches a DataFrame and runs repeated actions to show faster reuse.

**Program: `code/11_udfs.py`**
This program demonstrates how to define Python UDFs and contrasts them with built-in Spark functions.

Example 1: Sort List Using UDF.  
Applies a Python UDF to sort array values inside a DataFrame.

Example 2: Sort List Using Built-in array_sort.  
Uses Spark's native function, which is faster and more optimized than a UDF.

Example 3: MapType in UDF.  
Creates a MapType column from key/value columns using a UDF.

Example 4: MapType Using Built-in Functions.  
Builds the same MapType using Spark functions, avoiding Python UDF overhead.

**Program: `code/12_aggregations_collection.py`**
This program covers aggregation patterns and collecting data to the driver.

Example 1: GroupBy + sum + count.  
Aggregates quantity per item and counts rows in each group.

Example 2: GroupBy Multiple Columns.  
Groups by multiple dimensions and calculates averages per group.

Example 3: sum() Function (global).  
Computes a total sum across the entire DataFrame.

Example 4: sum() Function (grouped).  
Computes per-group sums using the shorthand `groupBy().sum()`.

Example 5: collect() Function (DataFrame).  
Brings all rows to the driver as a Python list, which should be used only for small data.

Example 6: collect_list / collect_set.  
Aggregates values into arrays with duplicates (`collect_list`) and unique values (`collect_set`).

**Program: `code/13_core_modules_examples.py`**
This program demonstrates the four main PySpark modules: Core, SQL, MLlib, and Streaming.

Example 1: PySpark Core (RDD map/filter).  
Shows RDD transformations and actions to illustrate core distributed processing.

Example 2: PySpark Core (RDD reduce).  
Uses `reduce` to aggregate RDD elements into a single result.

Example 3: PySpark SQL (Temp View + SQL).  
Creates a temporary SQL view and runs a SQL query against it.

Example 4: PySpark SQL (DataFrame API).  
Performs aggregation using the DataFrame API rather than SQL.

Example 5: PySpark MLlib (LogisticRegression).  
Trains a simple classification model using MLlib.

Example 6: PySpark MLlib (KMeans).  
Clusters numeric data into groups with KMeans.

Example 7: PySpark Streaming (socket word count).  
Explains a micro-batch streaming job. The code is commented to avoid a long-running job.

Example 8: PySpark Streaming (windowed counts).  
Shows a windowed streaming aggregation pattern, also provided as commented code.

**Scenario-Based Questions (Grouped, 30)**

**Basics and Environment**
1. A data scientist wants to confirm the Spark runtime version on a cluster without running a heavy job. Which Spark property or method would you use, and how would you display it?

**RDD and DataFrame Creation**
1. You are given two small Python lists and asked to build a DataFrame with explicit column names and data types to avoid inference errors. How would you do this in PySpark?
2. You have a list of dictionaries where some keys are missing. How would you create a DataFrame and handle missing values cleanly?

**Data Loading (CSV/JSON/Parquet)**
1. You receive a 200 GB CSV export from a data lake with headers, but some numeric columns are read as strings. Which PySpark read options or schema approach would you use to load it correctly?
2. A dataset is in pretty‑printed JSON array format (multi‑line). What read option is required, and how would you load it?
3. You need to read a Parquet dataset that is partitioned by `region`. How do you load it and ensure the partition column appears in the DataFrame?

**Joins and Basic Transformations**
1. Two DataFrames share columns `store` and `month`. You need only records that match on both columns. Which join technique should you use?
2. You need all rows from the left DataFrame, and only matching rows from the right. Which join type is correct, and when would you prefer it?
3. You want only left‑side rows that have a match (existence check) without bringing right‑side columns. Which join should you use?

**Column Operations**
1. You need to add a constant column called `source` with value `"system"`. Which function is best for this?
2. You are asked to create multiple derived columns from a `qty` column in one statement. Which DataFrame method makes this concise?
3. You have a DataFrame with generic column names `c0`, `c1`, `c2`. How do you rename them by index to meaningful names?
4. You need to build a new column by concatenating `code` and `num` with a hyphen. Which function is most suitable?

**Data Cleaning and Null Handling**
1. You must remove rows where `status` is `null`, but keep rows where `value` is `null`. Which `dropna` usage fits this?
2. You need to remove columns that are entirely null across all rows. What strategy can you use to detect and drop them?

**String/Array Ops, Union, Pivot, Display**
1. A column contains comma‑separated tags. How do you convert it into an array so you can explode or filter it later?
2. You need to union two DataFrames where one DataFrame is missing a column. Which union method and option should you use?
3. You want to pivot monthly sales so that each month becomes a column. Which DataFrame operation performs this?
4. Your output has long text that is truncated in `show()`. How do you display the full content for debugging?

**Filtering and Selection**
1. You must filter rows with `qty >= 10` using SQL‑like syntax. Which method would you use?
2. You need to keep only groups whose total sales exceed 1,000. Which groupBy pattern is equivalent to SQL HAVING?
3. You must count distinct pairs of `(item, tag)` across the dataset. Which function supports multi‑column distinct counting?
4. You need to select only numeric columns for a feature vector. How can you programmatically select columns by data type?
5. You want the second row after sorting by `id`. What is a safe way to retrieve that specific row?

**Sorting and Windowing**
1. You need to sort within each `group` and assign a rank that allows ties. Which window function should you use?

**Performance and Partitioning**
1. You have repeated actions on the same large DataFrame. Which caching strategy would reduce recomputation cost?
2. You want to reduce partitions after a large shuffle to optimize output file size. Which operation should you use?

**UDFs**
1. A business rule requires a custom transformation of an array column. When would you use a UDF, and what is the risk?

**Aggregations**
1. You need to summarize total and average metrics by multiple dimensions (e.g., `region`, `category`). Which aggregation pattern would you apply?

**MLlib**
1. You are building a classification model using PySpark MLlib. What preprocessing steps are required if one input feature is categorical?

**PySpark - Read CSV File into DataFrame**

In this section, we see how to read CSV files into a PySpark DataFrame. We will use PySpark and Python.

Files Used:
- `authors`
- `book_author`
- `books`

**Read CSV File into DataFrame**
Here we read a single CSV into a DataFrame using `spark.read.csv`, then convert it to a Pandas DataFrame using `toPandas()`.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName(
    "Read CSV File into DataFrame").getOrCreate()

authors = spark.read.csv("sample_data/authors.csv", sep=",",
                         inferSchema=True, header=True)

df = authors.toPandas()
df.head()
```


Explanation:
- The CSV file `authors.csv` is passed as the input path.
- The delimiter is set to comma using `sep=","`.
- `inferSchema=True` tells Spark to infer column data types automatically.
- `header=True` uses the first row as column names.
- `toPandas()` converts the PySpark DataFrame to a Pandas DataFrame.

**Read Multiple CSV Files**
To read multiple CSV files, pass a Python list of file paths.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Read Multiple CSV Files").getOrCreate()

path = ["sample_data/authors.csv",
        "sample_data/book_author.csv"]

files = spark.read.csv(path, sep=",",
                       inferSchema=True, header=True)

df1 = files.toPandas()
display(df1.head())
display(df1.tail())
```


Explanation:
- Two CSV files are provided in a list (`authors.csv`, `book_author.csv`).
- Spark reads them together into a single DataFrame with the same schema.
- `display(df1.head())` and `display(df1.tail())` show the first and last rows.

**Read All CSV Files in Directory**
To read all CSV files in a directory, use `*` as a wildcard.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName(
    "Read All CSV Files in Directory").getOrCreate()

file2 = spark.read.csv("sample_data/*.csv", sep=",",
                       inferSchema=True, header=True)

df1 = file2.toPandas()
display(df1.head())
display(df1.tail())
```


Explanation:
- `"sample_data/*.csv"` loads every CSV file in the directory.
- All files are read with the same delimiter and header settings.

**Convert PySpark RDD to DataFrame**

In this section, we discuss how to convert an RDD to a DataFrame in PySpark. There are two common approaches:
- Using `createDataFrame(rdd, schema)`
- Using `toDF(schema)`

But before converting, let’s create an RDD.

Example (Create RDD):

```python
# importing necessary libraries
from pyspark.sql import SparkSession

# function to create new SparkSession
def create_session():
    spk = SparkSession.builder \
        .appName("Corona_cases_statewise.com") \
        .getOrCreate()
    return spk

# function to create RDD
def create_RDD(sc_obj, data):
    df = sc.parallelize(data)
    return df


if __name__ == "__main__":

    input_data = [("Uttar Pradesh", 122000, 89600, 12238),
                  ("Maharashtra", 454000, 380000, 67985),
                  ("Tamil Nadu", 115000, 102000, 13933),
                  ("Karnataka", 147000, 111000, 15306),
                  ("Kerala", 153000, 124000, 5259)]

    # calling function to create SparkSession
    spark = create_session()

    # creating spark context object
    sc = spark.sparkContext

    # calling function to create RDD
    rd_df = create_RDD(sc, input_data)

    # printing the type
    print(type(rd_df))
```


```
<class 'pyspark.rdd.RDD'>
```

**Method 1: Using createDataFrame()**
After creating the RDD, convert it to a DataFrame using `createDataFrame()` by passing the RDD and a schema.

Syntax:

```python
spark.createDataFrame(rdd, schema)
```

```python
# importing necessary libraries
from pyspark.sql import SparkSession

# function to create new SparkSession
def create_session():
  spk = SparkSession.builder \
      .appName("Corona_cases_statewise.com") \
      .getOrCreate()
  return spk

# function to create RDD
def create_RDD(sc_obj, data):
  df = sc.parallelize(data)
  return df

# function to convert RDD to dataframe
def RDD_to_df(spark, df, schema):

  # converting RDD to df using createDataFrame()
  # in which we are passing RDD and schema of df
  df1 = spark.createDataFrame(df, schema)
  return df1

if __name__ == "__main__":

  input_data = [("Uttar Pradesh", 122000, 89600, 12238),
                ("Maharashtra", 454000, 380000, 67985),
                ("Tamil Nadu", 115000, 102000, 13933),
                ("Karnataka", 147000, 111000, 15306),
                ("Kerala", 153000, 124000, 5259)]

  # calling function to create SparkSession
  spark = create_session()

  # creating spark context object
  sc = spark.sparkContext

  # calling function to create RDD
  rd_df = create_RDD(sc, input_data)

  schema_lst = ["State", "Cases", "Recovered", "Deaths"]

  # calling function to convert RDD to dataframe
  converted_df = RDD_to_df(spark, rd_df, schema_lst)

  # visualizing the schema and dataframe
  converted_df.printSchema()
  converted_df.show()
```

Note: Inside `RDD_to_df`, use `df.toDF(schema)` instead of a global `rd_df`.

**Method 3: Using createDataFrame() with StructType**
When you want strict data types and nullability, build a `StructType` and pass it to `createDataFrame()`.

Syntax:

`schema = StructType([...])`
`df = spark.createDataFrame(rdd, schema)`

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder.appName("rdd_to_df_schema").getOrCreate()
sc = spark.sparkContext

data = [("Uttar Pradesh", 122000, 89600, 12238),
        ("Maharashtra", 454000, 380000, 67985),
        ("Tamil Nadu", 115000, 102000, 13933)]
rdd = sc.parallelize(data)

schema = StructType([
    StructField("State", StringType(), True),
    StructField("Cases", IntegerType(), True),
    StructField("Recovered", IntegerType(), True),
    StructField("Deaths", IntegerType(), True)
])

df = spark.createDataFrame(rdd, schema)
df.printSchema()
df.show()
```

**Quick Comparison**
- `toDF([...])`: fastest for renaming columns, Spark infers types.
- `createDataFrame(rdd, schema)`: explicit types and nullability control.
- `createDataFrame(list_of_rows, schema)`: simple for small in-memory datasets.

**How to Add a New Column to a PySpark DataFrame**

In this section, we discuss multiple ways to add a new column to a PySpark DataFrame.

**Create a DataFrame for Demonstration**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of employee data
data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

# specify column names
columns = ["ID", "NAME", "Company"]

# creating a DataFrame from the list of data
dataframe = spark.createDataFrame(data, columns)

dataframe.show()
```

**Method 1: Add New Column with Constant Value**
Use `withColumn()` with `lit()` to add a constant.

Syntax:

`dataframe.withColumn("column_name", lit(value))`

Example:

```python
# importing module
import pyspark

# import lit function
from pyspark.sql.functions import lit

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

columns = ["ID", "NAME", "Company"]
dataframe = spark.createDataFrame(data, columns)

# Add a column named salary with value 34000
dataframe.withColumn("salary", lit(34000)).show()
```

**Method 2: Add Column Based on Another Column**

Example 1: Using `withColumn()`:

```python
# importing module
import pyspark

# import lit function
from pyspark.sql.functions import lit

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

columns = ["ID", "NAME", "Company"]
dataframe = spark.createDataFrame(data, columns)

# Add a column named salary from ID column with multiply of 2300
dataframe.withColumn("salary", dataframe.ID * 2300).show()
```

Example 2: Using `concat_ws()`:

```python
# importing module
import pyspark

# import concat_ws function
from pyspark.sql.functions import concat_ws

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

columns = ["ID", "NAME", "Company"]
dataframe = spark.createDataFrame(data, columns)

# Add a column named Details from Name and Company columns separated by -
dataframe.withColumn("Details", concat_ws("-", "NAME", "Company")).show()
```

**Method 3: Add Column When It Does Not Exist**

Syntax:

```python
if "column_name" not in dataframe.columns:
    dataframe.withColumn("column_name", lit(value))
```

Example:

```python
# importing module
import pyspark

# import concat_ws and lit function
from pyspark.sql.functions import concat_ws, lit

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

columns = ["ID", "NAME", "Company"]
dataframe = spark.createDataFrame(data, columns)

if "salary" not in dataframe.columns:
    dataframe.withColumn("salary", lit(34000)).show()
```

**Method 4: Add Column Using `select()`**

Syntax:

`dataframe.select(lit(value).alias("column_name"))`

Example:

```python
# importing module
import pyspark

# import lit function
from pyspark.sql.functions import lit

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

columns = ["ID", "NAME", "Company"]
dataframe = spark.createDataFrame(data, columns)

# Add salary column with constant value 34000
dataframe.select(lit(34000).alias("salary")).show()
```

**Method 5: Add Column Using SQL Expression**

Syntax:

```python
dataframe.createOrReplaceTempView("name")
spark.sql("select 'value' as column_name from view")
```

Example:

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

columns = ["ID", "NAME", "Company"]
dataframe = spark.createDataFrame(data, columns)

# create temp view
dataframe.createOrReplaceTempView("view")

# add new column named salary with 34000 value
spark.sql("select '34000' as salary from view").show()
```

**Method 6: Add Column Value Based on Condition**
Use `when()` and `withColumn()` to add conditional values.

Example:

```python
# importing module
import pyspark

# import when and lit function
from pyspark.sql.functions import when, lit

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]

columns = ["ID", "NAME", "Company"]
dataframe = spark.createDataFrame(data, columns)

# add a new column named salary with conditional values
dataframe.withColumn(
    "salary",
    when((dataframe.NAME == "sravan"), lit("34000"))
    .when((dataframe.NAME == "ojsawi") | (dataframe.NAME == "bobby"), lit("31000"))
    .otherwise(lit("78000"))
).show()
```

**PySpark DataFrame Add Column Based on Other Columns**

In this section, we add new columns derived from other columns in a PySpark DataFrame.

**Create DataFrame for Demonstration**

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SparkExamples").getOrCreate()

columns = ["Name", "Course_Name", "Months",
           "Course_Fees", "Discount",
           "Start_Date", "Payment_Done"]
data = [
    ("Amit Pathak", "Python", 3, 10000, 1000, "02-07-2021", True),
    ("Shikhar Mishra", "Soft skills", 2, 8000, 800, "07-10-2021", False),
    ("Shivani Suvarna", "Accounting", 6, 15000, 1500, "20-08-2021", True),
    ("Pooja Jain", "Data Science", 12, 60000, 900, "02-12-2021", False),
]

df = spark.createDataFrame(data).toDF(*columns)
df.show()
```

**Method 1: Using `withColumn()`**
Use existing columns in an expression.

```python
new_df = df.withColumn(
    "After_discount",
    df.Course_Fees - df.Discount
)
new_df.show()
```

**How to Show Full Column Content in a PySpark DataFrame**

When a column has long text, PySpark truncates output by default. Use `show()` with `truncate=False` (or `truncate=0`) to display full content.

Syntax:

`df.show(n, truncate=True)`

Where:
- `n` = number of rows to display.
- `truncate=False` shows full column content.

**Example 1: Show Full Content with `truncate=False`**

```python
from pyspark.sql import SparkSession

def create_session():
    spk = SparkSession.builder \
        .master("local") \
        .appName("Product_details.com") \
        .getOrCreate()
    return spk

def create_df(spark, data, schema):
    df1 = spark.createDataFrame(data, schema)
    return df1

if __name__ == "__main__":
    spark = create_session()

    input_data = [("Mobile(Fluid Black, 8GB RAM, 128GB Storage)",
                   112345, 4.0, 12499),
                  ("LED TV", 114567, 4.2, 49999),
                  ("Refrigerator", 123543, 4.4, 13899),
                  ("6.5 kg Fully-Automatic Top Loading Washing Machine "
                   "(WA65A4002VS/TL, Imperial Silver, Center Jet Technology)",
                   113465, 3.9, 6999),
                  ("T-shirt", 124378, 4.1, 1999),
                  ("Jeans", 126754, 3.7, 3999),
                  ("Men's Casual Shoes in White Sneakers for Outdoor and "
                   "Daily use", 134565, 4.7, 1499),
                  ("Vitamin C Ultra Light Gel Oil-Free Moisturizer",
                   145234, 4.6, 999)]

    schema = ["Name", "ID", "Rating", "Price"]

    df = create_df(spark, input_data, schema)
    df.show(truncate=False)
```

**Example 2: Show Full Content with `truncate=0`**

```python
from pyspark.sql import SparkSession

def create_session():
    spk = SparkSession.builder \
        .master("local") \
        .appName("Student_report.com") \
        .getOrCreate()
    return spk

def create_df(spark, data, schema):
    df1 = spark.createDataFrame(data, schema)
    return df1

if __name__ == "__main__":
    spark = create_session()

    input_data = [(1, "Shivansh", "Male", 80, "Good Performance"),
                  (2, "Arpita", "Female", 18,
                   "Have to work hard otherwise result will not improve"),
                  (3, "Raj", "Male", 21, "Work hard can do better"),
                  (4, "Swati", "Female", 69,
                   "Good performance can do more better"),
                  (5, "Arpit", "Male", 20,
                   "Focus on some subject to improve"),
                  (6, "Swaroop", "Male", 65, "Good performance"),
                  (7, "Reshabh", "Male", 70, "Good performance"),
                  (8, "Dinesh", "Male", 65, "Can do better"),
                  (9, "Rohit", "Male", 55, "Can do better"),
                  (10, "Sanjana", "Female", 67,
                   "Have to work hard")]

    schema = ["ID", "Name", "Gender", "Percentage", "Remark"]
    df = create_df(spark, input_data, schema)

    df.show(truncate=0)
```

**Example 3: Show All Rows Without Truncation**

```python
from pyspark.sql import SparkSession

def create_session():
    spk = SparkSession.builder \
        .master("local") \
        .appName("Student_report.com") \
        .getOrCreate()
    return spk

def create_df(spark, data, schema):
    df1 = spark.createDataFrame(data, schema)
    return df1

if __name__ == "__main__":
    spark = create_session()

    input_data = [(1, "Shivansh", "Male", (70, 66, 78, 70, 71, 50), 80,
                   "Good Performance"),
                  (2, "Arpita", "Female", (20, 16, 8, 40, 11, 20), 18,
                   "Have to work hard otherwise result will not improve"),
                  (3, "Raj", "Male", (10, 26, 28, 10, 31, 20),
                   21, "Work hard can do better"),
                  (4, "Swati", "Female", (70, 66, 78, 70, 71, 50),
                   69, "Good performance can do more better"),
                  (5, "Arpit", "Male", (20, 46, 18, 20, 31, 10),
                   20, "Focus on some subject to improve"),
                  (6, "Swaroop", "Male", (70, 66, 48, 30, 61, 50),
                   65, "Good performance"),
                  (7, "Reshabh", "Male", (70, 66, 78, 70, 71, 50),
                   70, "Good performance"),
                  (8, "Dinesh", "Male", (40, 66, 68, 70, 71, 50),
                   65, "Can do better"),
                  (9, "Rohit", "Male", (50, 66, 58, 50, 51, 50),
                   55, "Can do better"),
                  (10, "Sanjana", "Female", (60, 66, 68, 60, 61, 50),
                   67, "Have to work hard")]

    schema = ["ID", "Name", "Gender", "Sessionals Marks",
              "Percentage", "Remark"]

    df = create_df(spark, input_data, schema)
    df.show(df.count(), truncate=False)
```

**PySpark DataFrame - Where Filter**

`where()` filters rows based on a condition. It is an alias of `filter()` and works the same way. You can apply single or multiple conditions.

Syntax:

`DataFrame.where(condition)`

**Example 1: Single Condition**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [
    (121, ("Mukul", "Kumar"), 25000, 25),
    (122, ("Arjun", "Singh"), 28000, 23),
    (123, ("Rohan", "Verma"), 30000, 27),
    (124, ("Manoj", "Singh"), 30000, 22),
    (125, ("Robin", "Kumar"), 28000, 23)
]

columns = ["Employee ID", "Name", "Salary", "Age"]
df = spark.createDataFrame(data, columns)
df.show()

df2 = df.where(df.Salary == 28000)
df2.show()
```

**Example 2: Multiple Conditions**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [
    (121, ("Mukul", "Kumar"), 22000, 23),
    (122, ("Arjun", "Singh"), 23000, 22),
    (123, ("Rohan", "Verma"), 24000, 23),
    (124, ("Manoj", "Singh"), 25000, 22),
    (125, ("Robin", "Kumar"), 26000, 23)
]

columns = ["Employee ID", "Name", "Salary", "Age"]
df = spark.createDataFrame(data, columns)
df.show()

df2 = df.where((df.Salary > 22000) & (df.Age == 22))
df2.show()
```

**Example 3: Column Condition**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [
    (121, "Mukul", 22000, 23),
    (122, "Arjun", 23000, 22),
    (123, "Rohan", 24000, 23),
    (124, "Manoj", 25000, 22),
    (125, "Robin", 26000, 23)
]

columns = ["Employee ID", "Name", "Salary", "Age"]
df = spark.createDataFrame(data, columns)
df.show()

df2 = df.where(df["Age"] == 23)
df2.show()
```

**Example 4: SQL Expression**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [
    (121, "Mukul", 22000, 23),
    (122, "Arjun", 23000, 22),
    (123, "Rohan", 24000, 23),
    (124, "Manoj", 25000, 22),
    (125, "Robin", 26000, 23)
]

columns = ["Employee ID", "Name", "Salary", "Age"]
df = spark.createDataFrame(data, columns)
df.show()

df2 = df.where("Age == 22")
df2.show()
```

**GroupBy and Filter Data in PySpark**

This section shows how to group and filter data using `groupBy()` with `filter()`/`where()`, window functions, and joins.

**Create DataFrame for Demonstration**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "IT", 45000],
        ["2", "ojaswi", "CS", 85000],
        ["3", "rohith", "CS", 41000],
        ["4", "sridevi", "IT", 56000],
        ["5", "bobby", "ECE", 45000],
        ["6", "gayatri", "ECE", 49000],
        ["7", "gnanesh", "CS", 45000],
        ["8", "bhanu", "Mech", 21000]]

columns = ["ID", "NAME", "DEPT", "FEE"]
dataframe = spark.createDataFrame(data, columns)
dataframe.show()
```

**Method 1: Using `filter()`**

Syntax:

`dataframe.groupBy("column").agg(func("col").alias("new_col")).filter(col("new_col") condition)`

Example 1: Filter by total fee >= 56700 using `sum()`

```python
from pyspark.sql.functions import col, sum

dataframe.groupBy("DEPT").agg(
    sum("FEE").alias("Total Fee")
).filter(
    col("Total Fee") >= 56700
).show()
```

Example 2: Multiple conditions

```python
dataframe.groupBy("DEPT").agg(
    sum("FEE").alias("Total Fee")
).filter(
    col("Total Fee") >= 56700
).filter(
    col("Total Fee") <= 100000
).show()
```

**Method 2: Using `where()`**

Syntax:

`dataframe.groupBy("column").agg(func("col").alias("new_col")).where(col("new_col") condition)`

Example 1:

```python
from pyspark.sql.functions import col, sum

dataframe.groupBy("DEPT").agg(
    sum("FEE").alias("Total Fee")
).where(
    col("Total Fee") >= 56700
).show()
```

Example 2: Multiple conditions

```python
dataframe.groupBy("DEPT").agg(
    sum("FEE").alias("Total Fee")
).where(
    col("Total Fee") >= 56700
).where(
    col("Total Fee") <= 100000
).show()
```

**Method 3: Using Window Function**
Use window functions to filter max rows per group.

```python
from pyspark.sql import functions as f
from pyspark.sql import Window

dataframe.withColumn(
    "FEE max",
    f.max("FEE").over(Window.partitionBy("DEPT"))
).where(
    f.col("FEE") == f.col("FEE max")
).show()
```

**Method 4: Using Join**
Use left‑semi join to keep only max rows per department.

```python
from pyspark.sql import functions as f

dataframe.join(
    dataframe.groupBy("DEPT").agg(f.max("FEE").alias("FEE")),
    on="FEE",
    how="leftsemi"
).show()
```

**PySpark Count Distinct from DataFrame**

In PySpark, you can count distinct values using:
1. `distinct().count()`
2. `countDistinct()` (SQL function)
3. SQL query on temporary view

**Method 1: `distinct().count()`**
`distinct()` removes duplicates, and `count()` returns the row count.

Example:

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [("Ram", "MCA", 80),
        ("Riya", "MBA", 85),
        ("Jiya", "B.E", 60),
        ("Maria", "B.Tech", 65),
        ("Shreya", "B.sc", 91),
        ("Ram", "MCA", 80),
        ("John", "M.E", 85),
        ("Shyam", "BA", 70),
        ("Kumar", "B.sc", 78),
        ("Maria", "B.Tech", 65)]

columns = ["Name", "Course", "Marks"]
df = spark.createDataFrame(data, columns)
df.show()

print("Total number of records in df:", df.count())
print("Distinct count in DataFrame df is:", df.distinct().count())
```

**Method 2: `countDistinct()`**
Counts distinct values across one or more columns.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [("Ram", "IT", 80000),
        ("Shyam", "Sales", 70000),
        ("Jiya", "Sales", 60000),
        ("Maria", "Accounts", 65000),
        ("Ramesh", "IT", 80000),
        ("John", "Management", 80000),
        ("Shyam", "Sales", 70000),
        ("Kumar", "Sales", 78000),
        ("Maria", "Accounts", 65000)]

columns = ["Emp_name", "Depart", "Salary"]
df = spark.createDataFrame(data, columns)
df.show()

print("Total number of records in df:", df.count())

df2 = df.select(countDistinct("Emp_name", "Depart", "Salary"))
df2.show()

df3 = df.select(countDistinct("Depart"))
df3.show()
```

**Method 3: SQL Query**

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [("Ram", "IT", 44, 80000),
        ("Shyam", "Sales", 45, 70000),
        ("Jiya", "Sales", 30, 60000),
        ("Maria", "Accounts", 29, 65000),
        ("Ram", "IT", 38, 80000),
        ("John", "Management", 35, 80000),
        ("Shyam", "Sales", 45, 70000),
        ("Kumar", "Sales", 27, 70000),
        ("Maria", "Accounts", 32, 65000),
        ("Ria", "Management", 32, 65000)]

columns = ["Emp_name", "Depart", "Age", "Salary"]
df = spark.createDataFrame(data, columns)
df.show()

print("Total number of records in df:", df.count())

df.createOrReplaceTempView("df2")
spark.sql("select count(distinct(*)) from df2").show()

spark.sql("select count(distinct(Emp_name, Salary)) from df2").show()
```

**Get Specific Row from PySpark DataFrame**

In this section, we show different ways to fetch specific rows from a PySpark DataFrame.

**Create DataFrame for Demonstration**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 2"],
        ["3", "bobby", "company 3"],
        ["4", "rohith", "company 2"],
        ["5", "gnanesh", "company 1"]]

columns = ["Employee ID", "Employee NAME", "Company Name"]
dataframe = spark.createDataFrame(data, columns)
dataframe.show()
```

**Method 1: Using `collect()`**

Syntax:

`dataframe.collect()[index_position]`

```python
print(dataframe.collect()[0])  # first row
print(dataframe.collect()[1])  # second row
print(dataframe.collect()[-1]) # last row
print(dataframe.collect()[2])  # third row
```

**Method 2: Using `show()`**

```python
dataframe.show(2)
dataframe.show(1)
dataframe.show()
```

**Method 3: Using `first()`**

```python
print(dataframe.first())
```

**Method 4: Using `head()`**

```python
print(dataframe.head(1))
print(dataframe.head(3))
print(dataframe.head(2))
```

**Method 5: Using `tail()`**

```python
print(dataframe.tail(1))
print(dataframe.tail(3))
print(dataframe.tail(2))
```

**Method 6: Using `select()` with `collect()`**

```python
print(dataframe.select(["Employee ID", "Employee NAME", "Company Name"]).collect()[0])
print(dataframe.select(["Employee ID", "Employee NAME", "Company Name"]).collect()[2])
print(dataframe.select(["Employee ID", "Employee NAME", "Company Name"]).collect()[3])
```

**Method 7: Using `take()`**

```python
print(dataframe.take(2))
print(dataframe.take(4))
print(dataframe.take(1))
```

**Show Distinct Column Values in PySpark DataFrame**

Use `distinct()` or `dropDuplicates()` with `select()` to display unique column values.

**Create a Sample DataFrame**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["3", "bobby", "company 3"],
        ["2", "ojaswi", "company 2"],
        ["1", "sravan", "company 1"],
        ["3", "bobby", "company 3"],
        ["4", "rohith", "company 2"],
        ["5", "gnanesh", "company 1"]]

columns = ["Employee ID", "Employee NAME", "Company Name"]

dataframe = spark.createDataFrame(data, columns)
dataframe.show()
```

**Method 1: Using `distinct()`**

Syntax:

`dataframe.select("column_name").distinct().show()`

Example 1: Single column

```python
dataframe.select("Employee ID").distinct().show()
```

Example 2: Multiple columns

```python
dataframe.select(["Employee ID", "Employee NAME"]).distinct().show()
```

**Method 2: Using `dropDuplicates()`**

Syntax:

`dataframe.select("column_name").dropDuplicates().show()`

Example 1: Single column

```python
dataframe.select("Employee ID").dropDuplicates().show()
```

Example 2: Multiple columns

```python
dataframe.select(["Employee ID", "Employee NAME"]).dropDuplicates().show()
```

**Select Columns with Specific Data Types in Pandas DataFrame**

In pandas, you can select columns by data type using `select_dtypes()`.

Syntax:

`DataFrame.select_dtypes(include=None, exclude=None)`

Parameters:
- `include`, `exclude`: dtypes or strings to include/exclude (at least one required)

Returns:
- Subset of columns matching the requested dtypes.

**Step‑by‑Step Example**

```python
import pandas as pd

df = pd.read_csv("train.csv")

df.info()

integer_columns = df.select_dtypes(include=["int64"]).columns
float_columns = df.select_dtypes(include=["float64"]).columns
object_columns = df.select_dtypes(include=["object"]).columns

print("\nint64 columns:\n", integer_columns)
print("\nfloat64 columns:\n", float_columns)
print("\nobject columns:\n", object_columns)
```

**Complete Program**

```python
import pandas as pd

df = pd.read_csv("train.csv")

integer_columns = df.select_dtypes(include=["int64"]).columns
float_columns = df.select_dtypes(include=["float64"]).columns
object_columns = df.select_dtypes(include=["object"]).columns

print("\nint64 columns:\n", integer_columns)
print("\nfloat64 columns:\n", float_columns)
print("\nobject columns:\n", object_columns)
```

**Example Using Vega Datasets**

```python
import pandas as pd
from vega_datasets import data

df = data.seattle_weather()
df.info()

columns = df.select_dtypes(include=["float64"]).columns
print("\nColumns:\n", columns)
```

**Method 2: Using SQL Query**
Create a temp view and calculate the new column in SQL.

```python
df.registerTempTable("table")
newDF = spark.sql("select *, Course_Fees - Discount as Total from table")
newDF.show()
```

**Method 3: Using UDF**
Define a custom function to compute the new column.

```python
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType

def Total(Course_Fees, Discount):
    return Course_Fees - Discount

new_f = F.udf(Total, IntegerType())

new_df = df.withColumn(
    "Total_price",
    new_f("Course_Fees", "Discount")
)
new_df.show()
```

**Drop Rows Containing a Specific Value in PySpark DataFrame**

In this section, we drop rows with a specific value in a PySpark DataFrame.

**Create a DataFrame for Demonstration**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of students data
data = [["1", "sravan", "vignan"],
        ["2", "ojaswi", "vvit"],
        ["3", "rohith", "vvit"],
        ["4", "sridevi", "vignan"],
        ["6", "ravi", "vrs"],
        ["5", "gnanesh", "iit"]]

# specify column names
columns = ["ID", "NAME", "college"]

# creating a DataFrame from the list of data
dataframe = spark.createDataFrame(data, columns)

print("Actual data in dataframe")
dataframe.show()
```

**Method 1: Using `where()`**
This drops rows based on a condition.

Syntax:

`dataframe.where(condition)`

Example 1: Drop rows with `college = vrs`:

```python
dataframe.where(dataframe.college != "vrs").show()
```

Example 2: Drop rows with `ID = 1`:

```python
dataframe.where(dataframe.ID != "1").show()
```

**Method 2: Using `filter()`**
`filter()` works the same as `where()`.

Syntax:

`dataframe.filter(condition)`

Example: Drop rows with `NAME = ravi`:

```python
dataframe.filter(dataframe.NAME != "ravi").show()
```

**PySpark DataFrame - Drop Rows with NULL or None Values**

Sometimes while handling data inside a DataFrame we may get null values. To clean the dataset, we can remove rows with NULL or None values in PySpark.

**Function Used**
In PySpark, `na.drop()` can remove null values. It accepts:

Syntax:

`dataframe_name.na.drop(how="any/all", thresh=threshold_value, subset=["column_name_1", "column_name_2"])`

Parameters:
- `how`: `'any'` drops a row if any column is NULL, `'all'` drops only if all columns are NULL. Default is `'any'`.
- `thresh`: Minimum number of non‑null values required to keep a row. Default is `None`.
- `subset`: List of columns to consider for NULL checks. Default is `None`.

Note: `DataFrame.na` is an instance of `DataFrameNaFunctions`.

If running locally, you can initialize Spark with `findspark.init()` to avoid Py4J errors. Ignore this on cloud environments.

**Example 1: Drop Rows with Any NULL Values**

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
from pyspark.sql import SparkSession
import findspark

findspark.init("_path-to-spark_")

data2 = [("Pulkit", 12, "CS32", 82, "Programming"),
         ("Ritika", 20, "CS32", 94, "Writing"),
         ("Atirikt", 4, "BB21", 78, None),
         ("Reshav", 18, None, 56, None)]

spark = SparkSession.builder.appName("Student_Info").getOrCreate()

schema = StructType([
    StructField("Name", StringType(), True),
    StructField("Roll Number", IntegerType(), True),
    StructField("Class ID", StringType(), True),
    StructField("Marks", IntegerType(), True),
    StructField("Extracurricular", StringType(), True)
])

df = spark.createDataFrame(data=data2, schema=schema)

df.na.drop(how="any").show(truncate=False)

spark.stop()
```

**Example 2: Drop Rows with NULL in Specific Column**

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
from pyspark.sql import SparkSession
import findspark

findspark.init("_path-to-spark_")

data2 = [("Pulkit", 12, "CS32", 82, "Programming"),
         ("Ritika", 20, "CS32", 94, "Writing"),
         ("Atirikt", 4, "BB21", 78, None),
         ("Reshav", 18, None, 56, None)]

spark = SparkSession.builder.appName("Student_Info").getOrCreate()

schema = StructType([
    StructField("Name", StringType(), True),
    StructField("Roll Number", IntegerType(), True),
    StructField("Class ID", StringType(), True),
    StructField("Marks", IntegerType(), True),
    StructField("Extracurricular", StringType(), True)
])

df = spark.createDataFrame(data=data2, schema=schema)

df.na.drop(subset=["Class ID"]).show(truncate=False)

spark.stop()
```

**Example 3: Drop NULL Rows Using `dropna()`**

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
from pyspark.sql import SparkSession
import findspark

findspark.init("_path-to-spark_")

data2 = [("Pulkit", 12, "CS32", 82, "Programming"),
         ("Ritika", 20, "CS32", 94, "Writing"),
         ("Atirikt", 4, "BB21", 78, None),
         ("Reshav", 18, None, 56, None)]

spark = SparkSession.builder.appName("Student_Info").getOrCreate()

schema = StructType([
    StructField("Name", StringType(), True),
    StructField("Roll Number", IntegerType(), True),
    StructField("Class ID", StringType(), True),
    StructField("Marks", IntegerType(), True),
    StructField("Extracurricular", StringType(), True)
])

df = spark.createDataFrame(data=data2, schema=schema)

df.dropna().show(truncate=False)

spark.stop()
```

**Filter PySpark DataFrame Columns with None or NULL Values**

When working on PySpark SQL DataFrames, you often need to filter out NULL/None values before running analytics. In this section, we filter columns with NULL/None values using `filter()` and `isNotNull()`.

Syntax:
- `df.filter(condition)`: Returns a new DataFrame with rows that satisfy the condition.
- `df.column_name.isNotNull()`: Filters rows where the column is not NULL/None.

**Example 1: Filter Rows Where Name Is Not NULL**

```python
from pyspark.sql import SparkSession

def create_session():
    spk = SparkSession.builder \
        .master("local") \
        .appName("Filter_values.com") \
        .getOrCreate()
    return spk

def create_df(spark, data, schema):
    df1 = spark.createDataFrame(data, schema)
    return df1

if __name__ == "__main__":
    spark = create_session()

    input_data = [("Shivansh", "Data Scientist", "Noida"),
                  (None, "Software Developer", None),
                  ("Swati", "Data Analyst", "Hyderabad"),
                  (None, None, "Noida"),
                  ("Arpit", "Android Developer", "Banglore"),
                  (None, None, None)]

    schema = ["Name", "Job Profile", "City"]

    df = create_df(spark, input_data, schema)

    df = df.filter(df.Name.isNotNull())

    df.show()
```

**How to Use isNotNull in PySpark**

Handling null values is crucial for accurate analysis. The `isNotNull` method helps filter rows where a column has non‑null values.

**The isNotNull Method**
`isNotNull` returns a Boolean Column: `True` for non‑null values and `False` for null values. Use it with `filter()` to keep valid rows.

Syntax:

`DataFrame.filter(Column.isNotNull())`

**Simple Example**

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("isNotNullExample").getOrCreate()

data = [("James", None), ("Anna", 30), ("Julia", 25)]
columns = ["Name", "Age"]
df = spark.createDataFrame(data, columns)

df_filtered = df.filter(col("Age").isNotNull())
df_filtered.show()
```

**Another Example (Step‑by‑Step)**

Step 1: Initialize Spark Session

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Example of isNotNull in PySpark") \
    .getOrCreate()
```

Step 2: Create a Sample DataFrame

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql import Row

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True)
])

data = [
    Row(id=1, name="Alice", age=30),
    Row(id=2, name=None, age=25),
    Row(id=3, name="Bob", age=None),
    Row(id=None, name="Charlie", age=35)
]

df = spark.createDataFrame(data, schema)
df.show()
```

Step 3: Filter Data Where `name` Is Not Null

```python
from pyspark.sql.functions import col

filtered_df = df.filter(col("name").isNotNull())
filtered_df.show()
```

Step 4: Filter Where Multiple Columns Are Not Null

```python
filtered_df_multiple = df.filter(
    col("name").isNotNull() & col("age").isNotNull()
)
filtered_df_multiple.show()
```

**Complete Code**

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql import Row
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("Example of isNotNull in PySpark") \
    .getOrCreate()

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True)
])

data = [
    Row(id=1, name="Alice", age=30),
    Row(id=2, name=None, age=25),
    Row(id=3, name="Bob", age=None),
    Row(id=None, name="Charlie", age=35)
]

df = spark.createDataFrame(data, schema)
print("Original DataFrame:")
df.show()

filtered_df = df.filter(col("name").isNotNull())
print("Filtered DataFrame (name is not null):")
filtered_df.show()

filtered_df_multiple = df.filter(
    col("name").isNotNull() & col("age").isNotNull()
)
print("Filtered DataFrame (name and age are not null):")
filtered_df_multiple.show()
```

**Q&A**
Q: Can isNotNull be used with multiple columns?  
A: Yes, chain multiple conditions using `&`.

Q: What happens if I use isNotNull on a DataFrame with no null values?  
A: It returns the original DataFrame unchanged.

Q: Is isNotNull the only way to check for non‑null values?  
A: No, you can also use `na.drop()` to drop nulls across one or more columns.

**Cleaning Data with PySpark (Python)**

PySpark is an interface for Apache Spark, an open‑source analytics engine for big data processing. This section focuses on data cleaning using PySpark: null handling, value replacement, and outlier removal.

**Sample Data**
Save the following as `pyspark_tutorial_notes/sample_data/Employee_Table.csv`:

```
First Name,Last Name,Age,Department,Joining Year
Donald,Biden,30,,
,,25,,2015
Barack,Trump,40,IT,2012
George,Pence,32,,2020
Mike,,25,Consulting,
Mitt,Bush,200,Information Tech,
```

**Prerequisites**
- Basic Python knowledge.
- Java JDK installed.
- PySpark installed via `pip install pyspark`.

**Step‑by‑Step Implementation**

Reading and Displaying Data:

```python
from pyspark.sql import SparkSession

sparkSession = SparkSession.builder.appName("g1").getOrCreate()

df_pyspark = sparkSession.read.csv(
    "sample_data/Employee_Table.csv",
    header=True,
    inferSchema=True
)

df_pyspark.printSchema()
df_pyspark.show()
```

Notes:
- `header=True` uses the first row as column names.
- `inferSchema=True` infers data types from content.

**Null Value Handling**

Drop rows containing any NULL values:

```python
null_dropped = df_pyspark.na.drop()
null_dropped.show()
```

Drop rows where `Joining Year` is missing:

```python
non_null_year = df_pyspark.na.drop(subset=["Joining Year"])
non_null_year.show()
```

Drop rows that have fewer than 4 non‑null values:

```python
df_pyspark.na.drop(thresh=4).show()
```

**Fill NULL Values**
Replace missing department values with `Generalist`:

```python
df_pyspark.na.fill("Generalist", subset=["Department"]).show()
```

**Replace Values**
Unify `Information Tech` to `IT`:

```python
df_pyspark.replace({"Information Tech": "IT"}, subset=["Department"]).show()
```

**Outlier Removal**
Remove unrealistic ages (assume 59 is maximum working age):

```python
df_pyspark.filter("Age < 60").show()
```

**Complete Implementation**

```python
from pyspark.sql import SparkSession

sparkSession = SparkSession.builder.appName("g1").getOrCreate()

df_pyspark = sparkSession.read.csv(
    "sample_data/Employee_Table.csv",
    header=True,
    inferSchema=True
)

df_pyspark.printSchema()
print("Before Data Cleaning")
df_pyspark.show()

df_pyspark = df_pyspark.na.fill("Generalist", subset=["Department"])
df_pyspark = df_pyspark.na.fill(2010, subset=["Joining Year"])
df_pyspark = df_pyspark.replace({"Information Tech": "IT"}, subset=["Department"])
df_pyspark = df_pyspark.filter("Age < 60")
df_pyspark = df_pyspark.filter(
    df_pyspark["First Name"].isNotNull() | df_pyspark["Last Name"].isNotNull()
)

print("After Data Cleaning")
df_pyspark.show()
```

**Remove Columns Where the Entire Column Is NULL in PySpark**

In this section, we drop DataFrame columns that are entirely NULL.

**Create a DataFrame with NULL Columns**

```python
from pyspark.sql import SparkSession
import pyspark.sql.types as T

spark = SparkSession.builder.appName("My App").getOrCreate()

actor_data = [
    ("James", None, "Bond", "M", 6000),
    ("Michael", None, None, "M", 4000),
    ("Robert", None, "Pattinson", "M", 4000),
    ("Natalie", None, "Portman", "F", 4000),
    ("Julia", None, "Roberts", "F", 1000)
]
actor_schema = T.StructType([
    T.StructField("firstname", T.StringType(), True),
    T.StructField("middlename", T.StringType(), True),
    T.StructField("lastname", T.StringType(), True),
    T.StructField("gender", T.StringType(), True),
    T.StructField("salary", T.IntegerType(), True)
])

df = spark.createDataFrame(data=actor_data, schema=actor_schema)
df.show(truncate=False)
```

**Drop Columns That Are Fully NULL**

```python
import pyspark.sql.functions as F

# Count NULLs in each column
null_counts = df.select([
    F.count(F.when(F.col(c).isNull(), c)).alias(c)
    for c in df.columns
]).collect()[0].asDict()
print(null_counts)

# DataFrame size
df_size = df.count()

# Columns to drop where null count equals DataFrame size
to_drop = [k for k, v in null_counts.items() if v == df_size]
print(to_drop)

# Drop all-null columns
output_df = df.drop(*to_drop)
output_df.show(truncate=False)
```

**Convert Comma‑Separated String to Array in PySpark DataFrame**

In PySpark SQL, `split()` converts a delimiter‑separated string into an array by splitting on the delimiter. It returns a `pyspark.sql.Column` of type Array.

Syntax:

`pyspark.sql.functions.split(str, pattern, limit=-1)`

Parameters:
- `str`: The string column to be split.
- `pattern`: The delimiter or regex pattern.
- `limit`: Maximum number of splits (default `-1` for all).

**Example 1: Working with String Values**

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col

spark = SparkSession.builder \
         .appName("GeeksforGeeks") \
         .getOrCreate()

data = [("Pulkit, Dhingra", "M", 70),
        ("Ritika, Pandey", "F", 85),
        ("Kaif, Ali", "M", 63),
        ("Asha, Deep", "F", 62)]

columns = ["Name", "Gender", "Marks"]
df = spark.createDataFrame(data, columns)

df2 = df.select(split(col("Name"), ",").alias("Name_Arr"),
                col("Gender"), col("Marks")) \
    .drop("Name")

df2.show()
spark.stop()
```

**Python PySpark - Union and UnionAll**

In this section, we discuss `union()` and `unionAll()` in PySpark.

**Union in PySpark**
`union()` combines two DataFrames that have the same schema. If schemas differ, results will be incorrect or unexpected.

Syntax:

`dataFrame1.union(dataFrame2)`

Example 1: Same schema

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("GeeksforGeeks.com").getOrCreate()

data_frame1 = spark.createDataFrame(
    [("Bhuwanesh", 82.98), ("Harshit", 80.31)],
    ["Student Name", "Overall Percentage"]
)

data_frame2 = spark.createDataFrame(
    [("Naveen", 91.123), ("Piyush", 90.51)],
    ["Student Name", "Overall Percentage"]
)

answer = data_frame1.union(data_frame2)
answer.show()
```

Example 2: Different schema order

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("GeeksforGeeks.com").getOrCreate()

data_frame1 = spark.createDataFrame(
    [("Bhuwanesh", 82.98), ("Harshit", 80.31)],
    ["Student Name", "Overall Percentage"]
)

data_frame2 = spark.createDataFrame(
    [(91.123, "Naveen"), (90.51, "Piyush"), (87.67, "Hitesh")],
    ["Overall Percentage", "Student Name"]
)

answer = data_frame1.union(data_frame2)
answer.show()
```

**UnionAll in PySpark**
`unionAll()` performs the same task as `union()`, but it is deprecated since Spark 2.0.0. Use `union()` instead.

Syntax:

`dataFrame1.unionAll(dataFrame2)`

Example 1: Same schema

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("GeeksforGeeks.com").getOrCreate()

data_frame1 = spark.createDataFrame(
    [("Bhuwanesh", 82.98), ("Harshit", 80.31)],
    ["Student Name", "Overall Percentage"]
)

data_frame2 = spark.createDataFrame(
    [("Naveen", 91.123), ("Piyush", 90.51)],
    ["Student Name", "Overall Percentage"]
)

answer = data_frame1.unionAll(data_frame2)
answer.show()
```

**Python PySpark pivot() Function**

The `pivot()` function reshapes a DataFrame by turning unique values in one column into new columns and aggregating values.

**Introduction**
In PySpark, `pivot()` is used with `groupBy()`:

Syntax:

`df.groupBy(group_cols).pivot(pivot_column, [values]).agg(...)`

Where:
- `pivot_column` becomes new columns.
- `values` is optional; if omitted, all unique values are used.

**Example Data**

Product | Region | Sales  
A | East | 100  
A | West | 150  
B | East | 200  
B | West | 250  
C | East | 300  
C | West | 350  

**Step‑by‑Step Implementation**

**1. Create a DataFrame**

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("PySpark Pivot Example").getOrCreate()

data = [
    ("A", "East", 100),
    ("A", "West", 150),
    ("B", "East", 200),
    ("B", "West", 250),
    ("C", "East", 300),
    ("C", "West", 350)
]

columns = ["Product", "Region", "Sales"]
df = spark.createDataFrame(data, columns)

df.show()
```

**2. Using pivot()**

```python
pivot_df = df.groupBy("Product").pivot("Region").sum("Sales")
pivot_df.show()
```

Explanation:
- Each product is a row.
- Region values become columns.
- Sales are aggregated using `sum()`.

**3. Aggregating with pivot()**

If you have duplicate product‑region records, you can use aggregation functions like `sum()` and `avg()`.

```python
data_with_duplicates = [
    ("A", "East", 100),
    ("A", "East", 50),
    ("A", "West", 150),
    ("B", "East", 200),
    ("B", "West", 250),
    ("B", "West", 100),
    ("C", "East", 300),
    ("C", "West", 350)
]

df_with_duplicates = spark.createDataFrame(data_with_duplicates, columns)

pivot_df_with_sum = df_with_duplicates.groupBy("Product").pivot("Region").sum("Sales")
pivot_df_with_sum.show()

pivot_df_with_avg = df_with_duplicates.groupBy("Product").pivot("Region").avg("Sales")
pivot_df_with_avg.show()
```

**Conclusion**
`pivot()` is useful for reshaping row‑based data into column‑based reports. Always group by a stable key (like Product), and choose an aggregation function (`sum`, `avg`, `min`, `max`) that matches your analysis goals.

Example 2: Different schema order

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("GeeksforGeeks.com").getOrCreate()

data_frame1 = spark.createDataFrame(
    [("Bhuwanesh", 82.98), ("Harshit", 80.31)],
    ["Student Name", "Overall Percentage"]
)

data_frame2 = spark.createDataFrame(
    [(91.123, "Naveen"), (90.51, "Piyush"), (87.67, "Hitesh")],
    ["Overall Percentage", "Student Name"]
)

answer = data_frame1.unionAll(data_frame2)
answer.show()
```

**Example 2: Working with Integer Values**
Use `cast(ArrayType(IntegerType()))` to convert split values to integers.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col
from pyspark.sql.types import ArrayType, IntegerType

spark = SparkSession.builder \
         .appName("GeeksforGeeks") \
         .getOrCreate()

data = [("Pulkit, Dhingra", "M", "70,85"),
        ("Ritika, Pandey", "F", "85,95"),
        ("Kaif, Ali", "M", "63,72"),
        ("Asha, Deep", "F", "62,92")]

columns = ["Name", "Gender", "Marks"]
df = spark.createDataFrame(data, columns)

df2 = df.select(col("Name"), col("Gender"),
                split(col("Marks"), ",").cast(
                    ArrayType(IntegerType())
                ).alias("Marks_Arr"))

df2.show()
spark.stop()
```

**Example 3: Split Both Integer and String Columns**
`split()` safely handles columns even if a delimiter is missing.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col

spark = SparkSession.builder \
         .appName("GeeksforGeeks") \
         .getOrCreate()

data = [("Pulkit, Dhingra", "M", "70,85"),
        ("Ritika, Pandey", "F", "85,95"),
        ("Kaif, Ali", "M", "63,72"),
        ("Asha, Deep", "F", "62,92")]

columns = ["Name", "Gender", "Marks"]
df = spark.createDataFrame(data, columns)

df2 = df.select(split(col("Name"), ",").alias("Name"),
                split(col("Gender"), ",").alias("Gender"),
                split(col("Marks"), ",").alias("Marks_Arr"))

df2.show()
spark.stop()
```

Expected output:
```
{'firstname': 0, 'middlename': 5, 'lastname': 1, 'gender': 0, 'salary': 0}
['middlename']
+---------+---------+------+------+ 
|firstname|lastname |gender|salary|
+---------+---------+------+------+ 
|James    |Bond     |M     |6000  |
|Michael  |null     |M     |4000  |
|Robert   |Pattinson|M     |4000  |
|Natalie  |Portman  |F     |4000  |
|Julia    |Roberts  |F     |1000  |
+---------+---------+------+------+
```

**Example 2: Filter Rows Where City Is Not NULL (String Condition)**

```python
from pyspark.sql import SparkSession

def create_session():
    spk = SparkSession.builder \
        .master("local") \
        .appName("Filter_values.com") \
        .getOrCreate()
    return spk

def create_df(spark, data, schema):
    df1 = spark.createDataFrame(data, schema)
    return df1

if __name__ == "__main__":
    spark = create_session()

    input_data = [("Shivansh", "Data Scientist", "Noida"),
                  (None, "Software Developer", None),
                  ("Swati", "Data Analyst", "Hyderabad"),
                  (None, None, "Noida"),
                  ("Arpit", "Android Developer", "Banglore"),
                  (None, None, None)]

    schema = ["Name", "Job Profile", "City"]

    df = create_df(spark, input_data, schema)

    df = df.filter("City is Not NULL")

    df.show()
```

**Example 3: Filter When Column Name Has Space**

```python
from pyspark.sql import SparkSession

def create_session():
    spk = SparkSession.builder \
        .master("local") \
        .appName("Filter_values.com") \
        .getOrCreate()
    return spk

def create_df(spark, data, schema):
    df1 = spark.createDataFrame(data, schema)
    return df1

if __name__ == "__main__":
    spark = create_session()

    input_data = [("Shivansh", "Data Scientist", "Noida"),
                  (None, "Software Developer", None),
                  ("Swati", "Data Analyst", "Hyderabad"),
                  (None, None, "Noida"),
                  ("Arpit", "Android Developer", "Banglore"),
                  (None, None, None)]

    schema = ["Name", "Job Profile", "City"]

    df = create_df(spark, input_data, schema)

    df = df.filter(df["Job Profile"].isNotNull())

    df.show()
```


**Creating a PySpark DataFrame**

PySpark helps in processing large datasets using its DataFrame structure. In this section, we see different methods to create a PySpark DataFrame. It starts with initialization of SparkSession which serves as the entry point for all PySpark applications:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
```

**Create DataFrame from a List of Rows**
Here we create a DataFrame from a list of `Row` objects. This method is useful for small datasets that fit in memory.

Explanation:
- `spark = SparkSession.builder.getOrCreate()`: Initializes a SparkSession or retrieves the existing one.
- `df = spark.createDataFrame([...])`: Creates a DataFrame using a list of `Row` objects.

```python
from datetime import datetime, date
import pandas as pd
from pyspark.sql import Row
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame([
    Row(a=1, b=4., c="GFG1", d=date(2000, 8, 1),
        e=datetime(2000, 8, 1, 12, 0)),

    Row(a=2, b=8., c="GFG2", d=date(2000, 6, 2),
        e=datetime(2000, 6, 2, 12, 0)),

    Row(a=4, b=5., c="GFG3", d=date(2000, 5, 3),
        e=datetime(2000, 5, 3, 12, 0))
])

df.show()
df.printSchema()
```

`pyspark1`
Basic example using list of rows

**Syntax**

`pyspark.sql.SparkSession.createDataFrame(data, schema=None, samplingRatio=None, verifySchema=True)`

Parameters:
- `data`: Data we want to load into the DataFrame.
- `schema`: A string or list specifying column names and data types. It is optional.
- `samplingRatio`: Ratio of rows used for analyzing schema. Default is `None`.
- `verifySchema`: Ensures data types of each row match the schema. Default is `True`.
Returns: DataFrame

**Different Methods to Create a PySpark DataFrame**

1. **Create PySpark DataFrame with an Explicit Schema**
Here we specify the schema explicitly to define the structure of DataFrame which is useful when we want more control over data types.

Explanation:
- `df = spark.createDataFrame([...], schema="a long, b double, c string, d date, e timestamp")`: Creates a DataFrame with an explicit schema string.

```python
from datetime import datetime, date
import pandas as pd
from pyspark.sql import Row
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame([
    (1, 4., "GFG1", date(2000, 8, 1),
     datetime(2000, 8, 1, 12, 0)),

    (2, 8., "GFG2", date(2000, 6, 2),
     datetime(2000, 6, 2, 12, 0)),

    (3, 5., "GFG3", date(2000, 5, 3),
     datetime(2000, 5, 3, 12, 0))
], schema="a long, b double, c string, d date, e timestamp")

df.show()
df.printSchema()
```

`pyspark2`
Explicit Schema

2. **Create DataFrame from a Pandas DataFrame**
We can convert a Pandas DataFrame into a PySpark DataFrame for large-scale data processing.

Explanation:
- `pandas_df = pd.DataFrame({...})`: Creates a Pandas DataFrame.
- `df = spark.createDataFrame(pandas_df)`: Converts the Pandas DataFrame into a PySpark DataFrame.

```python
from datetime import datetime, date
import pandas as pd
from pyspark.sql import Row
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
pandas_df = pd.DataFrame({
    "a": [1, 2, 3],
    "b": [4., 8., 5.],
    "c": ["GFG1", "GFG2", "GFG3"],
    "d": [date(2000, 8, 1), date(2000, 6, 2),
          date(2000, 5, 3)],
    "e": [datetime(2000, 8, 1, 12, 0),
          datetime(2000, 6, 2, 12, 0),
          datetime(2000, 5, 3, 12, 0)]
})

df = spark.createDataFrame(pandas_df)
df.show()
df.printSchema()
```

`pyspark3`
Using Pandas DataFrame

3. **Create DataFrame from an RDD**
We can convert an existing RDD (Resilient Distributed Dataset) into a DataFrame for structured data processing.

Explanation:
- `rdd = spark.sparkContext.parallelize([...])`: Creates an RDD from a list of tuples.
- `df = spark.createDataFrame(rdd, schema=["a", "b", "c", "d", "e"])`: Converts the RDD into a DataFrame with column names.

```python
from datetime import datetime, date
import pandas as pd
from pyspark.sql import Row
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
rdd = spark.sparkContext.parallelize([
    (1, 4., "GFG1", date(2000, 8, 1), datetime(2000, 8, 1, 12, 0)),
    (2, 8., "GFG2", date(2000, 6, 2), datetime(2000, 6, 2, 12, 0)),
    (3, 5., "GFG3", date(2000, 5, 3), datetime(2000, 5, 3, 12, 0))
])
df = spark.createDataFrame(rdd, schema=["a", "b", "c", "d", "e"])

df.show()
df.printSchema()
```

`pyspark4`
Using RDD

4. **Create DataFrame from a CSV File**
PySpark can load data from a CSV file into a DataFrame. Here we use a random dataset for implementation.

Explanation:
- `df = spark.createDataFrame(pd.read_csv("sample_data/train_dataset-1.csv"))`: Reads a CSV into Pandas, then converts to PySpark DataFrame.

```python
from datetime import datetime, date
import pandas as pd
from pyspark.sql import Row
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame(pd.read_csv("sample_data/train_dataset-1.csv"))

df.show()
df.printSchema()
```

`pyspark5`
Using a CSV File

5. **Create PySpark DataFrame from Text File**
If data is stored in a plain text file, load each line as a row using `read.text()` or via Pandas.

Explanation:
- `df = spark.createDataFrame(pd.read_csv("sample_data/text_file.txt", delimiter="\\t"))`: Reads a tab-delimited text file into Pandas, then converts to PySpark DataFrame.

```python
from datetime import datetime, date
import pandas as pd
from pyspark.sql import Row
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame(pd.read_csv("sample_data/text_file.txt", delimiter="\\t"))

df.show()
df.printSchema()
```

`pyspark4`
Using a text file

6. **Create DataFrame from JSON**
JSON is a common format used for structured data. We can load JSON files into a PySpark DataFrame.

Explanation:
- `df = spark.createDataFrame(pd.read_json("sample_data/json_data.json"))`: Reads JSON into Pandas and converts to PySpark DataFrame.

```python
from datetime import datetime, date
import pandas as pd
from pyspark.sql import Row
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame(pd.read_json("sample_data/json_data.json"))

df.show()
df.printSchema()
```

`pyspark7`
Using a JSON file

PySpark's process of large-scale datasets using DataFrames and its integration with Spark's distributed computing framework makes it important for data science work.

**How to Create a PySpark DataFrame from Multiple Lists?**

In this section, we discuss how to create a PySpark DataFrame from multiple Python lists.

**Approach**
1. Create data in multiple lists and provide column names in another list.
2. Use the `zip` method to combine the lists:
   `zip(list1, list2, ..., listn)`
3. Pass the zipped data to `spark.createDataFrame()`:
   `dataframe = spark.createDataFrame(data, columns)`

**Example 1: Create DataFrame from Two Lists**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of data
data = [1, 2, 3]
data1 = ["sravan", "bobby", "ojaswi"]

# specify column names
columns = ["ID", "NAME"]

# creating a DataFrame by zipping the two lists
dataframe = spark.createDataFrame(zip(data, data1), columns)

# show DataFrame
dataframe.show()
```


**Create PySpark DataFrame from Dictionary**

In this section, we discuss creating a PySpark DataFrame from a dictionary. We use `spark.createDataFrame()` which accepts:
- `data`: the dictionary data for the DataFrame
- `columns`: optional list of column names

**Example 1: Create a DataFrame from One Dictionary**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of data with a dictionary
data = [{"student_id": 12, "name": "sravan",
         "address": "kakumanu"}]

# creating a DataFrame
dataframe = spark.createDataFrame(data)

# show DataFrame
dataframe.show()
```


**Custom Row (List of CustomTypes) to PySpark DataFrame**

In this section, we learn how to create a PySpark DataFrame from a list of custom objects, where each object represents a row. This approach is useful when your data is already modeled as Python objects and you want to convert it into a distributed DataFrame for analysis.

**Syntax of CustomType Class**

```python
class CustomType:

    def __init__(self, name, age, salary):

        self.name = name

        self.age = age

        self.salary = salary
```

Explanation:
- `class` defines a new class.
- `CustomType` is the class name.
- `__init__` initializes the object with `name`, `age`, and `salary`.
- `self` refers to the object itself.
- `self.property = value` assigns values to object attributes.

**Approach 1: Convert Custom Objects to Row Objects**
In this approach, we convert custom objects to `Row` objects and then create a DataFrame.

Steps:
1. Import `Row` and create a SparkSession.
2. Define the `CustomType` class with `name`, `age`, and `salary`.
3. Create a list of `CustomType` objects.
4. Convert the list into `Row` objects using list comprehension.
5. Use `createDataFrame()` to build the DataFrame.
6. Display the DataFrame with `show()`.

```python
# Importing required modules
from pyspark.sql import Row
from pyspark.sql import SparkSession

# Create a SparkSession
spark = SparkSession.builder.appName("MyApp").getOrCreate()

# Define a custom class to represent a row in the DataFrame
class CustomType:
    def __init__(self, name, age, salary):
        self.name = name
        self.age = age
        self.salary = salary

# Create a list of CustomType objects
data = [CustomType("John", 30, 5000),
        CustomType("Mary", 25, 6000),
        CustomType("Mike", 35, 7000)]

# Convert the list of CustomType objects to Row objects
rows = [Row(name=d.name, age=d.age, salary=d.salary) for d in data]

# Create a DataFrame from the list of Row objects
df = spark.createDataFrame(rows)

# Show the DataFrame
df.show()
```

Custom row (List of CustomTypes) to PySpark DataFrame

**Approach 2: Convert Custom Objects to RDD**
In this approach, we parallelize the list into an RDD and then convert it to a DataFrame.

Steps:
1. Import SparkSession and define `CustomType`.
2. Create a list of `CustomType` objects.
3. Use `spark.sparkContext.parallelize()` to create an RDD.
4. Convert the RDD into a DataFrame using `createDataFrame()`.
5. Display the DataFrame.

```python
from pyspark.sql import Row
from pyspark.sql import SparkSession

# Create a SparkSession
spark = SparkSession.builder.appName("Metadata").getOrCreate()

# Define a custom class to represent a row in the DataFrame
class CustomType:
    def __init__(self, name, age, salary):
        self.name = name
        self.age = age
        self.salary = salary

# Create a list of CustomType objects
data = [CustomType("John", 30, 5000),
        CustomType("Mary", 25, 6000),
        CustomType("Mike", 35, 7000)]

rdd = spark.sparkContext.parallelize(data)

# Create a DataFrame from the RDD
df = spark.createDataFrame(rdd)

# Show the DataFrame
df.show()
```

Custom row (List of CustomTypes) to PySpark DataFrame

**Approach 3: Use Explicit Schema with Dictionaries**
In this approach, define a schema with `StructType`, then create a DataFrame from dictionaries matching that schema.

Steps:
1. Define the schema using `StructType` and `StructField`.
2. Create a list of dictionaries matching the schema fields.
3. Create the DataFrame with `createDataFrame(data, schema)`.
4. Display the DataFrame.

```python
# Importing required modules
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql import Row

# Create a SparkSession
spark = SparkSession.builder.appName("Myapp").getOrCreate()

# Step 1: Define the schema for the DataFrame
schema = StructType([
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("salary", IntegerType(), True)
])

# Step 2: Create a list of custom objects
data = [{"name": "John", "age": 30, "salary": 5000},
        {"name": "Mary", "age": 25, "salary": 6000},
        {"name": "Mike", "age": 35, "salary": 7000}]

# Step 3: Create the DataFrame
df = spark.createDataFrame(data, schema)

# Step 4: Show the DataFrame
df.show()
```

Custom row (List of CustomTypes) to PySpark DataFrame

All three approaches produce the same result: a DataFrame with columns `name`, `age`, and `salary`, and three rows of data.

**PySpark - Apply Custom Schema to a DataFrame**

In this section, we apply a custom schema to a DataFrame using PySpark in Python. By default, PySpark infers schema from data, but you can define a schema explicitly to control column names, data types, nullability, and metadata.

**What Is Schema?**
The schema is the structure of a DataFrame. It includes column names, data types, nullability, and metadata. You can view it using `printSchema()`. Schemas are defined using `StructType` (a collection of `StructField` objects).

**Methods to Apply Custom Schema**
1. Apply custom schema by changing the column names.
2. Apply custom schema by changing column types.
3. Apply custom schema by changing metadata.

**Method 1: Apply Custom Schema by Changing Column Names**
When a CSV is loaded, it has a default schema. You can override it with your own schema definition.

Syntax:

`StructType(StructField("column_name", column_type(), nullable))`

Parameters:
- `column_name`: New column name.
- `column_type`: Data type for the column.
- `nullable`: `True` or `False` indicating whether null values are allowed.

Example:

```python
# PySpark - Apply custom schema to a DataFrame by changing names

# Import the libraries
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Create a SparkSession
spark_session = SparkSession.builder.getOrCreate()

# Define the structure for the DataFrame
schema = StructType([
    StructField("Student_Name", StringType(), True),
    StructField("Student_Age", IntegerType(), True),
    StructField("Student_Subject", StringType(), True),
    StructField("Student_Class", IntegerType(), True),
    StructField("Student_Fees", IntegerType(), True)
])

# Apply custom schema to the CSV
df = spark_session.read.format("csv").schema(schema).option(
    "header", True).load("sample_data/student_data.csv")

# Display the updated schema
df.printSchema()
```


```
root
 |-- Student_Name: string (nullable = true)
 |-- Student_Age: integer (nullable = true)
 |-- Student_Subject: string (nullable = true)
 |-- Student_Class: integer (nullable = true)
 |-- Student_Fees: integer (nullable = true)
```

**Method 2: Apply Custom Schema by Changing Column Types**
You can change column types after loading data (e.g., casting integers to floats).

Example:

```python
# Apply custom schema to a DataFrame by changing column type

from pyspark.sql import SparkSession

# Create a SparkSession
spark_session = SparkSession.builder.getOrCreate()

# Read the CSV file
data_frame = spark_session.read.csv(
    "sample_data/student_data.csv",
    sep=",", inferSchema=True, header=True
)

# Change the data type of column "fees"
data_frame1 = data_frame.withColumn(
    "fees", data_frame["fees"].cast("float")
)

# Display the updated schema
data_frame1.printSchema()
```


```
root
 |-- name: string (nullable = true)
 |-- age: integer (nullable = true)
 |-- subject: string (nullable = true)
 |-- class: integer (nullable = true)
 |-- fees: float (nullable = true)
```

**Method 3: Apply Custom Schema by Changing Metadata**
You can add metadata (descriptions) to columns in the schema.

Example:

```python
# PySpark - Apply custom schema to a DataFrame by changing metadata

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Create a SparkSession
spark_session = SparkSession.builder.getOrCreate()

# Define schema with metadata
schema = StructType([
    StructField("Student_Name", StringType(), True,
                metadata={"desc": "Name of the student"}),
    StructField("Student_Age", IntegerType(), True,
                metadata={"desc": "Age of the student"}),
    StructField("Student_Subject", StringType(), True,
                metadata={"desc": "Subject of the student"}),
    StructField("Student_Class", IntegerType(), True,
                metadata={"desc": "Class of the student"}),
    StructField("Student_Fees", IntegerType(), True,
                metadata={"desc": "Fees of the student"})
])

# Apply schema to the CSV
df = spark_session.read.format("csv").schema(
    schema).option("header", True).load("sample_data/student_data.csv")

# Display the updated schema
df.printSchema()

# Display metadata for each column
for i in range(len(df.columns)):
    desc = df.schema.fields[i].metadata["desc"]
    print("Column ", i + 1, ": ", desc)
```


```
root
 |-- Student_Name: string (nullable = true)
 |-- Student_Age: integer (nullable = true)
 |-- Student_Subject: string (nullable = true)
 |-- Student_Class: integer (nullable = true)
 |-- Student_Fees: integer (nullable = true)

Column  1 :  Name of the student
Column  2 :  Age of the student
Column  3 :  Subject of the student
Column  4 :  Class of the student
Column  5 :  Fees of the student
```

**PySpark Join Types - Join Two DataFrames**

In PySpark, joins combine rows from two DataFrames using a common key. Common types include inner, left, right, full outer, left semi, and left anti joins. Each type serves a different purpose for handling matched or unmatched data during merges.

**Join Syntax**

`dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "type")`

Where:
- `dataframe1` is the first DataFrame.
- `dataframe2` is the second DataFrame.
- `column_name` is the join key present in both DataFrames.
- `type` is the join type to perform.

**Create DataFrames for Demonstration**

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d = [["1", "sravan", "company 1"],
     ["2", "ojaswi", "company 1"],
     ["3", "rohith", "company 2"],
     ["4", "sridevi", "company 1"],
     ["5", "bobby", "company 1"]]

cols = ["ID", "Name", "Company"]
df = spark.createDataFrame(d, cols)
df.show()
```


**How to Join on Multiple Columns in PySpark**

In this section, we discuss how to join multiple columns in a PySpark DataFrame using Python.

**Create the First DataFrame**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of employee data
data = [(1, "sravan"), (2, "ojsawi"), (3, "bobby")]

# specify column names
columns = ["ID1", "NAME1"]

# creating a DataFrame from the list of data
dataframe = spark.createDataFrame(data, columns)

dataframe.show()
```


**How to Add a Constant Column in a PySpark DataFrame**

In this section, we see how to add a constant column in a PySpark DataFrame.

It can be done in two ways:
- Using `lit()`
- Using SQL query

**Create DataFrame for Demonstration**

```python
# Create a SparkSession
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

spark = SparkSession.builder.appName("SparkExamples").getOrCreate()

# Create a DataFrame
columns = ["Name", "Course_Name", "Months",
           "Course_Fees", "Discount",
           "Start_Date", "Payment_Done"]
data = [
    ("Amit Pathak", "Python", 3,
     10000, 1000, "02-07-2021", True),
    ("Shikhar Mishra", "Soft skills",
     2, 8000, 800, "07-10-2021", False),
    ("Shivani Suvarna", "Accounting", 6,
     15000, 1500, "20-08-2021", True),
    ("Pooja Jain", "Data Science", 12,
     60000, 900, "02-12-2021", False),
]
df = spark.createDataFrame(data).toDF(*columns)

# View the DataFrame
df.show()
```


**Method 1: Using `lit()`**
The `lit()` function inserts a constant value into all rows.

Syntax:

`df.withColumn("NEW_COL", lit(VALUE))`

Example 1: Add constant value to a column:

```python
df.withColumn("Status", lit(0)).show()
```


Example 2: Add constant values conditionally based on another column:

```python
from pyspark.sql.functions import when, lit, col

df.withColumn(
    "Great_Discount",
    when(col("Discount") >= 1000, lit("Yes")).otherwise(lit("NO"))
).show()
```


**Method 2: Using SQL Query**
Create a temporary view and add a constant column via SQL.

```python
df.registerTempTable("table")
newDF = spark.sql("select *, 1 as newCol from table")
newDF.show()
```


**Create the Second DataFrame**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of employee data
data = [(1, "sravan"), (2, "ojsawi"),
        (3, "bobby"), (4, "rohith"), (5, "gnanesh")]

# specify column names
columns = ["ID2", "NAME2"]

# creating a DataFrame from the list of data
dataframe1 = spark.createDataFrame(data, columns)

dataframe1.show()
```


**Join on Multiple Columns**
We can join on multiple columns using the `join()` function with conditional operators.

Syntax:

`dataframe.join(dataframe1, (dataframe.column1 == dataframe1.column1) & (dataframe.column2 == dataframe1.column2))`

Where:
- `dataframe` is the first DataFrame.
- `dataframe1` is the second DataFrame.
- `column1` is the first matching column in both DataFrames.
- `column2` is the second matching column in both DataFrames.

**Example 1: Join on ID and Name (AND condition)**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of employee data
data = [(1, "sravan"), (2, "ojsawi"), (3, "bobby")]

# specify column names
columns = ["ID1", "NAME1"]

# creating a DataFrame from the list of data
dataframe = spark.createDataFrame(data, columns)

# list of employee data
data = [(1, "sravan"), (2, "ojsawi"), (3, "bobby"),
        (4, "rohith"), (5, "gnanesh")]

# specify column names
columns = ["ID2", "NAME2"]

# creating a DataFrame from the list of data
dataframe1 = spark.createDataFrame(data, columns)

# join based on ID and name column
dataframe.join(
    dataframe1,
    (dataframe.ID1 == dataframe1.ID2) & (dataframe.NAME1 == dataframe1.NAME2)
).show()
```


**Example 2: Join with OR Condition**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of employee data
data = [(1, "sravan"), (2, "ojsawi"), (3, "bobby")]

# specify column names
columns = ["ID1", "NAME1"]

# creating a DataFrame from the list of data
dataframe = spark.createDataFrame(data, columns)

# list of employee data
data = [(1, "sravan"), (2, "ojsawi"), (3, "bobby"),
        (4, "rohith"), (5, "gnanesh")]

# specify column names
columns = ["ID2", "NAME2"]

# creating a DataFrame from the list of data
dataframe1 = spark.createDataFrame(data, columns)

# join based on ID or name column
dataframe.join(
    dataframe1,
    (dataframe.ID1 == dataframe1.ID2) | (dataframe.NAME1 == dataframe1.NAME2)
).show()
```


```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]

cols = ["ID", "salary", "department"]
df1 = spark.createDataFrame(d1, cols)
df1.show()
```


**Inner Join**
This join returns only matching rows from both DataFrames.

Syntax:

`dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "inner")`

Example:

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("join_example").getOrCreate()

d1 = [("1", "sravan", "company 1"),
      ("2", "ojaswi", "company 1"),
      ("3", "rohith", "company 2"),
      ("4", "sridevi", "company 1"),
      ("5", "bobby", "company 1")]
cols1 = ["id", "name", "company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [("1", "45000", "IT"),
      ("2", "145000", "Manager"),
      ("6", "45000", "HR"),
      ("5", "34000", "Sales")]
cols2 = ["id", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.id == df2.id, "inner").show()
```


**Full Outer Join**
This join returns all matching and non‑matching rows. You can use `outer`, `full`, or `fullouter`.

Syntax:
- `outer`: `dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "outer")`
- `full`: `dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "full")`
- `fullouter`: `dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "fullouter")`

Example 1: Using `outer`

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
cols1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
cols2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.ID == df2.ID, "outer").show()
```


Example 2: Using `full`

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
cols1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
cols2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.ID == df2.ID, "full").show()
```


Example 3: Using `fullouter`

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
cols1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
cols2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.ID == df2.ID, "fullouter").show()
```


**Left Join**
Returns all rows from the left DataFrame and only matching rows from the right DataFrame.

Syntax:
- `left`: `dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "left")`
- `leftouter`: `dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "leftouter")`

Example 1: Using `left`

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
cols1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
cols2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.ID == df2.ID, "left").show()
```


Example 2: Using `leftouter`

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
cols1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
cols2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.ID == df2.ID, "leftouter").show()
```


**Right Join**
Returns all rows from the right DataFrame and only matching rows from the left DataFrame.

Syntax:
- `right`: `dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "right")`
- `rightouter`: `dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "rightouter")`

Example 1: Using `right`

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
cols1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
cols2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.ID == df2.ID, "right").show()
```


Example 2: Using `rightouter`

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
col1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, col1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
col2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, col2)

df1.join(df2, df1.ID == df2.ID, "rightouter").show()
```


**Left Semi Join**
Returns rows from the left DataFrame that have a match in the right DataFrame (no right-side columns).

Syntax:

`dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "leftsemi")`

Example:

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
cols1 = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(d1, cols1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
cols2 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(d2, cols2)

df1.join(df2, df1.ID == df2.ID, "leftsemi").show()
```


**Left Anti Join**
Returns rows from the left DataFrame that do not have a match in the right DataFrame.

Syntax:

`dataframe1.join(dataframe2, dataframe1.column_name == dataframe2.column_name, "leftanti")`

Example:

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

d1 = [["1", "sravan", "company 1"],
      ["2", "ojaswi", "company 1"],
      ["3", "rohith", "company 2"],
      ["4", "sridevi", "company 1"],
      ["5", "bobby", "company 1"]]
col1 = ["ID", "NAME", "COMPANY"]
df1 = spark.createDataFrame(d1, col1)

d2 = [["1", "45000", "IT"],
      ["2", "145000", "Manager"],
      ["6", "45000", "HR"],
      ["5", "34000", "Sales"]]
col2 = ["ID", "SALARY", "DEPT"]
df2 = spark.createDataFrame(d2, col2)

df1.join(df2, df1.ID == df2.ID, "leftanti").show()
```


**SQL Expression Joins**
You can also perform joins using Spark SQL by creating temporary views.

Create temp views:

```python
df1.createOrReplaceTempView("student")
df2.createOrReplaceTempView("department")
```

Join using SQL:

```python
spark.sql("""
    SELECT * FROM student
    JOIN department
    ON student.ID = department.ID
""").show()
```

Example: Inner join using SQL

```python
import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sparkdf").getOrCreate()

data = [["1", "sravan", "company 1"],
        ["2", "ojaswi", "company 1"],
        ["3", "rohith", "company 2"],
        ["4", "sridevi", "company 1"],
        ["5", "bobby", "company 1"]]
cols = ["ID", "NAME", "Company"]
df1 = spark.createDataFrame(data, cols)

data1 = [["1", "45000", "IT"],
         ["2", "145000", "Manager"],
         ["6", "45000", "HR"],
         ["5", "34000", "Sales"]]
cols1 = ["ID", "salary", "department"]
df2 = spark.createDataFrame(data1, cols1)

df1.createOrReplaceTempView("student")
df2.createOrReplaceTempView("department")

spark.sql(
    "SELECT * FROM student INNER JOIN department "
    "ON student.ID == department.ID"
).show()
```


**Example 2: Create a DataFrame from Multiple Dictionaries**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of data with three dictionaries
data = [{"student_id": 12, "name": "sravan", "address": "kakumanu"},
        {"student_id": 14, "name": "jyothika", "address": "tenali"},
        {"student_id": 11, "name": "deepika", "address": "repalle"}]

# creating a DataFrame
dataframe = spark.createDataFrame(data)

# show DataFrame
dataframe.show()
```


**Example 2: Create DataFrame from Four Lists**

```python
# importing module
import pyspark

# importing SparkSession from pyspark.sql module
from pyspark.sql import SparkSession

# creating SparkSession and giving an app name
spark = SparkSession.builder.appName("sparkdf").getOrCreate()

# list of data
data = [1, 2, 3]
data1 = ["sravan", "bobby", "ojaswi"]
data2 = ["iit-k", "iit-mumbai", "vignan university"]
data3 = ["AP", "TS", "UP"]

# specify column names
columns = ["ID", "NAME", "COLLEGE", "ADDRESS"]

# creating a DataFrame by zipping the lists
dataframe = spark.createDataFrame(
    zip(data, data1, data2, data3), columns
)

# show DataFrame
dataframe.show()
```


**Method 2: Using toDF()**
After creating the RDD, convert it to a DataFrame using `toDF()` by passing the schema.

Syntax:

```python
df.toDF(schema)
```

```python
# importing necessary libraries
from pyspark.sql import SparkSession

# function to create new SparkSession
def create_session():
  spk = SparkSession.builder \
      .appName("Corona_cases_statewise.com") \
      .getOrCreate()
  return spk

# function to create RDD
def create_RDD(sc, data):
  df = sc.parallelize(data)
  return df

# function to convert RDD to dataframe
def RDD_to_df(df, schema):

  # converting RDD to dataframe using toDF()
  # in which we are passing schema of df
  df = rd_df.toDF(schema)
  return df

if __name__ == "__main__":

  input_data = [("Uttar Pradesh", 122000, 89600, 12238),
                ("Maharashtra", 454000, 380000, 67985),
                ("Tamil Nadu", 115000, 102000, 13933),
                ("Karnataka", 147000, 111000, 15306),
                ("Kerala", 153000, 124000, 5259)]

  # calling function to create SparkSession
  spark = create_session()

  # creating spark context object
  sc = spark.sparkContext

  # calling function to create RDD
  rd_df = create_RDD(sc, input_data)

  schema_lst = ["State", "Cases", "Recovered", "Deaths"]

  # calling function to convert RDD to dataframe
  converted_df = RDD_to_df(rd_df, schema_lst)

  # visualizing the schema and dataframe
  converted_df.printSchema()
  converted_df.show()
```

Code Examples and Assignments
-----------------------------

File: AppSample.py
```python
from pyspark.sql import SparkSession

def create_session():
    spk = SparkSession.builder \
        .master("local") \
        .appName("Product_details.com") \
        .getOrCreate()
    return spk

def create_df(spark, data, schema):
    df1 = spark.createDataFrame(data, schema)
    return df1

if __name__ == "__main__":
    spark = create_session()

    input_data = [("Mobile(Fluid Black, 8GB RAM, 128GB Storage)",
                   112345, 4.0, 12499),
                  ("LED TV", 114567, 4.2, 49999),
                  ("Refrigerator", 123543, 4.4, 13899),
                  ("6.5 kg Fully-Automatic Top Loading Washing Machine "
                   "(WA65A4002VS/TL, Imperial Silver, Center Jet Technology)",
                   113465, 3.9, 6999),
                  ("T-shirt", 124378, 4.1, 1999),
                  ("Jeans", 126754, 3.7, 3999),
                  ("Men's Casual Shoes in White Sneakers for Outdoor and "
                   "Daily use", 134565, 4.7, 1499),
                  ("Vitamin C Ultra Light Gel Oil-Free Moisturizer",
                   145234, 4.6, 999)]

    schema = ["Name", "ID", "Rating", "Price"]

    df = create_df(spark, input_data, schema)
    df.show(truncate=True)
```

File: 00_spark_session.py
```python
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
```

File: 01_rdd_dataframe_creation.py
```python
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
```

File: 02_data_loading.py
```python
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
```

File: 03_basic_transformations_joins.py
```python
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


def _sample_dfs(spark):
    customers = spark.createDataFrame(
        [(1, "Asha"), (2, "Bala"), (3, "Chin")], ["customer_id", "name"]
    )
    orders = spark.createDataFrame(
        [(101, 1, 250.0), (102, 2, 300.0), (103, 1, 120.0)],
        ["order_id", "customer_id", "amount"],
    )
    profiles = spark.createDataFrame(
        [(1, "Delhi"), (2, "Mumbai"), (4, "Pune")],
        ["customer_id", "city"],
    )
    return customers, orders, profiles


def example_filter_and_map():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Basic Transformations (filter + map).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Basic Transformations (filter + map)")
    spark = get_spark("basic-transformations")
    rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5, 6])
    even = rdd.filter(lambda x: x % 2 == 0)
    squared = even.map(lambda x: x * x)
    print("Even squared:", squared.collect())
    stop_spark(spark)


def example_dataframe_filter():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: DataFrame filter and select.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: DataFrame filter and select")
    spark = get_spark("df-filter")
    df = spark.createDataFrame(
        [("A", 10), ("B", 20), ("C", 5), ("D", 12)], ["item", "qty"]
    )
    df.filter(F.col("qty") >= 10).select("item", "qty").show()
    stop_spark(spark)


def example_join_inner_left():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Join Types (inner, left).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Join Types (inner, left)")
    spark = get_spark("join-inner-left")
    customers, orders, _ = _sample_dfs(spark)
    customers.join(orders, on="customer_id", how="inner").show()
    customers.join(orders, on="customer_id", how="left").show()
    stop_spark(spark)


def example_join_right_full():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Join Types (right, full).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Join Types (right, full)")
    spark = get_spark("join-right-full")
    customers, orders, _ = _sample_dfs(spark)
    customers.join(orders, on="customer_id", how="right").show()
    customers.join(orders, on="customer_id", how="full").show()
    stop_spark(spark)


def example_join_leftsemi_leftanti():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Join Types (leftsemi, leftanti).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Join Types (leftsemi, leftanti)")
    spark = get_spark("join-leftsemi-leftanti")
    customers, orders, _ = _sample_dfs(spark)
    customers.join(orders, on="customer_id", how="leftsemi").show()
    customers.join(orders, on="customer_id", how="leftanti").show()
    stop_spark(spark)


def example_join_multiple_columns_with_list():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Join on Multiple Columns (list).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Join on Multiple Columns (list)")
    spark = get_spark("join-multi-list")
    left = spark.createDataFrame(
        [("A", "2024-01", 10), ("A", "2024-02", 12), ("B", "2024-01", 7)],
        ["store", "month", "sales"],
    )
    right = spark.createDataFrame(
        [("A", "2024-01", "north"), ("A", "2024-02", "north"), ("C", "2024-01", "west")],
        ["store", "month", "region"],
    )
    left.join(right, on=["store", "month"], how="inner").show()
    stop_spark(spark)


def example_join_multiple_columns_with_expression():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: Join on Multiple Columns (expression).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: Join on Multiple Columns (expression)")
    spark = get_spark("join-multi-expression")
    left = spark.createDataFrame(
        [(1, "A", 100), (2, "B", 150)], ["id", "type", "value"]
    )
    right = spark.createDataFrame(
        [(1, "A", "ok"), (2, "C", "mismatch")], ["id", "type", "status"]
    )
    condition = (left["id"] == right["id"]) & (left["type"] == right["type"])
    left.join(right, on=condition, how="inner").show()
    stop_spark(spark)


def main():
    example_filter_and_map()
    example_dataframe_filter()
    example_join_inner_left()
    example_join_right_full()
    example_join_leftsemi_leftanti()
    example_join_multiple_columns_with_list()
    example_join_multiple_columns_with_expression()


if __name__ == "__main__":
    main()
```

File: 04_column_operations.py
```python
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
```

File: 05_data_cleaning_nulls.py
```python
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
```

File: 06_string_array_ops.py
```python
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
```

File: 07_filtering_selection.py
```python
"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from pyspark.sql import functions as F
from pyspark.sql import types as T

from _spark_util import get_spark, stop_spark, print_title


def example_where_filter_expression():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Where Filter (SQL expression).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Where Filter (SQL expression)")
    spark = get_spark("where-filter-sql")
    df = spark.createDataFrame(
        [("A", 10), ("B", 5), ("C", 20)], ["item", "qty"]
    )
    df.where("qty >= 10").show()
    stop_spark(spark)


def example_where_filter_column():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Where Filter (column expression).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Where Filter (column expression)")
    spark = get_spark("where-filter-col")
    df = spark.createDataFrame(
        [("A", 10), ("B", 5), ("C", 20)], ["item", "qty"]
    )
    df.filter(F.col("qty") >= 10).show()
    stop_spark(spark)


def example_groupby_and_filter_having():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: GroupBy and Filter (having-like).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: GroupBy and Filter (having-like)")
    spark = get_spark("groupby-filter-having")
    df = spark.createDataFrame(
        [("A", 10), ("A", 12), ("B", 5), ("B", 7)], ["item", "qty"]
    )
    df.groupBy("item").agg(F.sum("qty").alias("total_qty")).filter(
        F.col("total_qty") >= 15
    ).show()
    stop_spark(spark)


def example_groupby_and_filter_counts():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: GroupBy and Filter (count).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: GroupBy and Filter (count)")
    spark = get_spark("groupby-filter-count")
    df = spark.createDataFrame(
        [("A", 10), ("A", 12), ("B", 5), ("B", 7), ("B", 9)],
        ["item", "qty"],
    )
    df.groupBy("item").count().filter(F.col("count") >= 3).show()
    stop_spark(spark)


def example_count_distinct():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: Count Distinct.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: Count Distinct")
    spark = get_spark("count-distinct")
    df = spark.createDataFrame(
        [("A", "x"), ("A", "y"), ("A", "x")], ["item", "tag"]
    )
    df.agg(F.countDistinct("tag").alias("distinct_tags")).show()
    stop_spark(spark)


def example_count_distinct_multiple():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: Count Distinct (multiple columns).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: Count Distinct (multiple columns)")
    spark = get_spark("count-distinct-multi")
    df = spark.createDataFrame(
        [("A", "x"), ("A", "y"), ("B", "x")], ["item", "tag"]
    )
    df.agg(F.countDistinct("item", "tag").alias("distinct_pairs")).show()
    stop_spark(spark)


def example_show_distinct_values():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 7: Show Distinct Column Values.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 7: Show Distinct Column Values")
    spark = get_spark("show-distinct")
    df = spark.createDataFrame([("A",), ("B",), ("A",)], ["item"])
    df.select("item").distinct().show()
    stop_spark(spark)


def example_show_distinct_values_dropdup():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 8: Show Distinct Column Values (dropDuplicates).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 8: Show Distinct Column Values (dropDuplicates)")
    spark = get_spark("show-distinct-dropdup")
    df = spark.createDataFrame([("A", 1), ("A", 2), ("B", 1)], ["item", "id"])
    df.dropDuplicates(["item"]).show()
    stop_spark(spark)


def example_select_columns_by_type():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 9: Select Columns by Type.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 9: Select Columns by Type")
    spark = get_spark("select-by-type")
    df = spark.createDataFrame(
        [("A", 10, 1.5)], ["item", "qty", "price"]
    )
    numeric_cols = [
        f.name
        for f in df.schema.fields
        if isinstance(f.dataType, (T.IntegerType, T.DoubleType))
    ]
    df.select(numeric_cols).show()
    stop_spark(spark)


def example_select_columns_by_type_string():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 10: Select Columns by Type (string).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 10: Select Columns by Type (string)")
    spark = get_spark("select-by-type-string")
    df = spark.createDataFrame(
        [("A", 10, 1.5)], ["item", "qty", "price"]
    )
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    df.select(string_cols).show()
    stop_spark(spark)


def example_get_specific_row_first():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 11: Get Specific Row (first).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 11: Get Specific Row (first)")
    spark = get_spark("get-row-first")
    df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "grade"])
    print("First row:", df.first())
    stop_spark(spark)


def example_get_specific_row_by_index():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 12: Get Specific Row (collect index).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 12: Get Specific Row (collect index)")
    spark = get_spark("get-row-index")
    df = spark.createDataFrame([(1, "A"), (2, "B"), (3, "C")], ["id", "grade"])
    row = df.orderBy("id").collect()[1]
    print("Second row:", row)
    stop_spark(spark)


def main():
    example_where_filter_expression()
    example_where_filter_column()
    example_groupby_and_filter_having()
    example_groupby_and_filter_counts()
    example_count_distinct()
    example_count_distinct_multiple()
    example_show_distinct_values()
    example_show_distinct_values_dropdup()
    example_select_columns_by_type()
    example_select_columns_by_type_string()
    example_get_specific_row_first()
    example_get_specific_row_by_index()


if __name__ == "__main__":
    main()
```

File: 08_sorting_ordering.py
```python
"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from pyspark.sql import functions as F
from pyspark.sql import Window

from _spark_util import get_spark, stop_spark, print_title


def example_orderby_and_sort():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: orderBy and sort (same behavior).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: orderBy and sort (same behavior)")
    spark = get_spark("orderby-sort")
    df = spark.createDataFrame(
        [("A", 10), ("C", 5), ("B", 12)], ["item", "qty"]
    )
    df.orderBy("item").show()
    df.sort("qty").show()
    stop_spark(spark)


def example_sort_columns_asc_desc():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Sort Columns Asc/Desc.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Sort Columns Asc/Desc")
    spark = get_spark("sort-asc-desc")
    df = spark.createDataFrame(
        [("A", 10), ("C", 5), ("B", 12)], ["item", "qty"]
    )
    df.orderBy(F.col("qty").desc(), F.col("item").asc()).show()
    stop_spark(spark)


def example_sort_within_groups_row_number():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: Sort Within Groups (row_number).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: Sort Within Groups (row_number)")
    spark = get_spark("sort-within-groups")
    df = spark.createDataFrame(
        [("A", "x", 10), ("A", "y", 15), ("B", "x", 8), ("B", "y", 20)],
        ["group", "item", "qty"],
    )
    w = Window.partitionBy("group").orderBy(F.col("qty").desc())
    df.withColumn("rn", F.row_number().over(w)).show()
    stop_spark(spark)


def example_sort_within_groups_rank():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: Sort Within Groups (rank).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: Sort Within Groups (rank)")
    spark = get_spark("sort-within-groups-rank")
    df = spark.createDataFrame(
        [("A", "x", 10), ("A", "y", 10), ("B", "x", 8), ("B", "y", 20)],
        ["group", "item", "qty"],
    )
    w = Window.partitionBy("group").orderBy(F.col("qty").desc())
    df.withColumn("rank", F.rank().over(w)).show()
    stop_spark(spark)


def main():
    example_orderby_and_sort()
    example_sort_columns_asc_desc()
    example_sort_within_groups_row_number()
    example_sort_within_groups_rank()


if __name__ == "__main__":
    main()
```

File: 09_mllib_examples.py
```python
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
```

File: 10_partitioning_performance.py
```python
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
```

File: 11_udfs.py
```python
"""PySpark step-by-step notes for this program.

Steps used in each example:
1. Start or reuse a SparkSession.
2. Build small sample data in-memory.
3. Apply the operation demonstrated in the example.
4. Show or print results for quick inspection.
5. Stop the SparkSession to release resources.
"""

from pyspark.sql import functions as F
from pyspark.sql import types as T

from _spark_util import get_spark, stop_spark, print_title


def example_sort_list_using_udf():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: Sort List Using UDF.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: Sort List Using UDF")
    spark = get_spark("udf-sort-list")
    df = spark.createDataFrame([([3, 1, 2],), ([5, 4],)], ["nums"])

    def sort_list(values):
        return sorted(values) if values is not None else None

    sort_udf = F.udf(sort_list, T.ArrayType(T.IntegerType()))
    df.withColumn("sorted_nums", sort_udf("nums")).show()
    stop_spark(spark)


def example_sort_list_using_builtin():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: Sort List Using Built-in array_sort.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: Sort List Using Built-in array_sort")
    spark = get_spark("builtin-sort-list")
    df = spark.createDataFrame([([3, 1, 2],), ([5, 4],)], ["nums"])
    df.withColumn("sorted_nums", F.array_sort("nums")).show()
    stop_spark(spark)


def example_maptype_udf():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: MapType in UDF.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: MapType in UDF")
    spark = get_spark("udf-maptype")
    df = spark.createDataFrame(
        [("A", 10), ("A", 20), ("B", 5)], ["key", "value"]
    )

    def to_map(k, v):
        return {k: int(v)}

    map_udf = F.udf(to_map, T.MapType(T.StringType(), T.IntegerType()))
    df.withColumn("kv_map", map_udf("key", "value")).show(truncate=False)
    stop_spark(spark)


def example_maptype_builtin():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: MapType Using Built-in Functions.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: MapType Using Built-in Functions")
    spark = get_spark("maptype-builtin")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["key", "value"])
    df.withColumn("kv_map", F.map_from_arrays(F.array("key"), F.array("value"))).show(
        truncate=False
    )
    stop_spark(spark)


def main():
    example_sort_list_using_udf()
    example_sort_list_using_builtin()
    example_maptype_udf()
    example_maptype_builtin()


if __name__ == "__main__":
    main()
```

File: 12_aggregations_collection.py
```python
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


def example_groupby_sum_count():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 1: GroupBy + sum + count.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 1: GroupBy + sum + count")
    spark = get_spark("groupby-sum-count")
    df = spark.createDataFrame(
        [("A", 10), ("A", 12), ("B", 5), ("B", 7)], ["item", "qty"]
    )
    df.groupBy("item").agg(
        F.sum("qty").alias("total_qty"), F.count("*").alias("rows")
    ).show()
    stop_spark(spark)


def example_groupby_multiple_columns():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 2: GroupBy Multiple Columns.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 2: GroupBy Multiple Columns")
    spark = get_spark("groupby-multi")
    df = spark.createDataFrame(
        [("A", "north", 10), ("A", "south", 12), ("B", "north", 7)],
        ["item", "region", "qty"],
    )
    df.groupBy("item", "region").agg(F.avg("qty").alias("avg_qty")).show()
    stop_spark(spark)


def example_sum_function_global():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 3: sum() Function (global).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 3: sum() Function (global)")
    spark = get_spark("sum-global")
    df = spark.createDataFrame([("A", 10), ("B", 20)], ["item", "qty"])
    df.agg(F.sum("qty").alias("total_qty")).show()
    stop_spark(spark)


def example_sum_function_by_group():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 4: sum() Function (grouped).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 4: sum() Function (grouped)")
    spark = get_spark("sum-grouped")
    df = spark.createDataFrame([("A", 10), ("A", 20), ("B", 5)], ["item", "qty"])
    df.groupBy("item").sum("qty").show()
    stop_spark(spark)


def example_collect_to_driver():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 5: collect() Function (DataFrame).
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 5: collect() Function (DataFrame)")
    spark = get_spark("collect-df")
    df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "grade"])
    rows = df.collect()
    print("Collected rows:", rows)
    stop_spark(spark)


def example_collect_list_and_set():
    """Steps:
    1. Start or reuse a SparkSession.
    2. Create sample data or inputs for this example.
    3. Perform: Example 6: collect_list / collect_set.
    4. Show or print the result for quick inspection.
    5. Stop the SparkSession to release resources.
    """
    print_title("Example 6: collect_list / collect_set")
    spark = get_spark("collect-list-set")
    df = spark.createDataFrame([("A", 1), ("A", 2), ("A", 1)], ["item", "qty"])
    df.groupBy("item").agg(
        F.collect_list("qty").alias("qty_list"),
        F.collect_set("qty").alias("qty_set"),
    ).show(truncate=False)
    stop_spark(spark)


def main():
    example_groupby_sum_count()
    example_groupby_multiple_columns()
    example_sum_function_global()
    example_sum_function_by_group()
    example_collect_to_driver()
    example_collect_list_and_set()


if __name__ == "__main__":
    main()
```

File: 13_core_modules_examples.py
```python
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
```

File: _spark_util.py
```python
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
```
