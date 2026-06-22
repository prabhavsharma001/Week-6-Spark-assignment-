# Spark Assignment – PySpark Concepts and Code

---

## Q1: Roles of Driver, Cluster Manager, and Executor

**Driver** is basically the brain of the application. It's where your `main()` runs, where the SparkContext gets created, and it's responsible for converting your code into a DAG and then breaking that into stages and tasks. It also talks to the Cluster Manager to ask for resources.

**Cluster Manager** sits in between the Driver and the actual worker machines. Its job is just resource allocation — it doesn't know or care about what your Spark job is doing. YARN, Kubernetes, and Spark Standalone are common options here.

**Executors** are the ones doing the real work. They're JVM processes on worker nodes. Each executor gets a set of tasks from the Driver, runs them, and sends results back. They also handle caching if you call `.cache()` or `.persist()`.

```
Driver  →  asks for resources  →  Cluster Manager
Driver  →  sends tasks         →  Executors
Executors  →  return results   →  Driver
```

One thing worth noting: each Spark application gets its own executors, so there's no interference between jobs running on the same cluster.

---

## Q2: How Lazy Evaluation Improves Performance

When you write a chain of transformations in Spark, nothing actually runs. Spark just records what you want to do as a DAG. Execution only starts when you call an action like `show()`, `count()`, or `write()`.

This matters because Spark gets to look at the entire plan before executing anything. So if you filter early and then join, Spark can figure out that it should push the filter down and reduce the data before the expensive join — instead of just blindly executing line by line.

A simple example:

```python
# none of this runs yet
df = spark.read.csv("data/source.csv", header=True, inferSchema=True)
df2 = df.filter(df["category"] == "Electronics")
df3 = df2.select("product_id", "price")

# this triggers execution
df3.show()
```

When `show()` is called, the Catalyst Optimizer looks at the full DAG, rewrites it into an optimized physical plan, and then runs it. Without lazy evaluation, each line would execute immediately with no chance to optimize across steps.

---

## Q3: Reading a CSV File

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ReadCSV").getOrCreate()

df = spark.read.csv("data/source.csv", header=True, inferSchema=True)

df.printSchema()
df.show(5)
```

`header=True` tells Spark to use the first row as column names. `inferSchema=True` makes Spark do a pass over the file to figure out data types automatically — useful for quick exploration, but for large files it's better to define the schema manually to avoid that extra scan.

---

## Q4: CSV vs Parquet

CSV is row-based — each line in the file is one record. When you read it, Spark has to go through every column in every row even if you only need two columns. There's no compression by default and no embedded schema.

Parquet is columnar — data is stored column by column. If your query only needs `product_id` and `price`, Spark reads just those two columns off disk and skips everything else. It also compresses well (Snappy by default) and stores min/max stats per row group which enables predicate pushdown.

| | CSV | Parquet |
|---|---|---|
| Layout | Row-based | Columnar |
| Schema | None (inferred or manual) | Embedded |
| Compression | No | Yes (Snappy/GZIP) |
| Predicate Pushdown | No | Yes |
| Column pruning | No | Yes |
| File size | Larger | Smaller |

For any analytical workload where you're selecting a few columns from a wide table, Parquet is significantly faster. CSV still makes sense for raw data exchange or when the file needs to be human-readable.

---

## Q5: Select product_id and price Where category is Electronics

```python
df_electronics = df.filter(df["category"] == "Electronics") \
                   .select("product_id", "price")

df_electronics.show()
```

Filter before select is generally better practice — reduces the rows first, then picks columns.

---

## Q6: Rename Column and Cast price to Double

```python
from pyspark.sql.functions import col

df = df.withColumnRenamed("old_name", "new_name") \
       .withColumn("price", col("price").cast("double"))

df.printSchema()
```

`withColumnRenamed` just renames — doesn't touch the data. `withColumn` here is replacing the existing `price` column with a cast version. If `price` has values like `"199.99"` stored as strings, this converts them to actual doubles so math operations work correctly.

---

## Q7: How the Lineage Graph Provides Fault Tolerance

Every DataFrame in Spark knows how it was created — what transformations were applied and from which parent. This chain is the lineage graph (DAG). Spark stores this metadata, not the actual data copies.

If a worker node crashes mid-job and loses some partitions, Spark doesn't need to restart the whole job. It looks at the lineage for those lost partitions, traces back to the last stable point (usually the source file), and recomputes just those partitions.

```
source.csv
    ↓
filter(category == 'Electronics')
    ↓
select(product_id, price)
    ↓
[partition 3 lost here] → Spark reruns the above two steps for partition 3 only
```

This is different from how databases do fault tolerance (write-ahead logs, replication). Spark's approach is lighter — it just replays the transformations.

---

## Q8: Filter Orders Where status is Completed AND amount > 1000

```python
df_filtered = df_orders.filter(
    (df_orders["status"] == "Completed") & (df_orders["amount"] > 1000)
)

df_filtered.show()
```

The parentheses around each condition are required in PySpark — without them, operator precedence causes issues and you'll get an error or wrong results.

---

## Q9: Predicate Pushdown in Parquet

When you apply a filter on a Parquet file, Spark doesn't have to load the entire file to find matching rows. Parquet files are split into row groups, and each row group has metadata containing the min and max value for each column.

So if the filter is `amount > 1000` and a row group's max `amount` is 800, Spark skips that row group entirely — doesn't even read it off disk. Only row groups that could possibly contain matching values get loaded.

This is called predicate pushdown — the filter condition is pushed down to the file read level instead of being applied after loading everything into memory.

With CSV this doesn't work at all. Every row has to be read first, then filtered in memory. On large files the difference in I/O and memory usage is significant.

---

## Q10: Add final_price Column with 18% Tax

```python
from pyspark.sql.functions import col, round

df = df.withColumn("final_price", round(col("base_price") * 1.18, 2))

df.show()
```

`withColumn` adds the new column without dropping any existing ones. Used `round(..., 2)` to keep it to 2 decimal places — floating point multiplication otherwise gives values like `199.99000000000001`.

---

## Q11: Transformations vs Actions

Transformations are lazy — they define what to do but don't execute. They return a new DataFrame.

Examples: `filter()`, `select()`, `withColumn()`, `groupBy()`, `join()`

Actions trigger execution of the DAG and either return data to the Driver or write it somewhere.

Examples: `show()`, `count()`, `collect()`, `write()`

```python
# transformations — nothing runs
df2 = df.filter(df["status"] == "Active")
df3 = df2.select("user_id", "name")

# action — DAG executes now
df3.show(10)

# action again — DAG executes again from scratch (unless cached)
df3.count()
```

One thing to keep in mind: if you call multiple actions on the same DataFrame without caching it, Spark recomputes from the beginning each time. For repeated use, `.cache()` helps.

---

## Q12: Read Parquet → Remove Null user_id → Write as CSV

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("NullFilterPipeline").getOrCreate()

df = spark.read.parquet("path/to/input")

df_clean = df.filter(df["user_id"].isNotNull())

df_clean.write.mode("overwrite").option("header", True).csv("path/to/output")
```

Straightforward pipeline — read, filter, write. No data is pulled to the Driver at any point, so this scales to large files without memory issues.

---

## Q13: Client Mode vs Cluster Mode

In **Client Mode**, the Driver runs on the machine that submitted the job — your laptop or a gateway node. The executors still run inside the cluster. If your machine loses connection or goes down, the job fails. This mode is mainly used for development, spark-shell, or Jupyter notebooks where you want logs in your terminal.

In **Cluster Mode**, the Driver itself runs inside the cluster on one of the worker nodes. Once you submit the job, your machine is no longer involved. The job continues even if the submitting machine disconnects. This is the standard for production jobs.

| | Client Mode | Cluster Mode |
|---|---|---|
| Driver runs on | Submitting machine | Worker node in cluster |
| Use case | Dev, debugging, notebooks | Production jobs |
| If client disconnects | Job fails | Job continues |
| Log access | Directly in terminal | From cluster logs |

---

## Q14: Filter for region = North OR priority = High

```python
df_filtered = df.filter(
    (df["region"] == "North") | (df["priority"] == "High")
)

df_filtered.show()
```

`|` is logical OR in PySpark column expressions. Rows where either condition is true are included.

---

## Q15: .show(5) vs .collect() on Large Data

`collect()` brings every single row from every executor back to the Driver as a Python list. If you have a terabyte of data, that's a terabyte trying to fit into the Driver's memory. It will crash with an OOM error, or at best take an extremely long time.

`show(5)` only fetches a small number of rows from the nearest partition — everything else stays in the cluster untouched.

```python
# will crash or hang on large data
rows = df.collect()

# safe — only fetches 5 rows
df.show(5)

# also fine
df.take(10)
```

`collect()` is fine when you know the result is small — like after a `groupBy().count()` that returns 10 rows. For any exploration or debugging on raw/large DataFrames, always use `show()` or `take()`.

---
