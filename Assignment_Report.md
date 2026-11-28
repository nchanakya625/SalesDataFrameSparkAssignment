# Assignment 2: Sales Data Processing and Business Intelligence Using Spark DataFrames

## 1. Aim
To process retail sales transaction data using Apache Spark DataFrames and understand Spark architecture, query optimization, lazy evaluation, and the differences between RDDs and DataFrames.

## 2. Dataset
The supplied CSV contains transaction ID, product name, category, store location, quantity sold, unit price, and transaction date. It is a synthetic dataset created for this assignment, containing 80 regular records and 6 deliberately incomplete or invalid records. The dataset is below 10 MB and has no original third-party download URL.

## 3. DataFrame creation and schema
The program loads the CSV using `spark.read.option("header", "true").csv(...)`. It initially reads values as strings so invalid values can be detected. It then trims text fields, casts quantity and price to numeric types, and parses transaction dates.

## 4. Missing and invalid values
The program identifies records with blank required fields, missing or non-positive quantity/price, failed numeric casts, or an invalid date. These rows are displayed separately. Only valid rows are used for sales calculations.

## 5. Total sales per transaction
For every valid transaction:
`TotalSales = QuantitySold × UnitPrice`

## 6. Required analysis
- **Category revenue:** `groupBy("Category")` with `sum("TotalSales")`.
- **Top five best-selling products:** group by product, sum quantity sold, sort descending by quantity (revenue breaks ties), and select five.
- **Location-wise revenue:** group by store location and sum total sales.
- **High-value transactions:** filter rows where `TotalSales > 10000` (INR).

The program prints all outputs and writes the aggregate result tables as CSV folders under `output/`.

## 7. RDD vs DataFrame
| RDD | DataFrame |
|---|---|
| Distributed collection of objects/records | Distributed data organized into named columns |
| Lower-level functional API | Higher-level relational API |
| No automatic relational schema unless user defines one | Has a schema with column names and data types |
| Programmer controls transformations more directly | Spark SQL optimizer can optimize query plans |
| Useful for unstructured or low-level processing | Convenient for structured data, SQL, aggregation and filtering |

DataFrames are generally preferred for structured analytics because Spark can optimize their logical and physical plans. RDDs provide more low-level control.

## 8. Spark architecture and execution
The **Driver** runs the application, creates the SparkSession/SparkContext, builds the execution plan, and schedules work. The **Cluster Manager** allocates resources. **Executors** run tasks and store cached data on worker nodes. A DataFrame is split into partitions; Spark schedules tasks to process those partitions in parallel. Shuffle operations may move data between executors for grouping and aggregation.

## 9. Lazy evaluation and optimization
DataFrame transformations such as `withColumn`, `filter`, `groupBy`, and `agg` build a logical plan; they do not immediately compute the result. Actions such as `show`, `count`, and writes trigger execution. Catalyst analyzes and optimizes the logical plan, then Spark creates a physical plan. `explain(true)` displays parsed, analyzed, optimized, and physical plans.

## 10. Spark UI and DAG
While the application is running, open `http://localhost:4040`. The Jobs and Stages tabs show jobs, stages, and task execution; the SQL tab shows SQL/DataFrame execution details and plans. Capture screenshots during execution because the UI normally stops when the application ends.

## 11. Conclusion
The assignment demonstrates CSV loading, schema inspection, data quality checks, sales calculation, grouping, aggregation, sorting, filtering, query-plan inspection, and Spark execution monitoring using DataFrames.
