# Assignment 2 — Sales Data Processing and Business Intelligence Using Spark DataFrames

## Requirements
- JDK 8/11/17 (JDK 17 recommended)
- Scala 2.12.18
- sbt 1.10.7
- Apache Spark 3.5.5 dependency (resolved by sbt)

## Structure
- `src/main/scala/SalesDataFrameAnalysis.scala` — complete Spark DataFrame implementation
- `data/sales_transactions.csv` — synthetic CSV dataset, under 10 MB
- `Assignment_Report.md` — assignment explanation and RDD/DataFrame comparison
- `build.sbt` — Scala/Spark dependencies

## Run on Windows PowerShell
From the extracted project directory:

```powershell
sbt compile
sbt "run data/sales_transactions.csv output"
```

The first run downloads dependencies and may take a few minutes. If `sbt` is not recognized, install SBT from https://www.scala-sbt.org/download.html, restart PowerShell, and verify with `sbt --version`.

## What the program does
1. Loads CSV into a Spark DataFrame.
2. Displays schema and row structure.
3. Finds missing and invalid records (blank fields, non-numeric quantity/price, invalid dates).
4. Creates `TotalSales = QuantitySold * UnitPrice` for valid rows.
5. Calculates category revenue.
6. Finds top five products by total quantity sold (tie-breaker: product revenue).
7. Calculates location-wise revenue.
8. Filters transactions with total sales greater than INR 10,000.
9. Prints query plans using `explain(true)` and writes analytical outputs to `output/`.

## Spark UI / DAG
Run the application and open http://localhost:4040 before it exits. Use Jobs and Stages to inspect the DAG, and SQL to inspect DataFrame query execution. The UI exists only while the Spark application is running. Capture screenshots for your submission.

## Dataset
The CSV is synthetic and generated specifically for this assignment (86 rows including six intentionally incomplete/invalid rows). It has no original third-party dataset download URL. The data file is included in this repository.
