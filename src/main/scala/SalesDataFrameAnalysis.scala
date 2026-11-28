import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object SalesDataFrameAnalysis {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Sales Data Processing and Business Intelligence")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val inputPath = if (args.nonEmpty) args(0) else "data/sales_transactions.csv"
    val outputPath = if (args.length > 1) args(1) else "output"

    try {
      // Read as strings first so malformed values can be identified rather than silently lost.
      val rawDF = spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .csv(inputPath)

      println("\\n========== RAW DATA ==========")
      rawDF.show(20, truncate = false)

      println("\\n========== SCHEMA ==========")
      rawDF.printSchema()
      println(s"Raw row count: ${rawDF.count()}")

      // Convert blank strings to null and cast fields to their intended types.
      val typedDF = rawDF
        .withColumn("TransactionID", trim(col("TransactionID")))
        .withColumn("ProductName", trim(col("ProductName")))
        .withColumn("Category", trim(col("Category")))
        .withColumn("StoreLocation", trim(col("StoreLocation")))
        .withColumn("Quantity", trim(col("QuantitySold")).cast(IntegerType))
        .withColumn("Price", trim(col("UnitPrice")).cast(DecimalType(12, 2)))
        .withColumn("TxnDate", to_date(col("TransactionDate"), "yyyy-MM-dd"))

      // Identify rows with missing required values or failed casts/date parsing.
      val invalidCondition =
        (col("TransactionID").isNull) || (col("TransactionID") === "") ||
        (col("ProductName").isNull) || (col("ProductName") === "") ||
        (col("Category").isNull) || (col("Category") === "") ||
        (col("StoreLocation").isNull) || (col("StoreLocation") === "") ||
        (col("Quantity").isNull) || (col("Quantity") <= 0) ||
        (col("Price").isNull) || (col("Price") <= 0) ||
        (col("TxnDate").isNull)

      val invalidDF = typedDF.filter(invalidCondition)
      val validDF = typedDF.filter(not(invalidCondition))
        .withColumn("TotalSales", (col("Quantity") * col("Price")).cast(DecimalType(14, 2)))
        .select(
          col("TransactionID"), col("ProductName"), col("Category"),
          col("StoreLocation"), col("Quantity").as("QuantitySold"),
          col("Price").as("UnitPrice"), col("TxnDate").as("TransactionDate"),
          col("TotalSales")
        )
        .cache()

      println("\\n========== MISSING / INVALID RECORDS ==========")
      invalidDF.select("TransactionID", "ProductName", "QuantitySold", "UnitPrice", "TransactionDate")
        .show(100, truncate = false)
      println(s"Invalid row count: ${invalidDF.count()}")
      println(s"Valid row count: ${validDF.count()}")

      println("\\n========== CLEAN DATAFRAME SCHEMA ==========")
      validDF.printSchema()

      println("\\n========== TOTAL SALES PER TRANSACTION ==========")
      validDF.orderBy("TransactionID").show(100, truncate = false)

      println("\\n========== TOTAL REVENUE BY PRODUCT CATEGORY ==========")
      val categoryRevenue = validDF.groupBy("Category")
        .agg(sum("TotalSales").as("TotalRevenue"))
        .orderBy(desc("TotalRevenue"))
      categoryRevenue.show(false)

      println("\\n========== TOP FIVE BEST-SELLING PRODUCTS (BY QUANTITY) ==========")
      val topProducts = validDF.groupBy("ProductName")
        .agg(sum("QuantitySold").as("TotalQuantitySold"),
             sum("TotalSales").as("ProductRevenue"))
        .orderBy(desc("TotalQuantitySold"), desc("ProductRevenue"))
        .limit(5)
      topProducts.show(false)

      println("\\n========== LOCATION-WISE REVENUE ==========")
      val locationRevenue = validDF.groupBy("StoreLocation")
        .agg(sum("TotalSales").as("TotalRevenue"))
        .orderBy(desc("TotalRevenue"))
      locationRevenue.show(false)

      println("\\n========== TRANSACTIONS ABOVE INR 10,000 ==========")
      val highValueTransactions = validDF.filter(col("TotalSales") > 10000)
        .orderBy(desc("TotalSales"))
      highValueTransactions.show(100, truncate = false)

      // Demonstrate lazy evaluation: transformations build a logical plan.
      println("\\n========== LAZY EVALUATION / QUERY PLAN ==========")
      val lazyQuery = validDF.filter(col("TotalSales") > 10000)
        .groupBy("Category").agg(sum("TotalSales").as("HighValueRevenue"))
      println("Logical / optimized / physical plans (explain):")
      lazyQuery.explain(true)
      println("The transformations above are lazy; show() triggers execution.")
      lazyQuery.show(false)

      // Save result tables for the assignment deliverable.
      categoryRevenue.coalesce(1).write.mode("overwrite").option("header","true")
        .csv(s"$outputPath/category_revenue")
      topProducts.coalesce(1).write.mode("overwrite").option("header","true")
        .csv(s"$outputPath/top_five_products")
      locationRevenue.coalesce(1).write.mode("overwrite").option("header","true")
        .csv(s"$outputPath/location_revenue")
      highValueTransactions.coalesce(1).write.mode("overwrite").option("header","true")
        .csv(s"$outputPath/high_value_transactions")

      println("\\nSpark UI: http://localhost:4040 (while this application is running)")
      println(s"Spark version: ${spark.version}")
      println(s"Application ID: ${spark.sparkContext.applicationId}")
      println("Inspect SQL tab for DataFrame query plans and Jobs/Stages for execution DAG.")
    } finally {
      spark.stop()
    }
  }
}
