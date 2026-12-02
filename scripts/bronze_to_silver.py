from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, trim, upper, when

spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()

# 1. Read raw CSV from Bronze
df_raw = spark.read.option("header", "true").option("inferSchema", "true").csv("data/bronze/2026.csv")

# 2. Clean dates, standardize merchant names, and remove duplicates
df_silver = (
    df_raw.dropDuplicates()
    .withColumn("Transaction Date", to_date(col("Transaction Date"), "dd/MM/yyyy"))
    .withColumn("Transaction Description", upper(trim(col("Transaction Description"))))
    .withColumn(
        "merchant_clean",
        when(col("Transaction Description").rlike("(?i)AMAZON|amzn"), "Amazon")
        .when(col("Transaction Description").contains("PAYPAL"), "Paypal")
        .when(col("Transaction Description").contains("UNIVERSAL"), "Universal")
        .when(col("Transaction Description").contains("DAILY OD"), "Overdraft Charge")
        .otherwise(col("Transaction Description")),
    )
    .withColumn(
        "category",
        when(col("merchant_clean") == "Amazon", "Personal Spend")
        .when(col("merchant_clean") == "Paypal", "Personal Spend")
        .when(col("merchant_clean") == "Universal", "Holidays")
        .when(col("merchant_clean") == "Overdraft Charge", "Charges")
        .otherwise("Income/Other"),
    )
    .select("Transaction Date", "Transaction Type", "merchant_clean", "category", "Debit Amount","Credit Amount")
)

# 3. Write clean Parquet files to Silver
df_silver.write.mode("overwrite").parquet("data/silver/transactions_clean/")
print("Silver Parquet layer created successfully!")
df_silver.show()
spark.stop()