from pyspark.sql import SparkSession
from pyspark.sql.functions import col, monotonically_increasing_id, date_format

spark = SparkSession.builder.appName("SilverToGold").getOrCreate()

df_silver = spark.read.parquet("data/silver/transactions_clean/")

# 1. Build Dimension Table: dim_merchant
dim_merchant = (
    df_silver.select("merchant_clean", "category")
    .distinct()
    .withColumn("merchant_key", monotonically_increasing_id() + 1)
    .select("merchant_key", "merchant_clean", "category")
)

# 2. Build Fact Table: fact_transactions (linked by merchant_key)
fact_transactions = (
    df_silver.join(dim_merchant, on=["merchant_clean", "category"], how="inner")
    .withColumn("date_key", date_format(col("Transaction Date"), "yyyyMMdd").cast("int"))
    .select("date_key", "Transaction Date", "merchant_key", "Debit Amount","Credit Amount", "Transaction Type")
)

# 3. Save Gold Star Schema as Parquet
dim_merchant.write.mode("overwrite").parquet("data/gold/dim_merchant/")
fact_transactions.write.mode("overwrite").parquet("data/gold/fact_transactions/")

print("--- GOLD: dim_merchant ---")
dim_merchant.show()
print("--- GOLD: fact_transactions ---")
fact_transactions.show()
spark.stop()