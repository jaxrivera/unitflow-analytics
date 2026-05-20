from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

spark = SparkSession.builder \
    .appName("UnitFlowProcessing") \
    .master("local[*]") \
    .getOrCreate()

def build_lakehouse_layers():
    print("🚜 UnitFlow Spark Engine Starting...")
    
    input_path = "data/raw/activity_stream.json"
    df = spark.read.json(input_path)

    # Debug: See what Spark found
    print("📋 Detected Schema:")
    df.printSchema()

    if "_corrupt_record" in df.columns:
        print("❌ Error: Spark found corrupt records. Check JSON format.")
        return

    # Transformation Logic
    refined_df = df.withColumn("event_date", to_date(col("timestamp"))) \
                   .filter(col("amount") > 0)

    output_path = "data/gold/tenant_metrics"
    refined_df.write.partitionBy("event_date").mode("overwrite").parquet(output_path)
    
    print(f"✅ Gold Layer built at: {output_path}")
    refined_df.select("tenant_id", "activity_type", "amount", "event_date").show(5)

if __name__ == "__main__":
    build_lakehouse_layers()
