import pytest
from pyspark.sql import SparkSession
import os

@pytest.fixture(scope="session")
def spark():
    """Fixture to initialize a local Spark Session for testing"""
    return SparkSession.builder \
        .appName("UnitFlowUnitTests") \
        .master("local[*]") \
        .getOrCreate()

def test_gold_layer_exists():
    """Check if the Spark job actually created the Gold directory"""
    assert os.path.exists("data/gold/tenant_metrics"), "❌ Gold layer directory is missing!"

def test_data_quality_no_null_tenants(spark):
    """Ensure no records have a missing or null tenant_id"""
    # Read the generated Parquet files
    df = spark.read.parquet("data/gold/tenant_metrics")
    
    # Count rows where tenant_id is null
    null_count = df.filter(df.tenant_id.isNull()).count()
    
    assert null_count == 0, f"❌ Data Quality Alert: Found {null_count} rows with NULL tenant_id!"

def test_positive_amounts(spark):
    """Ensure our Spark filter successfully dropped zero or negative transaction amounts"""
    df = spark.read.parquet("data/gold/tenant_metrics")
    
    invalid_amounts = df.filter(df.amount <= 0).count()
    assert invalid_amounts == 0, "❌ Data Quality Alert: Negative or zero amounts leaked into Gold layer!"
