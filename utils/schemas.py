from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
)

# Define the schema for transaction data
transaction_schema = StructType([
    StructField("transaction_id", StringType(), nullable=False),
    StructField("user_id", StringType(), nullable=False),
    StructField("amount", DoubleType(), nullable=False),
    StructField("currency", StringType(), False),
    StructField("merchant_id", StringType(), False),
    StructField("country", StringType(), False),
    StructField("city", StringType(), False),
    StructField("lat", DoubleType(), False),
    StructField("lon", DoubleType(), False),
    StructField("transaction_ts", TimestampType(), False),
    StructField("device_id", StringType(), False),    
])
