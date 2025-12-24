from pyspark.sql import SparkSession

def get_spark_session(app_name: str = "FraudDetectionApp") -> SparkSession:
    """
    Create and return a SparkSession.

    Parameters:
    app_name (str): The name of the Spark application.

    Returns:
    SparkSession: An instance of SparkSession.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    return spark

