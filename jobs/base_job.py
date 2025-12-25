from utils.spark_session import get_spark_session
from pyspark.sql.functions import col, to_date


def read_data(file_path):
    """
    Reads transaction data from a Parquet file and returns it as a Spark DataFrame.
    Args:
        file_path (str): The path to the Parquet file containing transaction data.
        Returns:
            pyspark.sql.DataFrame: A Spark DataFrame containing the transaction data.
    """
    spark = get_spark_session()
    df = spark.read.parquet(file_path)

    return df


def preprocess_transactions(df):
    """
    Preprocesses the transaction data by filtering out invalid records and selecting relevant columns.
    Args:
        transactions_df (pyspark.sql.DataFrame): The input Spark DataFrame containing transaction data.
    Returns:
        pyspark.sql.DataFrame: A preprocessed Spark DataFrame with relevant columns.
    """

    df_cleaned = (
        df
        .filter(col("ammount") > 0)
        .withColumn("transaction_date", to_date(col("transaction_ts")))
    )

    return df_cleaned



def write_processed_data(df, output_path):
    """
    Writes the processed DataFrame to a specified output path in Parquet format.
    Args:
        df (pyspark.sql.DataFrame): The processed Spark DataFrame to be written.
        output_path (str): The output path where the Parquet file will be saved.
    """
    (
        df
        .write
        .mode("overwrite")
        .partitionBy("transaction_date")
        .parquet(output_path)
    )
