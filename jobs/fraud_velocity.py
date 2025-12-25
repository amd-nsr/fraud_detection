from pyspark.sql.functions import window, count, col, lit, when


def detect_rapid_transactions(df):
    return (
        df
        .groupBy(
            col("user_id"),
            window("transaction_ts", "5 minutes", "1 minute")
        )
        .agg(
            count("*").alias("trx_counts")
        )
        .filter(col("trx_counts") > 5)
    )


def flag_rapid_transactions(df, windows_df):

    flagged_df = (
        df.join(
            windows_df,
            on = [
                df.user_id == windows_df.user_id,
                (df.transaction_ts >= windows_df.window.start) &
                (df.transaction_ts <= windows_df.window.end)
            ],
            how = "left"
        )
    )

    return (
        flagged_df
        .withColumn(
            "velocity_risk_score",
            when(col("trx_counts").isNotNull(), lit(30)).otherwise(lit(0))
        )
        .withColumn(
            "is_velocity_fraud",
            col("velocity_risk_score") > 0
        )
        .drop("trx_counts", "window")
    )


def run_fraud_velocity_detection(df):
    windows_df = detect_rapid_transactions(df)
    df = flag_rapid_transactions(df, windows_df)
    return df
