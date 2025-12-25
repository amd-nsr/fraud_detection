from pyspark.sql.functions import avg, stddev, col, when, lit
from pyspark.sql.window import Window


user_30d_window = (
    Window
    .partitionBy("user_id")
    .orderBy("transaction_ts")
    .rangeBetween(-30 * 86400, 0)
)


def detect_unusaul_ammount(df):
    return (
        df
        .withColumn("avg_30d_amount", avg("amount").over(user_30d_window()))
        .withColumn("stddev_30d_amount", stddev("amount").over(user_30d_window()))
    )


def flag_unusual_amount(df):
    return (
        df
        .withColumn(
            "amount_risk_score",
            when(
                col("stddev_30d_amount").isNotNull() &
                (col("amount") > col("avg_30d_amount") + 3 * col("stddev_30d_amount")),
                lit(20)
            )
            .otherwise(lit(0))
        )
        .withColumn(
            "is_amount_fraud",
            col("amount_risk_score") > 0
        )
    )



def run_fraud_amount_detection(df):
    df = detect_unusaul_ammount(df)
    df = flag_unusual_amount(df)
    return df
