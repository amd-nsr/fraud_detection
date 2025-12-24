from pyspark.sql.window import Window

user_30d_window = (
    Window
    .partitionBy("user_id")
    .orderBy("transaction_ts")
    .rangeBetween(-30 * 86400, 0)
)
