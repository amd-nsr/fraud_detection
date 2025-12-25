from pyspark.sql.functions import col, when


def combine_fraud_scores(df):
    return (
        df
        .withColumn(
            "total_fraud_risk_score",
            col("geo_rsik_score") + col("velocity_risk_score") + col("amount_risk_score")
        )
        .withColumn(
            "is_fraud",
            col("total_fraud_risk_score") > 50
        )
    )


def add_fraud_risk_level(df):
    return (
        df
        .withColumn(
            "fraud_risk_level",
            when(col("total_fraud_risk_score") >= 80, "HIGH")
            .when(col("total_fraud_risk_score") >= 40, "MEDIUM")
            .otherwise("LOW")
        )
    )