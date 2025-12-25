from jobs.base_job import read_data, preprocess_transactions, write_processed_data
from jobs.fraud_amount import run_fraud_amount_detection
from jobs.fraud_velocity import run_fraud_velocity_detection
from jobs.fraud_geo import run_fraud_geo_detection
from jobs.fraud_scoring import combine_fraud_scores, add_fraud_risk_level


def run_fraud_detection_pipeline(input_path, output_path):
    # Read raw transaction data
    df = read_data(input_path)

    # Preprocess transactions
    df = preprocess_transactions(df)

    # Run fraud detection rules
    df = run_fraud_amount_detection(df)
    df = run_fraud_velocity_detection(df)
    df = run_fraud_geo_detection(df)

    # Combine fraud scores and add risk levels
    df = combine_fraud_scores(df)
    df = add_fraud_risk_level(df)

    # Write processed data to output
    write_processed_data(df, output_path)

    print(" >>> Fraud detection pipeline completed successfully. <<<")
