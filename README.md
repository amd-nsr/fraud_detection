# Fraud Detection Pipeline

This project implements a fraud detection pipeline using PySpark. The pipeline processes transaction data, applies various fraud detection rules, and assigns risk scores to identify potentially fraudulent transactions.

## Features

- **Geo-based Fraud Detection**: Flags transactions with suspicious geographic patterns.
- **Velocity-based Fraud Detection**: Detects rapid transactions within short time windows.
- **Amount-based Fraud Detection**: Identifies transactions with unusual amounts based on historical data.
- **Risk Scoring**: Combines individual fraud scores to calculate a total fraud risk score and assigns a risk level.

## Project Structure

```
fraud_detection/
├── jobs/
│   ├── base_job.py          # Core job logic for reading, preprocessing, and writing data
│   ├── fraud_amount.py      # Amount-based fraud detection logic
│   ├── fraud_velocity.py    # Velocity-based fraud detection logic
│   ├── fraud_geo.py         # Geo-based fraud detection logic
│   ├── fraud_scoring.py     # Combines fraud scores and assigns risk levels
│   └── __init__.py
├── utils/
│   ├── spark_session.py     # Spark session configuration
│   ├── schemas.py           # Data schema definitions
│   ├── helpers.py           # Utility functions
│   └── __init__.py
├── run_job.py               # Main entry point for the pipeline
├── .gitignore               # Git ignore rules
└── README.md                # Project documentation
```

## Getting Started

### Prerequisites

- Python 3.8+
- Apache Spark 3.x
- PySpark

### Installation

1. Clone the repository:
    ```bash
    git clone https://github.com/your-repo/fraud_detection.git
    cd fraud_detection
    ```

2. Install dependencies:
    ```bash
    pip install -r requirements.txt
    ```

### Running the Pipeline

1. Prepare your input data in Parquet format.
2. Run the pipeline:
    ```bash
    python run_job.py --input_path <input_path> --output_path <output_path>
    ```

### Example Command

```bash
python run_job.py --input_path data/transactions.parquet --output_path output/fraud_results
```

## How It Works

1. **Data Preprocessing**: Filters invalid transactions and formats data.
2. **Fraud Detection**:
    - **Geo-based**: Flags transactions with implausible travel speeds.
    - **Velocity-based**: Detects rapid transactions in short timeframes.
    - **Amount-based**: Identifies transactions with anomalous amounts.
3. **Risk Scoring**: Aggregates fraud scores and assigns risk levels.
4. **Output**: Saves processed data with fraud risk annotations.

## Contributing

Contributions are welcome! Please fork the repository and submit a pull request.

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.

## Acknowledgments

- PySpark documentation
- Fraud detection algorithms and techniques
