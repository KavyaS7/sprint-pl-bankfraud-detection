import pytest
from pyspark.sql import SparkSession
 
from src.solution import (
    clean_transactions,
    detect_duplicates,
    prepare_exchange_rates,
    enrich_transactions,
    detect_fraud,
    generate_customer_summary,
    generate_overall_kpi
)
 
 
@pytest.fixture(scope="session")
def spark():
    session = SparkSession.getActiveSession()
 
    if session is None:
        session = SparkSession.builder.getOrCreate()
 
    yield session
 
 
 
# Helper function for sample reference data
def create_reference_data(spark):
 
    customers = spark.createDataFrame(
        [("C101", "Anu"), ("C102", "Ravi")],
        ["customer_id", "customer_name"]
    )
 
    fx_rates = spark.createDataFrame(
        [("USD", 85.0), ("EUR", 92.0)],
        ["currency", "inr_per_unit"]
    )
 
    return customers, fx_rates
 
 
# TC01: Customer ID standardization
def test_customer_standardization(spark):
 
    df = spark.createDataFrame(
        [(" t101 ", " c101 ", "inr",
          "in", "upi", "success")],
        [
            "transaction_id",
            "customer_id",
            "currency",
            "country_code",
            "channel",
            "transaction_status"
        ]
    )
 
    result = clean_transactions(df).first()
 
    assert result.customer_id == "C101"
    assert result.transaction_id == "T101"
    assert result.currency == "INR"
    assert result.country_code == "IN"
    assert result.channel == "UPI"
    assert result.transaction_status == "SUCCESS"
 
 
# TC02: Duplicate transaction detection
def test_duplicate_detection(spark):
 
    df = spark.createDataFrame(
        [
            ("T101", "2026-11-15 10:00:00", 1),
            ("T101", "2026-11-15 11:00:00", 2),
            ("T102", "2026-11-15 12:00:00", 3)
        ],
        ["transaction_id", "txn_timestamp", "raw_id"]
    )
 
    unique, duplicates = detect_duplicates(df)
 
    assert unique.count() == 2
    assert duplicates.count() == 1
 
    retained = unique.filter(
        "transaction_id = 'T101'"
    ).first()
 
    assert retained.raw_id == 2
 
 
# TC03: INR currency conversion
def test_inr_conversion(spark):
 
    customers, fx = create_reference_data(spark)
 
    df = spark.createDataFrame(
        [("T101", "C101", "INR", 5000.0)],
        ["transaction_id", "customer_id",
         "currency", "amount"]
    )
 
    valid, rejected = enrich_transactions(
        df, customers, fx
    )
 
    assert rejected.count() == 0
    assert float(valid.first().amount_inr) == 5000.0
 
    rates = prepare_exchange_rates(fx)
 
    assert rates.filter(
        "currency = 'INR'"
    ).count() == 1
 
 
# TC04: Foreign currency conversion
def test_foreign_currency_conversion(spark):
 
    customers, fx = create_reference_data(spark)
 
    df = spark.createDataFrame(
        [("T101", "C101", "USD", 100.0)],
        ["transaction_id", "customer_id",
         "currency", "amount"]
    )
 
    valid, rejected = enrich_transactions(
        df, customers, fx
    )
 
    assert rejected.count() == 0
    assert float(valid.first().amount_inr) == 8500.0
 
 
# TC05: Missing exchange rate
def test_missing_exchange_rate(spark):
 
    customers, fx = create_reference_data(spark)
 
    df = spark.createDataFrame(
        [("T101", "C101", "XYZ", 100.0)],
        ["transaction_id", "customer_id",
         "currency", "amount"]
    )
 
    valid, rejected = enrich_transactions(
        df, customers, fx
    )
 
    assert valid.count() == 0
    assert rejected.count() == 1
 
 
# TC06: Missing customer reference
def test_missing_customer(spark):
 
    customers, fx = create_reference_data(spark)
 
    df = spark.createDataFrame(
        [("T101", "C999", "INR", 5000.0)],
        ["transaction_id", "customer_id",
         "currency", "amount"]
    )
 
    valid, rejected = enrich_transactions(
        df, customers, fx
    )
 
    assert valid.count() == 0
    assert rejected.count() == 1
 
 
# Helper function for fraud rule tests
def create_fraud_data(
    spark, amount, country, status
):
 
    return spark.createDataFrame(
        [(float(amount), country, status)],
        [
            "amount_inr",
            "country_code",
            "transaction_status"
        ]
    )
 
 
# TC07: Amount above threshold
def test_high_amount_fraud(spark):
 
    df = create_fraud_data(
        spark, 150000, "IN", "SUCCESS"
    )
 
    result = detect_fraud(df).first()
 
    assert result.high_amount_flag == 1
    assert result.fraud_flag == 1
 
 
# TC08: Amount exactly equal to threshold
def test_threshold_boundary(spark):
 
    df = create_fraud_data(
        spark, 100000, "IN", "SUCCESS"
    )
 
    result = detect_fraud(df).first()
 
    assert result.high_amount_flag == 0
    assert result.fraud_flag == 0
 
 
# TC09: High-risk country
def test_high_risk_country(spark):
 
    df = create_fraud_data(
        spark, 5000, "KP", "SUCCESS"
    )
 
    result = detect_fraud(df).first()
 
    assert result.high_risk_country_flag == 1
    assert result.fraud_flag == 1
 
 
# TC10: Blocked transaction
def test_blocked_transaction(spark):
 
    df = create_fraud_data(
        spark, 5000, "IN", "BLOCKED"
    )
 
    result = detect_fraud(df).first()
 
    assert result.blocked_status_flag == 1
    assert result.fraud_flag == 1
 
 
# TC11: Normal transaction
def test_normal_transaction(spark):
 
    df = create_fraud_data(
        spark, 5000, "IN", "SUCCESS"
    )
 
    result = detect_fraud(df).first()
 
    assert result.fraud_flag == 0
 
 
# TC12: Multiple fraud rules
def test_multiple_fraud_rules(spark):
 
    df = create_fraud_data(
        spark, 200000, "IR", "BLOCKED"
    )
 
    result = detect_fraud(df).first()
 
    assert result.high_amount_flag == 1
    assert result.high_risk_country_flag == 1
    assert result.blocked_status_flag == 1
 
    # Count transaction only once
    assert result.fraud_flag == 1
 
 
# TC13: Customer summary aggregation
def test_customer_aggregation(spark):
 
    df = spark.createDataFrame(
        [
            ("C101", 5000.0, 0),
            ("C101", 150000.0, 1),
            ("C101", 2000.0, 0),
            ("C102", 200000.0, 1)
        ],
        ["customer_id", "amount_inr", "fraud_flag"]
    )
 
    summary = generate_customer_summary(df)
 
    result = summary.filter(
        "customer_id = 'C101'"
    ).first()
 
    assert result.total_transactions == 3
    assert result.suspicious_transactions == 1
    assert result.normal_transactions == 2
    assert float(result.total_amount_inr) == 157000.0
    assert float(result.suspicious_amount_inr) == 150000.0
 
 
# TC14: Overall fraud rate calculation
def test_fraud_rate_calculation(spark):
 
    df = spark.createDataFrame(
        [
            ("C101", 5000.0, 0),
            ("C101", 150000.0, 1),
            ("C102", 2000.0, 0),
            ("C102", 3000.0, 0)
        ],
        ["customer_id", "amount_inr", "fraud_flag"]
    )
 
    result = generate_overall_kpi(df).first()
 
    assert result.total_transactions == 4
    assert result.suspicious_transactions == 1
    assert result.normal_transactions == 3
    assert float(result.fraud_rate) == 25.0
    assert float(result.total_amount_inr) == 160000.0
    assert float(result.suspicious_amount_inr) == 150000.0
 
 
# TC15: Empty dataset handling
def test_empty_dataset(spark):
 
    df = spark.createDataFrame(
        [],
        """
        customer_id STRING,
        amount_inr DOUBLE,
        fraud_flag INT
        """
    )
 
    result = generate_overall_kpi(df).first()
 
    assert result.total_transactions == 0
    assert result.suspicious_transactions == 0
    assert result.normal_transactions == 0
    assert float(result.fraud_rate) == 0.0
    assert float(result.total_amount_inr) == 0.0
 