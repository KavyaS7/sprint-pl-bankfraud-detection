from pyspark.sql import functions as F
from pyspark.sql.window import Window
 
 
# 1. Standardize transaction data
def clean_transactions(df):
 
    columns = [
        "transaction_id",
        "customer_id",
        "currency",
        "country_code",
        "channel",
        "transaction_status"
    ]
 
    for column in columns:
        df = df.withColumn(
            column,
            F.upper(F.trim(F.col(column)))
        )
 
    return df
 
 
# 2. Detect and separate duplicate transactions
def detect_duplicates(df):
 
    window = Window.partitionBy(
        "transaction_id"
    ).orderBy(
        F.col("txn_timestamp").desc_nulls_last(),
        F.col("raw_id").desc()
    )
 
    ranked_df = df.withColumn(
        "duplicate_rank",
        F.row_number().over(window)
    )
 
    unique_df = ranked_df.filter(
        F.col("duplicate_rank") == 1
    ).drop("duplicate_rank")
 
    duplicate_df = ranked_df.filter(
        F.col("duplicate_rank") > 1
    ).withColumn(
        "rejection_reason",
        F.lit("DUPLICATE_TRANSACTION_ID")
    )
 
    return unique_df, duplicate_df
 
 
# 3. Add INR exchange rate if missing
def prepare_exchange_rates(fx_df):
 
    fx_df = fx_df.withColumn(
        "currency",
        F.upper(F.trim(F.col("currency")))
    ).withColumn(
        "inr_per_unit",
        F.expr(
            "try_cast(inr_per_unit AS DECIMAL(18,6))"
        )
    )
 
    spark = fx_df.sparkSession
 
    inr_df = spark.range(1).select(
        F.lit("INR").alias("currency"),
        F.lit(1).cast("decimal(18,6)")
        .alias("inr_per_unit")
    )
 
    missing_inr = inr_df.join(
        fx_df.select("currency"),
        on="currency",
        how="left_anti"
    )
 
    return fx_df.select(
        "currency", "inr_per_unit"
    ).unionByName(missing_inr)
 
 
# 4. Customer enrichment and currency conversion
def enrich_transactions(
    transactions_df, customers_df, fx_df
):
 
    customers_df = customers_df.withColumn(
        "customer_id",
        F.upper(F.trim(F.col("customer_id")))
    ).withColumn(
        "customer_matched", F.lit(True)
    )
 
    fx_df = prepare_exchange_rates(fx_df)
 
    fx_df = fx_df.withColumn(
        "currency_matched", F.lit(True)
    )
 
    enriched_df = transactions_df.join(
        customers_df,
        on="customer_id",
        how="left"
    ).join(
        fx_df,
        on="currency",
        how="left"
    )
 
    enriched_df = enriched_df.withColumn(
        "amount_inr",
        F.round(
            F.col("amount") * F.col("inr_per_unit"),
            2
        ).cast("decimal(28,2)")
    )
 
    enriched_df = enriched_df.withColumn(
        "reference_valid",
        F.coalesce(
            F.col("customer_matched")
            & F.col("currency_matched")
            & (F.col("inr_per_unit") > 0)
            & F.col("amount_inr").isNotNull(),
            F.lit(False)
        )
    )
 
    valid_df = enriched_df.filter(
        F.col("reference_valid")
    )
 
    rejected_df = enriched_df.filter(
        ~F.col("reference_valid")
    )
 
    return valid_df, rejected_df
 
 
# 5. Apply configurable fraud detection rules
def detect_fraud(
    df,
    amount_threshold=100000,
    high_risk_countries=None,
    blocked_status="BLOCKED"
):
 
    if high_risk_countries is None:
        high_risk_countries = [
            "KP", "IR", "SY", "MM"
        ]
 
    df = df.withColumn(
        "high_amount_flag",
        F.when(
            F.col("amount_inr") > amount_threshold,
            1
        ).otherwise(0)
    )
 
    df = df.withColumn(
        "high_risk_country_flag",
        F.when(
            F.col("country_code").isin(
                high_risk_countries
            ),
            1
        ).otherwise(0)
    )
 
    df = df.withColumn(
        "blocked_status_flag",
        F.when(
            F.col("transaction_status")
            == blocked_status,
            1
        ).otherwise(0)
    )
 
    df = df.withColumn(
        "fraud_flag",
        F.when(
            (F.col("high_amount_flag") == 1)
            | (F.col("high_risk_country_flag") == 1)
            | (F.col("blocked_status_flag") == 1),
            1
        ).otherwise(0)
    )
 
    return df
 
 
# 6. Generate customer fraud summary
def generate_customer_summary(df):
 
    summary_df = df.groupBy(
        "customer_id"
    ).agg(
        F.count("*").alias(
            "total_transactions"
        ),
 
        F.sum("fraud_flag").alias(
            "suspicious_transactions"
        ),
 
        F.sum("amount_inr").alias(
            "total_amount_inr"
        ),
 
        F.sum(
            F.when(
                F.col("fraud_flag") == 1,
                F.col("amount_inr")
            ).otherwise(0)
        ).alias("suspicious_amount_inr")
    )
 
    summary_df = summary_df.withColumn(
        "normal_transactions",
        F.col("total_transactions")
        - F.col("suspicious_transactions")
    )
 
    summary_df = summary_df.withColumn(
        "fraud_rate",
        F.round(
            F.col("suspicious_transactions")
            * 100.0
            / F.col("total_transactions"),
            2
        )
    )
 
    return summary_df
 
 
# 7. Calculate overall fraud KPIs
def generate_overall_kpi(df):
 
    kpi_df = df.agg(
        F.count("*").alias(
            "total_transactions"
        ),
 
        F.coalesce(
            F.sum("fraud_flag"), F.lit(0)
        ).alias("suspicious_transactions"),
 
        F.coalesce(
            F.sum("amount_inr"), F.lit(0)
        ).alias("total_amount_inr"),
 
        F.coalesce(
            F.sum(
                F.when(
                    F.col("fraud_flag") == 1,
                    F.col("amount_inr")
                ).otherwise(0)
            ),
            F.lit(0)
        ).alias("suspicious_amount_inr")
    )
 
    kpi_df = kpi_df.withColumn(
        "normal_transactions",
        F.col("total_transactions")
        - F.col("suspicious_transactions")
    )
 
    kpi_df = kpi_df.withColumn(
        "fraud_rate",
        F.when(
            F.col("total_transactions") > 0,
            F.round(
                F.col("suspicious_transactions")
                * 100.0
                / F.col("total_transactions"),
                2
            )
        ).otherwise(0.0)
    )
 
    return kpi_df