Banking Transaction Fraud Detection

1. Project Overview

The Banking Transaction Fraud Detection project is an end-to-end Azure Data Engineering solution designed to ingest, validate, transform, and analyze banking transaction data to identify potentially fraudulent activities.

The solution integrates Azure Data Factory, Azure Blob Storage, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Delta Lake, and Azure SQL Database to build a scalable, automated, and reliable data processing pipeline.

The project follows the Medallion Architecture and incorporates configurable fraud detection rules, data quality validation, audit logging, historical processing, automated unit testing, and interactive dashboards.

2. Business Objectives

- Identify potentially fraudulent and suspicious banking transactions.
- Automate daily and historical transaction processing.
- Ensure data accuracy, consistency, and completeness.
- Detect duplicate transactions and maintain rejected record details.
- Standardize transaction amounts across multiple currencies.
- Generate customer-level and transaction-level fraud insights.
- Provide interactive dashboards for business decision-making.
- Implement reusable, maintainable, and testable data engineering components.

3. Technology Stack

Technology| Purpose
Azure Blob Storage| Source data storage
Azure Data Lake Storage Gen2| Bronze, Silver, and Gold data storage
Azure Data Factory| Data ingestion, validation, and orchestration
Azure Databricks| Distributed data processing and analytics
PySpark| Data cleaning, transformation, and aggregation
Delta Lake| Reliable and structured data storage
Azure SQL Database| Staging, auditing, and reporting
Unity Catalog| Data governance and access management
Databricks AI/BI Dashboard| Data visualization and fraud analytics
Pytest| Automated unit testing
GitHub| Version control and team collaboration

4. Dataset Overview

The project processes synthetic banking transaction data for November 2026, along with customer reference data, currency exchange rates, and configurable fraud detection rules.

Transaction Dataset

- Transaction ID
- Customer ID
- Transaction timestamp
- Transaction amount
- Currency
- Transaction channel
- Merchant ID
- Merchant category
- Country code
- City
- Device ID
- Transaction status

Reference Datasets

- Customer master data
- Currency exchange rates
- Fraud detection configuration in JSON format

5. Solution Architecture

The project follows an end-to-end data engineering architecture:

Azure Blob Storage → Azure Data Factory → ADLS Bronze Layer → Azure SQL Raw and Staging Tables → Azure Databricks → Silver Layer → Gold Layer → Azure SQL Reporting Tables and Databricks Dashboard.

The architecture separates ingestion, validation, transformation, and reporting to improve maintainability, scalability, and monitoring.

6. Medallion Architecture

Bronze Layer

The Bronze layer stores raw transaction files, customer reference data, exchange rates, and fraud configuration files.

Key responsibilities:

- Preserve original source data.
- Organize transaction files by processing date.
- Support historical and daily ingestion.
- Maintain source data traceability.

Silver Layer

The Silver layer contains cleaned, standardized, deduplicated, and enriched transaction data.

Key responsibilities:

- Standardize transaction and customer identifiers.
- Remove duplicate transactions.
- Enrich transactions using customer reference data.
- Convert transaction amounts into INR.
- Identify missing or invalid reference records.
- Maintain rejected and duplicate transaction audit tables.

Gold Layer

The Gold layer contains business-ready datasets for fraud analysis and reporting.

Key responsibilities:

- Apply configurable fraud detection rules.
- Classify normal and suspicious transactions.
- Calculate fraud-related business metrics.
- Generate aggregated reporting tables.
- Provide datasets for dashboards and analytical reporting.

7. Azure Data Factory Pipelines

Pipeline| Description
pl_ingest_transactions| Ingests daily transaction files into the Bronze layer
pl_ingest_reference_config| Ingests reference datasets and configuration files
pl_bronze_to_raw_transactions| Loads Bronze transaction data into Azure SQL raw tables
pl_bronze_to_raw_reference| Loads reference data into Azure SQL
pl_validate_transactions| Performs data quality validation and reconciliation
pl_databricks_processing| Executes Databricks transformation notebooks
pl_gold_to_sql| Transfers Gold reporting datasets into Azure SQL
pl_master_banking_fraud| Orchestrates the complete end-to-end workflow
pl_historical_master_banking_fraud| Processes multiple historical dates sequentially

Master Pipeline

The master pipeline coordinates the complete data processing workflow.

1. Log pipeline execution start.
2. Load reference and configuration data when required.
3. Ingest transaction files into the Bronze layer.
4. Load transaction data into Azure SQL raw tables.
5. Perform data quality validation.
6. Execute Databricks transformation notebooks.
7. Generate Silver and Gold datasets.
8. Load reporting data into Azure SQL.
9. Record pipeline execution status.

The master pipeline supports parameterized execution, dependency management, error handling, and audit logging.

Historical Processing

The historical master pipeline supports processing multiple dates using a configurable start date and number of days.

Previously successful processing dates are checked to avoid unnecessary reprocessing.

8. Data Quality and Validation

Azure Data Factory Mapping Data Flows are used to validate transaction records before downstream processing.

The validation checks include:

- Missing transaction IDs.
- Missing customer IDs.
- Invalid transaction amounts.
- Zero or negative transaction amounts.
- Invalid timestamp formats.
- Invalid currency codes.
- Invalid country codes.
- Missing transaction channels.
- Invalid transaction statuses.

Valid records are loaded into staging tables, while invalid records are stored in rejected transaction audit tables with validation details.

A configurable rejection threshold of 5% is used to determine whether processing can continue.

Data Reconciliation

The pipeline verifies that:

Total Raw Records = Valid Records + Rejected Records

Data quality statistics, rejection percentages, validation status, and execution details are maintained in audit tables.

9. Databricks Processing

The Databricks processing workflow is organized into modular notebooks.

Notebook| Responsibility
00_project_config| Centralized project configuration
01_read_staging| Reads validated staging data
02_reference_data| Prepares customer and exchange rate reference data
03_duplicate_detection| Detects and separates duplicate transactions
04_data_enrichment| Performs customer enrichment and currency conversion
05_silver_processing| Generates cleaned and enriched Silver datasets
06_fraud_detection| Applies configurable fraud detection rules
07_gold_aggregation| Generates business-level fraud summaries

The processed Gold datasets are exported for loading into Azure SQL reporting tables.

10. Fraud Detection Rules

The project implements a configurable rule-based fraud detection mechanism.

Rule| Condition
High Amount Transaction| Transaction amount exceeds INR 100,000
High-Risk Country| Country code belongs to the configured high-risk country list
Blocked Transaction| Transaction status is BLOCKED

A transaction is classified as suspicious if it satisfies at least one fraud detection rule.

- Fraud Flag = 1: Suspicious transaction
- Fraud Flag = 0: Normal transaction

Transactions satisfying multiple rules are counted only once in the overall suspicious transaction count.

Fraud detection rules are maintained in an external JSON configuration file to support flexible business rule management.

These rules identify potentially suspicious transactions rather than confirmed fraudulent activity.

11. Azure SQL Database

The Azure SQL database is organized into multiple schemas.

Schema| Purpose
raw| Stores ingested source records
stg| Stores validated transaction records
audit| Stores rejected records, quality metrics, and execution logs
ctl| Stores pipeline configuration parameters
rpt| Stores business reporting tables

Reporting Tables

- Customer Fraud Summary
- Daily Fraud Summary
- Country Fraud Summary
- Channel Fraud Summary
- Merchant Fraud Summary
- Overall Fraud KPI

12. Business KPIs

The project calculates the following key performance indicators:

- Total Transactions
- Suspicious Transactions
- Normal Transactions
- Total Transaction Amount in INR
- Suspicious Transaction Amount in INR
- Fraud Rate Percentage
- Customer-Level Fraud Rate
- Country-Level Fraud Distribution
- Channel-Level Fraud Distribution
- Merchant-Level Fraud Distribution

Fraud rate is calculated as:

Fraud Rate (%) = (Suspicious Transactions / Total Transactions) × 100

13. Fraud Analytics Dashboard

An interactive Databricks AI/BI dashboard provides business users with meaningful insights into transaction activity and suspicious behavior.

The dashboard includes:

- Overall transaction KPI cards.
- Normal versus suspicious transaction distribution.
- Daily fraud trends.
- Country-wise fraud analysis.
- Channel-wise fraud analysis.
- Top suspicious customers.
- Top suspicious merchants.
- Customer-level transaction details.
- Interactive filtering capabilities.

The dashboard enables business users to identify suspicious transaction patterns and monitor fraud-related metrics.

14. Automated Unit Testing

Automated unit testing is implemented using Pytest and PySpark to validate reusable transformation functions.

Synthetic DataFrames are used to test individual functions without modifying production datasets.

Test Cases

Test ID| Test Scenario| Result
TC01| Customer ID standardization| PASSED
TC02| Duplicate transaction detection| PASSED
TC03| INR currency conversion| PASSED
TC04| Foreign currency conversion| PASSED
TC05| Missing exchange rate| PASSED
TC06| Missing customer reference| PASSED
TC07| High amount fraud detection| PASSED
TC08| Fraud threshold boundary validation| PASSED
TC09| High-risk country detection| PASSED
TC10| Blocked transaction detection| PASSED
TC11| Normal transaction classification| PASSED
TC12| Multiple fraud rule handling| PASSED
TC13| Customer summary aggregation| PASSED
TC14| Fraud rate calculation| PASSED
TC15| Empty dataset handling| PASSED

Test Execution Results

Metric| Result
Total Test Cases| 15
Passed| 15
Failed| 0
Errors| 0
Pass Rate| 100%
Execution Time| 10.46 seconds
Pytest Exit Code| 0

These results validate the reusable PySpark functions. Production notebook integration, end-to-end pipeline testing, and historical data reconciliation require separate verification.

15. Repository Structure

The repository is organized into the following logical components:

- "pipeline/" – Azure Data Factory pipelines
- "dataset/" – ADF dataset configurations
- "linkedService/" – ADF linked service configurations
- "dataflow/" – ADF Mapping Data Flows
- "databricks/notebooks/" – Databricks processing notebooks
- "dashboards/" – Dashboard configurations
- "src/solution.py" – Reusable PySpark transformation functions
- "tests/test_solution.py" – Automated unit test cases
- "requirements.txt" – Python dependencies
- "README.md" – Project documentation

16. Setup and Execution

Prerequisites

- Active Azure subscription
- Azure Data Factory
- Azure Blob Storage
- Azure Data Lake Storage Gen2
- Azure Databricks workspace
- Azure SQL Database
- GitHub repository access
- Required Azure resource permissions

Execution Steps

1. Configure the required Azure resources.
2. Upload transaction files and reference datasets into Azure Blob Storage.
3. Configure ADF linked services and parameterized datasets.
4. Create the required Azure SQL schemas and tables.
5. Configure Databricks storage access and credentials.
6. Deploy Databricks notebooks and ADF pipelines.
7. Execute the master pipeline with the required processing date.
8. Monitor pipeline execution and data quality results.
9. Verify Silver and Gold datasets.
10. Refresh the fraud analytics dashboard.
11. Execute automated unit tests.

Running Unit Tests Locally

Install the required dependencies:

"pip install -r requirements.txt"

Ensure a compatible Java and PySpark environment is available.

Execute the tests from the repository root:

"python -m pytest tests/test_solution.py -v"

Unit tests can also be executed using the Databricks testing notebook.

17. Security and Data Governance

The project incorporates security and governance practices such as:

- Azure Managed Identity for supported resource authentication.
- Role-Based Access Control.
- Databricks secret scopes for sensitive credentials.
- Unity Catalog for data access management.
- Private storage containers.
- Controlled repository access.
- Audit logging and data traceability.

Sensitive credentials, access tokens, passwords, and connection secrets must not be committed to the GitHub repository.

18. Error Handling and Monitoring

The solution incorporates monitoring and error-handling mechanisms to improve operational reliability.

- Pipeline execution monitoring through Azure Data Factory.
- Master pipeline execution logs.
- Data quality validation logs.
- Rejected transaction audit tables.
- Duplicate transaction audit records.
- Reference data rejection tracking.
- Configurable data quality thresholds.
- Date-based reprocessing and recovery.

19. Version Control and Collaboration

GitHub is used for source code management and collaborative development.

The development workflow includes:

- Feature-based branching.
- Individual component development.
- Meaningful commit messages.
- Draft pull requests.
- Peer code reviews.
- Controlled merging into the main branch.
- Automated unit testing.

GitHub Actions-based continuous integration can be used to automatically execute unit tests whenever code changes are submitted.

20. Key Project Features

- End-to-end Azure data engineering pipeline.
- Medallion Architecture implementation.
- Parameterized and reusable ADF pipelines.
- Automated daily and historical processing.
- Configurable fraud detection rules.
- Data quality validation and reconciliation.
- Duplicate detection and audit logging.
- Multi-currency transaction conversion.
- Customer and transaction-level fraud analytics.
- Interactive business intelligence dashboard.
- Automated PySpark unit testing.

21. Future Enhancements

- Real-time transaction processing using Azure Event Hubs.
- Machine learning-based fraud detection.
- Real-time suspicious transaction alerts.
- Advanced customer risk scoring.
- Cross-date duplicate transaction detection.
- Automated CI/CD deployment.
- Expanded integration and regression testing.
- Performance and cost optimization.
- Advanced data observability and monitoring.

22. Conclusion

The Banking Transaction Fraud Detection project demonstrates the implementation of a scalable, modular, and automated Azure Data Engineering solution.

By combining Azure Data Factory, Azure Databricks, PySpark, Delta Lake, Azure SQL Database, and interactive dashboards, the solution transforms raw banking transaction data into actionable fraud-related insights.

The implementation emphasizes data quality, reliability, maintainability, security, and automated testing, providing a foundation for future enterprise-level fraud detection solutions.
