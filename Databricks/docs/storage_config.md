# Banking Fraud Detection - Storage Configuration
 
## Authentication
Azure Managed Identity
 
## Access Connector
Name: ac-banking-fraud
Identity Type: System Assigned
 
## Storage Credential
Name: cred_banking_fraud
 
## External Locations
 
- ext_banking_bronze
- ext_banking_silver
- ext_banking_gold
 
## IAM Permissions
 
- Bronze: Storage Blob Data Reader
- Silver: Storage Blob Data Contributor
- Gold: Storage Blob Data Contributor
 
## Medallion Architecture
 
Bronze:
Raw transactions, reference data and fraud rules.
 
Silver:
Cleaned, enriched and deduplicated transactions.
 
Gold:
Fraud detection results and business aggregations.
 
## Security
 
Managed identity authentication is used.
No passwords or access tokens are stored in GitHub.
 
## Connectivity Testing
 
Pending notebook-level verification.
 