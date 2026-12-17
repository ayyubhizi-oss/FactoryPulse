# Azure deployment

Provision an Azure Databricks workspace, Unity Catalog metastore and ADLS Gen2 account through your organization's approved infrastructure process. Configure a storage credential using an appropriate managed identity and an external location, or use approved Unity Catalog managed storage. Grant least-privilege access to the workload identity and use Databricks secret facilities for credentials. Do not put secrets in notebooks, job parameters or Git.

`azure/storage/storage.bicep` is an optional ADLS Gen2 storage account template. It disables public network access and shared keys by default. It does not configure private endpoints, DNS, role assignments, Unity Catalog or Databricks. An authorized operator can review it and use Azure CLI resource-group deployment with an explicitly chosen resource group and storage account name; deployment creates billable resources. This repository does not deploy it automatically, and the template compiled locally with Bicep but has not been deployed.

After explicit authorization and login, a deployment command is `az deployment group create --resource-group <resource-group> --template-file azure/storage/storage.bicep --parameters storageAccountName=<globally-unique-name>`. Configure private networking and identity access before use.

Private connectivity, DNS, authentication and TLS must connect Databricks to the actual Kafka deployment. The Compose listener `127.0.0.1:9092` is only for a local client. The provided job bundle is a starting point and must be validated for the target workspace before deployment.
