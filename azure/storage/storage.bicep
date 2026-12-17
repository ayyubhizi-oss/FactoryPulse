@description('Globally unique lowercase storage account name.')
@minLength(3)
@maxLength(24)
param storageAccountName string

@description('Azure region for the storage account.')
param location string = resourceGroup().location

@description('Public access is disabled by default; configure private endpoints and DNS separately.')
@allowed(['Enabled', 'Disabled'])
param publicNetworkAccess string = 'Disabled'

resource lake 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  kind: 'StorageV2'
  sku: { name: 'Standard_LRS' }
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    supportsHttpsTrafficOnly: true
    publicNetworkAccess: publicNetworkAccess
  }
}

output storageResourceId string = lake.id
output dfsEndpoint string = lake.properties.primaryEndpoints.dfs
