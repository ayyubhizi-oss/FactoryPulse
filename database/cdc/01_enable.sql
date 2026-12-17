USE FactoryPulse;
GO
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name=DB_NAME() AND is_cdc_enabled=1) EXEC sys.sp_cdc_enable_db;
IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id=OBJECT_ID('dbo.ProductionOrders'))
  EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'ProductionOrders', @role_name=NULL, @supports_net_changes=0;
GO
