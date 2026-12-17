USE FactoryPulse;
SELECT * FROM dbo.ProductionOrders ORDER BY OrderID;
SELECT name, is_cdc_enabled FROM sys.databases WHERE name=DB_NAME();
SELECT capture_instance FROM cdc.change_tables;
