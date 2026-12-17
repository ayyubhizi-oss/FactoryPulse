USE FactoryPulse;
GO
-- Fail safely if the reserved demonstration ID belongs to an existing order.
IF EXISTS (SELECT 1 FROM dbo.ProductionOrders WHERE OrderID=999)
    THROW 50001, 'Order 999 already exists; choose an unused demo ID.', 1;
INSERT dbo.ProductionOrders VALUES (999,1,1,50,'planned',SYSUTCDATETIME());
UPDATE dbo.ProductionOrders SET Status='running' WHERE OrderID=999;
DELETE dbo.ProductionOrders WHERE OrderID=999;
GO
