USE FactoryPulse;
GO
IF NOT EXISTS (SELECT 1 FROM dbo.ProductionLines WHERE LineID=1) INSERT dbo.ProductionLines VALUES (1,N'Assembly A');
IF NOT EXISTS (SELECT 1 FROM dbo.Machines WHERE MachineID=1) INSERT dbo.Machines VALUES (1,1,N'Press 1');
IF NOT EXISTS (SELECT 1 FROM dbo.Machines WHERE MachineID=2) INSERT dbo.Machines VALUES (2,1,N'Press 2');
IF NOT EXISTS (SELECT 1 FROM dbo.Products WHERE ProductID=1) INSERT dbo.Products VALUES (1,N'VALVE-01',N'Valve');
IF NOT EXISTS (SELECT 1 FROM dbo.FactoryShifts WHERE ShiftID=1) INSERT dbo.FactoryShifts VALUES (1,N'Day','06:00','14:00');
IF NOT EXISTS (SELECT 1 FROM dbo.ProductionOrders WHERE OrderID=1) INSERT dbo.ProductionOrders VALUES (1,1,1,100,'planned','2024-01-01T06:00:00');
IF NOT EXISTS (SELECT 1 FROM dbo.ProductionOrders WHERE OrderID=2) INSERT dbo.ProductionOrders VALUES (2,1,1,120,'running','2024-01-01T07:00:00');
IF NOT EXISTS (SELECT 1 FROM dbo.ProductionOrders WHERE OrderID=3) INSERT dbo.ProductionOrders VALUES (3,1,1,80,'completed','2024-01-01T08:00:00');
IF NOT EXISTS (SELECT 1 FROM dbo.ProductionEvents WHERE EventID='2AAED06A-1443-4228-B4E9-BACCBF3B2320') INSERT dbo.ProductionEvents VALUES ('2AAED06A-1443-4228-B4E9-BACCBF3B2320',3,1,1,'2024-01-01T09:00:00',80);
IF NOT EXISTS (SELECT 1 FROM dbo.MachineStatusHistory WHERE StatusID=1) INSERT dbo.MachineStatusHistory VALUES (1,1,'failed','2024-01-01T08:00:00','2024-01-01T08:30:00');
IF NOT EXISTS (SELECT 1 FROM dbo.QualityMeasurements WHERE MeasurementID=1) INSERT dbo.QualityMeasurements VALUES (1,3,1,'2024-01-01T09:01:00',10.010,1);
GO
