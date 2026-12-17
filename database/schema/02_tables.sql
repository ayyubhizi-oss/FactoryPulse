USE FactoryPulse;
GO
IF OBJECT_ID('dbo.ProductionLines') IS NULL
CREATE TABLE dbo.ProductionLines (LineID int PRIMARY KEY, Name nvarchar(100) NOT NULL UNIQUE);
IF OBJECT_ID('dbo.Machines') IS NULL
CREATE TABLE dbo.Machines (MachineID int PRIMARY KEY, LineID int NOT NULL REFERENCES dbo.ProductionLines(LineID), Name nvarchar(100) NOT NULL);
IF OBJECT_ID('dbo.Products') IS NULL
CREATE TABLE dbo.Products (ProductID int PRIMARY KEY, SKU nvarchar(50) NOT NULL UNIQUE, Name nvarchar(100) NOT NULL);
IF OBJECT_ID('dbo.FactoryShifts') IS NULL
CREATE TABLE dbo.FactoryShifts (ShiftID int PRIMARY KEY, Name nvarchar(50) NOT NULL, StartTime time NOT NULL, EndTime time NOT NULL);
IF OBJECT_ID('dbo.ProductionOrders') IS NULL
CREATE TABLE dbo.ProductionOrders (OrderID int PRIMARY KEY, ProductID int NOT NULL REFERENCES dbo.Products(ProductID), LineID int NOT NULL REFERENCES dbo.ProductionLines(LineID), TargetQuantity int NOT NULL CHECK(TargetQuantity > 0), Status varchar(20) NOT NULL CHECK(Status IN ('planned','running','completed','cancelled')), CreatedAt datetime2 NOT NULL);
IF OBJECT_ID('dbo.ProductionEvents') IS NULL
CREATE TABLE dbo.ProductionEvents (EventID uniqueidentifier PRIMARY KEY, OrderID int NOT NULL REFERENCES dbo.ProductionOrders(OrderID), MachineID int NOT NULL REFERENCES dbo.Machines(MachineID), ShiftID int NOT NULL REFERENCES dbo.FactoryShifts(ShiftID), EventTime datetime2 NOT NULL, Quantity int NOT NULL CHECK(Quantity >= 0));
IF OBJECT_ID('dbo.MachineStatusHistory') IS NULL
CREATE TABLE dbo.MachineStatusHistory (StatusID int PRIMARY KEY, MachineID int NOT NULL REFERENCES dbo.Machines(MachineID), Status varchar(20) NOT NULL CHECK(Status IN ('running','stopped','failed')), StartedAt datetime2 NOT NULL, EndedAt datetime2 NULL, CHECK(EndedAt IS NULL OR EndedAt >= StartedAt));
IF OBJECT_ID('dbo.QualityMeasurements') IS NULL
CREATE TABLE dbo.QualityMeasurements (MeasurementID int PRIMARY KEY, OrderID int NOT NULL REFERENCES dbo.ProductionOrders(OrderID), MachineID int NOT NULL REFERENCES dbo.Machines(MachineID), MeasuredAt datetime2 NOT NULL, Measurement decimal(10,3) NOT NULL, Passed bit NOT NULL);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name='IX_Orders_Status' AND object_id=OBJECT_ID('dbo.ProductionOrders'))
CREATE INDEX IX_Orders_Status ON dbo.ProductionOrders(Status, CreatedAt);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name='IX_Events_MachineTime' AND object_id=OBJECT_ID('dbo.ProductionEvents'))
CREATE INDEX IX_Events_MachineTime ON dbo.ProductionEvents(MachineID, EventTime);
GO
