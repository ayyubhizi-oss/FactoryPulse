-- Run via register_connector.py with a generated local password.
USE master;
IF SUSER_ID('fp_cdc_reader') IS NULL
    CREATE LOGIN fp_cdc_reader WITH PASSWORD='$(GeneratedPassword)', CHECK_POLICY=ON;
ELSE
    ALTER LOGIN fp_cdc_reader WITH PASSWORD='$(GeneratedPassword)';
GO
USE FactoryPulse;
IF USER_ID('fp_cdc_reader') IS NULL CREATE USER fp_cdc_reader FOR LOGIN fp_cdc_reader;
GRANT CONNECT TO fp_cdc_reader;
GRANT VIEW DATABASE STATE TO fp_cdc_reader;
GRANT VIEW DEFINITION TO fp_cdc_reader;
GRANT SELECT ON dbo.ProductionOrders TO fp_cdc_reader;
GRANT SELECT ON SCHEMA::cdc TO fp_cdc_reader;
GRANT EXECUTE ON SCHEMA::cdc TO fp_cdc_reader;
GO
