-- Schema DDL: Change URNO column from VARCHAR to INTEGER
-- Date: 2024-10-16
-- Environment: ALL
-- Author: DTP Team
-- Description: Example DDL file showing how to change data types

-- Validation (optional)
SELECT 'Starting DDL 001 - Change URNO datatype' as status;

-- Check current data type
SELECT COLUMN_NAME, DATA_TYPE 
FROM INFORMATION_SCHEMA.COLUMNS 
WHERE TABLE_SCHEMA = 'DATAMART'
AND TABLE_NAME = 'FLIGHT_MOVEMENT_F' 
AND COLUMN_NAME = 'URNO';

-- DDL logic (EXAMPLE - DO NOT RUN IN PRODUCTION WITHOUT TESTING)
-- ALTER TABLE DTP_DEV.DATAMART.FLIGHT_MOVEMENT_F 
-- ALTER COLUMN "URNO" SET DATA TYPE INTEGER;

-- Verification (optional)
-- SELECT COLUMN_NAME, DATA_TYPE 
-- FROM INFORMATION_SCHEMA.COLUMNS 
-- WHERE TABLE_SCHEMA = 'DATAMART'
-- AND TABLE_NAME = 'FLIGHT_MOVEMENT_F' 
-- AND COLUMN_NAME = 'URNO';

SELECT 'DDL 001 example file created (commented out for safety)' as status;
