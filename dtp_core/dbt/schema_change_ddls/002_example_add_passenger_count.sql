-- Schema DDL: Add passenger_count column
-- Date: 2024-10-16
-- Environment: ALL
-- Author: DTP Team
-- Description: Example DDL file showing how to add new columns

-- Validation (optional)
SELECT 'Starting DDL 002 - Add passenger_count column' as status;

-- Check if column already exists
SELECT COUNT(*) as column_exists
FROM INFORMATION_SCHEMA.COLUMNS 
WHERE TABLE_SCHEMA = 'DATAMART'
AND TABLE_NAME = 'FLIGHT_MOVEMENT_F' 
AND COLUMN_NAME = 'PASSENGER_COUNT';

-- DDL logic (EXAMPLE - DO NOT RUN IN PRODUCTION WITHOUT TESTING)
-- ALTER TABLE DTP_DEV.DATAMART.FLIGHT_MOVEMENT_F 
-- ADD COLUMN passenger_count INTEGER DEFAULT 0;

-- Add column comment (optional)
-- ALTER TABLE DTP_DEV.DATAMART.FLIGHT_MOVEMENT_F 
-- ALTER COLUMN passenger_count COMMENT 'Number of passengers on the flight';

-- Verification (optional)
-- SELECT COLUMN_NAME, DATA_TYPE, COLUMN_DEFAULT, COMMENT
-- FROM INFORMATION_SCHEMA.COLUMNS 
-- WHERE TABLE_SCHEMA = 'DATAMART'
-- AND TABLE_NAME = 'FLIGHT_MOVEMENT_F' 
-- AND COLUMN_NAME = 'PASSENGER_COUNT';

SELECT 'DDL 002 example file created (commented out for safety)' as status;
