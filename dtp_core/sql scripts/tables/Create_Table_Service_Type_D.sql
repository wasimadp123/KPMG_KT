CREATE OR REPLACE TABLE DTP_DATAMART.Flight.Service_Type_D (
    Service_Type_SK INT AUTOINCREMENT PRIMARY KEY,
    Service_Type_Code VARCHAR,
    Service_Type VARCHAR,
    Airport VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
