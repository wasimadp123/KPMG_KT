CREATE OR REPLACE TABLE DTP_DATAMART.Flight.Flight_Nature_D (
    Flight_Nature_SK INT AUTOINCREMENT PRIMARY KEY,
    Flight_Nature_Code VARCHAR,
    Flight_Nature_Desc VARCHAR,
    SubType VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
