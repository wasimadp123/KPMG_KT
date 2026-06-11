CREATE OR REPLACE TABLE DTP_DATAMART.Conformed_Dimension.L3_Runway_D (
    Runway_SK INT AUTOINCREMENT PRIMARY KEY,
    Airport_SK INT,
    Runway_Code VARCHAR,
    Runway_Type VARCHAR,
    Airport VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
