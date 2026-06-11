CREATE OR REPLACE TABLE DTP_DATAMART.Conformed_Dimension.L1_City_D (
    City_SK INT AUTOINCREMENT PRIMARY KEY,
    City_Code VARCHAR,
    City VARCHAR,
    City_Arabic VARCHAR,
    State_Code VARCHAR,
    State_Name VARCHAR,
    Country_ISO_Code VARCHAR,
    Country_Name VARCHAR,
    Sub_Region_Code VARCHAR,
    Sub_Region VARCHAR,
    Region_Code VARCHAR,
    Region VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
