CREATE OR REPLACE TABLE DTP_DATAMART.Conformed_Dimension.L2_Airport_D (
    Airport_SK INT AUTOINCREMENT PRIMARY KEY,
    City_SK INT,
    IATA_Code VARCHAR,
    ICAO_Code VARCHAR,
    Airport_Name VARCHAR,
    City_Code VARCHAR,
    Classification VARCHAR,
    Timezone_UTC_Offset VARCHAR,
    Timezone VARCHAR,
    Airport_Name_Arabic VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
