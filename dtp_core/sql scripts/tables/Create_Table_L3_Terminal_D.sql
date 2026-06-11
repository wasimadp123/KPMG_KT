CREATE OR REPLACE TABLE DTP_DATAMART.Conformed_Dimension.L3_Terminal_D (
    Terminal_SK INT AUTOINCREMENT PRIMARY KEY,
    Airport_SK INT,
    Terminal_Code VARCHAR,
    Terminal_Name VARCHAR,
    Airport VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
