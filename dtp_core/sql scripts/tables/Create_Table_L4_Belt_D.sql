CREATE OR REPLACE TABLE DTP_DATAMART.Conformed_Dimension.L4_Belt_D (
    Belt_SK INT AUTOINCREMENT PRIMARY KEY,
    Terminal_SK INT,
    Belt_Name VARCHAR,
    Terminal VARCHAR,
    Airport VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
