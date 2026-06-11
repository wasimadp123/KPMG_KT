CREATE OR REPLACE TABLE DTP_DATAMART.Conformed_Dimension.L4_Gate_D (
    Gate_SK INT AUTOINCREMENT PRIMARY KEY,
    Terminal_SK INT,
    Gate_Code VARCHAR,
    Concourse VARCHAR,
    Gate_ID VARCHAR,
    Gate_Type VARCHAR,
    Bus_Gate_Available BOOLEAN,
    Airport VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
