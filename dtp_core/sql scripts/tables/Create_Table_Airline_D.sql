CREATE OR REPLACE TABLE DTP_DATAMART.Flight.Airline_D (
    Airline_SK INT AUTOINCREMENT PRIMARY KEY,
    IATA_Code VARCHAR,
    ICAO_Code VARCHAR,
    Airline_Name VARCHAR,
    Airline_Name_AR VARCHAR,
    Terminal VARCHAR,
    Phone_No VARCHAR,
    Home_Airport VARCHAR,
    Country VARCHAR,
    Founded_In DATETIME,
    Notes VARCHAR,
    Classification VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);