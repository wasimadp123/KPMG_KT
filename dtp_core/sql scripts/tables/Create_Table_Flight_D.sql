CREATE OR REPLACE TABLE DTP_DATAMART.Flight.Flight_D (
    Flight_SK INT AUTOINCREMENT PRIMARY KEY,
    Flight_Number VARCHAR,
    Airline_SK INT,
    Origin_IATA VARCHAR,
    Origin_ICAO VARCHAR,
    Destination_IATA VARCHAR,
    Destination_ICAO VARCHAR,
    Direction VARCHAR,
    Flight_Type VARCHAR,
    Valid_From DATETIME,
    Valid_To DATETIME,
    Deletion_Timestamp DATETIME
);
