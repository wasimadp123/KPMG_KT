CREATE OR REPLACE TABLE DTP_DATAMART.Conformed_Dimension.Date_D (
    Date_SK INT PRIMARY KEY,                         -- Surrogate key (e.g. 20250414)
    Date DATE,                                       -- Actual date (e.g. '2025-04-14')
    Day INT,                                         -- Day of month (1-31)
    Day_Name VARCHAR,                                -- Day name (e.g. 'Monday')
    Day_of_Week INT,                                 -- Day of week (1=Monday, 7=Sunday)
    Week_Start_Date DATE,                            -- Start of the week
    Week_End_Date DATE,                              -- End of the week
    ISO_Week_Number INT,                             -- ISO week number (1-53)
    Month INT,                                       -- Month number (1-12)
    Month_Name VARCHAR,                              -- Month name (e.g. 'April')
    Quarter INT,                                     -- Quarter (1-4)
    Quarter_Name VARCHAR,                            -- Quarter name (e.g. 'Q1')
    Year INT,                                        -- Calendar year
    Fiscal_Month INT,                                -- Fiscal month (customized if needed)
    Fiscal_Quarter INT,                              -- Fiscal quarter
    Fiscal_Year INT,                                 -- Fiscal year
    Is_Weekend BOOLEAN,                              -- True if Saturday or Sunday
    Is_Holiday BOOLEAN,                              -- True if public holiday
    Holiday_Name VARCHAR                             -- Name of holiday (if any)
);
