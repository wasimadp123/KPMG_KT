import streamlit as st
import pandas as pd
import numpy as np
import datetime
import io
import uuid

from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col, max as max_
from snowflake.snowpark.exceptions import SnowparkSQLException

# -----------------------------------------------------------------------------
# Configuration & Constants
# -----------------------------------------------------------------------------
# ALLOWED_SCHEMAS = ["MONTHLY_TRAFFIC_REPORT"] # Removed in favor of dynamic privileges
DATABASE_NAME = "DTP_STAGING"
PRIVILEGES_TABLE = f"{DATABASE_NAME}.STREAMLIT_SCHEMA.REFERENCE_DATA_PRIVILEGES"
LOG_TABLE_NAME = 'DTP_SEMANTIC.MTR.MANUAL_ADJUSTMENTS_AUDIT_T'
FINAL_VIEW_NAME = 'DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_V'
UNIQUE_KEY = ['AIRPORT' , 'URNO'] 
CHANGEABLE_COLS = ['SEAT_COUNT','TOTAL_PASSENGERS','DIRECT_PASSENGERS','TRANSFER_PASSENGERS','AIRLINE_ICAO','AIRLINE_IATA','AIRCRAFT_TYPE_IATA','AIRCRAFT_TYPE_ICAO','FLIGHT_NATURE','FLIGHT_NATURE_CODE']

st.set_page_config(layout="wide", page_title="MTR - Manual Adjustments")

# -----------------------------------------------------------------------------
# Helper Functions
# -----------------------------------------------------------------------------
def get_session():
    return get_active_session()

def get_current_role(session):
    try:
        return session.sql("SELECT CURRENT_ROLE()").collect()[0][0]
    except:
        return None

def get_allowed_schemas(session, role):
    """
    Fetches allowed schemas and tables for a given role from the privileges table.
    Returns a dictionary: {schema: [table1, table2, ...]}
    """
    try:
        # Check if privileges table exists first
        check = session.sql(f"SHOW TABLES LIKE 'REFERENCE_DATA_PRIVILEGES' IN SCHEMA {DATABASE_NAME}.STREAMLIT_SCHEMA").collect()
        if not check:
            # Fallback to allow everything if table doesn't exist yet (for dev)
            # Or return empty if we want to be strict. Let's be safe and return empty/warn.
            st.error(f"Privileges table {PRIVILEGES_TABLE} not found. Please contact admin.")
            return {}
            
        #Check the current role has access to the MONTHLY_TRAFFIC_REPORT schema or not 
        query = f"""
            SELECT TABLE_NAME 
            FROM {PRIVILEGES_TABLE}
            WHERE ROLE_NAME = '{role}' 
                AND DATABASE_NAME = 'DTP_SEMANTIC' 
                AND SCHEMA_NAME = 'MTR'  
                """
        res = session.sql(query).collect()
        
        if not res:
            st.error(f"Your current role ({role}) does not have permission to manage manual ajustments. Please contact admin.")
            st.stop()
            
    except Exception as e:
        st.error(f"Error fetching privileges: {e}")
        return {}

def get_valid_airports(session):
    """
    Get valid airport names from the flight load view 
    Return list of airport names
    """
    try:
        query = f"""
                SELECT distinct AIRPORT 
                FROM {FINAL_VIEW_NAME}
                WHERE  AIRPORT is not null
                """
        res = session.sql(query).collect()
        airpiort_list = []
        for row in  res:
            a = row['AIRPORT']
            airpiort_list.append(a)

        return airpiort_list
    except Exception as e:
        st.error(f"No valid airport extracted from flight load view: {e}")
        return {}  

def get_table_columns(session):
    """
    Get column names and types for a table.
    Returns a dictionary {col_name: col_type}.
    """
    try:
        desc = session.sql(f"DESC TABLE {FINAL_VIEW_NAME}").collect()
        return {row["name"]: row["type"] for row in desc if row["name"] != "MANUAL_UPDATE"}
    except Exception as e:
        return f"Failed to retirve flight Load view columns and types {str(e)}"

def convert_column_types(session):
    try:
        col_types = get_table_columns(session)
        
        dtype_map = {}
        parse_dates = []
        
        for col_name, col_type in col_types.items():  
            if col_type.startswith("NUMBER") or col_type.startswith("INT") or col_type.startswith("BIGINT"):
                dtype_map[col_name] = pd.Int64Dtype()
            elif col_type.startswith("FLOAT") or col_type.startswith("DOUBLE"):
                dtype_map[col_name] = pd.Float64Dtype()
            elif col_type.startswith("BOOLEAN"):
                dtype_map[col_name] = pd.BooleanDtype()
            elif col_type.startswith("DATE") or col_type.startswith("TIMESTAMP"):
                parse_dates.append(col_name)
            else:
                dtype_map[col_name] = pd.StringDtype()
                
        return dtype_map, parse_dates
        
    except Exception as e:
         return f"Failed to convert the data types in read Excel files to Flight load, str({e}). "

def check_table_exists(session, table_name = LOG_TABLE_NAME):
    """
    Checks if the MANUAL_ADJUSTMENTS_LOG table exists.
    Returns: bool
    """
    try:
        session.sql(f"DESC TABLE {table_name}").collect()
        return True
    except SnowparkSQLException:
        return False

def create_table(session, table_name = LOG_TABLE_NAME, table_type = 'LOG' ):
    """
    Creates and initializes the MANUAL_ADJUSTMENTS_LOG table.
    """
    try:
        # 1. Create structure matching base table
        session.sql(f"CREATE TABLE {table_name} AS SELECT * EXCLUDE MANUAL_UPDATE FROM {FINAL_VIEW_NAME} WHERE 1=0").collect()

        # 2. Add Audit Columns
        # Syntax: ALTER TABLE t ADD COLUMN c1 type, c2 type
        if table_type == 'LOG':
            session.sql(f"ALTER TABLE {table_name} ADD COLUMN LAST_UPDATED TIMESTAMP_NTZ, UPDATED_BY STRING, ROW_ID STRING, RECORD_STATUS, STRING").collect()
        if table_type == 'SNAPSHOT':
            session.sql(f"ALTER TABLE {table_name} ADD COLUMN SNAPSHOT_TS TIMESTAMP_NTZ , SNAPSHOT_BY STRING").collect()
            
        return True, f"Successfully created and initialized {table_name}"
        
    except Exception as e:
        return False, str(e)

def apply_type_conversions(session, df):
    """
    Applies type conversions (dates/timestamps) to the dataframe in-place
    based on the Snowflake table definition.
    Returns: The modified DataFrame and a dict of converted columns {col: type}
    """
    col_info = get_table_columns(session)
    converted_cols = {}
    
    # 1. Base Columns
    for col_name, col_type in col_info.items():
        if col_name in df.columns:
            c_type = col_type.upper()
            if "TIMESTAMP" in c_type:
                try:
                    # Use dayfirst=True to handle DD/MM/YYYY vs MM/DD/YYYY ambiguity
                    df[col_name] = pd.to_datetime(df[col_name], dayfirst=True)
                    converted_cols[col_name] = "TIMESTAMP"
                except Exception: pass
            elif "DATE" in c_type:
                try:
                    df[col_name] = pd.to_datetime(df[col_name], dayfirst=True)
                    converted_cols[col_name] = "DATE"
                except Exception: pass

    # 2. LAST_UPDATED (Always Timestamp, not in base table definition)
    if "LAST_UPDATED" in df.columns:
        try:
            # We first try to parse generically which usually handles ISO well
            # If we enforce strict format and the CSV has slight variations (like T separator or .000 ms), it fails.
            # So we use standard parsing but ensure it's treated as datetime64[ns]
            # Use dayfirst=True to handle DD/MM/YYYY vs MM/DD/YYYY ambiguity (e.g. 11/12/2025 -> Dec 11)
            df["LAST_UPDATED"] = pd.to_datetime(df["LAST_UPDATED"], errors='coerce', dayfirst=True)
            converted_cols["LAST_UPDATED"] = "TIMESTAMP"
        except Exception: pass
            
    return df, converted_cols

def read_upload_file(uploaded_file,dtype_map,parse_dates ):
    """
    Check the uploaded file has the correct data types
    return:dataframe, Boolen, error message
    """
    try: 
        df = pd.read_excel(uploaded_file, dtype=dtype_map, parse_dates=parse_dates)
        
        return df, True, 'read file'

    except Exception as e:
        df = pd.read_excel(uploaded_file)
        error_columns = []
    
        # check dtype columns
        for col, dtype in dtype_map.items():
            try:
                df[col].astype(dtype)
            except Exception as err:
                error_columns.append(col)
    
        # check date columns
        for col in parse_dates:
            try:
                pd.to_datetime(df[col])
            except Exception as err:
                error_columns.append(col)
                
        return df, None,f'Failed to read the uploaded Excel file due to invalid value in {", ".join(error_columns)}'
      

def get_latest_view_data(session, select_airport, input_urnos):
    """
    Fetches the latest urno from the Flight Load Final View.
    Returns: DataFrame, max_load_date_timestamp
    """
    # Get Max Timestamp and Fetch rows with selected airport and entered urnos
    try:
        # res = session.sql(f"SELECT MAX(LOAD_DATE) as MAX_TS FROM {FINAL_VIEW_NAME}").collect()
        
        df_view = session.table(FINAL_VIEW_NAME)
        df_latest = (df_view.filter((col("AIRPORT") == select_airport) & (col("URNO").isin(input_urnos))).to_pandas())
        max_ts = df_latest['LOAD_DATE'].max()

        
        return df_latest, max_ts
    except:
        max_ts = None
        df = session.table(FINAL_VIEW_NAME).to_pandas()
        
        return df, None

def generate_diff_previews(df_compare, df_upload, log_table):
    """
    Compare uploaded DataFrame vs Flight load and log table
    Returns:
    - df_upload_only_changes: only columns from upload that differ
    - df_changed_rows: only columns from view that differ / latest row if log_table=True
    """
    try:
        # 1 Ensure URNO has same type
        df_upload["URNO"] = df_upload["URNO"].astype(int)
        df_compare["URNO"] = df_compare["URNO"].astype(int)

        # 2 Merge on AIRPORT and URNO (inner join to keep only matching rows)
        compare_df_filter = df_compare.merge(df_upload[UNIQUE_KEY],on= UNIQUE_KEY,how="inner")[df_compare.columns]
        
        if not log_table:
            # 3 Set multi-index for comparison
            df_upload_sorted = df_upload.set_index(UNIQUE_KEY).sort_index()
            df_compare_sorted = compare_df_filter.set_index(UNIQUE_KEY).sort_index()
            
            # 4 Optional: also keep values from uploaded_df where changed
            df_upload_compare = (df_upload_sorted.ne(df_compare_sorted)) | (df_upload_sorted.isna() ^ df_compare_sorted.isna())
            df_upload_only_changes = df_upload_compare.any(axis=0)
            df_upload_changes_col = df_upload_sorted.loc[:, df_upload_only_changes].reset_index()

            df_upload_row_change = df_upload_compare.any(axis=1)
            df_upload_changes_row = df_upload_sorted.loc[df_upload_row_change].reset_index()
            
            # 5️ Compare: keep values from view_df where changed (old vs new)
            col_list = list(df_upload_changes_col.columns)
            df_changed_rows = df_compare_sorted.reset_index()
            df_changed_rows = df_changed_rows[col_list]
            df_upload_changes_col.index = df_upload_changes_col.index + 1 
            df_changed_rows.index = df_changed_rows.index + 1 
            df_upload_changes_row.index = df_upload_changes_row.index + 1 
            
            return df_upload_changes_col, df_changed_rows, df_upload_changes_row
        else:
            if not compare_df_filter.empty:
                idx = compare_df_filter.groupby(["AIRPORT", "URNO"])["LAST_UPDATED"].idxmax()
                latest_row = compare_df_filter.loc[idx].reset_index(drop=True)    
            else:
                latest_row = compare_df_filter
                
            metadata_cols = ["LAST_UPDATED", "UPDATED_BY"]
            columns_list_log = list(df_upload.columns)
            columns_list_log += [col for col in metadata_cols]
            df_changed_rows = latest_row[columns_list_log]
            df_changed_rows.index = df_changed_rows.index + 1

            return None, df_changed_rows, None
        
    except Exception as e:
        return None, None, f'Failed to compare with uploaded Excel file : {e}'

def validate_upload_excel(df_upload_changed, df_view):
    """
    Validate the uploaded excel file only change the allowed columns
    Return: Boolen, and error message
    """
    try:
       
        unchangeable_cols = [x for x in df_upload_changed.columns if x not in CHANGEABLE_COLS and x not in UNIQUE_KEY]
        diff = {}
        
        df_upload_changed = df_upload_changed.fillna(0)
        df_view = df_view.fillna(0)
        ### all the unchangeable columns the values and data types should be same
        for col in unchangeable_cols:
            value_diff = (df_upload_changed[col] != df_view[col])
            if value_diff.any():
                diff[col] = {"rows_diff": value_diff}

        if not diff:
            return True, 'No change in the non-editable columns.'
        else:
            value_diff_cols = [col for col, val in diff.items() if val["rows_diff"].any()]
            value_msg = ", ".join(value_diff_cols) if value_diff_cols else ""
            
            return False, f'The non-editable column has changed: {value_msg}.'

    except Exception as e:
        return None, f'Failed to validate the uploaded Excel file: {e}. '


def validate_editable_columns_update(session, df_upload_changed, df_upload):
    """
    Validate in the updated Excel files the modified values are valid. The count related columns shound be greater or equal to 0 while other columns should be valid values from the dimention tables.
    retrun Boolen, and error message
    """
    
    count_check_col = ['SEAT_COUNT','TOTAL_PASSENGERS','DIRECT_PASSENGERS','TRANSFER_PASSENGERS']
    value_check_col = ['AIRLINE_ICAO','AIRLINE_IATA','AIRCRAFT_TYPE_IATA','AIRCRAFT_TYPE_ICAO','FLIGHT_NATURE','FLIGHT_NATURE_CODE']
    existing_count_cols = [c for c in count_check_col if c in df_upload_changed.columns]
    existing_value_cols = [c for c in value_check_col if c in df_upload_changed.columns]
    
    try:
        #0 chech the total pax = direct + transfer
        
        pax_change = ['TOTAL_PASSENGERS','DIRECT_PASSENGERS','TRANSFER_PASSENGERS']
        col_count =  len([col for col in pax_change if col in existing_count_cols ])
       
        if col_count == 0:
            add_up_check_col = ''
        else:  
            invalid_rows = df_upload[df_upload['TOTAL_PASSENGERS'] != df_upload['DIRECT_PASSENGERS'] + df_upload['TRANSFER_PASSENGERS']]
            add_up_check_col = 'TOTAL_PASSENGERS not equal to DIRECT_PASSENGERS + TRANSFER_PASSENGERS' if len(invalid_rows) > 0 else ''
        
        #1️ Check negative values
        
        negative_col = [c for c in existing_count_cols if (df_upload_changed[c] < 0).any()]
        
        #2️ Fetch all valid reference values from Snowflake in one go
        sql_query = """
                    select 'AIRLINE_IATA' AS code_type , LISTAGG(distinct iata_code, ',') as check_value from DTP_DATAMART.FLIGHT.AIRLINE_D
                    where dbt_valid_to is null and iata_code is not null
                    union 
                    select 'AIRLINE_ICAO', LISTAGG(distinct icao_code, ',') as check_value from DTP_DATAMART.FLIGHT.AIRLINE_D
                    where dbt_valid_to is null and icao_code is not null
                    union 
                    select 'AIRCRAFT_TYPE_IATA', LISTAGG(distinct las_act3, ',') as check_value from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F
                    where  las_act3 is not null
                    union 
                    select  'AIRCRAFT_TYPE_ICAO', LISTAGG(distinct las_act5, ',') as check_value from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F
                    where  las_act5 is not null
                    union 
                    select 'FLIGHT_NATURE', LISTAGG(distinct TNAM, ',') as check_value from DTP_DATAMART.FLIGHT.FLIGHT_NATURES_NEW_D
                    where  TNAM is not null
                    union 
                    select 'FLIGHT_NATURE_CODE' , LISTAGG(distinct TTYP, ',') as check_value from DTP_DATAMART.FLIGHT.FLIGHT_NATURES_NEW_D
                    where  TTYP is not null
                """
        
        results = session.sql(sql_query).collect()

        # Map code_type -> set of valid values
        valid_values = {}
        for row in results:
            code_type = row['CODE_TYPE']  
            check_value = row['CHECK_VALUE']  
            # Convert comma-separated string to set for fast lookup
            valid_values[code_type] = set(check_value.split(',')) if check_value else set()

        #3️ Check invalid values dynamically
        invalid_values = {}
        for col in existing_value_cols:
            invalid_values[col] = [v for v in df_upload_changed[col].dropna().unique()
                                   if v not in valid_values.get(col, set())]

        if add_up_check_col != '':
            return False, add_up_check_col
            
        if negative_col:
            return False, f'{",".join(negative_col)} contains negative values. Please review and re-upload the Excel file.'
    
        if any(invalid_values.values()):
            invalid_records = [v for sublist in invalid_values.values() for v in sublist]
            return False, f'{", ".join(list(invalid_values.keys()))} contains invalid values {", ".join(invalid_records)}. Please review and re-upload the Excel file.'
                
        return True, 'Validation pass for the editable columns'
        
    except Exception as e:
        return None, f'Failded to validate the editable columns due to {e}'
    
        
def validate_and_update(session, uploaded_df, airline_icao_check):
    """
    Validates uploaded data and updates LOG tables.
    """ 

    # 3. Prepare Data for Insertion
    # We need to add NEW metadata
    new_ts = datetime.datetime.now()
    user = session.get_current_user() or "STREAMLIT_USER" # session.get_current_user() might not be available in all contexts, use sql
    
    # --- ROW_ID Handling ---
    # Check if ROW_ID exists in uploaded data
    if "ROW_ID" not in uploaded_df.columns:
        uploaded_df["ROW_ID"] = None
        
    # Generate UUIDs for new rows (empty or null ROW_ID)
    # Convert to string to ensure consistency
    uploaded_df["ROW_ID"] = uploaded_df["ROW_ID"].apply(
        lambda x: str(uuid.uuid4()) if pd.isna(x) or str(x).strip() == "" else str(x)
    )
    # -----------------------

    # Clean up uploaded_df for insertion
    # We drop the OLD 'LAST_UPDATED' and 'UPDATED_BY' if they exist, to replace with new
    # We also drop ROW_ID for the BASE table insert
    cols_to_drop_base = [c for c in ["LAST_UPDATED", "UPDATED_BY", "ROW_ID"] if c in uploaded_df.columns]
    df_to_insert = uploaded_df.drop(columns=cols_to_drop_base)
    
    # Get Base Table columns to ensure we only match those  
    base_col_info = get_table_columns(session) 
    base_cols = list(base_col_info.keys())
    
    # Ensure all base columns are present
    missing_cols = [c for c in base_cols if c not in df_to_insert.columns]
    if missing_cols:
        return False, f"Uploaded file is missing columns: {missing_cols}"
        
    # Reorder/Filter df_to_insert to match base_cols
    df_to_insert = df_to_insert[base_cols]

    # Explicitly format datetime columns to strings to preserve seconds and avoid Snowpark truncation
    for col_name, col_type in base_col_info.items():
        if col_name in df_to_insert.columns:
            if "TIMESTAMP" in col_type.upper():
                try:
                    # Check if it is actually a datetime column
                    if pd.api.types.is_datetime64_any_dtype(df_to_insert[col_name]):
                        # Convert to string with seconds
                        s = df_to_insert[col_name].dt.strftime('%Y-%m-%d %H:%M:%S')
                        # Replace NaT/NaN with None for SQL NULL
                        df_to_insert[col_name] = s.where(s.notna(), None)
                except Exception: pass
    
    # Note: Type conversions already happened in main loop before calling this function
    
    # 4. Perform Updates (Transaction)
    try:
        session.sql("BEGIN TRANSACTION").collect()

        
        # A. Insert into LOG
        # We need to create a dataframe with the extra columns
        # Snowpark create_dataframe might be slow for huge data, but for lookups it's fine.
        
        # Add audit cols to pandas first
        # We start from uploaded_df which HAS the ROW_ID populated
        df_log_insert = uploaded_df.copy()
        if airline_icao_check: 
            
            df_log_insert = df_log_insert.drop(columns=['AIRLINE_NAME', 'AIRLINE_COUNTRY'])
            airline_df = session.table('DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.TRAFFIC.AIRLINES').to_pandas()
            airline_df = airline_df[['ICAO', 'AIRLINE NAME', 'COUNTRY','EFFECTIVE_FROM', 'EFFECTIVE_TO']]
            df_log_insert['SCHEDULED_TIME_UTC'] = pd.to_datetime(df_log_insert['SCHEDULED_TIME_UTC'])
            airline_df['EFFECTIVE_FROM'] = pd.to_datetime(airline_df['EFFECTIVE_FROM'])
            airline_df['EFFECTIVE_TO'] = pd.to_datetime(airline_df['EFFECTIVE_TO'])
            airline_df['EFFECTIVE_TO'] = airline_df['EFFECTIVE_TO'].fillna(pd.Timestamp('9999-12-31'))
            airline_df = airline_df.rename(columns={
                            'AIRLINE NAME': 'AIRLINE_NAME',
                            'COUNTRY': 'AIRLINE_COUNTRY'
                        })
            df_log_insert = df_log_insert.merge(airline_df, how='left', left_on='AIRLINE_ICAO', right_on='ICAO')
            df_log_insert = df_log_insert[
                (df_log_insert['SCHEDULED_TIME_UTC'].dt.date >= df_log_insert['EFFECTIVE_FROM'].dt.date) &
                (df_log_insert['SCHEDULED_TIME_UTC'].dt.date <= df_log_insert['EFFECTIVE_TO'].dt.date)]
            
            df_log_insert = df_log_insert.drop(columns= ['ICAO', 'EFFECTIVE_FROM', 'EFFECTIVE_TO'])
            
        # Ensure base columns match (uploaded_df might have extra cols if we are not careful, but we filtered df_to_insert)
        # However, uploaded_df has everything. We should strictly keep BASE COLS + AUDIT COLS.
        
        # Safe way: take df_to_insert (base cols) and add back audit cols + ROW_ID
        # But wait, df_to_insert doesn't have ROW_ID.
        # So better to use uploaded_df but filter columns.
        
        # Re-construct log insert df
        df_log_insert["LAST_UPDATED"] = new_ts
        df_log_insert["UPDATED_BY"] = user
        # ROW_ID is already in df_log_insert
        df_log_insert["RECORD_STATUS"] = 'Manual_Change'
        
        # Ensure we only have relevant columns: Base Cols + ROW_ID + LAST_UPDATED + UPDATED_BY
        # We know base_cols from earlier
        # IMPORTANT: The order here MUST match the table definition order.
        # Tables are created as: BASE_COLS, then LAST_UPDATED, then UPDATED_BY, then ROW_ID.
        # (See create_log_table function: "ADD COLUMN LAST_UPDATED ... UPDATED_BY ... ROW_ID")
        valid_log_cols = base_cols + ["LAST_UPDATED", "UPDATED_BY", "ROW_ID", "RECORD_STATUS"]
        # Filter existing columns
        existing_log_cols = [c for c in valid_log_cols if c in df_log_insert.columns]
        df_log_insert = df_log_insert[existing_log_cols]

        # Write to LOG
        # session.write_pandas is preferred for Snowflake
        # Note: write_pandas creates a temp table and moves data.
        # We append to existing table.
        
        # Using snowpark dataframe to write
        sp_df = session.create_dataframe(df_log_insert)
        sp_df.write.mode("append").save_as_table(LOG_TABLE_NAME)
        
        
        
        return True, "Successfully updated table."
        
    except Exception as e:
        session.sql("ROLLBACK").collect()
        return False, f"Update failed: {str(e)}"


def snapshot_odmp(session, df, df_flight_load):
    """
    Check the URNOs and take a snapshot of flight load if data exists.
    Does nothing if df is empty or there are no columns except 'AIRPORT' and 'URNO'.
    Returns: (bool, message) only if it runs, otherwise does nothing.
    """
    try:
        # col_check = [c for c in df.columns if c not in ['AIRPORT', 'URNO']]

        if len(df) > 0:
            return True, ''
        else:  
            urnos = df_flight_load['URNO'].dropna().unique().tolist()
            urnos_sql = ",".join([f"'{u}'" for u in urnos])
            airport = df_flight_load['AIRPORT'].dropna().unique().tolist()
            
            sql_query_insert = f"""
                INSERT INTO {LOG_TABLE_NAME} 
                SELECT * EXCLUDE (MANUAL_UPDATE),  
                       LOAD_DATE as LAST_UPDATED,
                       'ODMP' as UPDATED_BY,
                       NULL AS ROW_ID,
                       'ODMP_OLD' AS Record_Status
                FROM {FINAL_VIEW_NAME}
                where AIRPORT = '{airport[0]}' AND URNO IN ({urnos_sql})
            """
    
            session.sql(sql_query_insert).collect()
            session.sql("COMMIT").collect()
    
            return True, "First Snapshot successfully taken."
    
    except Exception as e:
        return False, f"Failed to take snapshot: {str(e)}"

            

def check_snapshot_exists(session, table_name, selected_year, selected_month):
    """
    Check if the snapshot exists for the selected year and month.
    Returns: (bool, message)
        bool: True if snapshot exists, False otherwise
        message: explanation
    """
    try:
        query = f"""
            SELECT SNAPSHOT_BY
            FROM {table_name}
            WHERE YEAR(actual_time_dubai) = {selected_year}
              AND MONTH(actual_time_dubai) = {selected_month}
            limit 1
            """
        check_exists = session.sql(query).collect()
        
        if check_exists:
            # Snapshot exists
            last_snapshot_by = check_exists[0][0]
            return True, last_snapshot_by, f"Snapshot for {selected_year}-{selected_month} already exists."
        else:
            # Snapshot does not exist
            return False, None, f"Snapshot for {selected_year}-{selected_month} does not exist."

    except Exception as e:
        return False, None ,f"Snapshot check failed: {str(e)}"
        

def snapshot_flight_load(session, snapshot_table, snapshot_year, snapshot_month):
    """
    Take a snapshot of current flight view and store the data into snapshot table 
    """
    try:
        session.sql("BEGIN").collect()
        
        new_ts = datetime.datetime.now()
        new_ts_str = new_ts.strftime('%Y-%m-%d %H:%M:%S')
        
        user = session.get_current_user() or "STREAMLIT_USER" 
        #delete the previous snapshot on the same month 
        sql_query_delete = f""" DELETE FROM {snapshot_table} 
                                where year(actual_time_dubai) = {snapshot_year} and month(actual_time_dubai) =  {snapshot_month}"""

        sql_query_insert = f"""INSERT INTO {snapshot_table} 
                               select * EXCLUDE (MANUAL_UPDATE), TO_TIMESTAMP('{new_ts_str}') as SNAPSHOT_TS ,  '{user}' AS SNAPSHOT_BY 
                               from  {FINAL_VIEW_NAME}  
                               where YEAR(actual_time_dubai) = {snapshot_year} and month(actual_time_dubai) =  {snapshot_month}"""

        session.sql(sql_query_delete).collect()
        session.sql(sql_query_insert).collect()
    
        session.sql("COMMIT").collect()
        
        return True, "Successfully updated monthly snapshot table."

    except Exception as e:
        session.sql("ROLLBACK").collect()
        return False, f"Update the snapshot table failed: {str(e)}"
        
        
def get_mtr_owner(session):
    """
    Extract the GRANTEE_NAMEs in the ROLE_MTR_OWNER role who are owner of the MTR reports
    Return: A list of users who are in the ROLE_MTR_OWNER
    """
    
    owner_list = []
    
    try:
        sql_query = f"""
        SELECT distinct GRANTEE_NAME  
        FROM SNOWFLAKE.ACCOUNT_USAGE.GRANTS_TO_USERS
        WHERE ROLE = 'ROLE_MTR_OWNER' and deleted_on is null
        """
        owners_in_group = session.sql(sql_query).collect()
        for row in  owners_in_group:
            a = row['GRANTEE_NAME']
            owner_list.append(a)
        return owner_list

    except:
        
        return owner_list
        

def extract_date_range_input(session):
    """
    Extract the max and min input date range for the snapshot 
    Return: One list for year and one list for month
    """
    valid_dates = {}
    try:
        sql_query = f"""
        select  date_trunc(month, dateadd(month, -3, date_trunc(month, max(actual_time_dubai)) )) as MIN_MONTH , 
                date_trunc(month, max(actual_time_dubai))  as MAX_MONTH 
        from {FINAL_VIEW_NAME}
        """
        valid_month = session.sql(sql_query).collect()
        
        for row in  valid_month:
            max_date = row['MAX_MONTH']  # Already datetime
            min_date = row['MIN_MONTH']  # Already datetime
        
        # Generate valid years and dates 
        current = min_date
        while current <= max_date:
            valid_dates.setdefault(current.strftime('%Y'), []).append(current.strftime('%m'))
                
            # move to next month
            if current.month == 12:
                current = datetime.datetime(current.year + 1, 1, 1)
            else:
                current = datetime.datetime(current.year, current.month + 1, 1)
  
        return valid_dates

    except Exception as e:
    
        return  valid_dates 
        
        

        
    
    


# -----------------------------------------------------------------------------
# Main App Layout
# -----------------------------------------------------------------------------

st.title("MTR - Manual Adjustments App")
st.markdown("Enter URNOs(separate by comma), download, and upload manually adjusted data.")

session = get_session()

# Check Privileges
current_role = get_current_role(session)
allowed_map = get_allowed_schemas(session, current_role)


# Step 1: Selection (Now in main body)
st.subheader("1. Enter URNOs you want to modify")

# Extract valid aiports from the final flight load view 
valid_airports = sorted(get_valid_airports(session))

col_airport, col_urno = st.columns(2)
 
with col_airport:
    selected_airport = st.selectbox(
        "Select Airport", 
        valid_airports, 
        index=None, 
        placeholder="Choose a Airport..."
    )

with col_urno:
    input_urnos = st.text_input(
        "Enter URNOs (separate by comma): "
    )

if input_urnos is not None:
    input_urnos_list = [item.strip() for item in input_urnos.split(",") if item.strip()]
else:
    input_urnos_list = []

current_df, current_ts = get_latest_view_data(session, selected_airport, input_urnos_list)


# Step 2. Download Section
st.subheader("Download Latest Data")

# Info Metrics
m1, m2 = st.columns(2)
m1.info(f"**Latest Loaded Timestamp of Entered URNOS in Flight Load:**\n\n{current_ts if current_ts else 'N/A'}")
m2.metric("Total Rows", len(current_df))

with st.expander("Preview Current Data"):
    st.dataframe(current_df)

st.markdown("Download the selected Urnos below. Ensure you classify the Excel file as 'Public' when you first open it in Excel to be able to upload it in the next step.")
        
# Convert to Excel to preserve data types and precision
now = datetime.datetime.now()
timestamp = now.strftime("%Y-%m-%d-%H-%-M-%S")
# current_df['File_Name']= f"{selected_airport}_{timestamp}"

buffer = io.BytesIO()
with pd.ExcelWriter(buffer, engine='openpyxl') as writer:
     current_df.to_excel(writer, index=False)
    
st.download_button(
    label="Download Excel",
    data=buffer.getvalue(),
    file_name=f"{selected_airport}_{timestamp}.xlsx",
    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    type="primary"
)


# 3. Upload Section

st.subheader("2. Upload Modified URNOs ")
st.markdown("Ensure that you are uploading an up-to-date file. If any records have changed since the data was downloaded, the upload will not succeed. Please download the latest data and reapply your updates before uploading.")
st.markdown("Users can only edit the following columns: SEAT_COUNT, TOTAL_PASSENGERS, DIRECT_PASSENGERS, TRANSFER_PASSENGERS, AIRLINE_ICAO, AIRLINE_IATA, AIRCRAFT_TYPE_IATA, AIRCRAFT_TYPE_ICAO, FLIGHT_NATURE, FLIGHT_NATURE_CODE. If any other columns are changed, the file will be required to be re-uploaded. ")
 # -----------------------------
# Initialize workflow state
# -----------------------------
if "step" not in st.session_state:
    st.session_state.step = "upload"   # upload → validate → preview → confirm → done
if "uploaded_file" not in st.session_state:
    st.session_state.uploaded_file = None


# -----------------------------
# Step 1 — Upload
# -----------------------------
if st.session_state.step == "upload":
    # st.markdown("#### Upload Excel File")
    # st.subheader("Upload Excel File")

    st.session_state.uploaded_file = st.file_uploader(
        "Upload Excel",
        type=["xlsx"],
        key="file_uploader"
    )

    if st.session_state.uploaded_file:
        st.session_state.step = "validate"
        st.rerun()


# -----------------------------
# Step 2 — Validate
# -----------------------------
if st.session_state.step == "validate":
    uploaded_file = st.session_state.uploaded_file

    with st.spinner("Validating uploaded Excel and retrieving data..."):

        view_df = session.table(FINAL_VIEW_NAME).to_pandas()
        log_df = session.table(LOG_TABLE_NAME).to_pandas()
        
        dtype_map, parse_dates = convert_column_types(session)
        uploaded_df, column_type_check, column_type_msg = read_upload_file(uploaded_file,dtype_map,parse_dates )
        if column_type_check is False or column_type_check is  None:
            st.error(f"{column_type_msg}")
            if st.button("Back to Upload"):
                st.session_state.step = "upload"
                st.rerun()
            st.stop()

        # Validation checks
        if list(view_df.columns) != list(uploaded_df.columns):
            st.error("The uploaded Excel file contains column names that do not match those in the flight load view. Please re-download the urnos and make the changes.")
            if st.button("Back to Upload"):
                st.session_state.step = "upload"
                st.rerun()
            st.stop()

        if (uploaded_df["AIRPORT"].isna() | (uploaded_df["AIRPORT"] == "")).any() or (uploaded_df["URNO"].isna() | (uploaded_df["URNO"] == "")).any():
            st.error("The uploaded file contains blank values in the Airport or URNO column. Please review the file, update the missing values, and upload it again.")
            if st.button("Back to Upload"):
                st.session_state.step = "upload"
                st.rerun()
            st.stop()

        df_upload_differ, df_view_differ, df_upload_row_differ = generate_diff_previews(view_df, uploaded_df, log_table=False)
        _, df_log_differ, _ = generate_diff_previews(log_df, df_upload_differ, log_table=True)

        if "LOAD_DATE" in df_upload_differ.columns:
            st.error("Uploaded Excel file contains urnos that have been updated in the flight loads. Please reselect the urnos and make the changes.")
            if st.button("Back to Upload"):
                st.session_state.step = "upload"
                st.rerun()
            st.stop()
            
        editable_col_check, msg = validate_editable_columns_update(session, df_upload_differ, uploaded_df )
        if editable_col_check is False or editable_col_check is  None:
            st.error(f"Uploaded Excel file contains invalid value. {msg}")
            if st.button("Back to Upload"):
                st.session_state.step = "upload"
                st.rerun()
            st.stop()

        if 'TOTAL_PASSENGERS' in df_upload_differ.columns:
            uploaded_df["URNO"] = uploaded_df["URNO"].astype(int)
            uploaded_df_pax = uploaded_df.merge(df_view_differ[UNIQUE_KEY+ ['TOTAL_PASSENGERS']], on = UNIQUE_KEY, how = 'left',suffixes=('', '_y'))
            uploaded_df_pax['TOTAL_PASSENGERS_SOURCE'] =  uploaded_df_pax.apply(lambda row: 'MANUAL_ADJUSTMENT' if pd.notna(row['TOTAL_PASSENGERS_y']) and int(row['TOTAL_PASSENGERS']) != int(row['TOTAL_PASSENGERS_y']) else row['TOTAL_PASSENGERS_SOURCE'],axis=1)
            uploaded_df = uploaded_df_pax.drop(columns=[col for col in uploaded_df_pax.columns if col.endswith('_y')])
               
        col_check, msg = validate_upload_excel(df_upload_differ, df_view_differ)
        if col_check is False or col_check is  None:
            st.error(f"Uploaded Excel file changed the non-editable columns. {msg} Please reselect the urnos and make the changes.")
            if st.button("Back to Upload"):
                st.session_state.step = "upload"
                st.rerun()
            st.stop()
            
        # Save validated data
        st.session_state.uploaded_df = uploaded_df
        st.session_state.df_view_differ = df_view_differ
        st.session_state.df_log_differ = df_log_differ
        st.session_state.df_upload_differ = df_upload_differ
        st.session_state.df_upload_row_differ = df_upload_row_differ
    
        st.success("Validation complete!")
        st.session_state.step = "preview"
        st.rerun()


# -----------------------------
# Step 3 — Preview
# -----------------------------
if st.session_state.step == "preview":
    st.markdown("##### Preview Changes")
    # st.subheader("Preview Changes")

    with st.expander("Preview Current Data in Flight Load"):
        st.dataframe(st.session_state.df_view_differ)

    with st.expander("Preview Previous Manual Update"):
        st.dataframe(st.session_state.df_log_differ)

    with st.expander("Preview Uploaded Excel Data"):
        st.dataframe(st.session_state.df_upload_differ)

    if len(st.session_state.df_upload_row_differ) != len(st.session_state.df_upload_differ):
        urno_list = list(set(st.session_state.df_view_differ["URNO"].unique().tolist()) - set(st.session_state.df_upload_row_differ["URNO"].unique().tolist()))
        urno_str = ", ".join(map(str, urno_list))
        st.warning(f"There is no change for URNO {urno_str}. Please delete it and reload the file.")
        
        col1 = st.columns(1)
        if st.button("Back to Upload", type="secondary"):
            # Clear workflow state
            for key in [
                "validated",
                "uploaded_df",
                "df_view_differ",
                "df_log_differ",
                "df_upload_differ",
                "df_upload_row_differ"
            ]:
                st.session_state.pop(key, None)

            # Reset file uploader
            st.session_state.uploaded_file = None

            # Go back to upload step
            st.session_state.step = "upload"
            st.rerun()
                
    else:
        col1, col2 = st.columns(2)
    
        with col1:
            if st.button("Confirm Update", type="primary"):
                st.session_state.step = "confirm"
                st.rerun()
    
        with col2:
            if st.button("Back to Upload", type="secondary"):
                # Clear workflow state
                for key in [
                    "validated",
                    "uploaded_df",
                    "df_view_differ",
                    "df_log_differ",
                    "df_upload_differ",
                    "df_upload_row_differ"
                ]:
                    st.session_state.pop(key, None)
    
                # Reset file uploader
                st.session_state.uploaded_file = None
    
                # Go back to upload step
                st.session_state.step = "upload"
                st.rerun()



# -----------------------------
# Step 4 — Confirm Update
# -----------------------------
if st.session_state.step == "confirm":
    with st.spinner("Processing update..."):

        success_snapshot, msg_snapshot = snapshot_odmp(
            session,
            st.session_state.df_log_differ,
            st.session_state.df_view_differ
        )

        if not success_snapshot:
            st.error(msg_snapshot)
            st.stop()

        st.success(msg_snapshot)
        airline_icao_check = 'AIRLINE_ICAO' in st.session_state.df_log_differ.columns
        
        success, msg = validate_and_update(session, st.session_state.uploaded_df, airline_icao_check)

        if not success:
            st.error(msg)
            st.stop()

        st.success(msg)
        st.balloons()

    # Move to final step
    st.session_state.step = "done"
    st.rerun()


# -----------------------------
# Step 5 — Done (Reset)
# -----------------------------
if st.session_state.step == "done":
    st.success("Flight Load view (DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_V) and audit trail table (DTP_SEMANTIC.MTR.MANUAL_ADJUSTMENTS_AUDIT_V) have been updated successfully!")

    if st.button("Start New Upload"):
        # Reset everything
        for key in list(st.session_state.keys()):
            del st.session_state[key]
        st.rerun()

    
# Step 4: Take Snapshot of flight load  

st.subheader("3. Snapshot Current Flight Load")
SNAPSHOT_TABLE = 'DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_SNAPSHOT'

col_year, col_month = st.columns(2)

valid_dates = extract_date_range_input(session)
 
 
with col_year:
    selected_year = st.selectbox(
        "Select Year", 
        valid_dates.keys(), 
        index=None, 
        placeholder="Choose the snapshot year..."
    )

with col_month:
    if selected_year:
        # show months for the selected year
        months_for_year = valid_dates.get(selected_year, [])
    else:
        # show all months across all years as default
        months_for_year = sorted({m for months in valid_dates.values() for m in months})
    
    selected_month = st.selectbox(
        "Select Month", 
        months_for_year,
        index=None,
        placeholder="Choose the snapshot month..."
    )

# CHECK THE SNAPSOT TABLE EXIST OR NOT 
snapshot_exists = check_table_exists(session, table_name = SNAPSHOT_TABLE)
if not snapshot_exists:
    with st.spinner(f"First time setup: Initializing snapshot table for Flight Load..."):
        success, msg = create_table(session, table_name = SNAPSHOT_TABLE, table_type = 'SNAPSHOT')
        if success:
            st.success("Audit trail initialized successfully!")
            snapshot_exists = True
        # No need to rerun, we just proceed
        else:
            st.error(f"Failed to initialize audit trail: {msg}")
            snapshot_exists = False

# Check the selected year and month has been taken the snapshot or not previously 
if selected_year is not None and selected_month is not None: 
    with st.spinner("Checking if snapshot exists..."):
        success,ss_by,msg = check_snapshot_exists(session, SNAPSHOT_TABLE, selected_year, selected_month)
        if success:
            st.warning(msg) 
        else:
            st.success(msg)

# Snapshot flight load for the selected date 
current_user = session.get_current_user()

if st.button("Run Monthly Snapshot", type="primary"):
    
    if selected_year is None or selected_month is None:
        st.error("Please select both year and month before running the snapshot.")
        st.stop()

    if ss_by is not None:
        allowed_users = get_mtr_owner(session)  #"TESTUSER4"
        allowed_users.append(ss_by)

        if current_user not in allowed_users:
            st.error(f"Snapshot for {selected_year}-{selected_month} already exists. Only the snapshot creator or the Flight Load Product Owner can overwrite it.")
            st.stop()
        else:
            with st.spinner("Taking Snapshot of current flight load..."):
                success, msg = snapshot_flight_load(session,SNAPSHOT_TABLE, selected_year, selected_month)
                if success:
                    st.session_state["success_message"] = msg
                    st.balloons()
                    # Rerun to refresh data
                    # st.rerun()
                else:
                    st.error(msg)
    else:
        with st.spinner("Taking Snapshot of current flight load..."):
            success, msg = snapshot_flight_load(session,SNAPSHOT_TABLE, selected_year, selected_month)
            if success:
                st.session_state["success_message"] = msg
                st.balloons()
                # Rerun to refresh data
                # st.rerun()
            else:
                st.error(msg)