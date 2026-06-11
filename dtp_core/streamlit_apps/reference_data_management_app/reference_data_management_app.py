import streamlit as st
import pandas as pd
import numpy as np
import datetime
import io
import uuid
import json
from decimal import Decimal, InvalidOperation
from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.exceptions import SnowparkSQLException

# -----------------------------------------------------------------------------
# Configuration & Constants
# -----------------------------------------------------------------------------
METADATA_DATABASE = "DTP_STAGING"
PRIVILEGES_TABLE = f"{METADATA_DATABASE}.STREAMLIT_SCHEMA.REFERENCE_DATA_PRIVILEGES"
VALIDATION_RULES_TABLE = f"{METADATA_DATABASE}.STREAMLIT_SCHEMA.VALIDATION_RULES"
KPI_CATALOG_DATABASE = "DTP_STAGING"
KPI_CATALOG_SCHEMAS = {"CORPORATE_KPI_DEFINITION"}
KPI_CATALOG_TABLE = "KPI_CATALOG"
KPI_CATALOG_ATLAN_URL = "https://dubaiairports.atlan.com/assets/dfe6cb10-e106-472f-93f2-186c79b04fbe/"

st.set_page_config(layout="wide", page_title="Reference Data Manager")

# -----------------------------------------------------------------------------
# Helper Functions
# -----------------------------------------------------------------------------
def get_session():
    return get_active_session()

def _sql_escape(value):
    return str(value).replace("'", "''")

def format_value_for_message(value):
    """
    Formats values for user-facing messages.
    """
    value_text = str(value).strip()
    if value_text.upper() == "NULL":
        return "NULL (Blank)"
    return value_text

def is_kpi_catalog_table(database_name, schema_name, table_name):
    return (
        str(database_name or "").strip().upper() == KPI_CATALOG_DATABASE
        and str(schema_name or "").strip().upper() in KPI_CATALOG_SCHEMAS
        and str(table_name or "").strip().upper() == KPI_CATALOG_TABLE
    )

def get_effective_role(session):
    """
    Returns the most accurate caller role available.
    In owner-rights contexts, CURRENT_ROLE() may reflect app owner role.
    """
    try:
        invoker_role = session.sql("SELECT INVOKER_ROLE()").collect()[0][0]
        if invoker_role:
            return invoker_role
    except Exception:
        pass

    try:
        return session.sql("SELECT CURRENT_ROLE()").collect()[0][0]
    except Exception:
        return None

def get_user_available_roles(session):
    """
    Returns roles available to the current user for explicit role selection in UI.
    """
    try:
        query = """
            SELECT VALUE::STRING AS ROLE_NAME
            FROM TABLE(FLATTEN(INPUT => PARSE_JSON(CURRENT_AVAILABLE_ROLES())))
        """
        res = session.sql(query).collect()
        roles = sorted(
            {str(row["ROLE_NAME"]).strip().upper() for row in res if row["ROLE_NAME"]}
        )
        if roles:
            return roles
    except Exception:
        pass

    # Fallback to current role if available roles are not exposed.
    try:
        current_role = session.sql("SELECT CURRENT_ROLE()").collect()[0][0]
        if current_role:
            return [str(current_role).strip().upper()]
    except Exception:
        pass

    return []

def get_allowed_database_schema_table_map(session, role):
    """
    Fetches allowed databases/schemas/tables for a given role from privileges table.
    Returns a nested dictionary: {database: {schema: [table1, table2, ...]}}
    """
    try:
        # Check if privileges table exists first
        check = session.sql(
            f"SHOW TABLES LIKE 'REFERENCE_DATA_PRIVILEGES' IN SCHEMA {METADATA_DATABASE}.STREAMLIT_SCHEMA"
        ).collect()
        if not check:
            st.error(f"Privileges table {PRIVILEGES_TABLE} not found. Please contact admin.")
            return {}

        role_esc = _sql_escape(role)
        query = f"""
            SELECT DATABASE_NAME, SCHEMA_NAME, TABLE_NAME
            FROM {PRIVILEGES_TABLE}
            WHERE UPPER(ROLE_NAME) = UPPER('{role_esc}')
        """
        res = session.sql(query).collect()
        
        allowed = {}
        for row in res:
            d = row["DATABASE_NAME"]
            s = row["SCHEMA_NAME"]
            t = row["TABLE_NAME"]

            if d not in allowed:
                allowed[d] = {}
            if s not in allowed[d]:
                allowed[d][s] = []
            allowed[d][s].append(t)
        
        return allowed
    except Exception as e:
        st.error(f"Error fetching privileges: {e}")
        return {}

def get_tables(session, database, schema, allowed_tables=None):
    """
    List base tables in the given schema, excluding app-managed sidecar tables.
    If allowed_tables list is provided, filters by that list.
    """
    try:
        # Use SHOW TABLES to get list
        res = session.sql(f"SHOW TABLES IN SCHEMA {database}.{schema}").collect()
        # Filter out sidecar tables created by this app.
        excluded_suffixes = ("_LOG", "_STATE", "_AUDIT_LOG")
        tables = [row["name"] for row in res if not row["name"].endswith(excluded_suffixes)]
        
        # Apply privilege filter if applicable
        if allowed_tables is not None:
            allowed_table_names = {str(t).upper() for t in allowed_tables}
            tables = [t for t in tables if str(t).upper() in allowed_table_names]

        return sorted(tables)
    except Exception as e:
        st.error(f"Error fetching tables for {schema}: {e}")
        return []

def get_table_columns(session, database, schema, table):
    """
    Get column names and types for a table.
    Returns a dictionary {col_name: col_type}.
    """
    try:
        desc = session.sql(f"DESC TABLE {database}.{schema}.{table}").collect()
        return {row["name"]: row["type"] for row in desc}
    except Exception as e:
        return {}

def get_optional_validation_rules(session, database_name, schema_name, table_name):
    """
    Fetches optional validation rules for a selected table from config table.
    Returns list of dicts:
      [{"column_name": str, "validation_rule_type": str, "validation_rule_values": [..]}, ...]
    """
    try:
        # Ensure rules table exists. If missing, treat as "no optional rules".
        check = session.sql(
            f"SHOW TABLES LIKE 'VALIDATION_RULES' IN SCHEMA {METADATA_DATABASE}.STREAMLIT_SCHEMA"
        ).collect()
        if not check:
            return []

        # Case-insensitive match on fully qualified identifiers.
        # Escape single quotes defensively for SQL literal safety.
        db_esc = str(database_name).replace("'", "''")
        schema_esc = str(schema_name).replace("'", "''")
        table_esc = str(table_name).replace("'", "''")
        query = f"""
            SELECT COLUMN_NAME, VALIDATION_RULE_TYPE, VALIDATION_RULE_VALUES
            FROM {VALIDATION_RULES_TABLE}
            WHERE UPPER(DATABASE_NAME) = UPPER('{db_esc}')
              AND UPPER(SCHEMA_NAME) = UPPER('{schema_esc}')
              AND UPPER(TABLE_NAME) = UPPER('{table_esc}')
        """
        res = session.sql(query).collect()

        rules = []
        for row in res:
            col_name = row["COLUMN_NAME"]
            rule_type = row["VALIDATION_RULE_TYPE"]
            values_raw = row["VALIDATION_RULE_VALUES"]

            rule_values = []
            if values_raw is not None:
                # VALIDATION_RULE_VALUES is expected to be an array-like object.
                # collect() returns a Python object that can usually be iterated.
                try:
                    if isinstance(values_raw, list):
                        rule_values = values_raw
                    elif isinstance(values_raw, str):
                        parsed = json.loads(values_raw)
                        rule_values = parsed if isinstance(parsed, list) else []
                    else:
                        rule_values = list(values_raw)
                except Exception:
                    # Invalid config type: keep empty so validation can surface an issue.
                    rule_values = []

            rules.append({
                "column_name": str(col_name) if col_name is not None else "",
                "validation_rule_type": str(rule_type).strip() if rule_type is not None else "",
                "validation_rule_values": rule_values
            })

        return rules
    except Exception as e:
        st.error(f"Error fetching optional validation rules: {e}")
        return []

def run_optional_validation_checks(uploaded_df, optional_rules, database_name=None, schema_name=None, table_name=None):
    """
    Runs optional, config-driven validation checks.
    Returns:
      (is_valid, violations, rule_config_errors)
      - is_valid: bool
      - violations: list of dicts for user-facing value violations
      - rule_config_errors: list of strings for hard-fail config issues
    """
    if not optional_rules:
        return True, [], []

    # Build case-insensitive map of uploaded columns.
    uploaded_col_map = {c.upper(): c for c in uploaded_df.columns}

    violations = []
    rule_config_errors = []
    seen_rule_pairs = set()

    def normalize_exact_match_value(value):
        """
        Canonicalize values for EXACT_MATCH comparisons.
        Treats numeric equivalents as equal (e.g., 1 and 1.0).
        """
        if pd.isna(value):
            return None

        value_str = str(value).strip()
        if value_str == "":
            return ""

        try:
            numeric_value = Decimal(value_str)
            normalized_numeric = format(numeric_value.normalize(), "f")
            if normalized_numeric == "-0":
                normalized_numeric = "0"
            return normalized_numeric
        except (InvalidOperation, ValueError, TypeError):
            return value_str.casefold()

    def split_multi_values(value):
        """
        Splits comma-separated values and trims each token.
        Keeps empty tokens so malformed values can fail validation.
        """
        if pd.isna(value):
            return []
        if isinstance(value, str) and "," in value:
            return [token.strip() for token in value.split(",")]
        return [str(value).strip()]

    is_kpi_catalog = (
        str(database_name or "").strip().upper() == KPI_CATALOG_DATABASE
        and str(schema_name or "").strip().upper() in KPI_CATALOG_SCHEMAS
        and str(table_name or "").strip().upper() == KPI_CATALOG_TABLE
    )
    kpi_status_col_actual = uploaded_col_map.get("KPI_STATUS")
    non_active_kpi_mask = pd.Series(False, index=uploaded_df.index)
    if is_kpi_catalog and kpi_status_col_actual:
        non_active_kpi_mask = (
            uploaded_df[kpi_status_col_actual]
            .fillna("")
            .astype(str)
            .str.strip()
            .str.casefold()
            .ne("active")
        )

    for rule in optional_rules:
        rule_col = (rule.get("column_name") or "").strip()
        rule_type = (rule.get("validation_rule_type") or "").strip().upper()
        rule_values = rule.get("validation_rule_values", [])

        if not rule_col:
            rule_config_errors.append("Validation rule has an empty COLUMN_NAME.")
            continue

        if not rule_type:
            rule_config_errors.append(
                f"Validation rule for column '{rule_col}' has an empty VALIDATION_RULE_TYPE."
            )
            continue

        if not isinstance(rule_values, list):
            rule_config_errors.append(
                f"Validation rule for column '{rule_col}' has non-array VALIDATION_RULE_VALUES."
            )
            continue

        rule_col_upper = rule_col.upper()
        # Skip rules for columns not present in upload.
        uploaded_col_actual = uploaded_col_map.get(rule_col_upper)
        if not uploaded_col_actual:
            continue

        rule_key = (rule_col_upper, rule_type)
        if rule_key in seen_rule_pairs:
            rule_config_errors.append(
                f"Duplicate validation rules found for column '{rule_col}' and type '{rule_type}'. "
                "Only one rule per column/type combination is allowed."
            )
            continue
        seen_rule_pairs.add(rule_key)

        series = uploaded_df[uploaded_col_actual]
        if rule_type == "EXACT_MATCH":
            # Normalize accepted values with numeric canonicalization.
            accepted_normalized = {
                normalize_exact_match_value(v) for v in rule_values if v is not None
            }

            # Nulls are only allowed when values contain NULL/null (case-insensitive).
            allow_null = any(
                str(v).strip().upper() == "NULL"
                for v in rule_values
                if v is not None
            )

            non_null_mask = series.notna()
            normalized_series_values = series.apply(
                lambda cell: [normalize_exact_match_value(v) for v in split_multi_values(cell)]
            )
            invalid_non_null_mask = non_null_mask & (
                ~normalized_series_values.apply(lambda values: all(v in accepted_normalized for v in values))
            )
            invalid_null_mask = (~non_null_mask) & (not allow_null)
            if is_kpi_catalog:
                invalid_null_mask = invalid_null_mask & (~non_active_kpi_mask)
            invalid_mask = invalid_non_null_mask | invalid_null_mask
            accepted_display_values = [format_value_for_message(v) for v in rule_values if v is not None]
            sample_limit = 5
            accepted_sample = accepted_display_values[:sample_limit]
            accepted_sample_text = ", ".join(accepted_sample) if accepted_sample else "No values configured"
            if len(accepted_display_values) > sample_limit:
                rule_detail = (
                    f"Allowed values sample ({len(accepted_display_values)} total): "
                    f"{accepted_sample_text} (+{len(accepted_display_values) - sample_limit} more)"
                )
            else:
                rule_detail = f"Allowed values: {accepted_sample_text}"

        elif rule_type == "MAX_LENGTH":
            if len(rule_values) == 0:
                rule_config_errors.append(
                    f"Validation rule for column '{rule_col}' with type MAX_LENGTH must provide one value in VALIDATION_RULE_VALUES."
                )
                continue

            try:
                max_len = int(rule_values[0])
            except Exception:
                rule_config_errors.append(
                    f"Validation rule for column '{rule_col}' with type MAX_LENGTH has a non-integer value '{rule_values[0]}'."
                )
                continue

            if max_len < 0:
                rule_config_errors.append(
                    f"Validation rule for column '{rule_col}' with type MAX_LENGTH must be >= 0."
                )
                continue

            # Spaces are not counted as characters.
            string_lengths_no_spaces = series.astype(str).str.replace(r"\s+", "", regex=True).str.len()
            invalid_null_mask = series.isna()
            if is_kpi_catalog:
                invalid_null_mask = invalid_null_mask & (~non_active_kpi_mask)
            invalid_length_mask = series.notna() & (string_lengths_no_spaces > max_len)
            invalid_mask = invalid_null_mask | invalid_length_mask
            rule_detail = f"Max length (excluding spaces): {max_len}"

        else:
            rule_config_errors.append(
                f"Validation rule for column '{rule_col}' has unsupported VALIDATION_RULE_TYPE '{rule_type}'."
            )
            continue

        invalid_count = int(invalid_mask.sum())
        if invalid_count > 0:
            # Show a concise sample of unique offending values for clarity.
            invalid_values = series[invalid_mask]
            invalid_unique_values = []
            for val in invalid_values.drop_duplicates().tolist():
                if pd.isna(val):
                    invalid_unique_values.append("NULL (Blank)")
                else:
                    invalid_unique_values.append(format_value_for_message(val))

            invalid_sample_limit = 5
            invalid_sample = invalid_unique_values[:invalid_sample_limit]
            invalid_sample_text = ", ".join(invalid_sample) if invalid_sample else "No values available"
            if len(invalid_unique_values) > invalid_sample_limit:
                invalid_values_detail = (
                    f"Invalid values sample ({len(invalid_unique_values)} total): "
                    f"{invalid_sample_text} (+{len(invalid_unique_values) - invalid_sample_limit} more)"
                )
            else:
                invalid_values_detail = f"Invalid values: {invalid_sample_text}"

            violations.append({
                "column_name": uploaded_col_actual,
                "rule_type": rule_type,
                "invalid_count": invalid_count,
                "invalid_values_detail": invalid_values_detail,
                "rule_detail": rule_detail
            })

    is_valid = (len(violations) == 0) and (len(rule_config_errors) == 0)
    return is_valid, violations, rule_config_errors

def check_table_exists(session, database, schema, table_name):
    """
    Checks if a table exists in the specified schema.
    Returns: bool
    """
    full_name = f"{database}.{schema}.{table_name}"
    try:
        session.sql(f"DESC TABLE {full_name}").collect()
        return True
    except SnowparkSQLException:
        return False

def get_mandatory_columns(optional_rules, base_cols):
    """
    Mandatory columns are those with EXACT_MATCH rules where NULL is not allowed.
    """
    base_col_lookup = {str(c).upper(): c for c in base_cols}
    mandatory = []
    seen = set()

    for rule in optional_rules:
        rule_col = str(rule.get("column_name") or "").strip()
        rule_type = str(rule.get("validation_rule_type") or "").strip().upper()
        rule_values = rule.get("validation_rule_values", [])
        if rule_type != "EXACT_MATCH":
            continue

        allow_null = any(
            str(v).strip().upper() == "NULL"
            for v in rule_values
            if v is not None
        )
        if allow_null:
            continue

        base_col = base_col_lookup.get(rule_col.upper())
        if base_col and base_col not in seen:
            mandatory.append(base_col)
            seen.add(base_col)

    return mandatory

def excel_column_label(col_index_1_based):
    """
    Converts 1-based column index to Excel label (1 -> A, 27 -> AA).
    """
    label = ""
    n = int(col_index_1_based)
    while n > 0:
        n, rem = divmod(n - 1, 26)
        label = chr(65 + rem) + label
    return label

def order_download_columns(current_df, base_cols, mandatory_cols, pinned_first_col=None):
    """
    Orders export columns to place mandatory business columns first.
    """
    pinned_cols = []
    if pinned_first_col and pinned_first_col in current_df.columns:
        pinned_cols = [pinned_first_col]

    leading_base = [c for c in mandatory_cols if c in current_df.columns]
    remaining_base = [
        c for c in base_cols
        if c in current_df.columns and c not in pinned_cols and c not in leading_base
    ]
    metadata_cols = [
        c for c in ["ROW_ID", "ROW_VERSION", "ROW_UPDATED_AT", "ROW_UPDATED_BY"]
        if c in current_df.columns and c not in pinned_cols and c not in leading_base and c not in remaining_base
    ]
    other_cols = [
        c for c in current_df.columns
        if c not in pinned_cols and c not in leading_base and c not in remaining_base and c not in metadata_cols
    ]
    ordered_cols = pinned_cols + leading_base + remaining_base + metadata_cols + other_cols
    return current_df[ordered_cols] if ordered_cols else current_df.copy()


def ensure_state_and_audit_tables(session, database, schema, table_name):
    """
    Ensures sidecar state and audit tables exist and are initialized.
    """
    full_base_table = f"{database}.{schema}.{table_name}"
    state_table = f"{table_name}_STATE"
    audit_table = f"{table_name}_AUDIT_LOG"
    full_state_table = f"{database}.{schema}.{state_table}"
    full_audit_table = f"{database}.{schema}.{audit_table}"

    try:
        # 1) Ensure STATE table
        if not check_table_exists(session, database, schema, state_table):
            session.sql(
                f"CREATE TABLE {full_state_table} AS SELECT * FROM {full_base_table} WHERE 1=0"
            ).collect()
            session.sql(
                f"ALTER TABLE {full_state_table} ADD COLUMN ROW_ID STRING, ROW_VERSION NUMBER, ROW_UPDATED_AT TIMESTAMP_NTZ, ROW_UPDATED_BY STRING"
            ).collect()
            session.sql(
                f"""
                INSERT INTO {full_state_table}
                SELECT *, UUID_STRING(), 1, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, CURRENT_USER()
                FROM {full_base_table}
                """
            ).collect()
        else:
            # Migration safety: ensure metadata columns exist on existing STATE tables.
            desc = session.sql(f"DESC TABLE {full_state_table}").collect()
            cols = {row["name"].upper() for row in desc}
            if "ROW_ID" not in cols:
                session.sql(f"ALTER TABLE {full_state_table} ADD COLUMN ROW_ID STRING").collect()
            if "ROW_VERSION" not in cols:
                session.sql(f"ALTER TABLE {full_state_table} ADD COLUMN ROW_VERSION NUMBER").collect()
            if "ROW_UPDATED_AT" not in cols:
                session.sql(f"ALTER TABLE {full_state_table} ADD COLUMN ROW_UPDATED_AT TIMESTAMP_NTZ").collect()
            if "ROW_UPDATED_BY" not in cols:
                session.sql(f"ALTER TABLE {full_state_table} ADD COLUMN ROW_UPDATED_BY STRING").collect()

            session.sql(
                f"UPDATE {full_state_table} SET ROW_ID = UUID_STRING() WHERE ROW_ID IS NULL"
            ).collect()
            session.sql(
                f"UPDATE {full_state_table} SET ROW_VERSION = 1 WHERE ROW_VERSION IS NULL"
            ).collect()
            session.sql(
                f"UPDATE {full_state_table} SET ROW_UPDATED_AT = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ WHERE ROW_UPDATED_AT IS NULL"
            ).collect()
            session.sql(
                f"UPDATE {full_state_table} SET ROW_UPDATED_BY = CURRENT_USER() WHERE ROW_UPDATED_BY IS NULL"
            ).collect()

        # 2) Ensure AUDIT table
        if not check_table_exists(session, database, schema, audit_table):
            session.sql(
                f"""
                CREATE TABLE {full_audit_table} (
                    AUDIT_ID STRING,
                    BATCH_ID STRING,
                    ACTION_TYPE STRING,
                    CHANGED_AT TIMESTAMP_NTZ,
                    CHANGED_BY STRING,
                    ROW_ID STRING,
                    ROW_VERSION_BEFORE NUMBER,
                    ROW_VERSION_AFTER NUMBER,
                    COLUMN_NAME STRING,
                    OLD_VALUE STRING,
                    NEW_VALUE STRING
                )
                """
            ).collect()

        return True, "State and audit tables are ready."
    except Exception as e:
        return False, str(e)


def get_current_state(session, database, schema, table_name):
    """
    Fetches the latest row-level state from the _STATE table.
    Returns pandas DataFrame.
    """
    full_state_table = f"{database}.{schema}.{table_name}_STATE"
    return session.table(full_state_table).to_pandas()


def normalize_row_id(value):
    if pd.isna(value):
        return None
    value_str = str(value).strip()
    if value_str in ["", "nan", "None"]:
        return None
    return value_str


def values_are_equal(v1, v2):
    if pd.isna(v1) and pd.isna(v2):
        return True

    v1_num = pd.to_numeric(pd.Series([v1]), errors="coerce").iloc[0]
    v2_num = pd.to_numeric(pd.Series([v2]), errors="coerce").iloc[0]
    if pd.notna(v1_num) and pd.notna(v2_num):
        return bool(np.isclose(v1_num, v2_num, equal_nan=True))

    v1_str = str(v1).strip() if pd.notna(v1) else "__NULL__"
    v2_str = str(v2).strip() if pd.notna(v2) else "__NULL__"
    if v1_str in ["nan", "None", "<NA>", "NaT", ""]:
        v1_str = "__NULL__"
    if v2_str in ["nan", "None", "<NA>", "NaT", ""]:
        v2_str = "__NULL__"
    return v1_str == v2_str


def to_audit_string(value):
    if pd.isna(value):
        return None
    if isinstance(value, (pd.Timestamp, datetime.datetime, datetime.date)):
        return str(value)
    return str(value)


def generate_diff_preview(current_df, uploaded_df, base_cols):
    """
    Compares current state and uploaded file based on ROW_ID + base column content.
    Returns only changed rows with CHANGE_TYPE.
    """
    try:
        current_df = current_df.copy()
        uploaded_df = uploaded_df.copy()

        if "ROW_ID" not in uploaded_df.columns:
            uploaded_df["ROW_ID"] = None

        # Ensure ROW_ID is string type
        current_df["ROW_ID"] = current_df["ROW_ID"].apply(normalize_row_id)
        uploaded_df["ROW_ID"] = uploaded_df["ROW_ID"].apply(normalize_row_id)

        # Identify Keys
        current_ids = set(current_df["ROW_ID"].dropna())
        uploaded_ids = set(uploaded_df["ROW_ID"].dropna())

        # 1. DELETES: IDs in current but not in uploaded
        deleted_ids = current_ids - uploaded_ids
        df_deletes = current_df[current_df["ROW_ID"].isin(deleted_ids)].copy()
        df_deletes["CHANGE_TYPE"] = "DELETE"
        
        # 2. INSERTS: IDs in uploaded but not in current (or None)
        # Note: New rows usually have None/Empty ROW_ID
        df_inserts = uploaded_df[
            (uploaded_df["ROW_ID"].isna()) | (~uploaded_df["ROW_ID"].isin(current_ids))
        ].copy()
        df_inserts["CHANGE_TYPE"] = "INSERT"

        # 3. UPDATES: IDs in both, but content differs
        common_ids = current_ids.intersection(uploaded_ids)
        df_updates = pd.DataFrame()
        
        if common_ids:
            compare_cols = [c for c in base_cols if c in uploaded_df.columns and c in current_df.columns]
            changed_ids = []
            current_by_id = current_df[current_df["ROW_ID"].isin(common_ids)].set_index("ROW_ID")
            upload_by_id = uploaded_df[uploaded_df["ROW_ID"].isin(common_ids)].set_index("ROW_ID")

            for rid in common_ids:
                row_changed = False
                for c in compare_cols:
                    if not values_are_equal(current_by_id.at[rid, c], upload_by_id.at[rid, c]):
                        row_changed = True
                        break
                if row_changed:
                    changed_ids.append(rid)

            df_updates = uploaded_df[uploaded_df["ROW_ID"].isin(changed_ids)].copy()
            df_updates["CHANGE_TYPE"] = "UPDATE"

        # Combine
        df_diff = pd.concat([df_inserts, df_updates, df_deletes], ignore_index=True)
        if df_diff.empty:
            return df_diff
        cols = ["CHANGE_TYPE"] + [c for c in df_diff.columns if c != "CHANGE_TYPE"]
        return df_diff[cols]

    except Exception as e:
        st.error(f"Error calculating diff: {e}")
        return pd.DataFrame()

def apply_type_conversions(session, database, schema, table, df):
    """
    Applies type conversions (dates/timestamps) to the dataframe in-place
    based on the Snowflake table definition.
    Returns: The modified DataFrame and a dict of converted columns {col: type}
    """
    col_info = get_table_columns(session, database, schema, table)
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
                    parsed_dates = pd.to_datetime(df[col_name], errors="coerce", dayfirst=True)
                    # Keep DATE columns as date-only (no time component).
                    df[col_name] = parsed_dates.apply(lambda x: x.date() if pd.notna(x) else None)
                    converted_cols[col_name] = "DATE"
                except Exception: pass

    # 2. ROW_UPDATED_AT (state metadata, if present in uploaded file)
    if "ROW_UPDATED_AT" in df.columns:
        try:
            df["ROW_UPDATED_AT"] = pd.to_datetime(df["ROW_UPDATED_AT"], errors='coerce', dayfirst=True)
            converted_cols["ROW_UPDATED_AT"] = "TIMESTAMP"
        except Exception: pass
            
    return df, converted_cols

def validate_and_update(session, database, schema, table_name, uploaded_df, current_state_df):
    """
    Validates uploaded data and updates STATE + BASE + AUDIT with row-level concurrency checks.
    """
    full_base_table = f"{database}.{schema}.{table_name}"
    full_state_table = f"{database}.{schema}.{table_name}_STATE"
    full_audit_table = f"{database}.{schema}.{table_name}_AUDIT_LOG"

    base_col_info = get_table_columns(session, database, schema, table_name)
    base_cols = list(base_col_info.keys())
    required_uploaded_cols = set(base_cols + ["ROW_ID", "ROW_VERSION"])
    missing_cols = [c for c in required_uploaded_cols if c not in uploaded_df.columns]
    if missing_cols:
        return False, f"Uploaded file is missing required columns: {missing_cols}"

    uploaded_df = uploaded_df.copy()
    current_state_df = current_state_df.copy()

    uploaded_df["ROW_ID"] = uploaded_df["ROW_ID"].apply(normalize_row_id)
    current_state_df["ROW_ID"] = current_state_df["ROW_ID"].apply(normalize_row_id)

    duplicate_upload_ids = uploaded_df["ROW_ID"].dropna().duplicated()
    if duplicate_upload_ids.any():
        return False, "Uploaded file has duplicate ROW_ID values. Each existing row must be unique."

    if not current_state_df.empty:
        duplicate_state_ids = current_state_df["ROW_ID"].dropna().duplicated()
        if duplicate_state_ids.any():
            return False, "State table contains duplicate ROW_ID values. Please contact admin."

    current_by_id = (
        current_state_df.set_index("ROW_ID", drop=False) if not current_state_df.empty else pd.DataFrame()
    )
    current_ids = set(current_state_df["ROW_ID"].dropna()) if not current_state_df.empty else set()

    now_ts = datetime.datetime.now()
    user = session.sql("SELECT CURRENT_USER()").collect()[0][0]
    batch_id = str(uuid.uuid4())

    state_rows = []
    audit_rows = []
    uploaded_seen_ids = set()

    for _, row in uploaded_df.iterrows():
        row_id = row.get("ROW_ID")
        if row_id is None or row_id not in current_ids:
            final_row_id = row_id if row_id else str(uuid.uuid4())
            row_version_before = None
            row_version_after = 1

            state_row = {c: row.get(c) for c in base_cols}
            state_row["ROW_ID"] = final_row_id
            state_row["ROW_VERSION"] = row_version_after
            state_row["ROW_UPDATED_AT"] = now_ts
            state_row["ROW_UPDATED_BY"] = user
            state_rows.append(state_row)

            for c in base_cols:
                audit_rows.append({
                    "AUDIT_ID": str(uuid.uuid4()),
                    "BATCH_ID": batch_id,
                    "ACTION_TYPE": "INSERT",
                    "CHANGED_AT": now_ts,
                    "CHANGED_BY": user,
                    "ROW_ID": final_row_id,
                    "ROW_VERSION_BEFORE": row_version_before,
                    "ROW_VERSION_AFTER": row_version_after,
                    "COLUMN_NAME": c,
                    "OLD_VALUE": None,
                    "NEW_VALUE": to_audit_string(row.get(c))
                })
            continue

        uploaded_seen_ids.add(row_id)
        current_row = current_by_id.loc[row_id]

        uploaded_version = row.get("ROW_VERSION")
        if pd.isna(uploaded_version):
            return False, f"Missing ROW_VERSION for existing ROW_ID '{row_id}'. Please re-download latest file."

        try:
            uploaded_version_int = int(uploaded_version)
            current_version_int = int(current_row.get("ROW_VERSION"))
        except Exception:
            return False, f"Invalid ROW_VERSION for ROW_ID '{row_id}'. Please re-download latest file."

        if uploaded_version_int != current_version_int:
            return False, (
                f"Concurrency conflict for ROW_ID '{row_id}'. "
                f"Uploaded version {uploaded_version_int} does not match current version {current_version_int}. "
                "Please download latest data and retry."
            )

        changed_cols = []
        for c in base_cols:
            if not values_are_equal(current_row.get(c), row.get(c)):
                changed_cols.append(c)

        if not changed_cols:
            # Keep unchanged rows as-is in the state copy.
            state_rows.append({c: current_row.get(c) for c in list(base_cols) + ["ROW_ID", "ROW_VERSION", "ROW_UPDATED_AT", "ROW_UPDATED_BY"]})
            continue

        row_version_before = current_version_int
        row_version_after = current_version_int + 1

        state_row = {c: row.get(c) for c in base_cols}
        state_row["ROW_ID"] = row_id
        state_row["ROW_VERSION"] = row_version_after
        state_row["ROW_UPDATED_AT"] = now_ts
        state_row["ROW_UPDATED_BY"] = user
        state_rows.append(state_row)

        for c in changed_cols:
            audit_rows.append({
                "AUDIT_ID": str(uuid.uuid4()),
                "BATCH_ID": batch_id,
                "ACTION_TYPE": "UPDATE",
                "CHANGED_AT": now_ts,
                "CHANGED_BY": user,
                "ROW_ID": row_id,
                "ROW_VERSION_BEFORE": row_version_before,
                "ROW_VERSION_AFTER": row_version_after,
                "COLUMN_NAME": c,
                "OLD_VALUE": to_audit_string(current_row.get(c)),
                "NEW_VALUE": to_audit_string(row.get(c))
            })

    # Rows omitted from upload are treated as deletes.
    deleted_ids = current_ids - uploaded_seen_ids
    for row_id in deleted_ids:
        current_row = current_by_id.loc[row_id]
        row_version_before = int(current_row.get("ROW_VERSION"))

        for c in base_cols:
            audit_rows.append({
                "AUDIT_ID": str(uuid.uuid4()),
                "BATCH_ID": batch_id,
                "ACTION_TYPE": "DELETE",
                "CHANGED_AT": now_ts,
                "CHANGED_BY": user,
                "ROW_ID": row_id,
                "ROW_VERSION_BEFORE": row_version_before,
                "ROW_VERSION_AFTER": None,
                "COLUMN_NAME": c,
                "OLD_VALUE": to_audit_string(current_row.get(c)),
                "NEW_VALUE": None
            })

    if len(audit_rows) == 0 and len(deleted_ids) == 0:
        return True, "No changes detected. Nothing was updated."

    state_columns = base_cols + ["ROW_ID", "ROW_VERSION", "ROW_UPDATED_AT", "ROW_UPDATED_BY"]
    new_state_df = pd.DataFrame(state_rows)
    if new_state_df.empty:
        new_state_df = pd.DataFrame(columns=state_columns)
    else:
        new_state_df = new_state_df[state_columns]

    base_write_df = new_state_df[base_cols].copy()
    audit_df = pd.DataFrame(audit_rows)

    # Preserve type fidelity for temporal base columns.
    for col_name, col_type in base_col_info.items():
        if col_name not in base_write_df.columns:
            continue

        try:
            upper_type = col_type.upper()
            if "TIMESTAMP" in upper_type:
                # Preserve timestamp precision when serializing pandas datetime columns.
                if pd.api.types.is_datetime64_any_dtype(base_write_df[col_name]):
                    s = base_write_df[col_name].dt.strftime('%Y-%m-%d %H:%M:%S')
                    base_write_df[col_name] = s.where(s.notna(), None)
            elif "DATE" in upper_type:
                # Ensure DATE columns are stored without time component.
                parsed_dates = pd.to_datetime(base_write_df[col_name], errors="coerce", dayfirst=True)
                base_write_df[col_name] = parsed_dates.apply(lambda x: x.date() if pd.notna(x) else None)
        except Exception:
            pass

    try:
        session.sql("BEGIN TRANSACTION").collect()

        session.sql(f"TRUNCATE TABLE {full_state_table}").collect()
        if not new_state_df.empty:
            session.create_dataframe(new_state_df).write.mode("append").save_as_table(full_state_table)

        session.sql(f"TRUNCATE TABLE {full_base_table}").collect()
        if not base_write_df.empty:
            session.create_dataframe(base_write_df).write.mode("append").save_as_table(full_base_table)

        if not audit_df.empty:
            session.create_dataframe(audit_df).write.mode("append").save_as_table(full_audit_table)

        session.sql("COMMIT").collect()
        return True, f"Successfully updated table. Applied {len(audit_rows)} audited column changes."
    except Exception as e:
        session.sql("ROLLBACK").collect()
        return False, f"Update failed: {str(e)}"

# -----------------------------------------------------------------------------
# Main App Layout
# -----------------------------------------------------------------------------

st.title("Reference Data Manager")
st.markdown("Download, edit, and upload reference data tables.")

session = get_session()

# Get selectable roles for the current user.
available_roles = get_user_available_roles(session)
if not available_roles:
    st.warning("No selectable roles found for your user in this session.")
    st.stop()

st.subheader("1. Select Role and Table to Update")
selected_role = st.selectbox(
    "Select Role",
    available_roles,
    index=None,
    placeholder="Choose a role..."
)

allowed_map = {}
selected_database = None
selected_schema = None
selected_table = None

if selected_role:
    allowed_map = get_allowed_database_schema_table_map(session, selected_role)
    if not allowed_map:
        st.warning(f"Selected role ({selected_role}) does not have permission to manage any reference tables.")

allowed_databases = sorted(list(allowed_map.keys())) if allowed_map else []

# Database/Schema/Table selection is intentionally kept in section 1.
if selected_role:
    col_database, col_schema, col_table = st.columns(3)

    with col_database:
        selected_database = st.selectbox(
            "Select Database",
            allowed_databases,
            index=None,
            placeholder="Choose a database..."
        )

    if selected_database:
        allowed_schemas = sorted(list(allowed_map.get(selected_database, {}).keys()))

        with col_schema:
            selected_schema = st.selectbox(
                "Select Schema",
                allowed_schemas,
                index=None,
                placeholder="Choose a schema..."
            )

    if selected_schema:
        # Pass the specific allowed tables for this schema
        allowed_tables_for_schema = allowed_map.get(selected_database, {}).get(selected_schema, [])
        available_tables = get_tables(session, selected_database, selected_schema, allowed_tables=allowed_tables_for_schema)

        if not available_tables:
            st.warning("No tables found in this schema (or permission denied).")
        else:
            with col_table:
                selected_table = st.selectbox(
                    "Select Lookup Table",
                    available_tables,
                    index=None,
                    placeholder="Choose a table..."
                )

# Main Content
if selected_table:
    st.markdown("---")
    
    # 1. Ensure sidecar tables
    with st.spinner(f"Preparing state/audit tables for {selected_table}..."):
        setup_ok, setup_msg = ensure_state_and_audit_tables(session, selected_database, selected_schema, selected_table)

    if not setup_ok:
        st.error(f"Failed to initialize state/audit tables: {setup_msg}")
    else:
        # 2. Fetch current row-level state
        current_df = get_current_state(session, selected_database, selected_schema, selected_table)
        base_cols = list(get_table_columns(session, selected_database, selected_schema, selected_table).keys())
        optional_rules = get_optional_validation_rules(
            session,
            selected_database,
            selected_schema,
            selected_table
        )
        mandatory_cols = get_mandatory_columns(optional_rules, base_cols)
        
        # 3. Download Section
        st.subheader("2. Download Current Data")

        if optional_rules:
            st.markdown("### Validation Rules Summary")
            st.markdown("Please ensure to adhere to the validation rules below before uploading the data.")
            summary_rows = []
            mandatory_upper = {c.upper() for c in mandatory_cols}
            for rule in optional_rules:
                rule_type = str(rule.get("validation_rule_type") or "").strip().upper()
                values = rule.get("validation_rule_values", [])
                rule_col_name = str(rule.get("column_name") or "").strip()
                if rule_type == "EXACT_MATCH":
                    formatted_values = [format_value_for_message(v) for v in values]
                    rule_details = f"Accepted values: {formatted_values}"
                elif rule_type == "MAX_LENGTH":
                    limit_value = values[0] if values else "N/A"
                    rule_details = f"Max length (excluding spaces): {limit_value}"
                else:
                    rule_details = f"Configured values: {values}"

                summary_rows.append({
                    "COLUMN_NAME": rule_col_name,
                    "RULE_TYPE": rule_type,
                    "RULE_DETAILS": rule_details,
                    "MANDATORY": "Yes" if rule_col_name.upper() in mandatory_upper else "No"
                })
            st.dataframe(pd.DataFrame(summary_rows), use_container_width=True)

        is_kpi_catalog = is_kpi_catalog_table(selected_database, selected_schema, selected_table)
        if is_kpi_catalog:
            st.info(
                f"ℹ️ Unsure what these columns mean? Check out the data dictionary here: "
                f"[KPI Catalog (Atlan)]({KPI_CATALOG_ATLAN_URL})"
            )
            st.info(
                "ℹ️ Note: KPI rows with `KPI_STATUS` not equal to `Active` are allowed to have NULL (Blank) values."
            )
        
        # Info Metrics
        st.metric("Total Rows", len(current_df))
        
        with st.expander("Preview Current Data"):
            st.dataframe(current_df)

        st.markdown("Download the data below. **Do not remove the `ROW_ID`, `ROW_VERSION`, `ROW_UPDATED_AT`, and `ROW_UPDATED_BY` columns** as they are required for the upload to work. Ensure you classify the Excel file as 'Public' when you first open it in Excel, otherwise you will not be able to upload it in the next step.")
        if mandatory_cols:
            if is_kpi_catalog and "KPI_NAME" in current_df.columns:
                start_col = excel_column_label(2)
                end_col = excel_column_label(len(mandatory_cols) + 1)
                st.info(
                    f"ℹ️ Note: When you download the data, you will see `KPI_NAME` as column A for your reference. "
                    f"Please focus on the mandatory columns {start_col}-{end_col} first. These are mandatory fields based on validation rules."
                )
            else:
                end_col = excel_column_label(len(mandatory_cols))
                st.info(
                    f"ℹ️ Note: When you download the data, please focus on the first {len(mandatory_cols)} column(s) (A-{end_col}) first. "
                    "These are mandatory fields based on validation rules."
                )
        
        # Convert to Excel to preserve data types and precision
        buffer = io.BytesIO()
        pinned_first_col = "KPI_NAME" if is_kpi_catalog else None
        download_df = order_download_columns(current_df, base_cols, mandatory_cols, pinned_first_col=pinned_first_col)
        with pd.ExcelWriter(buffer, engine='openpyxl') as writer:
             download_df.to_excel(writer, index=False)
        
        st.download_button(
            label="Download Excel",
            data=buffer.getvalue(),
            file_name=f"{selected_table}_{datetime.date.today()}.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            type="primary"
        )
        
        # 4. Upload Section
        st.markdown("---")
        st.subheader("3. Upload New Data")
        
        st.markdown("Upload the modified Excel file. If any row is stale, the upload is rejected and you must download the latest data and retry.")
        
        uploaded_file = st.file_uploader("Choose an Excel file", type=["xlsx", "xls"])
        
        if uploaded_file is not None:
            try:
                # Preserve literal tokens like "N/A" from Excel; only truly blank cells become null.
                # This avoids false diffs where pandas would auto-convert "N/A" to NaN.
                uploaded_df = pd.read_excel(
                    uploaded_file,
                    keep_default_na=False,
                    na_values=[""]
                )
                
                # Apply type conversions immediately for accurate preview
                uploaded_df, converted_cols_map = apply_type_conversions(
                    session, selected_database, selected_schema, selected_table, uploaded_df
                )

                # --- Diff Logic ---
                st.markdown("### Changes Preview")
                with st.spinner("Calculating differences..."):
                    diff_df = generate_diff_preview(current_df, uploaded_df, base_cols)
                
                if not diff_df.empty:
                    # Color coding logic
                    # We can use st.dataframe with styling if supported, but simple dataframe is fine.
                    # Or we can split tabs
                    
                    st.info(f"Found {len(diff_df)} changes to be applied.")
                    
                    t_all, t_ins, t_upd, t_del = st.tabs(["All Changes", "Inserts", "Updates", "Deletes"])
                    
                    with t_all:
                        st.dataframe(diff_df)
                    
                    with t_ins:
                        st.dataframe(diff_df[diff_df["CHANGE_TYPE"] == "INSERT"])
                        
                    with t_upd:
                        st.dataframe(diff_df[diff_df["CHANGE_TYPE"] == "UPDATE"])
                        
                    with t_del:
                         st.dataframe(diff_df[diff_df["CHANGE_TYPE"] == "DELETE"])
                         
                else:
                    st.success("No differences detected. The uploaded file matches the current database state.")
                
                st.markdown("### Full Upload Preview")
                st.write("Preview of Uploaded Data (Full Set):")
                # if converted_cols_map:
                #     st.info(f"Auto-converted date/timestamp columns: {', '.join(converted_cols_map.keys())}")
                
                # Configure columns for better display
                column_config = {}
                for col, c_type in converted_cols_map.items():
                    if c_type == "DATE":
                         column_config[col] = st.column_config.DateColumn(format="YYYY-MM-DD")
                    else:
                         column_config[col] = st.column_config.DatetimeColumn(format="YYYY-MM-DD HH:mm:ss")

                st.dataframe(uploaded_df, column_config=column_config)

                # Optional table-specific validations (config-driven)
                optional_rules_valid, optional_violations, optional_rule_config_errors = run_optional_validation_checks(
                    uploaded_df,
                    optional_rules,
                    selected_database,
                    selected_schema,
                    selected_table
                )
                
                if optional_rules:
                    st.markdown("### Validation Checks")
                    st.write(
                        f"`{selected_table}` has {len(optional_rules)} validation rule(s) in total."
                    )

                    if optional_rule_config_errors:
                        st.error("Validation configuration error(s) detected. Please fix the validation rules table.")
                        for err in optional_rule_config_errors:
                            st.error(f"- {err}")

                    if optional_violations:
                        st.error(
                            f"{len(optional_violations)} validation rule(s) failed. "
                            "Please fix the uploaded data before submitting."
                        )
                        for v in optional_violations:
                            st.error(
                                f"Column `{v['column_name']}` has {v['invalid_count']} row(s) that failed "
                                f"`{v['rule_type']}`. {v['rule_detail']}. "
                                f"{v['invalid_values_detail']}"
                            )

                    if optional_rules_valid:
                        st.success("Validation checks passed.")

                can_submit = optional_rules_valid

                if st.button("Confirm Update", type="primary", disabled=not can_submit):
                    with st.spinner("Processing update..."):
                        # We pass the already-converted dataframe
                        success, msg = validate_and_update(
                            session, 
                            selected_database, 
                            selected_schema, 
                            selected_table, 
                            uploaded_df, 
                            current_df
                        )
                        
                        if success:
                            st.session_state["success_message"] = msg
                            st.balloons()
                            # Rerun to refresh data
                            st.rerun()
                        else:
                            st.error(msg)
                            
            except Exception as e:
                st.error(f"Error reading file: {e}")

        if "success_message" in st.session_state:
            st.success(st.session_state["success_message"])
            del st.session_state["success_message"]
                
else:
    if not selected_role:
        st.info("Please select a role to begin.")
    elif not selected_database:
        st.info("Please select a database to begin.")
    elif not selected_schema:
        st.info("Please select a schema to begin.")
    elif not selected_table:
        st.info("Please select a table to begin.")
