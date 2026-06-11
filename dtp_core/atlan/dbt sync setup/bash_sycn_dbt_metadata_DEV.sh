#!/bin/bash
#
# This script automates the following tasks:
# 1. Navigates to the dbt project directory.
# 2. Executes a dbt compile with full refresh.
# 3. Navigates to the utility scripts directory.
# 4. Executes a Python script to send dbt metadata to Atlan (manifest.json).
# 5. Executes the same Python script to send dbt run results to Atlan (run_results.json).
#
# Variables
DBT_PROJECT_DIR="/home/aafadmin/dbt_snowflake/dtp_dev"
UTILITY_SCRIPTS_DIR="/home/aafadmin/dbt_snowflake/utility_scripts"
S3_BUCKET="azure-atlan-vcluster-atlan9378f-55255o98pojd"
AWS_REGION="eu-west-2"
MANIFEST_TARGET_PATH="offline_extractor/dtp_dev/manifest.json"
RUN_RESULTS_TARGET_PATH="offline_extractor/dtp_dev/run_results.json"
MANIFEST_SOURCE_PATH="$DBT_PROJECT_DIR/target/manifest.json"
RUN_RESULTS_SOURCE_PATH="$DBT_PROJECT_DIR/target/run_results.json"
PYTHON_EXECUTABLE="python3" #Added this, in case python3 is not the default

# Ensure that the directories exist.  Exit with an error if they don't.
if [ ! -d "$DBT_PROJECT_DIR" ]; then
  echo "Error: DBT project directory '$DBT_PROJECT_DIR' not found."
  exit 1
fi

if [ ! -d "$UTILITY_SCRIPTS_DIR" ]; then
  echo "Error: Utility scripts directory '$UTILITY_SCRIPTS_DIR' not found."
  exit 1
fi

# 1. Navigate to the dbt project directory.
echo "Navigating to DBT project directory: $DBT_PROJECT_DIR"
cd "$DBT_PROJECT_DIR" || {
  echo "Failed to change directory to '$DBT_PROJECT_DIR'."
  exit 1
}

# 2. Execute dbt compile with full refresh.
echo "Running dbt compile --full-refresh"
dbt compile --full-refresh || {
  echo "dbt compile --full-refresh failed."
  exit 1
}

# 3. Navigate to the utility scripts directory.
echo "Navigating to utility scripts directory: $UTILITY_SCRIPTS_DIR"
cd "$UTILITY_SCRIPTS_DIR" || {
  echo "Failed to change directory to '$UTILITY_SCRIPTS_DIR'."
  exit 1
}

# 4. Execute the Python script to send dbt metadata to Atlan.
echo "Sending manifest.json to Atlan"
$PYTHON_EXECUTABLE send_dbt_metadata_to_atlan.py \
  --action put_object \
  --bucket "$S3_BUCKET" \
  --key "$MANIFEST_TARGET_PATH" \
  --upload "$MANIFEST_SOURCE_PATH" \
  --region "$AWS_REGION" || {
    echo "Failed to upload manifest.json."
    exit 1
  }

# 5. Execute the Python script to send dbt run_results.json to Atlan.
echo "Sending run_results.json to Atlan"
$PYTHON_EXECUTABLE send_dbt_metadata_to_atlan.py \
  --action put_object \
  --bucket "$S3_BUCKET" \
  --key "$RUN_RESULTS_TARGET_PATH" \
  --upload "$RUN_RESULTS_SOURCE_PATH" \
  --region "$AWS_REGION" || {
    echo "Failed to upload run_results.json."
    exit 1
  }

echo "Automation script completed successfully."
exit 0
