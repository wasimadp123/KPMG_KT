# DTP CI/CD Pipeline Setup

## Pipeline Flow
1. **DEV**: Deploy → Run Airflow DAG → Merge to test_dbt
2. **TEST**: Run regression tests → Merge to uat_dbt (if successful)  
3. **UAT**: Deploy → Run Airflow DAG
4. **PROD**: Deploy → Run Airflow DAG

## Repository Structure

### CI/CD Branch (`cicd-pipeline-branch`)
```
cicd-pipeline-branch/
├── .azure-pipelines/
│   ├── dbt-pipeline.yml                         # Main DBT pipeline (renamed from azure-pipelines.yml)
│   ├── airflow-pipeline.yml                     # Future: Airflow CI/CD
│   ├── fivetran-pipeline.yml                    # Future: Fivetran CI/CD
│   └── templates/
│       ├── dbt/                                 # DBT-specific templates
│       │   ├── dev-deployment-script.yml
│       │   ├── test-deployment-script.yml
│       │   ├── uat-deployment-script.yml
│       │   └── prod-deployment-script.yml
│       ├── airflow/                             # Future: Airflow templates
│       └── fivetran/                            # Future: Fivetran templates
└── docs/
    └── DTP-CICD-Pipeline-Setup.md
```

### Technology Branches (Code Only)
```
dev_dbt, test_dbt, uat_dbt, prod_dbt/
└── dtp_core/dbt/regression_tests/               # Must exist in test_dbt branch
    ├── run_tests.py                             # Python test runner
    ├── test_config.json                         # Test definitions
    └── queries/                                 # SQL test files
        ├── example_zero_rows_test.sql
        ├── example_specific_value_test.sql
        └── example_range_test.sql

dev_airflow, prod_airflow/                       # Future: Airflow branches
└── dags/

dev_fivetran, prod_fivetran/                     # Future: Fivetran branches
└── connectors/
```

## Azure DevOps Pipeline Setup

### 1. Create Pipeline
- **Repository**: Your repository
- **Branch**: `cicd-pipeline-branch` (where pipeline YAML files are stored)
- **Path**: `.azure-pipelines/dbt-pipeline.yml`

### 2. Configure Branch Triggers
The pipeline automatically triggers on commits to:
- `dev_dbt` → Runs DEV deployment
- `test_dbt` → Runs TEST regression tests  
- `uat_dbt` → Runs UAT deployment
- `prod_dbt` → Runs PROD deployment

## Prerequisites
- **dbt profiles.yml**: `/root/.dbt/profiles.yml` (for Snowflake connection)
- **Python 3.9** on server
- **Airflow CLI** access

## Regression Test Types
- **zero_rows**: Test passes if SQL returns 0 rows
- **specific_value**: Test passes if SQL returns exact value  
- **range**: Test passes if SQL returns value within min/max range

## Key Parameters (Configurable)
- **DAG Names**: `dbt_dev_data_refresh`, `dbt_uat_data_refresh`, `dbt_prod_data_refresh`
- **Merge Targets**: dev→test, test→uat
- **Timeout**: 300 minutes (5 hours) per Airflow DAG

