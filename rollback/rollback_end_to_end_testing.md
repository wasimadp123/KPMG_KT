# End-to-End Rollback Testing Guide (DEV + TEST)

This guide walks you through manually testing the full rollback flow:
- **DDL rollback**
- **Data rollback**
- **Code rollback**

It tests both:
- `--env dev`
- `--env test` (which also triggers `dev` rollback on the same agent)

> Run these steps on the same agent/server where the pipeline runs (so Python, Snowflake auth, and git auth match reality).

---

## Prerequisites

- You can run `python3.9` on the agent.
- You have Snowflake privileges to:
  - execute DDLs (for the test DDL)
  - restore data with `CREATE OR REPLACE ... CLONE ... COPY GRANTS`
  - read/write `DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS`
- The archive location exists and is authorized:
  - `ARCHIVE.<rollback_schema>` (e.g., `ARCHIVE.ROLLBACK_BACKUPS`)
- Your repo working directory on the agent has git credentials to push to origin.

Key scripts:
- `rollback/backup_manager.py`
- `rollback/rollback_manager.py`
- `dtp_core/dbt/schema_change_ddls/ddl_runner.py`

---

## Safety setup (recommended)

Before testing code rollback on real env branches, create “safety pointers” so you can recover easily.

From repo root:

```bash
git fetch origin
git checkout dev_dbt
git reset --hard origin/dev_dbt
git branch dev_dbt__rb_test_backup
git push origin dev_dbt__rb_test_backup

git checkout test_dbt
git reset --hard origin/test_dbt
git branch test_dbt__rb_test_backup
git push origin test_dbt__rb_test_backup
```

If you need to “undo the rollback”, you should **revert the revert commit** (preferred), or you can reset using these backup branches (avoid in normal operations).

---

## Part A — Prepare a tiny test table + backup (DEV)

### A1) Create a dedicated test table

Run in Snowflake (DEV):

```sql
USE DATABASE DTP_STAGING;
USE SCHEMA TEMP;

CREATE OR REPLACE TRANSIENT TABLE DTP_STAGING.TEMP.RB_E2E_TEST (
  ID INT,
  VAL STRING
);

INSERT INTO DTP_STAGING.TEMP.RB_E2E_TEST VALUES
  (1, 'before'),
  (2, 'before');

-- Optional: grant something so we can verify COPY GRANTS works
GRANT SELECT ON TABLE DTP_STAGING.TEMP.RB_E2E_TEST TO ROLE role_airside_analyst;
```

### A2) Create a minimal backup config for DEV (recommended for testing)

Create a file `rollback/backup_config_e2e_test.json` with:

```json
{
  "dev": ["DTP_STAGING.TEMP.RB_E2E_TEST"],
  "uat": [],
  "prod": []
}
```

### A3) Run backup manager (creates ARCHIVE clone)

```bash
python3.9 rollback/backup_manager.py \
  --env dev \
  --backup-config rollback/backup_config_e2e_test.json \
  --archive-db ARCHIVE \
  --archive-schema ROLLBACK_BACKUPS
```

Verify in Snowflake:

```sql
SHOW TABLES LIKE 'DTP_STAGING__TEMP__RB_E2E_TEST' IN SCHEMA ARCHIVE.ROLLBACK_BACKUPS;
```

---

## Part B — Create a test DDL + reverse DDL and execute forward (DEV)

### B1) Add forward + reverse DDL files

Create these two files under `dtp_core/dbt/schema_change_ddls/`:

- `999_rb_e2e_test.sql` (forward)
- `999_rb_e2e_test_reverse.sql` (reverse)

Example contents:

Forward (`999_rb_e2e_test.sql`):
- statement 1: add a column

Reverse (`999_rb_e2e_test_reverse.sql`):
- statement 1: drop that column

Important:
- The reverse file must have the **same statement numbering** (statement 1 ↔ statement 1).

### B2) Run the forward DDL runner (DEV)

This creates the marker row + statement rows in `SCHEMA_CHANGE_DDLS`:

```bash
python3.9 dtp_core/dbt/schema_change_ddls/ddl_runner.py \
  --env dev \
  --config dtp_core/dbt/schema_change_ddls/snowflake_config.json \
  --ddl-dir dtp_core/dbt/schema_change_ddls \
  --verbose
```

Verify in Snowflake:

```sql
SELECT pipeline_run_id, ddl_id, ddl_file, statement_number, execution_status, execution_order, executed_at
FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
WHERE environment = 'dev'
ORDER BY executed_at DESC
LIMIT 30;
```

---

## Part C — Simulate “bad deployment” data and commit (DEV)

### C1) Change the data (bad state)

```sql
TRUNCATE TABLE DTP_STAGING.TEMP.RB_E2E_TEST;
INSERT INTO DTP_STAGING.TEMP.RB_E2E_TEST VALUES (9, 'after');
```

### C2) Create a “bad” commit on `dev_dbt` (so code rollback has something to revert)

From repo root:

```bash
git checkout dev_dbt
git reset --hard origin/dev_dbt
echo "rb e2e dev $(date -u)" >> rollback/_rb_e2e_dev_marker.txt
git add rollback/_rb_e2e_dev_marker.txt
git commit -m "rb e2e: dev marker"
git push origin dev_dbt
```

---

## Part D — Run rollback manager (DEV) end-to-end

### D1) Dry run first (recommended)

```bash
python3.9 rollback/rollback_manager.py \
  --env dev \
  --backup-config rollback/backup_config_e2e_test.json \
  --archive-db ARCHIVE \
  --archive-schema ROLLBACK_BACKUPS \
  --dry-run
```

### D2) Real run (DDL + data + code)

```bash
python3.9 rollback/rollback_manager.py \
  --env dev \
  --backup-config rollback/backup_config_e2e_test.json \
  --archive-db ARCHIVE \
  --archive-schema ROLLBACK_BACKUPS
```

Notes:
- This uses defaults:
  - **clears DDL logs** (`--clear-ddl-log` enabled by default)
  - **pushes revert** (`--push` enabled by default)
  - uses default branch mapping: `dev -> dev_dbt`
 - If any individual table restore fails due to privileges/ownership, the rollback will still attempt the remaining tables, but will **exit non-zero at the end** to signal a required manual fix.

### D3) Verify results (DEV)

1) **DDL was rolled back**:
- Check your test DDL change is reversed (e.g., column removed).

2) **Data restored**:

```sql
SELECT * FROM DTP_STAGING.TEMP.RB_E2E_TEST ORDER BY ID;
```

3) **Grants preserved** (COPY GRANTS):

```sql
SHOW GRANTS ON TABLE DTP_STAGING.TEMP.RB_E2E_TEST;
```

4) **DDL logs cleared** for latest run:

```sql
-- should not show rows for the rolled-back run id
SELECT *
FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
WHERE environment='dev'
ORDER BY executed_at DESC
LIMIT 20;
```

5) **Code rollback occurred**:

```bash
git fetch origin
git log --oneline -5 origin/dev_dbt
```

You should see a revert commit at the top.

---

## Part E — TEST rollback (end-to-end) and dev trigger

The test rollback does:
1) code rollback on `test_dbt`
2) triggers dev rollback on the same agent

### E1) Create a “bad” commit on `test_dbt`

```bash
git checkout test_dbt
git reset --hard origin/test_dbt
echo "rb e2e test $(date -u)" >> rollback/_rb_e2e_test_marker.txt
git add rollback/_rb_e2e_test_marker.txt
git commit -m "rb e2e: test marker"
git push origin test_dbt
```

### E2) Run test rollback

```bash
python3.9 rollback/rollback_manager.py --env test
```

Notes:
- Uses default branch mapping: `test -> test_dbt`, and triggers `dev` rollback afterwards.

### E3) Verify code rollbacks

```bash
git fetch origin
git log --oneline -5 origin/test_dbt
git log --oneline -5 origin/dev_dbt
```

You should see revert commits.

---

## Cleanup (optional)

Snowflake:

```sql
DROP TABLE IF EXISTS DTP_STAGING.TEMP.RB_E2E_TEST;
DROP TABLE IF EXISTS ARCHIVE.ROLLBACK_BACKUPS.DTP_STAGING__TEMP__RB_E2E_TEST;
```

Git (optional):
- Delete the safety branches when you no longer need them:
  - `dev_dbt__rb_test_backup`
  - `test_dbt__rb_test_backup`
- You can also delete the marker files if desired (or leave them; they’re harmless).

