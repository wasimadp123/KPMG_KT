# Rollback Manager Plan

This document captures the agreed plan for implementing a `rollback_manager.py` that can roll back:
- schema change **DDLs**
- **data** (via Snowflake clone backups)
- **code** (via git revert)

It is intended to be the working spec we implement against.

---

## Goals

- Support automated rollback on pipeline failure and manual rollback later.
- Be minimal initially, but structured so we can extend it later (e.g., richer run tracking, validations, restore options).

---

## Inputs / Configuration

- **Environment**: `dev | uat | prod | test`
- **Snowflake connection config**: `dtp_core/dbt/schema_change_ddls/snowflake_config.json`
- **Backup table list**: `rollback/backup_config.json`
- **Archive location**:
  - Database: typically `ARCHIVE`
  - Schema: environment-specific (passed from pipeline; e.g., `ROLLBACK_BACKUPS` / `ROLLBACK_SCHEMA`)
- **Pipeline run id** (optional):
  - If provided: rollback targets that run.
  - If not provided: rollback targets the **latest run** discovered in `DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS`.

---

## Forward-run conventions (required for rollback)

### Reverse DDL files

- For every forward DDL file, there is a reverse file with the same name plus `_reverse`:
  - `NNN_some_change.sql`
  - `NNN_some_change_reverse.sql`
- Reverse file must contain statements aligned by `statement_number` with the forward file.

### DDL runner must ignore reverse files

Update `ddl_runner.py` so normal operation only executes forward DDL files (i.e., it must exclude `*_reverse.sql`).

---

## Run identification (minimal approach)

We use a single log table for both statement logs and run markers:

- Table: `DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS`
- New column: `PIPELINE_RUN_ID`
- A **marker row** is inserted at the start of each run:
  - `ddl_id = 'RUN'`
  - `statement_number = 0`
  - `pipeline_run_id = <run id>`

To find latest run per environment, query the latest marker row for that environment using `executed_at`:

```sql
-- identifies the latest pipeline run's ID value
SELECT pipeline_run_id
FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
WHERE environment = '<env>' AND ddl_id = 'RUN'
ORDER BY executed_at DESC
LIMIT 1;
```

---

## Rollback flow for `dev` / `uat` / `prod`

### 1) DDL rollback

1. Determine `pipeline_run_id` to roll back:
   - use CLI-provided id, else find latest run marker for environment.
2. Fetch all **successful** DDL statement rows for that run:
   - `ddl_id != 'RUN'`
   - `execution_status = 'SUCCESS'`
   - ordered by `execution_order DESC`
3. For each executed statement row (by reverse execution_order):
   - Map `ddl_file` -> reverse file name by appending `_reverse`
   - Load reverse file and pick statement by `statement_number`
   - Execute reverse SQL in Snowflake
4. If DDL rollback succeeds, delete all log rows for that run id (including marker row) so the previous run becomes “latest”:
   - `DELETE FROM ... WHERE environment = <env> AND pipeline_run_id = <run_id>`

Notes:
- Roll back only statements that actually succeeded (supports partial forward runs).

### 2) Data rollback

For each configured table in `rollback/backup_config.json` for that env:

- Backup table name format in archive schema: `SRCDB__SRCSCHEMA__SRCTABLE`
- Restore should **preserve grants** on the live table using `COPY GRANTS`:

```sql
CREATE OR REPLACE TRANSIENT TABLE <TARGET_DB>.<TARGET_SCHEMA>.<TARGET_TABLE>
CLONE ARCHIVE.<ARCHIVE_SCHEMA>.<SRCDB__SRCSCHEMA__SRCTABLE>
COPY GRANTS;
```

Rules:
- If the **destination** is a `VIEW` / `MATERIALIZED VIEW`, **skip** (views are valid live objects but cannot be restored from clone backups).
- If the **backup source does not exist**, **skip** (this can happen when the backup step skipped a view because views cannot be cloned).
- **Fail** if the backup source exists and is a `VIEW` / `MATERIALIZED VIEW` (archive should contain only transient clone tables).
- If a restore fails for a specific table (e.g., ownership/privileges), the rollback manager will **log the failure and continue** attempting the remaining tables, then **fail the overall rollback at the end** if any restore failures occurred (so manual fixes are not missed).

### 3) Code rollback

- Use **`git revert`** (preferred over reset/force-push) so history shows that a rollback occurred.
- For the initial implementation, revert **the latest commit** on the target branch (whether it came from a PR merge commit or a direct commit).
  - If the latest commit is a **merge commit**, use: `git revert -m 1 <merge_commit_sha>`
    - (`-m 1` keeps the mainline branch and reverts the merged-in PR changes)
  - If the latest commit is a normal commit (non-merge), use: `git revert <commit_sha>`

---

## Rollback flow for `test`

1. **Code rollback**: `git revert` on the test branch.
2. **Trigger dev rollback**: invoke rollback manager again for `dev` on the same agent (no API calls needed).

---

## Rollback manager CLI (initial)

Example:

### Simplest full rollback (uses defaults)

This performs **DDL + data + code** rollback using all default paths/options (including **clear DDL logs** and **push**), targeting the latest run automatically:

```bash
python3.9 rollback/rollback_manager.py --env dev
```

### Full example (explicit paths/options)

```bash
python3.9 rollback/rollback_manager.py --env dev \
  --config dtp_core/dbt/schema_change_ddls/snowflake_config.json \
  --backup-config rollback/backup_config.json \
  --ddl-dir dtp_core/dbt/schema_change_ddls \
  --archive-db ARCHIVE \
  --archive-schema ROLLBACK_BACKUPS \
  --clear-ddl-log \
  --target-branch dev_dbt \
  --push
```

Notes:
- Use `--pipeline-run-id <id>` to roll back a specific run; otherwise rollback targets the latest run.
- Use `--dry-run` to print actions without applying changes.
- Default behavior (implemented):
  - `--clear-ddl-log` is **enabled by default** (opt out with `--no-clear-ddl-log`)
  - `--push` is **enabled by default** (opt out with `--no-push`)
- Code rollback branch:
  - By default the branch is inferred from `--env`:
    - `dev -> dev_dbt`
    - `test -> test_dbt`
    - `uat -> uat_dbt`
    - `prod -> prod_dbt`
  - Use `--target-branch <branch>` only to override this mapping.
- You can skip phases with:
  - `--skip-ddl`
  - `--skip-data`
  - `--skip-code`

