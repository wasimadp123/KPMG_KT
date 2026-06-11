# Backup Manager (`rollback/backup_manager.py`)

Creates Snowflake **clone backups** of a configured set of objects so we can roll back data later.

---

## What it does

- Reads a list of **fully-qualified names** (`DB.SCHEMA.TABLE`) from `rollback/backup_config.json` for a given environment (`dev|uat|prod`).
- Connects to Snowflake using `dtp_core/dbt/schema_change_ddls/snowflake_config.json`.
- For each entry:
  - If the **source is a VIEW/MATERIALIZED VIEW** → **SKIP** (Snowflake cannot `CLONE` a view).
  - Otherwise, creates/overwrites a backup table in the archive schema using:
    - `CREATE OR REPLACE TRANSIENT TABLE ... CLONE <source>`

Backups are written to:
- `ARCHIVE.ROLLBACK_BACKUPS` by default (db/schema can be overridden via CLI).

---

## Backup table naming (stable)

Backups use a stable name so each pipeline run overwrites the previous backup for that object:

`<SRC_DB>__<SRC_SCHEMA>__<SRC_TABLE>`

Example:
- Source: `DTP_DATAMART.FLIGHT.FLIGHT_EVENTS_F`
- Backup: `ARCHIVE.ROLLBACK_BACKUPS.DTP_DATAMART__FLIGHT__FLIGHT_EVENTS_F`

---

## Important behavior / guardrails

- **Destination views are not allowed**: if the destination object in the archive schema exists and is a `VIEW`/`MATERIALIZED VIEW`, the script **fails** (manual fix required). Backups should only be transient clone tables.
- **Transient-to-transient**: backups are created as **TRANSIENT** tables to support cloning from dbt transient sources.
- **No CREATE DATABASE/SCHEMA**: the script does **not** create `ARCHIVE` or the archive schema (avoids privilege issues). They must already exist and be authorized.
- **Privileges already set up in Snowflake environments**: the ROLE_DTP_DATAOPS role has been provided the required privileges beforehand in the three Snowflake environments (dev, uat, prod) to perform the backup and restoration operations (restoration/rollback is handled by another script called `rollback_manager.py`).

---

## CLI usage (run in repository root directory)

### Basic

```bash
python3.9 rollback/backup_manager.py --env dev
```

### Override archive destination

```bash
python3.9 rollback/backup_manager.py \
  --env uat \
  --archive-db ARCHIVE \
  --archive-schema ROLLBACK_SCHEMA
```

### Dry run (prints what would be cloned)

```bash
python3.9 rollback/backup_manager.py --env dev --dry-run
```

### Override config paths

```bash
python3.9 rollback/backup_manager.py \
  --env prod \
  --config dtp_core/dbt/schema_change_ddls/snowflake_config.json \
  --backup-config rollback/backup_config.json
```

---

## Related files

- Backup list: `rollback/backup_config.json`
- Snowflake connection config: `dtp_core/dbt/schema_change_ddls/snowflake_config.json`
- Rollback plan (overall): `rollback/rollback_manager_plan.md`

