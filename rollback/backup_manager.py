#!/usr/bin/env python3
"""
Snowflake Backup Manager

Creates rollback backups of a configured set of tables using Snowflake CLONE.

Backups are created under (defaults):
  ARCHIVE.ROLLBACK_BACKUPS

Source tables are read from:
  rollback/backup_config.json  (per environment: dev/uat/prod)

Snowflake connection details are read from:
  dtp_core/dbt/schema_change_ddls/snowflake_config.json

This is intentionally minimal and designed to be extended later with restore/rollback
capabilities.

Design notes:
- "Fail fast": if any table fails to back up, exit non-zero immediately so the CI job
  stops before making any further changes.
- Supports "single latest backup": final backup table names are stable and do NOT
  include timestamps by default (format: SRCDB__SRCSCHEMA__SRCTABLE).
- Minimal mode: overwrites each backup in-place with `CREATE OR REPLACE ... CLONE ...`.
  This can result in a partial backup set if the job fails mid-run (acceptable for now).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import snowflake.connector
from cryptography.hazmat.primitives import serialization


VALID_ENVS = {"dev", "uat", "prod"}


def _sanitize_identifier_part(s: str) -> str:
    # Keep object names simple: A-Z, 0-9, _
    s = s.upper()
    s = re.sub(r"[^A-Z0-9_]", "_", s)
    s = re.sub(r"_+", "_", s).strip("_")
    return s or "UNKNOWN"


def _parse_fqn_table(fqn: str) -> Tuple[str, str, str]:
    parts = fqn.split(".")
    if len(parts) != 3:
        raise ValueError(f"Expected fully qualified table 'DB.SCHEMA.TABLE', got: {fqn}")
    return parts[0], parts[1], parts[2]


def _quote_ident(ident: str) -> str:
    # Snowflake identifier quoting
    return '"' + ident.replace('"', '""') + '"'

def _print_session_context(cur) -> None:
    """Best-effort session context, useful when objects appear 'missing' due to role/db/schema."""
    try:
        cur.execute(
            "SELECT current_account(), current_region(), current_user(), current_role(), current_database(), current_schema()"
        )
        row = cur.fetchone()
        if row:
            acct, region, user, role, db, schema = row
            print(f"Snowflake session: account={acct} region={region} user={user} role={role} db={db} schema={schema}")
    except Exception:
        pass


def _show_tables(cur, db: str, schema: str, limit: int = 30) -> None:
    """Best-effort SHOW TABLES output for verification in pipeline logs."""
    try:
        cur.execute(f"SHOW TABLES IN SCHEMA {_quote_ident(db)}.{_quote_ident(schema)}")
        rows = cur.fetchall() or []
        print(f"Archive inventory: {len(rows)} tables in {db}.{schema}")
        # Typical connector layout: column 1 is 'name'
        names: List[str] = []
        for r in rows:
            if len(r) > 1 and isinstance(r[1], str):
                names.append(r[1])
        for n in names[:limit]:
            print(f"  - {n}")
        if len(names) > limit:
            print(f"  ... ({len(names) - limit} more)")
    except Exception as e:
        print(f"Warning: could not list tables in {db}.{schema}: {e}", file=sys.stderr)


@dataclass(frozen=True)
class SnowflakeConfig:
    account: str
    user: str
    warehouse: str
    database: str
    schema: str
    role: str
    private_key: Optional[bytes] = None
    authenticator: Optional[str] = None
    password: Optional[str] = None


def _load_private_key(private_key_path: str, private_key_passphrase: Optional[str]) -> bytes:
    with open(private_key_path, "rb") as key_file:
        private_key = serialization.load_pem_private_key(
            key_file.read(),
            password=(private_key_passphrase or "").encode() if private_key_passphrase is not None else None,
        )
    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def load_snowflake_config(config_path: Path, env: str) -> SnowflakeConfig:
    all_configs = json.loads(config_path.read_text(encoding="utf-8"))
    if env not in all_configs:
        raise ValueError(f"Environment '{env}' not found in config: {config_path}")
    raw: Dict[str, Any] = dict(all_configs[env])

    # DDL runner uses 'type' but snowflake.connector.connect doesn't need it.
    raw.pop("type", None)

    private_key = None
    if "private_key_path" in raw:
        private_key = _load_private_key(
            private_key_path=raw["private_key_path"],
            private_key_passphrase=raw.get("private_key_passphrase"),
        )
        raw.pop("private_key_path", None)
        raw.pop("private_key_passphrase", None)

    # Keep only supported args; be tolerant if config file has extras later.
    return SnowflakeConfig(
        account=raw["account"],
        user=raw["user"],
        warehouse=raw["warehouse"],
        database=raw["database"],
        schema=raw["schema"],
        role=raw["role"],
        private_key=private_key,
        authenticator=raw.get("authenticator"),
        password=raw.get("password"),
    )


def connect_snowflake(cfg: SnowflakeConfig):
    kwargs: Dict[str, Any] = {
        "account": cfg.account,
        "user": cfg.user,
        "warehouse": cfg.warehouse,
        "database": cfg.database,
        "schema": cfg.schema,
        "role": cfg.role,
    }
    if cfg.private_key is not None:
        kwargs["private_key"] = cfg.private_key
    if cfg.authenticator is not None:
        kwargs["authenticator"] = cfg.authenticator
    if cfg.password is not None:
        kwargs["password"] = cfg.password

    return snowflake.connector.connect(**kwargs)


def load_backup_tables(backup_config_path: Path, env: str) -> List[str]:
    cfg = json.loads(backup_config_path.read_text(encoding="utf-8"))
    if env not in cfg:
        raise ValueError(f"Environment '{env}' not found in backup config: {backup_config_path}")
    tables = cfg[env]
    if not isinstance(tables, list) or not all(isinstance(t, str) for t in tables):
        raise ValueError(f"Invalid '{env}' list in backup config: expected list[str]")
    # Preserve order, but dedupe
    seen = set()
    out: List[str] = []
    for t in tables:
        tt = t.strip()
        if not tt:
            continue
        up = tt.upper()
        if up not in seen:
            seen.add(up)
            out.append(up)
    return out


def get_object_type(cur, db: str, schema: str, name: str) -> Optional[str]:
    """
    Returns Snowflake object type for a name in db.schema, using INFORMATION_SCHEMA.TABLES.

    Typical values:
    - BASE TABLE
    - VIEW
    - MATERIALIZED VIEW
    - EXTERNAL TABLE
    """
    sql = (
        f"SELECT TABLE_TYPE "
        f"FROM {_quote_ident(db)}.INFORMATION_SCHEMA.TABLES "
        f"WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
        f"LIMIT 1"
    )
    cur.execute(sql, (schema.upper(), name.upper()))
    row = cur.fetchone()
    return row[0].upper() if row else None


def _backup_base_name(source_fqn: str) -> str:
    src_db, src_schema, src_table = _parse_fqn_table(source_fqn)
    # Stable name format: <SRC_DB>__<SRC_SCHEMA>__<SRC_TABLE>
    return "__".join(
        [
            _sanitize_identifier_part(src_db),
            _sanitize_identifier_part(src_schema),
            _sanitize_identifier_part(src_table),
        ]
    )


def clone_table_in_place(cur, source_fqn: str, archive_db: str, archive_schema: str) -> str:
    """
    Create/replace a backup table in-place using CLONE.

    Uses TRANSIENT destination so transient sources (common with dbt) can be cloned.
    """
    src_db, src_schema, src_table = _parse_fqn_table(source_fqn)
    base = _backup_base_name(source_fqn)

    fq_schema = f"{_quote_ident(archive_db)}.{_quote_ident(archive_schema)}"

    # We never expect views in the archive schema. If one exists, treat it as a serious
    # misconfiguration and fail loudly (do not auto-drop).
    dest_type = get_object_type(cur, archive_db, archive_schema, base)
    if dest_type and "VIEW" in dest_type:
        raise RuntimeError(
            f"Destination object {archive_db}.{archive_schema}.{base} is a {dest_type}. "
            "Refusing to overwrite/drop it automatically; please fix manually."
        )

    sql = (
        f"CREATE OR REPLACE TRANSIENT TABLE {fq_schema}.{_quote_ident(base)} "
        f"CLONE {_quote_ident(src_db)}.{_quote_ident(src_schema)}.{_quote_ident(src_table)}"
    )
    cur.execute(sql)
    return f"{archive_db}.{archive_schema}.{base}".upper()


def main() -> int:
    parser = argparse.ArgumentParser(description="Create Snowflake clone backups for rollback.")
    parser.add_argument("--env", required=True, choices=sorted(VALID_ENVS), help="Target environment")
    parser.add_argument(
        "--config",
        default="dtp_core/dbt/schema_change_ddls/snowflake_config.json",
        help="Path to Snowflake config JSON",
    )
    parser.add_argument(
        "--backup-config",
        default="rollback/backup_config.json",
        help="Path to rollback backup config JSON",
    )
    parser.add_argument("--archive-db", default="ARCHIVE", help="Archive database name")
    parser.add_argument("--archive-schema", default="ROLLBACK_BACKUPS", help="Archive schema name")
    parser.add_argument("--dry-run", action="store_true", help="Print actions without cloning")
    parser.add_argument(
        "--verify",
        action="store_true",
        default=True,
        help="Print archive schema table inventory after backup (default: enabled)",
    )
    parser.add_argument(
        "--no-verify",
        action="store_false",
        dest="verify",
        help="Disable archive inventory printing",
    )

    args = parser.parse_args()

    env = args.env.lower()
    config_path = Path(args.config)
    backup_config_path = Path(args.backup_config)
    archive_db = args.archive_db.upper()
    archive_schema = args.archive_schema.upper()

    # Load inputs
    cfg = load_snowflake_config(config_path, env)
    tables = load_backup_tables(backup_config_path, env)

    if not tables:
        print(f"No tables configured for env={env} in {backup_config_path}", file=sys.stderr)
        return 1

    print(f"Environment={env}")
    print(f"Tables to clone: {len(tables)}")
    print(f"Destination: {archive_db}.{archive_schema}")

    if args.dry_run:
        for t in tables:
            base = _backup_base_name(t)
            print(f"[DRY_RUN] would clone {t} -> {archive_db}.{archive_schema}.{base}")
        return 0

    # Execute clones
    start = time.time()
    failures: List[str] = []
    created_final: List[str] = []
    skipped: List[str] = []

    try:
        conn = connect_snowflake(cfg)
        try:
            cur = conn.cursor()
            try:
                # Intentionally do NOT try to create the archive database/schema here.
                # If it doesn't exist or privileges are missing, the first clone/rename
                # will fail with the underlying Snowflake error.
                for i, t in enumerate(tables, start=1):
                    try:
                        src_db, src_schema, src_table = _parse_fqn_table(t)
                        obj_type = get_object_type(cur, src_db, src_schema, src_table)
                        if obj_type and "VIEW" in obj_type:
                            skipped.append(f"{t} ({obj_type})")
                            print(f"[{i}/{len(tables)}] SKIP {t} ({obj_type}) - cannot CLONE from a view")
                            continue

                        final_fqn = clone_table_in_place(cur, t, archive_db, archive_schema)
                        created_final.append(final_fqn)
                        print(f"[{i}/{len(tables)}] OK  {t} -> {final_fqn}")
                    except Exception as e:
                        msg = f"[{i}/{len(tables)}] FAIL {t}: {e}"
                        print(msg, file=sys.stderr)
                        failures.append(msg)
                        # Fail fast: do not continue into partial backups
                        break

                if args.verify:
                    _print_session_context(cur)
                    _show_tables(cur, archive_db, archive_schema)
            finally:
                cur.close()
        finally:
            conn.close()
    except Exception as e:
        print(f"Fatal error connecting/executing backups: {e}", file=sys.stderr)
        return 2

    dur = time.time() - start
    print(f"Backup duration: {dur:.1f}s")

    if failures:
        print("Backup run failed. No deployment should proceed.", file=sys.stderr)
        return 1

    if skipped:
        print(f"Skipped non-clonable objects: {len(skipped)}")
        for s in skipped:
            print(f"  - {s}")

    print(f"Backup run succeeded. Backed up tables: {len(created_final)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

