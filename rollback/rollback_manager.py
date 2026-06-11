#!/usr/bin/env python3
"""
Rollback Manager

Implements the rollback plan described in `rollback/rollback_manager_plan.md`.

High-level responsibilities:
- DDL rollback: identify latest pipeline run and execute reverse DDL statements in reverse order
- Data rollback: restore tables from ARCHIVE backups using `CLONE ... COPY GRANTS`
- Code rollback: revert latest commit on a branch using `git revert` (merge-aware)

"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import snowflake.connector
from cryptography.hazmat.primitives import serialization


VALID_ENVS = {"dev", "uat", "prod", "test"}

# Default environment -> branch mapping for code rollback.
# Can be overridden with --target-branch.
DEFAULT_BRANCH_BY_ENV: Dict[str, str] = {
    "dev": "dev_dbt",
    "test": "test_dbt",
    "uat": "uat_dbt",
    "prod": "prod_dbt",
}


def _default_branch_for_env(env: str) -> str:
    if env not in DEFAULT_BRANCH_BY_ENV:
        raise ValueError(f"No default branch mapping for env={env}")
    return DEFAULT_BRANCH_BY_ENV[env]


def _quote_ident(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _sanitize_identifier_part(s: str) -> str:
    s = s.upper()
    s = re.sub(r"[^A-Z0-9_]", "_", s)
    s = re.sub(r"_+", "_", s).strip("_")
    return s or "UNKNOWN"


def _parse_fqn_table(fqn: str) -> Tuple[str, str, str]:
    parts = fqn.split(".")
    if len(parts) != 3:
        raise ValueError(f"Expected fully qualified name DB.SCHEMA.TABLE, got: {fqn}")
    return parts[0], parts[1], parts[2]


def _backup_base_name(source_fqn: str) -> str:
    src_db, src_schema, src_table = _parse_fqn_table(source_fqn)
    return "__".join(
        [
            _sanitize_identifier_part(src_db),
            _sanitize_identifier_part(src_schema),
            _sanitize_identifier_part(src_table),
        ]
    )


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


def load_snowflake_env_config(config_path: Path, env: str) -> Dict[str, Any]:
    all_configs = json.loads(config_path.read_text(encoding="utf-8"))
    if env not in all_configs:
        raise ValueError(f"Environment '{env}' not found in Snowflake config: {config_path}")
    cfg: Dict[str, Any] = dict(all_configs[env])

    # Remove dbt-specific fields if present
    cfg.pop("type", None)

    if "private_key_path" in cfg:
        cfg["private_key"] = _load_private_key(cfg["private_key_path"], cfg.get("private_key_passphrase"))
        cfg.pop("private_key_path", None)
        cfg.pop("private_key_passphrase", None)

    return cfg


def connect_snowflake(cfg: Dict[str, Any]):
    return snowflake.connector.connect(**cfg)


def get_object_type(cur, db: str, schema: str, name: str) -> Optional[str]:
    """
    Returns object type using INFORMATION_SCHEMA.TABLES.
    Typical values: BASE TABLE, VIEW, MATERIALIZED VIEW, EXTERNAL TABLE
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


def load_backup_tables(backup_config_path: Path, env: str) -> List[str]:
    cfg = json.loads(backup_config_path.read_text(encoding="utf-8"))
    if env not in cfg:
        raise ValueError(f"Environment '{env}' not found in backup config: {backup_config_path}")
    tables = cfg[env]
    if not isinstance(tables, list) or not all(isinstance(t, str) for t in tables):
        raise ValueError(f"Invalid '{env}' list in backup config: expected list[str]")
    # Preserve order, but dedupe/clean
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


def parse_sql_statements(ddl_content: str) -> List[str]:
    """
    Match ddl_runner.py parsing:
    - strip whitespace
    - ignore full-line '--' comments
    - join lines then split by ';'
    """
    statements: List[str] = []
    for line in ddl_content.split("\n"):
        line = line.strip()
        if line and not line.startswith("--"):
            statements.append(line)
    full_sql = " ".join(statements)
    return [stmt.strip() for stmt in full_sql.split(";") if stmt.strip()]


def read_ddl_file(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="ignore")


@dataclass(frozen=True)
class ExecutedStatementRow:
    ddl_id: str
    ddl_file: str
    statement_number: int
    execution_order: int


def get_latest_pipeline_run_id(cur, env: str) -> Optional[str]:
    """
    As per plan: use marker rows and order by executed_at desc.
    If executed_at doesn't exist, fall back to ordering by the epoch suffix in execution_id.
    """
    try:
        cur.execute(
            """
            SELECT pipeline_run_id
            FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
            WHERE environment = %s AND ddl_id = 'RUN'
            ORDER BY executed_at DESC
            LIMIT 1
            """,
            (env,),
        )
        row = cur.fetchone()
        return row[0] if row and row[0] else None
    except Exception:
        # Fallback when executed_at column isn't present
        cur.execute(
            r"""
            SELECT pipeline_run_id
            FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
            WHERE environment = %s AND ddl_id = 'RUN'
            ORDER BY TRY_TO_NUMBER(REGEXP_SUBSTR(execution_id, '\d+$')) DESC
            LIMIT 1
            """,
            (env,),
        )
        row = cur.fetchone()
        return row[0] if row and row[0] else None


def fetch_executed_statement_rows(cur, env: str, pipeline_run_id: str) -> List[ExecutedStatementRow]:
    cur.execute(
        """
        SELECT ddl_id, ddl_file, statement_number, execution_order
        FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
        WHERE environment = %s
          AND pipeline_run_id = %s
          AND ddl_id <> 'RUN'
          AND execution_status = 'SUCCESS'
        ORDER BY execution_order DESC
        """,
        (env, pipeline_run_id),
    )
    rows = cur.fetchall() or []
    out: List[ExecutedStatementRow] = []
    for ddl_id, ddl_file, statement_number, execution_order in rows:
        out.append(
            ExecutedStatementRow(
                ddl_id=str(ddl_id),
                ddl_file=str(ddl_file),
                statement_number=int(statement_number),
                execution_order=int(execution_order),
            )
        )
    return out


def rollback_ddls(
    *,
    env: str,
    sf_cfg: Dict[str, Any],
    ddl_dir: Path,
    pipeline_run_id: Optional[str],
    clear_log_rows: bool,
    dry_run: bool,
) -> Optional[str]:
    """
    Execute reverse DDL statements for the latest run and optionally delete run rows.
    Returns the pipeline_run_id used (or None if no run to roll back).
    """
    conn = connect_snowflake(sf_cfg)
    try:
        cur = conn.cursor()
        try:
            run_id = pipeline_run_id or get_latest_pipeline_run_id(cur, env)
            if not run_id:
                print("DDL rollback: no pipeline_run_id found (no marker rows). Skipping.")
                return None

            print(f"DDL rollback: target pipeline_run_id={run_id}")
            executed_rows = fetch_executed_statement_rows(cur, env, run_id)
            if not executed_rows:
                print("DDL rollback: no successful statements found for that run. Skipping.")
                if clear_log_rows:
                    print("DDL rollback: clearing marker/log rows anyway (so previous run becomes latest).")
                    if not dry_run:
                        cur.execute(
                            """
                            DELETE FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
                            WHERE environment = %s AND pipeline_run_id = %s
                            """,
                            (env, run_id),
                        )
                        conn.commit()
                return run_id

            for idx, row in enumerate(executed_rows, start=1):
                reverse_file = row.ddl_file[:-4] + "_reverse.sql" if row.ddl_file.lower().endswith(".sql") else row.ddl_file + "_reverse.sql"
                reverse_path = ddl_dir / reverse_file
                if not reverse_path.exists():
                    raise FileNotFoundError(
                        f"Reverse DDL file not found for {row.ddl_file}: expected {reverse_path}"
                    )

                reverse_statements = parse_sql_statements(read_ddl_file(reverse_path))
                if row.statement_number < 1 or row.statement_number > len(reverse_statements):
                    raise IndexError(
                        f"Reverse statement_number out of range for {reverse_file}: "
                        f"{row.statement_number} not in [1..{len(reverse_statements)}]"
                    )

                reverse_sql = reverse_statements[row.statement_number - 1]

                prefix = f"[{idx}/{len(executed_rows)}] (order={row.execution_order})"
                if dry_run:
                    print(f"{prefix} DRY_RUN would execute reverse: {reverse_file} stmt#{row.statement_number}: {reverse_sql[:120]}...")
                else:
                    print(f"{prefix} EXEC reverse: {reverse_file} stmt#{row.statement_number}")
                    cur.execute(reverse_sql)

            if clear_log_rows:
                if dry_run:
                    print("DDL rollback: DRY_RUN would delete log rows for this pipeline_run_id.")
                else:
                    cur.execute(
                        """
                        DELETE FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS
                        WHERE environment = %s AND pipeline_run_id = %s
                        """,
                        (env, run_id),
                    )
                    conn.commit()
                    print("DDL rollback: cleared log rows for rolled-back run.")

            return run_id
        finally:
            cur.close()
    finally:
        conn.close()


def restore_data_from_backups(
    *,
    env: str,
    sf_cfg: Dict[str, Any],
    backup_config_path: Path,
    archive_db: str,
    archive_schema: str,
    dry_run: bool,
) -> List[str]:
    tables = load_backup_tables(backup_config_path, env)
    if not tables:
        print("Data rollback: no tables configured, skipping.")
        return []

    conn = connect_snowflake(sf_cfg)
    try:
        cur = conn.cursor()
        try:
            print(f"Data rollback: restoring {len(tables)} tables using CLONE ... COPY GRANTS")
            failures: List[str] = []
            for i, fqn in enumerate(tables, start=1):
                dest_db, dest_schema, dest_table = _parse_fqn_table(fqn)
                backup_name = _backup_base_name(fqn)

                # Live destination objects CAN be views (e.g., semantic layer). Since views can't be restored
                # from clone backups, skip them instead of failing the whole rollback.
                dest_type = get_object_type(cur, dest_db, dest_schema, dest_table)
                if dest_type and "VIEW" in dest_type:
                    print(f"[{i}/{len(tables)}] SKIP {fqn} (destination is {dest_type})")
                    continue

                # Ensure backup exists and is a table. If it doesn't exist, skip; this can happen when the
                # backup step skipped a view (views cannot be cloned).
                backup_type = get_object_type(cur, archive_db, archive_schema, backup_name)
                if not backup_type:
                    print(
                        f"[{i}/{len(tables)}] SKIP {fqn} (no backup found at {archive_db}.{archive_schema}.{backup_name})"
                    )
                    continue
                if "VIEW" in backup_type:
                    raise RuntimeError(
                        f"Backup source {archive_db}.{archive_schema}.{backup_name} is a {backup_type}. Expected a table."
                    )
                if backup_type != "BASE TABLE":
                    raise RuntimeError(
                        f"Backup source {archive_db}.{archive_schema}.{backup_name} has type {backup_type}. Expected BASE TABLE."
                    )

                restore_sql = (
                    f"CREATE OR REPLACE TRANSIENT TABLE "
                    f"{_quote_ident(dest_db)}.{_quote_ident(dest_schema)}.{_quote_ident(dest_table)} "
                    f"CLONE {_quote_ident(archive_db)}.{_quote_ident(archive_schema)}.{_quote_ident(backup_name)} "
                    f"COPY GRANTS"
                )

                if dry_run:
                    print(f"[{i}/{len(tables)}] DRY_RUN {restore_sql}")
                else:
                    try:
                        cur.execute(restore_sql)
                        print(
                            f"[{i}/{len(tables)}] OK restored {fqn} from {archive_db}.{archive_schema}.{backup_name} (CLONE+COPY GRANTS)"
                        )
                    except Exception as e:
                        msg = f"[{i}/{len(tables)}] FAIL {fqn}: {e}"
                        print(msg, file=sys.stderr)
                        failures.append(msg)
                        # Continue attempting remaining tables; rollback may be partial.
                        continue
            return failures
        finally:
            cur.close()
    finally:
        conn.close()


def _run(cmd: List[str], cwd: Path) -> str:
    p = subprocess.run(cmd, cwd=str(cwd), text=True, capture_output=True)
    if p.returncode != 0:
        raise RuntimeError(f"Command failed ({p.returncode}): {' '.join(cmd)}\nSTDOUT:\n{p.stdout}\nSTDERR:\n{p.stderr}")
    return p.stdout.strip()


def _is_merge_commit(repo_path: Path, commit: str) -> bool:
    out = _run(["git", "rev-list", "--parents", "-n", "1", commit], cwd=repo_path)
    parts = out.split()
    # parts[0] is commit itself; more than 2 parts means >1 parent
    return len(parts) > 2


def _guard_no_rollback_if_head_is_revert(*, repo_path: Path, target_branch: str) -> None:
    """
    Safety guard to prevent "revert the revert" loops.

    If the latest commit on origin/<target_branch> looks like a git revert commit
    (subject starts with: Revert "…), fail fast BEFORE any rollback actions are attempted.
    """
    if not (repo_path / ".git").exists():
        raise RuntimeError(f"Not a git repository: {repo_path}")

    # Ensure we are checking the latest remote tip.
    _run(["git", "fetch", "origin", target_branch], cwd=repo_path)

    subject = _run(["git", "log", "-1", "--pretty=%s", f"origin/{target_branch}"], cwd=repo_path)
    if subject.startswith('Revert "'):
        raise RuntimeError(
            "Rollback guard triggered: latest commit on "
            f"origin/{target_branch} is a revert commit ({subject!r}). "
            "Refusing to perform rollback actions (DDL/data/code) to avoid revert-of-revert loops. "
            "Manual intervention required."
        )


def _sync_branch(repo_path: Path, branch: str) -> None:
    """
    Ensure the repo is on a clean, up-to-date copy of origin/<branch>.
    Used to switch context between test and dev branches when test triggers dev rollback.
    """
    if not (repo_path / ".git").exists():
        raise RuntimeError(f"Not a git repository: {repo_path}")

    status = _run(["git", "status", "--porcelain"], cwd=repo_path)
    if status.strip():
        raise RuntimeError(f"Working tree not clean; refusing to switch branches.\n{status}")

    _run(["git", "fetch", "origin", branch], cwd=repo_path)
    _run(["git", "checkout", branch], cwd=repo_path)
    _run(["git", "reset", "--hard", f"origin/{branch}"], cwd=repo_path)


def _current_branch(repo_path: Path) -> str:
    return _run(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=repo_path).strip()


def rollback_code_latest_commit(
    *,
    repo_path: Path,
    target_branch: str,
    push: bool,
    dry_run: bool,
) -> None:
    if dry_run:
        print(f"Code rollback: DRY_RUN would git revert latest commit on branch {target_branch} (and push={push}).")
        return

    # Ensure repo exists
    if not (repo_path / ".git").exists():
        raise RuntimeError(f"Not a git repository: {repo_path}")

    # Ensure we are on a clean working tree
    status = _run(["git", "status", "--porcelain"], cwd=repo_path)
    if status.strip():
        raise RuntimeError(f"Working tree not clean; refusing to revert.\n{status}")

    # Sync branch
    _run(["git", "fetch", "origin", target_branch], cwd=repo_path)
    _run(["git", "checkout", target_branch], cwd=repo_path)
    _run(["git", "reset", "--hard", f"origin/{target_branch}"], cwd=repo_path)

    head = _run(["git", "rev-parse", "HEAD"], cwd=repo_path)
    is_merge = _is_merge_commit(repo_path, "HEAD")
    if is_merge:
        print(f"Code rollback: HEAD is a merge commit ({head}); running git revert -m 1 HEAD")
        _run(["git", "revert", "-m", "1", "--no-edit", "HEAD"], cwd=repo_path)
    else:
        print(f"Code rollback: HEAD is a normal commit ({head}); running git revert HEAD")
        _run(["git", "revert", "--no-edit", "HEAD"], cwd=repo_path)

    if push:
        print(f"Code rollback: pushing revert commit to origin/{target_branch}")
        _run(["git", "push", "origin", target_branch], cwd=repo_path)


def run_env(
    *,
    env: str,
    config_path: Path,
    backup_config_path: Path,
    ddl_dir: Path,
    archive_db: str,
    archive_schema: str,
    pipeline_run_id: Optional[str],
    clear_log_rows: bool,
    skip_ddl: bool,
    skip_data: bool,
    skip_code: bool,
    repo_path: Path,
    target_branch: Optional[str],
    push: bool,
    dry_run: bool,
) -> None:
    if env not in VALID_ENVS:
        raise ValueError(f"Invalid env: {env}")

    # Guard check: if the branch tip is already a git revert commit, do not attempt ANY rollback
    # actions (DDL/data/code). This prevents automated revert-of-revert loops.
    guard_branch = target_branch or _default_branch_for_env(env)
    _guard_no_rollback_if_head_is_revert(repo_path=repo_path, target_branch=guard_branch)

    if env == "test":
        # In test we only do code rollback, then trigger dev rollback.
        if not skip_code:
            if not target_branch:
                target_branch = _default_branch_for_env("test")
            rollback_code_latest_commit(repo_path=repo_path, target_branch=target_branch, push=push, dry_run=dry_run)

        print("Test rollback: triggering dev rollback on same agent...")
        # Important: dev rollback relies on repo files (backup config, DDL files). If we just reverted on the
        # test branch, those files may not exist in the working tree. Switch to dev branch temporarily.
        prev_branch = _current_branch(repo_path)
        try:
            print(f"Test rollback: switching to dev branch ({_default_branch_for_env('dev')})")
            _sync_branch(repo_path, _default_branch_for_env("dev"))
            print(f"Test rollback: running dev rollback...")
            run_env(
                env="dev",
                config_path=config_path,
                backup_config_path=backup_config_path,
                ddl_dir=ddl_dir,
                archive_db=archive_db,
                archive_schema=archive_schema,
                pipeline_run_id=None,
                clear_log_rows=clear_log_rows,
                skip_ddl=skip_ddl,
                skip_data=skip_data,
                skip_code=skip_code,
                repo_path=repo_path,
                target_branch=None if skip_code else _default_branch_for_env("dev"),
                push=push,
                dry_run=dry_run,
            )
        finally:
            # Keep the overall test job in the test branch context after dev rollback completes.
            print(f"Test rollback: switching back to original branch ({prev_branch})")
            _sync_branch(repo_path, prev_branch)
        return

    # Snowflake config for the environment
    sf_cfg = load_snowflake_env_config(config_path, env)

    used_run_id: Optional[str] = None
    data_failures: List[str] = []
    if not skip_ddl:
        used_run_id = rollback_ddls(
            env=env,
            sf_cfg=sf_cfg,
            ddl_dir=ddl_dir,
            pipeline_run_id=pipeline_run_id,
            clear_log_rows=clear_log_rows,
            dry_run=dry_run,
        )

    if not skip_data:
        data_failures = restore_data_from_backups(
            env=env,
            sf_cfg=sf_cfg,
            backup_config_path=backup_config_path,
            archive_db=archive_db,
            archive_schema=archive_schema,
            dry_run=dry_run,
        )

    if not skip_code:
        if not target_branch:
            target_branch = _default_branch_for_env(env)
        rollback_code_latest_commit(repo_path=repo_path, target_branch=target_branch, push=push, dry_run=dry_run)

    if data_failures:
        raise RuntimeError(
            "Data rollback had failures (see logs above). First failure: "
            + data_failures[0]
        )

    print(f"Rollback completed for env={env} (ddl_run_id={used_run_id})")


def main() -> int:
    parser = argparse.ArgumentParser(description="Rollback manager for DDLs, data, and code.")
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
    parser.add_argument(
        "--ddl-dir",
        default="dtp_core/dbt/schema_change_ddls",
        help="Directory containing forward+reverse DDL files (repo-local path)",
    )
    parser.add_argument("--archive-db", default="ARCHIVE", help="Archive database name")
    parser.add_argument("--archive-schema", default="ROLLBACK_BACKUPS", help="Archive schema name")
    parser.add_argument("--pipeline-run-id", default=None, help="Explicit pipeline run id to roll back (optional)")
    parser.add_argument(
        "--clear-ddl-log",
        action="store_true",
        default=True,
        help="Delete all SCHEMA_CHANGE_DDLS rows for the rolled-back pipeline_run_id (default: enabled)",
    )
    parser.add_argument(
        "--no-clear-ddl-log",
        action="store_false",
        dest="clear_ddl_log",
        help="Disable deleting SCHEMA_CHANGE_DDLS rows for the rolled-back pipeline_run_id",
    )
    parser.add_argument("--skip-ddl", action="store_true", help="Skip DDL rollback step")
    parser.add_argument("--skip-data", action="store_true", help="Skip data rollback step")
    parser.add_argument("--skip-code", action="store_true", help="Skip code rollback step")
    parser.add_argument("--repo-path", default=".", help="Repo path for git operations (code rollback)")
    parser.add_argument("--target-branch", default=None, help="Git branch to revert/push for code rollback")
    parser.add_argument(
        "--push",
        action="store_true",
        default=True,
        help="Push git revert commit to origin/<target-branch> (default: enabled)",
    )
    parser.add_argument(
        "--no-push",
        action="store_false",
        dest="push",
        help="Disable pushing the git revert commit",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print actions without executing changes")

    args = parser.parse_args()

    env = args.env.lower()
    config_path = Path(args.config)
    backup_config_path = Path(args.backup_config)
    ddl_dir = Path(args.ddl_dir)
    repo_path = Path(args.repo_path)

    if env not in VALID_ENVS:
        print(f"Invalid env: {env}", file=sys.stderr)
        return 2

    if not config_path.exists():
        print(f"Snowflake config not found: {config_path}", file=sys.stderr)
        return 2

    if env != "test" and not backup_config_path.exists():
        print(f"Backup config not found: {backup_config_path}", file=sys.stderr)
        return 2

    if not ddl_dir.exists():
        print(f"DDL directory not found: {ddl_dir}", file=sys.stderr)
        return 2

    start = time.time()
    try:
        run_env(
            env=env,
            config_path=config_path,
            backup_config_path=backup_config_path,
            ddl_dir=ddl_dir,
            archive_db=args.archive_db,
            archive_schema=args.archive_schema,
            pipeline_run_id=args.pipeline_run_id,
            clear_log_rows=args.clear_ddl_log,
            skip_ddl=args.skip_ddl,
            skip_data=args.skip_data,
            skip_code=args.skip_code,
            repo_path=repo_path,
            target_branch=args.target_branch,
            push=args.push,
            dry_run=args.dry_run,
        )
    except Exception as e:
        print(f"ROLLBACK FAILED: {e}", file=sys.stderr)
        return 1
    finally:
        dur = time.time() - start
        print(f"Rollback duration: {dur:.1f}s")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

