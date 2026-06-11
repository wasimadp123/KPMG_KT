#!/usr/bin/env python3
"""
Smoke test for DDL statement parsing.

Run with:
python dtp_core/dbt/schema_change_ddls/parser_smoke_test.py --file example.sql --print-full-statements

This verifies that `_parse_ddl_statements`:
1) splits the file into statements correctly, and
2) preserves formatting (newlines + indentation) for Python UDF bodies.
"""

from __future__ import annotations

import argparse
import sys
import types
from pathlib import Path


def _ensure_import_stubs() -> None:
    """
    Provide lightweight module stubs so `ddl_runner` can be imported
    in environments where optional runtime deps are not installed.
    """
    try:
        import snowflake.connector  # noqa: F401
    except ModuleNotFoundError:
        snowflake_mod = types.ModuleType("snowflake")
        connector_mod = types.ModuleType("connector")
        snowflake_mod.connector = connector_mod
        sys.modules["snowflake"] = snowflake_mod
        sys.modules["snowflake.connector"] = connector_mod

    try:
        from cryptography.hazmat.primitives import serialization  # noqa: F401
    except ModuleNotFoundError:
        cryptography_mod = types.ModuleType("cryptography")
        hazmat_mod = types.ModuleType("hazmat")
        primitives_mod = types.ModuleType("primitives")
        serialization_mod = types.ModuleType("serialization")
        primitives_mod.serialization = serialization_mod
        hazmat_mod.primitives = primitives_mod
        cryptography_mod.hazmat = hazmat_mod
        sys.modules["cryptography"] = cryptography_mod
        sys.modules["cryptography.hazmat"] = hazmat_mod
        sys.modules["cryptography.hazmat.primitives"] = primitives_mod
        sys.modules["cryptography.hazmat.primitives.serialization"] = serialization_mod


def run_smoke_test(sql_file: Path, print_full_statements: bool = False) -> int:
    """Run parser smoke test and return process exit code."""
    if not sql_file.exists():
        print(f"[FAIL] SQL file not found: {sql_file}")
        return 1

    _ensure_import_stubs()
    from ddl_runner import DDLRunner

    ddl_content = sql_file.read_text(encoding="utf-8")
    statements = DDLRunner._parse_ddl_statements(None, ddl_content)

    print(f"[INFO] Parsed statement count: {len(statements)}")
    for idx, stmt in enumerate(statements, start=1):
        preview = stmt.replace("\n", "\\n")
        if len(preview) > 160:
            preview = preview[:157] + "..."
        print(f"[INFO] Statement {idx}: len={len(stmt)} preview={preview}")
        if print_full_statements:
            print(f"[FULL] Statement {idx} start")
            print(stmt)
            print(f"[FULL] Statement {idx} end")

    if len(statements) < 2:
        print("[FAIL] Expected at least 2 statements in sample SQL.")
        return 1

    first_stmt = statements[0]
    if "\n" not in first_stmt:
        print("[FAIL] First statement has no newline characters.")
        return 1

    if "    def process" not in first_stmt:
        print("[FAIL] First statement appears to have lost Python indentation.")
        return 1

    print("[PASS] Parser preserves statement boundaries and formatting.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="DDL parser smoke test")
    parser.add_argument(
        "--file",
        default="example.sql",
        help="SQL file path (relative to this script or absolute)",
    )
    parser.add_argument(
        "--print-full-statements",
        action="store_true",
        help="Print each parsed SQL statement in full with delimiters",
    )
    args = parser.parse_args()

    script_dir = Path(__file__).parent
    sql_path = Path(args.file)
    if not sql_path.is_absolute():
        sql_path = script_dir / sql_path

    return run_smoke_test(sql_path, print_full_statements=args.print_full_statements)


if __name__ == "__main__":
    raise SystemExit(main())
