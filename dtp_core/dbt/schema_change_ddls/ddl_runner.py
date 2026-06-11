#!/usr/bin/env python3
"""
Schema Change DDL Runner
Executes schema change DDL files in order, tracks completion, and logs to Snowflake DEV. 
Follows the same pattern as airflow_log_to_snowflake tool.
"""

import os
import json
import logging
import argparse
import time
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Any, Optional, Tuple
import snowflake.connector
from cryptography.hazmat.primitives import serialization


class DDLRunner:
    """DDL Runner to execute schema change DDLs and track completion"""
    
    def __init__(
        self,
        config_file_path: str,
        environment: str,
        verbose: bool = False,
        pipeline_run_id: Optional[str] = None,
    ):
        self.environment = environment
        self.verbose = verbose
        self.pipeline_run_id = (pipeline_run_id or "").strip() or None
        self.logger = self._setup_logging()
        self.config = self._load_config(config_file_path)
        self.start_time = time.time()
        
        # Statistics
        self.stats = {
            'total_found': 0,
            'already_executed': 0,
            'newly_executed': 0,
            'failed': 0,
            'skipped': 0
        }
        
        # Global execution order counter
        self.execution_order = 0
    
    def _setup_logging(self) -> logging.Logger:
        """Setup logging configuration"""
        logger = logging.getLogger('ddl_runner')
        logger.setLevel(logging.DEBUG if self.verbose else logging.INFO)
        
        # Console handler
        handler = logging.StreamHandler()
        formatter = logging.Formatter('%(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        
        return logger
    
    def _load_config(self, config_file_path: str) -> Dict[str, Any]:
        """Load Snowflake config from JSON file with environment-specific configs"""
        try:
            with open(config_file_path, 'r') as f:
                all_configs = json.load(f)
            
            # Get config for target environment
            if self.environment.lower() not in all_configs:
                raise ValueError(f"Environment '{self.environment}' not found in config")
            
            config = all_configs[self.environment.lower()].copy()
            
            # If using private key authentication, load the private key
            if 'private_key_path' in config:
                config = self._load_private_key(config)
            
            # Store logging config (use same environment as execution)
            self.logging_config = config.copy()
            
            return config
        except Exception as e:
            self.logger.error(f"Failed to load config: {str(e)}")
            raise
    
    def _load_private_key(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """Load private key for Snowflake authentication (same as airflow_log_to_snowflake)"""
        try:
            with open(config['private_key_path'], 'rb') as key_file:
                private_key = serialization.load_pem_private_key(
                    key_file.read(),
                    password=config.get('private_key_passphrase', '').encode(),
                )
            
            # Convert to the format Snowflake expects
            config['private_key'] = private_key.private_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption()
            )
            
            # Remove file path and passphrase from config
            config.pop('private_key_path', None)
            config.pop('private_key_passphrase', None)
            config.pop('type', None)  # Remove dbt-specific fields
            
            return config
        except Exception as e:
            self.logger.error(f"Failed to load private key: {str(e)}")
            raise
    
    def _get_ddl_files(self, ddl_directory: str) -> List[str]:
        """Get all DDL files in numerical order"""
        ddl_files = []
        ddl_path = Path(ddl_directory)
        
        if not ddl_path.exists():
            return ddl_files
        
        # Find all .sql files that start with digits, excluding reverse rollback files
        for file_path in ddl_path.glob('[0-9]*.sql'):
            if file_path.name.lower().endswith('_reverse.sql'):
                continue
            ddl_files.append(file_path.name)
        
        # Sort by numerical prefix
        ddl_files.sort(key=lambda x: int(x.split('_')[0]))
        return ddl_files
    
    def _get_executed_statements(self) -> Dict[str, List[str]]:
        """Query tracking table for already executed statements by content"""
        executed_statements = {}
        
        try:
            # Use logging config to check execution history
            conn = snowflake.connector.connect(**self.logging_config)
            cursor = conn.cursor()
            
            # Query executed statements for this environment - now get statement content
            query = """
            SELECT ddl_id, statement_content 
            FROM DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS 
            WHERE environment = %s AND execution_status = 'SUCCESS'
            ORDER BY ddl_id, statement_number
            """
            
            cursor.execute(query, (self.environment,))
            results = cursor.fetchall()
            
            for row in results:
                ddl_id = row[0]
                statement_content = row[1].strip() if row[1] else ""
                
                if ddl_id not in executed_statements:
                    executed_statements[ddl_id] = []
                executed_statements[ddl_id].append(statement_content)
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            self.logger.warning(f"Could not query executed statements: {str(e)}")
            # Continue without tracking (fail-safe)
        
        return executed_statements
    
    def _read_ddl_content(self, ddl_file_path: str) -> str:
        """Read DDL file content"""
        try:
            with open(ddl_file_path, 'r', encoding='utf-8') as f:
                return f.read()
        except Exception as e:
            self.logger.error(f"Failed to read DDL file {ddl_file_path}: {str(e)}")
            raise
    
    def _get_content_preview(self, content: str, max_length: int = 200) -> str:
        """Get preview of DDL content for logging"""
        # Remove comments and extra whitespace
        lines = [line.strip() for line in content.split('\n') 
                if line.strip() and not line.strip().startswith('--')]
        
        preview = ' '.join(lines)
        if len(preview) > max_length:
            preview = preview[:max_length-3] + '...'
        
        return preview
    
    def _parse_ddl_statements(self, ddl_content: str) -> List[str]:
        """Parse DDL content into individual SQL statements while preserving formatting."""
        statements: List[str] = []
        current_statement: List[str] = []

        in_single_quote = False
        in_double_quote = False
        in_line_comment = False
        in_block_comment = False
        dollar_quote_tag: Optional[str] = None

        i = 0
        while i < len(ddl_content):
            char = ddl_content[i]
            next_char = ddl_content[i + 1] if i + 1 < len(ddl_content) else ''

            # Handle line comments (outside strings/dollar blocks).
            if in_line_comment:
                if char == '\n':
                    in_line_comment = False
                    current_statement.append(char)
                i += 1
                continue

            # Handle block comments (outside strings/dollar blocks).
            if in_block_comment:
                if char == '*' and next_char == '/':
                    in_block_comment = False
                    i += 2
                else:
                    i += 1
                continue

            # Handle dollar-quoted blocks, e.g. $$ ... $$ or $tag$ ... $tag$.
            if dollar_quote_tag:
                if ddl_content.startswith(dollar_quote_tag, i):
                    current_statement.append(dollar_quote_tag)
                    i += len(dollar_quote_tag)
                    dollar_quote_tag = None
                else:
                    current_statement.append(char)
                    i += 1
                continue

            # Start line or block comments when not in quoted strings.
            if not in_single_quote and not in_double_quote:
                if char == '-' and next_char == '-':
                    in_line_comment = True
                    i += 2
                    continue
                if char == '/' and next_char == '*':
                    in_block_comment = True
                    i += 2
                    continue

            # Detect start of dollar-quoted blocks when not in quoted strings.
            if not in_single_quote and not in_double_quote and char == '$':
                closing_idx = ddl_content.find('$', i + 1)
                if closing_idx != -1:
                    candidate_tag = ddl_content[i:closing_idx + 1]
                    inner = candidate_tag[1:-1]
                    if inner == '' or inner.replace('_', '').isalnum():
                        dollar_quote_tag = candidate_tag
                        current_statement.append(candidate_tag)
                        i = closing_idx + 1
                        continue

            # Toggle quote states (Snowflake escape style uses doubled quote chars).
            if char == "'" and not in_double_quote:
                if in_single_quote and next_char == "'":
                    current_statement.extend([char, next_char])
                    i += 2
                    continue
                in_single_quote = not in_single_quote
                current_statement.append(char)
                i += 1
                continue

            if char == '"' and not in_single_quote:
                if in_double_quote and next_char == '"':
                    current_statement.extend([char, next_char])
                    i += 2
                    continue
                in_double_quote = not in_double_quote
                current_statement.append(char)
                i += 1
                continue

            # Split on semicolon only when not inside a quoted context.
            if char == ';' and not in_single_quote and not in_double_quote:
                statement = ''.join(current_statement).strip()
                if statement:
                    statements.append(statement)
                current_statement = []
                i += 1
                continue

            current_statement.append(char)
            i += 1

        trailing_statement = ''.join(current_statement).strip()
        if trailing_statement:
            statements.append(trailing_statement)

        return statements

    def _legacy_flatten_statement(self, statement: str) -> str:
        """
        Flatten a statement using the legacy parser style.

        This preserves backward compatibility for matching rows logged before
        parser improvements that retained multi-line formatting.
        """
        lines = []
        for line in statement.split('\n'):
            stripped = line.strip()
            if stripped and not stripped.startswith('--'):
                lines.append(stripped)
        return ' '.join(lines).strip()

    def _is_statement_previously_executed(self, statement: str, executed_statements: List[str]) -> bool:
        """Check exact match first, then fallback to legacy-flattened comparison."""
        statement_exact = statement.strip()
        if statement_exact in executed_statements:
            return True

        statement_legacy = self._legacy_flatten_statement(statement_exact)
        if not statement_legacy:
            return False

        for executed in executed_statements:
            if self._legacy_flatten_statement(executed) == statement_legacy:
                return True

        return False

    def _get_statement_match_type(self, statement: str, executed_statements: List[str]) -> Optional[str]:
        """
        Return how a statement matched prior executions.

        Returns:
            - "exact" for direct text match
            - "legacy_flattened" for fallback compatibility match
            - None if no match
        """
        statement_exact = statement.strip()
        if statement_exact in executed_statements:
            return "exact"

        statement_legacy = self._legacy_flatten_statement(statement_exact)
        if not statement_legacy:
            return None

        for executed in executed_statements:
            if self._legacy_flatten_statement(executed) == statement_legacy:
                return "legacy_flattened"

        return None
    
    def _execute_ddl_statements(self, ddl_id: str, ddl_file: str, sql_statements: List[str], 
                               executed_statements: List[str]) -> Tuple[bool, str, float]:
        """Execute DDL statements with individual logging and return (success, error_message, duration)"""
        start_time = time.time()
        overall_success = True
        error_message = None
        
        try:
            # Connect to target environment using environment-specific config
            conn = snowflake.connector.connect(**self.config)
            cursor = conn.cursor()
            
            # Execute each statement separately with individual logging
            for i, statement in enumerate(sql_statements):
                statement_number = i + 1
                
                # Check if this statement was already executed by content
                # (supports exact + legacy-flattened matching for compatibility).
                match_type = self._get_statement_match_type(statement, executed_statements)
                if match_type:
                    if self.verbose:
                        self.logger.info(
                            f"  Statement {statement_number}/{len(sql_statements)}: "
                            f"Already executed ({match_type} match) - SKIPPED"
                        )
                    continue
                
                statement_start_time = time.time()
                
                try:
                    if self.verbose:
                        self.logger.info(f"  Statement {statement_number}/{len(sql_statements)}: {statement}...")
                    
                    # Execute the statement
                    cursor.execute(statement)
                    statement_duration = time.time() - statement_start_time
                    
                    # Increment global execution order
                    self.execution_order += 1
                    
                    # Log successful statement execution
                    self._log_statement_result(
                        ddl_id, ddl_file, statement_number, statement, 
                        True, statement_duration, None, self.execution_order
                    )
                    
                    if self.verbose:
                        self.logger.info(f"    ✓ SUCCESS ({statement_duration:.1f}s)")
                    
                except Exception as stmt_error:
                    statement_duration = time.time() - statement_start_time
                    stmt_error_msg = str(stmt_error)
                    
                    # Log failed statement execution
                    self._log_statement_result(
                        ddl_id, ddl_file, statement_number, statement,
                        False, statement_duration, stmt_error_msg, self.execution_order + 1
                    )
                    
                    self.logger.error(f"    ✗ FAILED: {stmt_error_msg}")
                    
                    # Stop on first failure
                    overall_success = False
                    error_message = f"Statement {statement_number} failed: {stmt_error_msg}"
                    break
            
            cursor.close()
            conn.close()
            
            duration = time.time() - start_time
            return overall_success, error_message, duration
            
        except Exception as e:
            duration = time.time() - start_time
            error_msg = f"Connection/setup error: {str(e)}"
            return False, error_msg, duration
    
    def _log_statement_result(self, ddl_id: str, ddl_file: str, statement_number: int, 
                             statement_content: str, success: bool, duration: float, 
                             error_message: Optional[str], execution_order: int) -> None:
        """Log individual statement execution result"""
        try:
            # Log using logging config
            conn = snowflake.connector.connect(**self.logging_config)
            cursor = conn.cursor()
            
            # Generate unique execution ID
            execution_id = f"{ddl_id}_{statement_number}_{self.environment}_{int(time.time())}"
            
            insert_sql = """
            INSERT INTO DTP_STAGING.LOGS.SCHEMA_CHANGE_DDLS (
                execution_id, ddl_id, ddl_file, statement_number, statement_content,
                environment, pipeline_run_id, execution_status, execution_duration_seconds, 
                error_message, execution_order
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            
            status = 'SUCCESS' if success else 'FAILED'
            
            cursor.execute(insert_sql, (
                execution_id, ddl_id, ddl_file, statement_number, statement_content,
                self.environment, self.pipeline_run_id, status, round(duration, 2), error_message, execution_order
            ))
            
            conn.commit()
            cursor.close()
            conn.close()
            
        except Exception as e:
            self.logger.warning(f"Failed to log statement result to Snowflake: {str(e)}")
            # Don't fail the entire process for logging issues

    def _log_run_marker(self) -> None:
        """
        Insert a single marker row for this pipeline run, even if there are no DDLs to execute.
        Minimal by design: relies on existing columns + pipeline_run_id to group by run.
        """
        if not self.pipeline_run_id:
            # If not provided, we can't group by run; skip marker row.
            return
        self._log_statement_result(
            ddl_id="RUN",
            ddl_file="__RUN__",
            statement_number=0,
            statement_content="",
            success=True,
            duration=0.0,
            error_message=None,
            execution_order=0,
        )
    
    def run(self, ddl_directory: str = '.') -> bool:
        """Main execution method"""
        self.logger.info("=== Schema Change DDL Runner ===")
        self.logger.info(f"Environment: {self.environment}")
        if not self.pipeline_run_id:
            # Fallback: generate a run id so logs can still be grouped even if CI didn't pass one.
            # Keeps things minimal while making behavior predictable.
            self.pipeline_run_id = f"{self.environment.upper()}_{datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')}"
            self.logger.warning(
                "No --pipeline-run-id provided (or it was empty). "
                f"Generated pipeline run id: {self.pipeline_run_id}"
            )
        else:
            self.logger.info(f"Pipeline run id: {self.pipeline_run_id}")
        self._log_run_marker()
        
        # Get all DDL files
        ddl_files = self._get_ddl_files(ddl_directory)
        self.stats['total_found'] = len(ddl_files)
        
        if not ddl_files:
            self.logger.info("No DDL files found, nothing to execute")
            return True
        
        self.logger.info(f"Found {len(ddl_files)} DDL files: {', '.join(ddl_files)}")
        self.logger.info("")
        
        # Get already executed statements
        self.logger.info("Checking executed statements...")
        executed_statements = self._get_executed_statements()
        
        # Process each DDL file
        overall_success = True
        
        for ddl_file in ddl_files:
            ddl_id = ddl_file.split('_')[0]  # Extract number prefix
            ddl_file_path = os.path.join(ddl_directory, ddl_file)
            
            try:
                # Read DDL content and parse statements
                ddl_content = self._read_ddl_content(ddl_file_path)
                sql_statements = self._parse_ddl_statements(ddl_content)
                
                if not sql_statements:
                    self.logger.info(f"⚠ DDL {ddl_file} - No executable statements found, skipping...")
                    self.stats['skipped'] += 1
                    continue
                
                # Get already executed statements for this DDL
                ddl_executed_statements = executed_statements.get(ddl_id, [])
                
                # Check if all statements already executed by comparing content
                remaining_statements = []
                for statement in sql_statements:
                    if not self._is_statement_previously_executed(statement, ddl_executed_statements):
                        remaining_statements.append(statement)
                
                if not remaining_statements:
                    self.logger.info(f"✓ DDL {ddl_file} - All {len(sql_statements)} statements already executed")
                    self.stats['already_executed'] += 1
                    continue
                
                # Execute DDL with statement-level tracking
                executed_count = len(sql_statements) - len(remaining_statements)
                self.logger.info(f"→ DDL {ddl_file} - Processing {len(remaining_statements)} remaining statements...")
                if executed_count > 0:
                    self.logger.info(f"  ({executed_count} statements already executed)")
                
                # Execute remaining statements
                success, error_message, duration = self._execute_ddl_statements(
                    ddl_id, ddl_file, remaining_statements, ddl_executed_statements
                )
                
                if success:
                    new_statements = len(sql_statements) - len(ddl_executed_statements)
                    self.logger.info(f"Execution time: {duration:.1f} seconds")
                    self.logger.info(f"✓ SUCCESS: All {new_statements} new statements in {ddl_file} completed")
                    self.stats['newly_executed'] += 1
                    
                else:
                    self.logger.error(f"✗ FAILED: DDL {ddl_file} - {error_message}")
                    self.stats['failed'] += 1
                    overall_success = False
                    
                    # Stop on first failure
                    break
                    
            except Exception as e:
                self.logger.error(f"✗ ERROR: DDL {ddl_file} - {str(e)}")
                self.stats['failed'] += 1
                overall_success = False
                break
            
            self.logger.info("")
        
        # Print summary
        total_duration = time.time() - self.start_time
        self.logger.info("=== Summary ===")
        self.logger.info(f"Total DDLs found: {self.stats['total_found']}")
        self.logger.info(f"Already executed: {self.stats['already_executed']}")
        self.logger.info(f"Newly executed: {self.stats['newly_executed']}")
        self.logger.info(f"Failed: {self.stats['failed']}")
        self.logger.info(f"Duration: {total_duration:.1f} seconds")
        
        return overall_success


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(description='Schema Change DDL Runner')
    parser.add_argument('--env', required=True, choices=['dev', 'uat', 'prod'],
                       help='Target environment')
    parser.add_argument('--verbose', action='store_true',
                       help='Enable verbose logging')
    parser.add_argument('--config', default='snowflake_config.json',
                       help='Path to Snowflake config file')
    parser.add_argument('--ddl-dir', default='.',
                       help='Directory containing DDL files')
    parser.add_argument(
        '--pipeline-run-id',
        default=None,
        help='Pipeline run identifier used to group DDL logs for a single CI/CD run',
    )
    
    args = parser.parse_args()
    
    # Resolve config path relative to script location
    script_dir = Path(__file__).parent
    config_path = script_dir / args.config
    
    if not config_path.exists():
        print(f"ERROR: Config file not found: {config_path}")
        sys.exit(1)
    
    # Create and run DDL runner
    runner = DDLRunner(str(config_path), args.env, args.verbose, pipeline_run_id=args.pipeline_run_id)
    success = runner.run(args.ddl_dir)
    
    # Exit with appropriate code
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()
