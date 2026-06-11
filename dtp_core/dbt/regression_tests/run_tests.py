#!/usr/bin/env python3
"""
DTP Regression Test Runner
Executes SQL tests against Snowflake using dbt profiles for connection
"""

import json
import sys
import os
import subprocess
import time
from datetime import datetime
from pathlib import Path

def install_required_packages():
    """Install required packages if not available"""
    required_packages = [
        'snowflake-connector-python',
        'pyyaml',
        'cryptography'
    ]
    
    for package in required_packages:
        try:
            __import__(package.replace('-', '_'))
        except ImportError:
            print(f"Installing required package: {package}")
            subprocess.check_call([sys.executable, '-m', 'pip', 'install', package])

# Install required packages
install_required_packages()

# Now import the packages
import yaml
import snowflake.connector
from snowflake.connector import DictCursor

def load_dbt_profile(profiles_path, profile_name, target):
    """Load connection details from dbt profiles.yml"""
    try:
        # Expand user path
        profiles_path = os.path.expanduser(profiles_path)
        
        with open(profiles_path, 'r') as f:
            profiles = yaml.safe_load(f)
        
        profile = profiles[profile_name]
        target_config = profile['outputs'][target]
        
        return target_config
    except Exception as e:
        print(f"❌ Error loading dbt profile: {e}")
        sys.exit(1)

def connect_to_snowflake(config):
    """Create Snowflake connection using dbt profile config"""
    try:
        from cryptography.hazmat.primitives import serialization
        
        # Read and decrypt private key
        with open(config['private_key_path'], 'rb') as key_file:
            private_key_data = key_file.read()
        
        # Decrypt the private key using the passphrase
        private_key = serialization.load_pem_private_key(
            private_key_data,
            password=config['private_key_passphrase'].encode(),
        )
        
        # Serialize to DER format (what Snowflake connector expects)
        private_key_der = private_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption()
        )
        
        conn = snowflake.connector.connect(
            user=config['user'],
            account=config['account'],
            private_key=private_key_der,
            warehouse=config['warehouse'],
            database=config['database'],
            schema=config['schema'],
            role=config['role']
        )
        
        print(f"✓ Connected to Snowflake: {config['database']}.{config['schema']}")
        return conn
        
    except Exception as e:
        print(f"❌ Error connecting to Snowflake: {e}")
        sys.exit(1)

def load_test_config(tests_dir):
    """Load and merge all test configuration files from test_configs folder"""
    import glob
    
    # Look for config files in test_configs subfolder
    test_configs_dir = os.path.join(tests_dir, 'test_configs')
    
    if not os.path.exists(test_configs_dir):
        print(f"❌ Test configs directory not found: {test_configs_dir}")
        sys.exit(1)
    
    # Find all *.json files
    config_pattern = os.path.join(test_configs_dir, '*.json')
    config_files = glob.glob(config_pattern)
    
    if not config_files:
        print(f"❌ No JSON config files found in: {test_configs_dir}")
        sys.exit(1)
    
    print(f"📋 Found {len(config_files)} test config file(s):")
    for config_file in sorted(config_files):
        print(f"   - {os.path.basename(config_file)}")
    
    # Merge all test configs
    merged_tests = []
    test_names = set()  # Track test names to prevent duplicates
    
    try:
        for config_file in sorted(config_files):
            print(f"🔄 Loading: {os.path.basename(config_file)}")
            
            with open(config_file, 'r') as f:
                config_data = json.load(f)
            
            # Validate structure
            if 'tests' not in config_data:
                print(f"❌ Invalid config structure in {config_file}: missing 'tests' array")
                sys.exit(1)
            
            # Add tests, checking for duplicates
            for test in config_data['tests']:
                test_name = test.get('name')
                if not test_name:
                    print(f"❌ Test missing 'name' field in {config_file}")
                    sys.exit(1)
                
                if test_name in test_names:
                    print(f"❌ Duplicate test name '{test_name}' found in {config_file}")
                    sys.exit(1)
                
                test_names.add(test_name)
                merged_tests.append(test)
            
            print(f"   ✓ Added {len(config_data['tests'])} test(s)")
        
        print(f"\n✓ Successfully merged {len(merged_tests)} total tests from {len(config_files)} config file(s)")
        
        return {'tests': merged_tests}
        
    except Exception as e:
        print(f"❌ Error loading test configs: {e}")
        sys.exit(1)

def execute_sql_file(conn, sql_file_path):
    """Execute SQL file and return results"""
    try:
        with open(sql_file_path, 'r') as f:
            sql = f.read()
        
        cursor = conn.cursor(DictCursor)
        cursor.execute(sql)
        results = cursor.fetchall()
        cursor.close()
        
        return results
        
    except Exception as e:
        print(f"❌ Error executing SQL file {sql_file_path}: {e}")
        raise

def validate_test_result(test, results):
    """Validate test results based on success criteria"""
    success_criteria = test['success_criteria']
    
    if success_criteria == 'zero_rows':
        return len(results) == 0, f"Expected 0 rows, got {len(results)}"
    
    elif success_criteria == 'specific_value':
        if len(results) != 1 or len(results[0]) != 1:
            return False, f"Expected single value, got {len(results)} rows with {len(results[0]) if results else 0} columns"
        
        actual_value = list(results[0].values())[0]
        expected_value = test['expected_value']
        return actual_value == expected_value, f"Expected {expected_value}, got {actual_value}"
    
    elif success_criteria == 'range':
        if len(results) != 1 or len(results[0]) != 1:
            return False, f"Expected single value, got {len(results)} rows"
        
        actual_value = list(results[0].values())[0]
        min_val = test.get('min_value', float('-inf'))
        max_val = test.get('max_value', float('inf'))
        
        in_range = min_val <= actual_value <= max_val
        return in_range, f"Expected value between {min_val} and {max_val}, got {actual_value}"
    
    else:
        return False, f"Unknown success criteria: {success_criteria}"

def get_actual_result_value(test, results):
    """Extract actual result value based on success criteria"""
    success_criteria = test['success_criteria']
    
    if success_criteria == 'zero_rows':
        return len(results)
    
    elif success_criteria in ['specific_value', 'range']:
        if results and len(results) > 0 and len(results[0]) > 0:
            return list(results[0].values())[0]
        return None
    
    return None

def log_test_result(dbt_config, test_run_id, test, results, is_valid, message, 
                   duration, error_type=None, error_message=None):
    """Log test result to Snowflake"""
    try:
        # Always log to DEV (similar to DDL runner approach)
        logging_config = dbt_config.copy()
        
        # Process private key authentication (same as main connection)
        if 'private_key_path' in logging_config:
            from cryptography.hazmat.primitives import serialization
            
            # Read and decrypt private key
            with open(logging_config['private_key_path'], 'rb') as key_file:
                private_key_data = key_file.read()
            
            # Decrypt the private key using the passphrase
            private_key = serialization.load_pem_private_key(
                private_key_data,
                password=logging_config['private_key_passphrase'].encode(),
            )
            
            # Serialize to DER format (what Snowflake connector expects)
            private_key_der = private_key.private_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption()
            )
            
            # Update config for Snowflake connection
            logging_config['private_key'] = private_key_der
            # Remove dbt-specific fields
            logging_config.pop('private_key_path', None)
            logging_config.pop('private_key_passphrase', None)
            logging_config.pop('type', None)
        
        conn = snowflake.connector.connect(**logging_config)
        cursor = conn.cursor()
        
        # Generate execution ID
        execution_id = f"{test['name']}_{int(time.time())}"
        
        # Determine test status
        if error_type:
            test_status = 'ERROR'
        elif is_valid:
            test_status = 'PASSED'
        else:
            test_status = 'FAILED'
        
        # Get actual result based on success criteria
        actual_result = get_actual_result_value(test, results) if results else None
        
        # Prepare insert statement
        insert_sql = """
        INSERT INTO DTP_STAGING.LOGS.REGRESSION_TEST_RESULTS (
            execution_id, test_run_id, test_name, test_description, sql_file,
            success_criteria, expected_value, min_value, max_value,
            execution_timestamp, execution_duration_seconds,
            database_name, schema_name, table_name,
            test_status, actual_result, actual_row_count, validation_message,
            error_type, error_message
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        cursor.execute(insert_sql, (
            execution_id,
            test_run_id,
            test['name'],
            test.get('description', 'No description'),
            test['sql_file'],
            test['success_criteria'],
            test.get('expected_value'),
            test.get('min_value'),
            test.get('max_value'),
            datetime.now(),
            round(duration, 2),
            test.get('database_name'),
            test.get('schema_name'), 
            test.get('table_name'),
            test_status,
            actual_result,
            len(results) if results else 0,
            message,
            error_type,
            error_message
        ))
        
        conn.commit()
        cursor.close()
        conn.close()
        
    except Exception as e:
        print(f"⚠️  Warning: Failed to log test result to Snowflake: {str(e)}")
        # Don't fail the entire process for logging issues

def run_regression_tests(tests_dir, profiles_path, profile_name, target):
    """Main function to run all regression tests"""
    print("🧪 Starting DTP Regression Tests")
    print("=" * 50)
    
    # Load configuration
    dbt_config = load_dbt_profile(profiles_path, profile_name, target)
    test_config = load_test_config(tests_dir)
    
    # Generate test run ID
    test_run_id = f"regression_run_{target}_{int(time.time())}"
    print(f"📋 Test Run ID: {test_run_id}")
    
    # Connect to Snowflake
    conn = connect_to_snowflake(dbt_config)
    
    # Run tests
    failed_tests = []
    passed_tests = []
    
    try:
        for test in test_config['tests']:
            test_name = test['name']
            sql_file = os.path.join(tests_dir, test['sql_file'])
            
            print(f"\n🔍 Running test: {test_name}")
            print(f"   Description: {test.get('description', 'No description')}")
            print(f"   SQL file: {test['sql_file']}")
            
            # Start timing
            test_start_time = time.time()
            results = None
            is_valid = False
            message = ""
            error_type = None
            error_message = None
            
            if not os.path.exists(sql_file):
                duration = time.time() - test_start_time
                message = f"SQL file not found: {sql_file}"
                error_type = "FILE_NOT_FOUND"
                error_message = message
                
                print(f"❌ SQL file not found: {sql_file}")
                failed_tests.append((test_name, message))
                
                # Log the result
                log_test_result(dbt_config, test_run_id, test, results, is_valid, 
                              message, duration, error_type, error_message)
                continue
            
            try:
                # Execute SQL
                results = execute_sql_file(conn, sql_file)
                
                # Validate results
                is_valid, message = validate_test_result(test, results)
                duration = time.time() - test_start_time
                
                if is_valid:
                    print(f"✓ PASSED: {message} ({duration:.1f}s)")
                    passed_tests.append(test_name)
                else:
                    print(f"❌ FAILED: {message} ({duration:.1f}s)")
                    failed_tests.append((test_name, message))
                
                # Log the result
                log_test_result(dbt_config, test_run_id, test, results, is_valid, 
                              message, duration, error_type, error_message)
                    
            except snowflake.connector.Error as e:
                duration = time.time() - test_start_time
                error_type = "SNOWFLAKE_ERROR"
                error_message = str(e)
                message = f"Snowflake error: {e}"
                
                print(f"❌ FAILED: {message} ({duration:.1f}s)")
                failed_tests.append((test_name, message))
                
                # Log the result
                log_test_result(dbt_config, test_run_id, test, results, is_valid, 
                              message, duration, error_type, error_message)
                
            except Exception as e:
                duration = time.time() - test_start_time
                error_type = "PYTHON_ERROR"
                error_message = str(e)
                message = f"Error executing test: {e}"
                
                print(f"❌ FAILED: {message} ({duration:.1f}s)")
                failed_tests.append((test_name, message))
                
                # Log the result
                log_test_result(dbt_config, test_run_id, test, results, is_valid, 
                              message, duration, error_type, error_message)
    
    finally:
        conn.close()
    
    # Report results
    print("\n" + "=" * 50)
    print("📊 REGRESSION TEST RESULTS")
    print("=" * 50)
    
    print(f"✓ Passed: {len(passed_tests)}")
    print(f"❌ Failed: {len(failed_tests)}")
    
    if failed_tests:
        print("\n❌ FAILED TESTS:")
        for test_name, error in failed_tests:
            print(f"  - {test_name}: {error}")
        
        print(f"\n💥 {len(failed_tests)} regression test(s) failed!")
        sys.exit(1)
    else:
        print(f"\n🎉 All {len(passed_tests)} regression tests passed!")
        sys.exit(0)

if __name__ == "__main__":
    if len(sys.argv) != 5:
        print("Usage: python run_tests.py <tests_dir> <profiles_path> <profile_name> <target>")
        sys.exit(1)
    
    tests_dir = sys.argv[1]
    profiles_path = sys.argv[2]
    profile_name = sys.argv[3]
    target = sys.argv[4]
    
    run_regression_tests(tests_dir, profiles_path, profile_name, target)
