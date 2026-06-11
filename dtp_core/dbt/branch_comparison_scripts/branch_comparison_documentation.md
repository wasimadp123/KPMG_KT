# DBT Branch Comparison Scripts

This directory contains scripts to generate comprehensive comparison reports between the four dbt branches in your repository.

## 📁 Files

- **`run_branch_report.bat`** - Windows batch wrapper (recommended)
- **`generate_branch_report.ps1`** - PowerShell script with full functionality
- **`branch_comparison_documentation.md`** - This documentation

## 📋 Requirements

### System Requirements
- **Operating System**: Windows (PowerShell/Command Prompt)
- **PowerShell**: Version 5.1 or higher (for full functionality)
- **Git**: Version 2.0 or higher

### Git Repository Requirements
- **Git repository** with the following branches:
  - `dev_dbt` (Development branch)
  - `test_dbt` (Testing branch)
  - `uat_dbt` (User Acceptance Testing branch)
  - `prod_dbt` (Production branch)
- **Remote repository** connection (for fetching latest changes)
- **Git configuration** with proper credentials

### Permissions Requirements
- **Read access** to all four branches
- **Git fetch permissions** to retrieve latest changes
- **File system write permissions** to create reports in `dbt/branch_comparison_reports/`

### Network Requirements
- **Internet connectivity** (if fetching from remote repositories)
- **VPN access** (if repository is behind corporate firewall)
- **Git protocol access** (HTTPS/SSH as configured)

### File System Requirements
- **Write permissions** to create reports in `dbt/branch_comparison_reports/`
- **Read permissions** for git repository files
- **Approximately 1-10 MB** disk space for reports (depending on repository size)

### PowerShell Execution Policy
- **Execution policy** allowing script execution, OR
- **Use the batch wrapper** (`run_branch_report.bat`) which bypasses restrictions

## 🚀 Quick Start

### Recommended Usage
```cmd
.\dbt\branch_comparison_scripts\run_branch_report.bat
```

This command can be run from anywhere in the repository and will:
1. Auto-detect the git repository location
2. Generate a timestamped report
3. Save it to `dtp_core/dbt/branch_comparison_reports/`

## 📊 What the Script Does

### Branch Analysis
The script compares four specific branches against the production baseline:
- **dev_dbt** (Development branch)
- **test_dbt** (Testing branch)
- **uat_dbt** (User Acceptance Testing branch)
- **prod_dbt** (Production branch - baseline)

### Report Contents

#### 1. **Commit Activity Analysis**
- Shows how many commits each branch is ahead of production
- Displays the most recent commit for each branch
- Indicates synchronization status

#### 2. **File Changes Analysis**
- **New Files Added** - Files that exist in the branch but not in production
- **Files Modified** - Files that have been changed since production
- **Files Deleted** - Files removed from production
- **Files Renamed/Moved** - Files that have been relocated

#### 3. **Branch Synchronization Status**
- `[SYNC] Synchronized` - Branch is identical to production
- `[AHEAD] X commits ahead` - Branch has new changes

#### 4. **Recommendations**
- Deployment strategy suggestions
- Risk assessment
- Next steps for code promotion

## 🎯 Key Features

### Smart Logic
- **Only shows file differences for branches with actual changes**
- **Synchronized branches show "No unique commits or file differences"**
- **Prevents confusion from showing identical files as "different"**

### Auto-Detection
- **Finds git repository automatically** (works from subdirectories)
- **Creates report directory if it doesn't exist**
- **Handles different execution locations gracefully**

### Clean Output
- **No special characters** that cause encoding issues
- **Timestamped reports** for historical tracking
- **Structured markdown format** for easy reading

## 📝 Sample Report Structure

```markdown
# DBT Branches Comparison Report

## Branch Status Overview
- dev_dbt: [AHEAD] 16 commits ahead
- test_dbt: [SYNC] Synchronized  
- uat_dbt: [SYNC] Synchronized

## Detailed File Changes Analysis

### dev_dbt vs prod_dbt
#### New Files Added (11):
- dbt/ddls/Bug1537 DDLs.sql
- dbt/ddls/Task 1366 DDL.sql
...

#### Files Modified (23):
- dbt/models/facts/flight_events_f.sql
...

### test_dbt vs prod_dbt
**Status: Synchronized with prod_dbt** - No unique commits or file differences

### uat_dbt vs prod_dbt  
**Status: Synchronized with prod_dbt** - No unique commits or file differences
```

## 🛠️ Technical Details

### Requirements
- **Git repository** with the four dbt branches
- **Windows PowerShell** (for full functionality)
- **Windows Command Prompt** (for batch-only version)

### Execution Flow
1. **Repository Detection** - Locates `.git` directory
2. **Branch Validation** - Confirms all target branches exist
3. **Commit Analysis** - Compares commit history
4. **File Comparison** - Analyzes file differences
5. **Report Generation** - Creates formatted markdown report
6. **Output** - Saves to reports directory

### Output Location
Reports are saved to: `dtp_core/dbt/branch_comparison_reports/`

Format: `branch_comparison_report_YYYYMMDD_HHMMSS.md`

## 🔧 Advanced Usage

### Custom Output File
```powershell
.\dbt\branch_comparison_scripts\generate_branch_report.ps1 -CustomOutputFile "my_custom_report.md"
```

### Manual Git Commands
For detailed file differences:
```bash
git diff prod_dbt..dev_dbt -- path/to/specific/file
```

For commit details:
```bash
git log --oneline prod_dbt..dev_dbt
```

## 🚨 Troubleshooting

### Common Issues

**PowerShell Execution Policy Error**
- Use `run_branch_report.bat` which bypasses the policy
- Or run: `Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser`

**"Not a git repository" Error**
- Ensure you're running from within the git repository
- The script checks current directory and parent directory automatically

**"Branch not found" Error**  
- Verify all four branches exist: `git branch -a`
- Fetch latest changes: `git fetch --all`

**File Path Issues**
- Use the batch wrapper for best compatibility
- Avoid spaces in custom output paths

## 📋 Use Cases

### Development Workflow
- **Before merging** - See what changes are being promoted
- **Release planning** - Understand differences between environments
- **Code review** - Get overview of all changes in a branch

### DevOps & Deployment
- **Environment sync checks** - Verify branches are properly aligned
- **Risk assessment** - Identify high-impact changes
- **Audit trail** - Historical record of branch states

### Team Communication
- **Status updates** - Share branch comparison with team
- **Documentation** - Attach to pull requests or release notes
- **Planning meetings** - Visual overview of development progress

## 🔄 Recommended Schedule

- **Daily** - Check dev_dbt vs prod_dbt for active development
- **Weekly** - Full four-branch comparison for planning
- **Pre-release** - Before promoting code between environments
- **Post-deployment** - Verify successful synchronization

---

**Last Updated**: $(Get-Date -Format 'yyyy-MM-dd')
**Version**: 1.0
**Maintainer**: DTP Team
