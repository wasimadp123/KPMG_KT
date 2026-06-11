import sys
import subprocess
import getpass
import urllib.parse
from datetime import datetime

def install_required_packages():
    """Install required packages if not available"""
    try:
        import azure.devops
    except ImportError:
        print("Installing required package: azure-devops")
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'azure-devops'])

install_required_packages()

from azure.devops.connection import Connection
from msrest.authentication import BasicAuthentication

def main():
    print("Selective Deployment Helper - Azure DevOps PR Finder")
    print("--------------------------------------------------")

    # 1. Configuration
    org_url = "https://dev.azure.com/devops-DTP-p-un-01/"
    print(f"Using Organization URL: {org_url}")

    pat = getpass.getpass("Enter Personal Access Token (PAT): ").strip()
    if not pat:
        print("Error: PAT is required.")
        return

    work_item_id_input = input("Enter Work Item Number: ").strip()
    if not work_item_id_input:
        print("Error: Work Item Number is required.")
        return
    
    try:
        work_item_id = int(work_item_id_input)
    except ValueError:
        print("Error: Work Item Number must be an integer.")
        return

    try:
        print(f"\nConnecting to {org_url}...")
        # Create a connection to the organization
        credentials = BasicAuthentication('', pat)
        connection = Connection(base_url=org_url, creds=credentials)

        # Get clients
        wit_client = connection.clients.get_work_item_tracking_client()
        git_client = connection.clients.get_git_client()

        print(f"Fetching Work Item {work_item_id}...")
        # Get the work item with relations
        try:
            work_item = wit_client.get_work_item(work_item_id, expand='relations')
        except Exception as e:
            print(f"Error fetching work item: {e}")
            return

        print(f"Found: {work_item.fields.get('System.Title', 'Unknown Title')}")
        wi_type = work_item.fields.get('System.WorkItemType', 'Unknown Type')
        print(f"Type: {wi_type}")
        wi_state = work_item.fields.get('System.State', 'Unknown State')
        print(f"State: {wi_state}")

        # Validation Checks
        if wi_type not in ['Feature', 'User Story', 'Issue', 'Bug', 'Enhancement']:
             print(f"\n[WARNING] Work Item Type is '{wi_type}'. Expected 'Feature' or 'User Story'. Exiting.")
             return

        if wi_state in ['New', 'In Progress']:
             print(f"\n[WARNING] Work Item State is '{wi_state}'. Expected a completed state. Exiting.")
             return
        
        if not work_item.relations:
            print("\nNo links found for this work item.")
            return

        print("\nLinked Pull Requests:")
        
        pr_list = []
        
        for relation in work_item.relations:
            # Check if the relation is a Pull Request
            # Attributes often contain 'name': 'Pull Request'
            is_pr = False
            if relation.attributes and 'name' in relation.attributes:
                if 'Pull Request' in relation.attributes['name']:
                    is_pr = True
            
            # Also check URL pattern just in case
            if not is_pr and relation.url and '/PullRequestId/' in relation.url:
                is_pr = True

            if is_pr:
                try:
                    # relation.url example: 
                    # vstfs:///Git/PullRequestId/46487920-9426-4443-85af-37a549646b5d/31518596-3a78-4394-8141-860e6533036e/1234
                    
                    decoded_url = urllib.parse.unquote(relation.url)
                    parts = decoded_url.split('/')
                    
                    if len(parts) >= 3:
                        pr_id = parts[-1]
                        # Store as tuple (id, url) for sorting
                        pr_list.append((int(pr_id), relation.url))
                        
                except Exception as parse_e:
                     print(f"- Linked PR (Could not parse ID): {relation.url}")

        if not pr_list:
            print("\nNo linked pull requests found (checked relations).")
            return

        # Sort by PR ID (ascending) to start, but we will re-sort after fetching details
        pr_list.sort(key=lambda x: x[0])

        cherry_pick_commits = []
        detailed_pr_list = []

        # First pass: Fetch all details
        for pr_id, relation_url in pr_list:
             try:
                pr_details = git_client.get_pull_request_by_id(pr_id)
                detailed_pr_list.append({
                    'id': pr_id,
                    'details': pr_details,
                    'url': relation_url,
                    # specific to completion order
                    'closed_date': pr_details.closed_date if pr_details.closed_date else pr_details.creation_date 
                })
             except Exception as e:
                print(f"Error fetching details for PR {pr_id}: {e}")

        # Sort by Closed Date (Ascending) - fallback to creation date if not closed
        detailed_pr_list.sort(key=lambda x: x['closed_date'] if x['closed_date'] else datetime.min)

        # Check if all PRs are completed
        all_completed = True
        for item in detailed_pr_list:
            if item['details'].status != 'completed':
                all_completed = False
                break
        
        if not all_completed:
            print("\n[WARNING] Not all linked Pull Requests are completed. Exiting.")
            return

        for item in detailed_pr_list:
            pr_id = item['id']
            pr_details = item['details']
            relation_url = item['url']
            
            try:
                print(f"\n[PR #{pr_id}] {pr_details.title}")
                print(f"  Status: {pr_details.status}")
                print(f"  Repository: {pr_details.repository.name}")
                print(f"  Created By: {pr_details.created_by.display_name}")
                if pr_details.closed_date:
                    print(f"  Closed Date: {pr_details.closed_date}")
                else:
                    print(f"  Created Date: {pr_details.creation_date}")

                # If PR is completed, we often want the merge commit.
                commit_hash = None
                if pr_details.last_merge_commit:
                    commit_hash = pr_details.last_merge_commit.commit_id
                    print(f"  Merge Commit Hash: {commit_hash}")
                elif pr_details.last_merge_source_commit:
                    commit_hash = pr_details.last_merge_source_commit.commit_id
                    print(f"  Source Tip Commit: {commit_hash}")
                
                if commit_hash:
                    cherry_pick_commits.append(commit_hash)

                # Construct PR's Web URL using the org and project and repository names
                # Format: {org_url}/{project_name}/_git/{repo_name}/pullrequest/{pr_id}
                
                web_url = f"{org_url}/{pr_details.repository.project.name}/_git/{pr_details.repository.name}/pullrequest/{pr_id}"
                print(f"  Link: {web_url}")

            except Exception as inner_e:
                print(f"- PR ID: {pr_id} (Error displaying details: {inner_e})")


        if cherry_pick_commits:
            print("\n" + "="*50)
            print("Cherry Pick Command:")
            print("="*50)
            # Create the git cherry-pick command
            # The order is already ascending by PR ID
            cherry_pick_cmd = f"git cherry-pick -m 1 {' '.join(cherry_pick_commits)}"
            print(cherry_pick_cmd)
            print("="*50)


    except Exception as e:
        print(f"\nAn error occurred: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
