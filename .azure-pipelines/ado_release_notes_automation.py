#!/usr/bin/env python3
"""
Azure DevOps: find PR details from a pipeline run merge commit SHA and upsert into Snowflake if it is a release (i.e. if the PR contains a title, description, and tags (release_type and release_asset tags)).

Designed for CI usage (Azure Pipelines) where runs are triggered by commits
(not PR builds). Given a merge commit SHA, this script finds the associated PR
via Azure DevOps REST APIs and prints a compact JSON payload.

Auth:
  - OAuth bearer token via --token (recommended for Azure Pipelines: System.AccessToken)
  - PAT via --pat (recommended only for manual/local runs)

Defaults (pipeline-friendly; keeps CLI simple):
  - org/collection URL: hardcoded (same as selective_deployment.py)
  - project: from env SYSTEM_TEAMPROJECT (override via --project if needed)
  - repo: from env BUILD_REPOSITORY_ID or BUILD_REPOSITORY_NAME (override via --repo-id/--repo-name if needed)

Example (Azure Pipelines):
  python3.9 ado_release_notes_automation.py --commit-sha "$(Build.SourceVersion)" --token "$SYSTEM_ACCESSTOKEN" --pretty
  python3.9 ado_release_notes_automation.py --commit-sha "$(Build.SourceVersion)" --pat "your-pat-here" --pretty
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import re
from typing import Any, Dict, List, Optional, Tuple
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.primitives import serialization


DEFAULT_ORG_URL = "https://dev.azure.com/devops-DTP-p-un-01/"
# Hardcoded defaults (to keep CLI simple).
# Pipeline env vars will still override these automatically when present.
DEFAULT_PROJECT = "DTP - ART"
DEFAULT_REPO_NAME = "DTP"
DEFAULT_RELEASES_TABLE = "DTP_STAGING.AZURE_DEVOPS.RELEASES"


def _env(name: str) -> Optional[str]:
    v = os.getenv(name)
    if v is None:
        return None
    v = v.strip()
    return v or None


def _normalize_org_url(url: str) -> str:
    url = (url or "").strip()
    if not url:
        return DEFAULT_ORG_URL
    # Ensure exactly one trailing slash.
    return url.rstrip("/") + "/"


def _auth_header_from_pat(pat: str) -> str:
    # Azure DevOps PAT uses basic auth with username empty: ":" + pat
    token = base64.b64encode(f":{pat}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


def _auth_header_from_bearer(token: str) -> str:
    token = (token or "").strip()
    if not token:
        raise ValueError("Bearer token is empty")
    return f"Bearer {token}"


def _load_sf_config(config_file_path: str, environment: str) -> Dict[str, Any]:
    with open(config_file_path, "r", encoding="utf-8") as f:
        all_configs = json.load(f)
    env_key = (environment or "").strip().lower()
    if env_key not in all_configs:
        raise ValueError(f"Environment '{environment}' not found in Snowflake config")
    cfg = dict(all_configs[env_key])
    if "private_key_path" in cfg:
        cfg = _load_private_key(cfg)
    return cfg


def _load_private_key(config: Dict[str, Any]) -> Dict[str, Any]:
    with open(config["private_key_path"], "rb") as key_file:
        private_key = serialization.load_pem_private_key(
            key_file.read(),
            password=config.get("private_key_passphrase", "").encode(),
        )
    config = dict(config)
    config["private_key"] = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    config.pop("private_key_path", None)
    config.pop("private_key_passphrase", None)
    config.pop("type", None)
    return config


def _extract_release_metadata(labels: List[str]) -> Tuple[Optional[str], List[str]]:
    release_type: Optional[str] = None
    assets: List[str] = []
    for raw in labels:
        label = (raw or "").strip()
        lower = label.lower()
        if lower.startswith("release_type:") and release_type is None:
            value = label.split(":", 1)[1].strip()
            if value:
                release_type = value
        elif lower.startswith("release_asset:"):
            value = label.split(":", 1)[1].strip()
            if value:
                assets.append(value)
    # Preserve order while removing duplicates.
    deduped_assets = list(dict.fromkeys(assets))
    return release_type, deduped_assets


def _has_required_release_fields(
    *,
    title: Optional[str],
    description: Optional[str],
    release_type: Optional[str],
    asset_names: List[str],
) -> Tuple[bool, List[str]]:
    missing: List[str] = []
    if not (title or "").strip():
        missing.append("title")
    if not (description or "").strip():
        missing.append("description")
    if not (release_type or "").strip():
        missing.append("release_type")
    if not asset_names:
        missing.append("asset_names")
    return (len(missing) == 0), missing


def _upsert_release_row(
    *,
    sf_config: Dict[str, Any],
    table_name: str,
    pipeline_run_id: str,
    environment: str,
    release_title: Optional[str],
    release_description: Optional[str],
    release_type: Optional[str],
    asset_names: List[str],
) -> None:
    ensure_schema_sql = "CREATE SCHEMA IF NOT EXISTS DTP_STAGING.AZURE_DEVOPS"
    ensure_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
      RELEASE_DATE DATE NOT NULL DEFAULT CURRENT_DATE(),
      PIPELINE_RUN_ID STRING NOT NULL,
      ENVIRONMENT STRING NOT NULL,
      ASSET_NAMES VARIANT,
      RELEASE_TITLE STRING,
      RELEASE_DESCRIPTION STRING,
      RELEASE_TYPE STRING,
      UPDATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
      PRIMARY KEY (RELEASE_DATE, PIPELINE_RUN_ID, ENVIRONMENT)
    )
    """
    merge_sql = f"""
    MERGE INTO {table_name} t
    USING (
      SELECT
        CURRENT_DATE() AS RELEASE_DATE,
        %s::STRING AS PIPELINE_RUN_ID,
        %s::STRING AS ENVIRONMENT,
        PARSE_JSON(%s) AS ASSET_NAMES,
        %s::STRING AS RELEASE_TITLE,
        %s::STRING AS RELEASE_DESCRIPTION,
        %s::STRING AS RELEASE_TYPE
    ) s
    ON t.RELEASE_DATE = s.RELEASE_DATE
       AND t.PIPELINE_RUN_ID = s.PIPELINE_RUN_ID
       AND t.ENVIRONMENT = s.ENVIRONMENT
    WHEN MATCHED THEN UPDATE SET
      ASSET_NAMES = s.ASSET_NAMES,
      RELEASE_TITLE = s.RELEASE_TITLE,
      RELEASE_DESCRIPTION = s.RELEASE_DESCRIPTION,
      RELEASE_TYPE = s.RELEASE_TYPE,
      UPDATED_AT = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
      RELEASE_DATE,
      PIPELINE_RUN_ID,
      ENVIRONMENT,
      ASSET_NAMES,
      RELEASE_TITLE,
      RELEASE_DESCRIPTION,
      RELEASE_TYPE
    ) VALUES (
      s.RELEASE_DATE,
      s.PIPELINE_RUN_ID,
      s.ENVIRONMENT,
      s.ASSET_NAMES,
      s.RELEASE_TITLE,
      s.RELEASE_DESCRIPTION,
      s.RELEASE_TYPE
    )
    """
    conn = snowflake.connector.connect(**sf_config)
    try:
        cur = conn.cursor()
        try:
            cur.execute(ensure_schema_sql)
            cur.execute(ensure_table_sql)
            cur.execute(
                merge_sql,
                (
                    pipeline_run_id,
                    environment,
                    json.dumps(asset_names),
                    release_title,
                    release_description,
                    release_type,
                ),
            )
            conn.commit()
        finally:
            cur.close()
    finally:
        conn.close()


def _http_get_json(url: str, auth_header_value: str) -> Dict[str, Any]:
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": auth_header_value,
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "dtp-ado-pr-from-commit/1.0",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = ""
        try:
            body = e.read().decode("utf-8")
        except Exception:
            pass
        raise RuntimeError(f"HTTP {e.code} for {url}\n{body}".strip()) from e
    except urllib.error.URLError as e:
        raise RuntimeError(f"Request failed for {url}: {e}") from e


def _build_url(org_url: str, project: str, path: str, query: Dict[str, str]) -> str:
    base = _normalize_org_url(org_url)
    if not project:
        raise ValueError("Project is required (set SYSTEM_TEAMPROJECT or pass --project).")
    # Project names frequently contain spaces (e.g. "DTP - ART") and must be URL-encoded.
    # Encode ONLY the project segment; keep the rest of the path readable.
    project_encoded = urllib.parse.quote(project, safe="")
    full_path = f"{project_encoded}/{path.lstrip('/')}"
    qs = urllib.parse.urlencode(query)
    return urllib.parse.urljoin(base, full_path) + ("?" + qs if qs else "")


def _get_repo_id_by_name(
    *,
    org_url: str,
    project: str,
    repo_name: str,
    auth_header_value: str,
) -> Optional[str]:
    # Endpoint:
    # GET .../{project}/_apis/git/repositories
    url = _build_url(
        org_url,
        project,
        "/_apis/git/repositories",
        {"api-version": "7.1"},
    )
    data = _http_get_json(url, auth_header_value)
    repos = data.get("value")
    if not isinstance(repos, list):
        return None

    repo_name_l = repo_name.strip().lower()
    for r in repos:
        if not isinstance(r, dict):
            continue
        name = r.get("name")
        if isinstance(name, str) and name.strip().lower() == repo_name_l:
            rid = r.get("id")
            if isinstance(rid, str) and rid.strip():
                return rid.strip()
    return None


def _get_prs_for_commit(
    *,
    org_url: str,
    project: str,
    repo_id: str,
    commit_sha: str,
    auth_header_value: str,
) -> List[Dict[str, Any]]:
    # Endpoint:
    # GET .../{project}/_apis/git/repositories/{repoId}/commits/{commitId}/pullRequests
    url = _build_url(
        org_url,
        project,
        f"/_apis/git/repositories/{repo_id}/commits/{commit_sha}/pullRequests",
        {"api-version": "7.1-preview.1"},
    )
    data = _http_get_json(url, auth_header_value)
    value = data.get("value")
    return value if isinstance(value, list) else []


def _get_commit(
    *,
    org_url: str,
    project: str,
    repo_id: str,
    commit_sha: str,
    auth_header_value: str,
) -> Dict[str, Any]:
    url = _build_url(
        org_url,
        project,
        f"/_apis/git/repositories/{repo_id}/commits/{commit_sha}",
        {"api-version": "7.1"},
    )
    return _http_get_json(url, auth_header_value)


def _extract_pr_id_from_commit_message(message: str) -> Optional[int]:
    """
    Azure Repos merge commits often look like:
      - "Merged PR 1234: <title>"
      - "Merged PR 1234: ..."
    """
    if not message:
        return None
    m = re.search(r"\bMerged\s+PR\s+(\d+)\b", message, flags=re.IGNORECASE)
    if m:
        try:
            return int(m.group(1))
        except Exception:
            return None
    return None


def _search_completed_prs(
    *,
    org_url: str,
    project: str,
    repo_id: str,
    auth_header_value: str,
    top: int = 200,
    target_ref_name: Optional[str] = None,
) -> List[Dict[str, Any]]:
    # Endpoint:
    # GET .../{project}/_apis/git/repositories/{repoId}/pullrequests?searchCriteria.status=completed&$top=N
    query: Dict[str, str] = {"api-version": "7.1"}
    query["searchCriteria.status"] = "completed"
    query["$top"] = str(top)
    if target_ref_name:
        query["searchCriteria.targetRefName"] = target_ref_name

    url = _build_url(
        org_url,
        project,
        f"/_apis/git/repositories/{repo_id}/pullrequests",
        query,
    )
    data = _http_get_json(url, auth_header_value)
    value = data.get("value")
    return value if isinstance(value, list) else []


def _get_pr(
    *,
    org_url: str,
    project: str,
    repo_id: str,
    pr_id: int,
    auth_header_value: str,
) -> Dict[str, Any]:
    url = _build_url(
        org_url,
        project,
        f"/_apis/git/repositories/{repo_id}/pullRequests/{pr_id}",
        {"api-version": "7.1"},
    )
    return _http_get_json(url, auth_header_value)


def _get_pr_labels(
    *,
    org_url: str,
    project: str,
    repo_id: str,
    pr_id: int,
    auth_header_value: str,
) -> List[str]:
    url = _build_url(
        org_url,
        project,
        f"/_apis/git/repositories/{repo_id}/pullRequests/{pr_id}/labels",
        {"api-version": "7.1-preview.1"},
    )
    data = _http_get_json(url, auth_header_value)
    labels = []
    for item in data.get("value", []) if isinstance(data.get("value"), list) else []:
        name = item.get("name")
        if isinstance(name, str) and name.strip():
            labels.append(name.strip())
    return labels


def _pick_best_pr(pr_summaries: List[Dict[str, Any]], commit_sha: str) -> Optional[Dict[str, Any]]:
    """
    If multiple PRs are associated to a commit, prefer:
      - status == 'completed'
      - lastMergeCommit.commitId == commit_sha (case-insensitive)
    Else fall back to first.
    """
    if not pr_summaries:
        return None
    commit_sha_l = commit_sha.lower()

    def score(pr: Dict[str, Any]) -> Tuple[int, int]:
        status = (pr.get("status") or "").lower()
        last_merge_commit = pr.get("lastMergeCommit") or {}
        lm = (last_merge_commit.get("commitId") or "").lower() if isinstance(last_merge_commit, dict) else ""
        s1 = 1 if status == "completed" else 0
        s2 = 1 if lm and lm == commit_sha_l else 0
        return (s1, s2)

    return max(pr_summaries, key=lambda pr: score(pr))


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch Azure DevOps PR details from a merge commit SHA.\n\n"
            "In Azure Pipelines you typically only need --pat and --commit-sha.\n"
            "Project/repo are inferred from pipeline environment variables."
        )
    )
    parser.add_argument("--commit-sha", required=True, help="Merge commit SHA to resolve PR from (e.g., Build.SourceVersion).")
    parser.add_argument("--token", default=_env("SYSTEM_ACCESSTOKEN"), help="OAuth bearer token (in pipelines: System.AccessToken).")
    parser.add_argument("--pat", default=None, help="Azure DevOps PAT (fallback for manual/local runs).")
    # Match selective_deployment.py behavior: default is hardcoded org URL.
    parser.add_argument("--org-url", default=DEFAULT_ORG_URL, help=argparse.SUPPRESS)
    parser.add_argument("--project", default=_env("SYSTEM_TEAMPROJECT") or DEFAULT_PROJECT, help=argparse.SUPPRESS)
    parser.add_argument("--repo-id", default=_env("BUILD_REPOSITORY_ID"), help=argparse.SUPPRESS)
    parser.add_argument("--repo-name", default=_env("BUILD_REPOSITORY_NAME") or DEFAULT_REPO_NAME, help=argparse.SUPPRESS)
    parser.add_argument("--pretty", action="store_true", help="Pretty-print JSON output.")
    parser.add_argument(
        "--write-snowflake",
        action="store_true",
        help="Upsert one row into releases table after resolving PR details.",
    )
    parser.add_argument(
        "--sf-config",
        default=_env("SNOWFLAKE_CONFIG_PATH"),
        help="Path to Snowflake JSON config (env-keyed: dev/uat/prod). Required with --write-snowflake.",
    )
    parser.add_argument(
        "--env",
        default=_env("DTP_ENVIRONMENT"),
        help="Target environment key for Snowflake config lookup (dev/uat/prod). Required with --write-snowflake.",
    )
    parser.add_argument(
        "--pipeline-run-id",
        default=_env("BUILD_BUILDID"),
        help="Pipeline run id for RELEASES.PIPELINE_RUN_ID. Required with --write-snowflake.",
    )
    parser.add_argument(
        "--releases-table",
        default=DEFAULT_RELEASES_TABLE,
        help="Fully-qualified Snowflake releases table name.",
    )
    args = parser.parse_args()

    commit_sha = args.commit_sha.strip()
    token = (args.token or "").strip() or None
    pat = (args.pat or "").strip() or None
    org_url = _normalize_org_url(args.org_url)
    project = (args.project or "").strip()
    repo_id = (args.repo_id or "").strip()
    repo_name = (args.repo_name or "").strip() or None
    sf_config_path = (args.sf_config or "").strip() or None
    sf_env = (args.env or "").strip().lower() or None
    pipeline_run_id = (args.pipeline_run_id or "").strip() or None

    if not commit_sha:
        print("ERROR: --commit-sha is empty", file=sys.stderr)
        return 2
    if not token and not pat:
        print("ERROR: provide --token (preferred) or --pat", file=sys.stderr)
        return 2
    if not project:
        print(
            "ERROR: Azure DevOps project not set.\n"
            "In Azure Pipelines this should be available as SYSTEM_TEAMPROJECT.\n"
            "If running locally, pass --project.",
            file=sys.stderr,
        )
        return 2

    auth = _auth_header_from_bearer(token) if token else _auth_header_from_pat(pat)

    # If repo id is not available (common when running locally), try resolving by repo name.
    if not repo_id and repo_name:
        resolved = _get_repo_id_by_name(org_url=org_url, project=project, repo_name=repo_name, auth_header_value=auth)
        if resolved:
            repo_id = resolved

    if not repo_id:
        print(
            "ERROR: Azure DevOps repo id not set.\n"
            "In Azure Pipelines this should be available as BUILD_REPOSITORY_ID.\n"
            "If running locally, pass --repo-id (GUID) or --repo-name.",
            file=sys.stderr,
        )
        return 2

    # Strategy:
    # 1) Try the dedicated endpoint: commit -> PRs
    # 2) If that endpoint is not available (some orgs return a route/controller 404), fall back to:
    #    - fetch commit message and parse "Merged PR <id>"
    #    - else: list recent completed PRs (optionally scoped to target branch) and match by lastMergeCommit
    pr_summaries: List[Dict[str, Any]] = []
    pr_id: Optional[int] = None

    try:
        pr_summaries = _get_prs_for_commit(
            org_url=org_url,
            project=project,
            repo_id=repo_id,
            commit_sha=commit_sha,
            auth_header_value=auth,
        )
        chosen = _pick_best_pr(pr_summaries, commit_sha)
        if chosen:
            pr_id_val = chosen.get("pullRequestId")
            if isinstance(pr_id_val, int):
                pr_id = pr_id_val
            else:
                try:
                    pr_id = int(str(pr_id_val))
                except Exception:
                    pr_id = None
    except RuntimeError as e:
        # We'll fall back below; keep the error for debug visibility.
        pr_summaries = []

    if pr_id is None:
        commit = _get_commit(org_url=org_url, project=project, repo_id=repo_id, commit_sha=commit_sha, auth_header_value=auth)
        pr_id = _extract_pr_id_from_commit_message(commit.get("comment") or "")

    if pr_id is None:
        target_ref = _env("BUILD_SOURCEBRANCH")
        recent = _search_completed_prs(
            org_url=org_url,
            project=project,
            repo_id=repo_id,
            auth_header_value=auth,
            top=300,
            target_ref_name=target_ref,
        )
        commit_sha_l = commit_sha.lower()
        for cand in recent:
            lm = (cand.get("lastMergeCommit") or {}).get("commitId") if isinstance(cand.get("lastMergeCommit"), dict) else None
            lms = (cand.get("lastMergeSourceCommit") or {}).get("commitId") if isinstance(cand.get("lastMergeSourceCommit"), dict) else None
            if isinstance(lm, str) and lm.lower() == commit_sha_l:
                pr_id = cand.get("pullRequestId")
                break
            if isinstance(lms, str) and lms.lower() == commit_sha_l:
                pr_id = cand.get("pullRequestId")
                break
        if pr_id is not None and not isinstance(pr_id, int):
            try:
                pr_id = int(str(pr_id))
            except Exception:
                pr_id = None

    if pr_id is None:
        no_pr_payload = {
            "found": False,
            "commit_sha": commit_sha,
            "org_url": org_url,
            "project": project,
            "repo_id": repo_id,
            "repo_name": repo_name,
            "note": "Could not resolve PR from commit via any strategy.",
        }
        if args.write_snowflake:
            no_pr_payload["snowflake"] = {
                "written": False,
                "reason": "no_associated_pr_for_commit",
            }
            print(json.dumps(no_pr_payload, indent=2 if args.pretty else None))
            return 0
        print(json.dumps(no_pr_payload, indent=2 if args.pretty else None))
        return 3

    pr = _get_pr(org_url=org_url, project=project, repo_id=repo_id, pr_id=pr_id, auth_header_value=auth)
    labels = _get_pr_labels(org_url=org_url, project=project, repo_id=repo_id, pr_id=pr_id, auth_header_value=auth)

    # Build a stable, compact payload for later release logging.
    repo = pr.get("repository") or {}
    repo_project = (repo.get("project") or {}) if isinstance(repo, dict) else {}

    payload: Dict[str, Any] = {
        "found": True,
        "commit_sha": commit_sha,
        "org_url": org_url,
        "project": project,
        "repo": {
            "id": repo.get("id") if isinstance(repo, dict) else None,
            "name": repo.get("name") if isinstance(repo, dict) else repo_name,
            "project": {
                "id": repo_project.get("id") if isinstance(repo_project, dict) else None,
                "name": repo_project.get("name") if isinstance(repo_project, dict) else project,
            },
        },
        "pull_request": {
            "id": pr_id,
            "status": pr.get("status"),
            "title": pr.get("title"),
            "description": pr.get("description"),
            "createdBy": (pr.get("createdBy") or {}).get("uniqueName") if isinstance(pr.get("createdBy"), dict) else None,
            "creationDate": pr.get("creationDate"),
            "closedDate": pr.get("closedDate"),
            "sourceRefName": pr.get("sourceRefName"),
            "targetRefName": pr.get("targetRefName"),
            "lastMergeCommit": (pr.get("lastMergeCommit") or {}).get("commitId") if isinstance(pr.get("lastMergeCommit"), dict) else None,
            "labels": labels,
        },
        "debug": {
            "associated_prs_for_commit": [
                {
                    "pullRequestId": x.get("pullRequestId"),
                    "status": x.get("status"),
                    "title": x.get("title"),
                    "lastMergeCommit": (x.get("lastMergeCommit") or {}).get("commitId") if isinstance(x.get("lastMergeCommit"), dict) else None,
                }
                for x in pr_summaries
            ],
        },
    }

    if args.write_snowflake:
        if not sf_config_path:
            print("ERROR: --sf-config is required when --write-snowflake is used", file=sys.stderr)
            return 2
        if not sf_env:
            print("ERROR: --env is required when --write-snowflake is used", file=sys.stderr)
            return 2
        if not pipeline_run_id:
            print("ERROR: --pipeline-run-id is required when --write-snowflake is used", file=sys.stderr)
            return 2

        cfg_path = Path(sf_config_path)
        if not cfg_path.exists():
            print(f"ERROR: Snowflake config file not found: {cfg_path}", file=sys.stderr)
            return 2

        release_type, asset_names = _extract_release_metadata(labels)
        is_release, missing_fields = _has_required_release_fields(
            title=pr.get("title"),
            description=pr.get("description"),
            release_type=release_type,
            asset_names=asset_names,
        )
        if not is_release:
            payload["snowflake"] = {
                "written": False,
                "reason": "missing_required_release_fields",
                "missing_fields": missing_fields,
                "pipeline_run_id": pipeline_run_id,
                "environment": sf_env,
            }
            print(json.dumps(payload, indent=2 if args.pretty else None))
            return 0
        sf_cfg = _load_sf_config(str(cfg_path), sf_env)
        _upsert_release_row(
            sf_config=sf_cfg,
            table_name=args.releases_table,
            pipeline_run_id=pipeline_run_id,
            environment=sf_env,
            release_title=pr.get("title"),
            release_description=pr.get("description"),
            release_type=release_type,
            asset_names=asset_names,
        )
        payload["snowflake"] = {
            "written": True,
            "table": args.releases_table,
            "pipeline_run_id": pipeline_run_id,
            "environment": sf_env,
            "release_type": release_type,
            "asset_names": asset_names,
        }

    print(json.dumps(payload, indent=2 if args.pretty else None))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        raise
