"""CI check: is everything under fabric/ safe and well-formed to deploy?

Runs on every pull request. Exits with code 1 and a list of problems if any check fails.

Checks
  1. every item folder is <name>.<Type> and has a .platform whose type and name match the folder
  2. every JSON file parses
  3. every notebook's Python compiles (Fabric magics and shell lines are skipped)
  4. notebooks only point at lakehouses in the Dev workspace (Test and Prod are bound by the deployment pipeline)
  5. no secrets, and no redacted placeholders in items that deploy
"""
import json
import os
import re
import sys

DEV_WORKSPACE = "770fb0e0-c8b3-485a-b29a-0811485772df"
DEPLOYABLE = {"Notebook", "DataPipeline", "VariableLibrary"}
SECRET_PATTERNS = {
    "GitHub token": re.compile(r"\b(ghp|gho|ghs|github_pat)_[A-Za-z0-9_]{20,}"),
    "Azure storage key": re.compile(r"AccountKey=[A-Za-z0-9+/=]{20,}"),
    "client secret": re.compile(r"(?i)client_secret\s*[=:]\s*['\"][^'\"]{8,}"),
    "bearer token": re.compile(r"(?i)bearer\s+eyJ[A-Za-z0-9._-]{20,}"),
}


def notebook_code(text):
    """Turn notebook-content.py into plain Python: keep CELL blocks, drop magics."""
    cells, current, keep = [], [], False
    for line in text.splitlines():
        if line.startswith("# CELL ****") or line.startswith("# PARAMETERS CELL ****"):
            if current:
                cells.append(current)
            current, keep = [], True
            continue
        if line.startswith("# MARKDOWN ****") or line.startswith("# METADATA ****"):
            if current:
                cells.append(current)
            current, keep = [], False
            continue
        if keep:
            stripped = line.lstrip()
            current.append("" if stripped.startswith(("%", "!")) else line)
    if current and keep:
        cells.append(current)
    return cells


def check(root="fabric"):
    problems = []
    for folder in sorted(os.listdir(root)):
        path = os.path.join(root, folder)
        if not os.path.isdir(path):
            continue
        if "." not in folder:
            problems.append(f"{folder}: folder name must be <name>.<Type>")
            continue
        name, item_type = folder.rsplit(".", 1)
        platform = os.path.join(path, ".platform")
        if not os.path.exists(platform):
            problems.append(f"{folder}: missing .platform")
            continue
        try:
            meta = json.load(open(platform))["metadata"]
            if meta["type"] != item_type or meta["displayName"] != name:
                problems.append(f"{folder}: .platform says {meta['displayName']}.{meta['type']}")
        except Exception as e:
            problems.append(f"{folder}/.platform: {e}")

        for dirpath, _, files in os.walk(path):
            for fn in files:
                full = os.path.join(dirpath, fn)
                rel = os.path.relpath(full, root)
                text = open(full, encoding="utf-8", errors="replace").read()
                if fn.endswith(".json") or fn == ".platform":
                    try:
                        json.loads(text)
                    except ValueError as e:
                        problems.append(f"{rel}: invalid JSON ({e})")
                for label, pattern in SECRET_PATTERNS.items():
                    if pattern.search(text):
                        problems.append(f"{rel}: looks like a {label}")
                if item_type in DEPLOYABLE and "redacted@example.com" in text:
                    problems.append(f"{rel}: contains a redacted placeholder and would overwrite real values")

                if item_type == "Notebook" and fn == "notebook-content.py":
                    for i, cell in enumerate(notebook_code(text), 1):
                        try:
                            compile("\n".join(cell), f"{rel} cell {i}", "exec")
                        except SyntaxError as e:
                            problems.append(f"{rel} cell {i}, line {e.lineno}: {e.msg}")
                    for ws in re.findall(r'"default_lakehouse_workspace_id":\s*"([0-9a-f-]+)"', text):
                        if ws != DEV_WORKSPACE:
                            problems.append(f"{rel}: default lakehouse is in workspace {ws}, not Dev")
    return problems


if __name__ == "__main__":
    root = sys.argv[1] if len(sys.argv) > 1 else "fabric"
    found = check(root)
    count = len([f for f in os.listdir(root) if os.path.isdir(os.path.join(root, f))])
    if found:
        print(f"{len(found)} problem(s) in {root}/:")
        print("\n".join(f"  - {p}" for p in found))
        sys.exit(1)
    print(f"All {count} Fabric items in {root}/ passed validation.")
