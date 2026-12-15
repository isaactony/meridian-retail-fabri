"""Load selected functions and constants out of a Fabric notebook so tests can run them locally.

The test runs the exact code that is in fabric/<name>.Notebook/notebook-content.py, the same file
the CD pipeline deploys. Only the requested top-level definitions are executed, so cells that
read lakehouse tables or write to them never run.
"""
import ast
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from validate_fabric_items import notebook_code  # noqa: E402


def load(notebook_dir, names, namespace):
    """Exec the top-level defs/assignments called `names` from the notebook into `namespace`."""
    with open(os.path.join(notebook_dir, "notebook-content.py"), encoding="utf-8") as f:
        cells = notebook_code(f.read())
    wanted, found = set(names), set()
    for cell in cells:
        tree = ast.parse("\n".join(cell))
        for node in tree.body:
            targets = []
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
                targets = [node.name]
            elif isinstance(node, ast.Assign):
                for t in node.targets:
                    targets += [e.id for e in getattr(t, "elts", [t]) if isinstance(e, ast.Name)]
            if wanted & set(targets):
                exec(compile(ast.Module(body=[node], type_ignores=[]), notebook_dir, "exec"), namespace)
                found |= wanted & set(targets)
    missing = wanted - found
    if missing:
        raise LookupError(f"not found in {notebook_dir}: {sorted(missing)}")
    return namespace
