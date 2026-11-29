"""Read the DAG's task order without importing Airflow (so unit tests run anywhere).
CI also runs `airflow dags test` end to end."""
import ast
from pathlib import Path

from elt import config


def dag_tasks(path: Path | None = None) -> list[str]:
    path = path or config.ROOT / "dags" / "travel_search_elt.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            for kw in node.value.keywords:
                if kw.arg == "task_id":
                    names[node.targets[0].id] = kw.value.value
    chain = next(n for n in ast.walk(tree) if isinstance(n, ast.Expr) and isinstance(n.value, ast.BinOp))
    order = []

    def walk(n):
        if isinstance(n, ast.BinOp):
            walk(n.left)
            walk(n.right)
        elif isinstance(n, ast.Name):
            order.append(names[n.id])
    walk(chain.value)
    return order
