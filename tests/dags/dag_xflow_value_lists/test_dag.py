import ast
from pathlib import Path


def test_dag_only_schedules_sync():
    dag_file = Path(__file__).resolve().parents[3] / "dags" / "dag_xflow_value_lists" / "dag_xflow_value_lists.py"
    tree = ast.parse(dag_file.read_text(encoding="utf-8"))
    operators = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "PythonOperator"
    ]
    assert len(operators) == 1
    arguments = {keyword.arg: keyword.value for keyword in operators[0].keywords}
    assert isinstance(arguments["task_id"], ast.Constant)
    assert arguments["task_id"].value == "sync_value_lists"
    assert isinstance(arguments["python_callable"], ast.Name)
    assert arguments["python_callable"].id == "run_sync"
