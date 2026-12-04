from pathlib import Path
from airflow.models.dag import DAG


def dag_policy(dag: DAG):
    """
    Automatically attaches Markdown documentation to any DAG that doesn't 
    already define `doc_md` explicitly.
    """
    if dag.doc_md:
        return

    if dag.fileloc:
        dag_file = Path(dag.fileloc)
        names = [dag_file.stem, dag_file.stem.removeprefix("dag_")]
        dirs = [dag_file.parent, dag_file.parent.parent / "docs"]

        for doc_dir in dirs:
            for name in names:
                doc_file = doc_dir / f"{name}.md"
                if doc_file.is_file():
                    dag.doc_md = doc_file.read_text(encoding="utf-8")
                    return

    dag.doc_md = f"*No documentation found for `{dag.dag_id}`.*"
