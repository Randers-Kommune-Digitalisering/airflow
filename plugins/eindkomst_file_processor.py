import io
import os
import redis
from flask import Blueprint, abort, jsonify, request, send_file
from flask_appbuilder import BaseView, expose
from flask_login import current_user

from airflow.api.common.trigger_dag import trigger_dag
from airflow.models import DagRun
from airflow.plugins_manager import AirflowPlugin
from airflow.security import permissions
from airflow.utils import timezone
from airflow.utils.session import provide_session
from airflow.www.auth import has_access

DAG_ID = "process_sensitive_file"
REDIS_TTL_SECONDS = 180

# Registers plugins/templates as a Jinja template folder
bp = Blueprint(
    "file_processor",
    __name__,
    template_folder="templates",
)


def get_redis_client():
    broker_url = os.environ["AIRFLOW__CELERY__BROKER_URL"]
    return redis.from_url(broker_url, db=1)


def get_current_user_id():
    # Handles both local RBAC=False and production Keycloak OIDC
    return str(getattr(current_user, "id", None) or "local_dev_user")


class FileProcessorView(BaseView):

    default_view = "index"
    route_base = "/file-processor"

    @expose("/", methods=["GET", "POST"])
    @has_access([(permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE)])
    def index(self):
        if request.method == "POST":
            if "file" not in request.files or not request.files["file"].filename:
                abort(400, description="No file selected.")

            uploaded_file = request.files["file"]
            file_bytes = uploaded_file.read()
            run_id = f"manual_{timezone.utcnow().strftime('%Y%m%dT%H%M%S_%f')}"

            # Store uploaded bytes & original filename in RAM-only Redis
            r = get_redis_client()
            pipe = r.pipeline()
            pipe.setex(f"input:{run_id}", REDIS_TTL_SECONDS, file_bytes)
            pipe.setex(f"input_name:{run_id}", REDIS_TTL_SECONDS, uploaded_file.filename)
            pipe.execute()

            # Trigger the DAG
            trigger_dag(
                dag_id=DAG_ID,
                run_id=run_id,
                conf={"owner_user_id": get_current_user_id()},
                execution_date=timezone.utcnow(),
            )

            return jsonify({"run_id": run_id})

        return self.render_template("file_processor/upload.html")

    @expose("/status/<run_id>", methods=["GET"])
    @has_access([(permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE)])
    @provide_session
    def status(self, run_id, session=None):
        dag_run = (
            session.query(DagRun)
            .filter(DagRun.dag_id == DAG_ID, DagRun.run_id == run_id)
            .first()
        )
        if not dag_run:
            return jsonify({"state": "unknown"})

        if (dag_run.conf or {}).get("owner_user_id") != get_current_user_id():
            abort(403, description="Unauthorized.")

        return jsonify({"state": dag_run.state})

    @expose("/download/<run_id>", methods=["GET"])
    @has_access([(permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE)])
    @provide_session
    def download(self, run_id, session=None):
        dag_run = (
            session.query(DagRun)
            .filter(DagRun.dag_id == DAG_ID, DagRun.run_id == run_id)
            .first()
        )
        if not dag_run or (dag_run.conf or {}).get("owner_user_id") != get_current_user_id():
            abort(403, description="Unauthorized to access this file.")

        # Atomically fetch and delete the generated file from Redis RAM
        r = get_redis_client()
        pipe = r.pipeline()
        pipe.getdel(f"output:{run_id}")
        pipe.getdel(f"output_name:{run_id}")
        pipe.getdel(f"output_mime:{run_id}")
        file_bytes, filename_bytes, mime_bytes = pipe.execute()

        if not file_bytes:
            abort(404, description="Generated file expired or was already downloaded.")

        download_name = filename_bytes.decode("utf-8") if filename_bytes else f"processed_{run_id}.csv"
        mimetype = mime_bytes.decode("utf-8") if mime_bytes else "application/octet-stream"

        return send_file(
            io.BytesIO(file_bytes),
            as_attachment=True,
            download_name=download_name,
            mimetype=mimetype,
        )


class FileProcessorPlugin(AirflowPlugin):

    name = "file_processor"

    flask_blueprints = [bp]

    appbuilder_views = [{
        "name": "File Processor",
        "category": "Tools",
        "view": FileProcessorView(),
    }]
