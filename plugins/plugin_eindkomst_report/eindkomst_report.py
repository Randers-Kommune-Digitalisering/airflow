import io
import os
import re
import redis
from flask import Blueprint, abort, jsonify, request, send_file, send_from_directory
from flask_appbuilder import BaseView, expose
from flask_login import current_user

from airflow.api.common.trigger_dag import trigger_dag
from airflow.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.models import DagRun
from airflow.plugins_manager import AirflowPlugin
from airflow.security import permissions
from airflow.utils import timezone
from airflow.utils.session import provide_session
from airflow.www.auth import has_access
from airflow.www.extensions.init_auth_manager import get_auth_manager

DAG_ID = "eindkomst_income_report"
REDIS_TTL_SECONDS = 180

bp = Blueprint(
    "file_processor",
    __name__,
    template_folder=".",
)


@bp.route("/eindkomst-report-assets/<name>")
def report_asset(name):
    if name not in ("eindkomst_report.css", "eindkomst_report.js"):
        abort(404)
    return send_from_directory(os.path.dirname(__file__), name)


def get_redis_client():
    broker_url = os.environ["AIRFLOW__CELERY__BROKER_URL"]
    return redis.from_url(broker_url, db=1)


def get_current_user_id():
    if current_user.id is None:
        abort(403, description="A user ID is required.")
    return str(current_user.id)


def require_dag_trigger_access():
    if not current_user.is_authenticated:
        abort(403, description="DAG trigger access is required.")

    dag = DagDetails(id=DAG_ID)
    auth_manager = get_auth_manager()
    can_edit_dag = auth_manager.is_authorized_dag(method="PUT", details=dag)
    can_create_run = auth_manager.is_authorized_dag(
        method="POST", access_entity=DagAccessEntity.RUN, details=dag
    )
    if not (can_edit_dag and can_create_run):
        abort(403, description="DAG trigger access is required.")


class EindkomstReportView(BaseView):

    default_view = "index"
    route_base = "/eindkomst_report"

    @expose("/", methods=["GET", "POST"])
    @has_access([(permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE)])
    def index(self):
        require_dag_trigger_access()
        if request.method == "POST":
            if "file" not in request.files or not request.files["file"].filename:
                abort(400, description="No file selected.")

            start_month = request.form.get("start_month", "")
            end_month = request.form.get("end_month", "")
            month_pattern = r"[0-9]{4}-(?:0[1-9]|1[0-2])"
            if not re.fullmatch(month_pattern, start_month) or not re.fullmatch(month_pattern, end_month):
                abort(400, description="Start and end months must be in YYYY-MM format.")
            if start_month > end_month:
                abort(400, description="Start month must not be after end month.")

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
                conf={
                    "owner_user_id": get_current_user_id(),
                    "start_month": start_month.replace("-", ""),
                    "end_month": end_month.replace("-", ""),
                },
                execution_date=timezone.utcnow(),
            )

            return jsonify({"run_id": run_id})

        return self.render_template("eindkomst_report.html")

    @expose("/status/<run_id>", methods=["GET"])
    @has_access([(permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE)])
    @provide_session
    def status(self, run_id, session=None):
        require_dag_trigger_access()
        dag_run = (
            session.query(DagRun)
            .filter(DagRun.dag_id == DAG_ID, DagRun.run_id == run_id)
            .first()
        )
        if not dag_run:
            return jsonify({"state": "unknown"})

        if (dag_run.conf or {}).get("owner_user_id") != get_current_user_id():
            abort(403, description="Unauthorized.")

        if dag_run.state == "success":
            expires_in = get_redis_client().ttl(f"output:{run_id}")
            if expires_in == -2:
                expires_in = 0
            elif expires_in < 0:
                abort(500, description="Generated file has no expiration.")
            return jsonify({"state": dag_run.state, "expires_in": expires_in})

        return jsonify({"state": dag_run.state})

    @expose("/download/<run_id>", methods=["GET"])
    @has_access([(permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE)])
    @provide_session
    def download(self, run_id, session=None):
        require_dag_trigger_access()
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

    name = "eindkomst_report"

    flask_blueprints = [bp]

    appbuilder_views = [{
        "name": "eIndkomst Report",
        "category": "Self-Service",
        "view": EindkomstReportView(),
    }]
