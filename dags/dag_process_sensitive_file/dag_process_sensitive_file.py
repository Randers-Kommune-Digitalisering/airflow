import io
import os
import redis
from datetime import datetime
from airflow.decorators import dag, task

REDIS_TTL_SECONDS = 180


@dag(
    dag_id="process_sensitive_file",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def process_sensitive_file_dag():

    @task
    def transform_file(**context):
        run_id = context["run_id"]
        r = redis.from_url(os.environ["AIRFLOW__CELERY__BROKER_URL"], db=1)

        # 1. Fetch & immediately wipe the user's uploaded file from Redis RAM
        pipe = r.pipeline()
        pipe.getdel(f"input:{run_id}")
        pipe.getdel(f"input_name:{run_id}")
        input_bytes, input_name_bytes = pipe.execute()

        if not input_bytes:
            raise ValueError(f"Input file for run_id={run_id} missing or expired in Redis.")

        original_filename = input_name_bytes.decode("utf-8") if input_name_bytes else "input.csv"

        # ------------------------------------------------------------------
        # 2. YOUR PROCESSING LOGIC HERE (strictly in memory via BytesIO)
        # ------------------------------------------------------------------
        input_text = input_bytes.decode("utf-8")
        output_buf = io.BytesIO()
        output_buf.write(b"processed_row\n")
        for line in input_text.splitlines():
            output_buf.write(f"PROCESSED: {line}\n".encode("utf-8"))

        output_filename = f"processed_{original_filename}"
        output_mimetype = "text/csv"

        # 3. Store generated output in Redis RAM for the plugin to download
        out_pipe = r.pipeline()
        out_pipe.setex(f"output:{run_id}", REDIS_TTL_SECONDS, output_buf.getvalue())
        out_pipe.setex(f"output_name:{run_id}", REDIS_TTL_SECONDS, output_filename)
        out_pipe.setex(f"output_mime:{run_id}", REDIS_TTL_SECONDS, output_mimetype)
        out_pipe.execute()

    transform_file()


process_sensitive_file_dag()
