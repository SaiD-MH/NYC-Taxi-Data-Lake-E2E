from datetime import date, timedelta
import psycopg


class ControlTablePkg:
    def __init__(
        self,
        conn_info: str = "postgresql://airflow:airflow@postgres:5432/airflow",
        table: str = "pipeline_control.run_log",
    ):
        self.conn_info = conn_info
        self.table = table

    def get_connection(self):
        print("DEBUG, Connection TESTING!!")
        print("connection STR , " , self.conn_info)
        return psycopg.connect(self.conn_info)

    def _add_month(self, d: date) -> date:
        return (d.replace(day=1) + timedelta(days=32)).replace(day=1)

    def next_loading_date(self, pipeline: str, first_month: date) -> date:
        """Last successful month + 1, or first_month if nothing has succeeded yet."""
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT max(loading_date) FROM {self.table} "
                    "WHERE pipeline_name = %s AND status = 'success'",
                    (pipeline,),
                )
                last = cur.fetchone()[0]
        return self._add_month(last) if last else first_month

    def handle_existing_started(self, pipeline: str, run_id: str, timeout_hours: float):
        """
        Look for another run still marked 'started' for this pipeline.
        - younger than timeout: raise (someone is genuinely running -> stop)
        - older than timeout: mark it failed (probably dead) and continue
        """
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE {self.table} SET status = 'failed', finished_time = now() "
                    "WHERE pipeline_name = %s AND status = 'started' AND run_id <> %s "
                    "AND started_time < now() - make_interval(secs => %s)",
                    (pipeline, run_id, timeout_hours * 3600),
                )
                cur.execute(
                    f"SELECT run_id FROM {self.table} "
                    "WHERE pipeline_name = %s AND status = 'started' AND run_id <> %s",
                    (pipeline, run_id),
                )
                running = cur.fetchone()
            conn.commit()

        if running:
            raise RuntimeError(f"{pipeline}: run {running[0]} is still in progress, stopping.")

    def start_run(self, run_id: str, pipeline: str, loading_date: date):
        """Upsert: first run inserts, a rerun with the same run_id overwrites the row."""
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    INSERT INTO {self.table} (run_id, pipeline_name, loading_date, status, started_time)
                    VALUES (%s, %s, %s, 'started', now())
                    ON CONFLICT (run_id) DO UPDATE SET
                        pipeline_name  = EXCLUDED.pipeline_name,
                        loading_date   = EXCLUDED.loading_date,
                        source_count   = NULL,
                        cleansed_count = NULL,
                        error_count    = NULL,
                        status         = 'started',
                        started_time   = now(),
                        finished_time  = NULL
                    """,
                    (run_id, pipeline, loading_date),
                )
            conn.commit()

    def update_counts(self, run_id: str, source=None, cleansed=None, error=None):
        print(f"Executing,run_id: {run_id} , source = {source} , cleasned= {cleansed} , error = {error}")
        """Only the counts that are passed get updated (None = leave as is)."""
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE {self.table} SET
                        source_count   = COALESCE(%s, source_count),
                        cleansed_count = COALESCE(%s, cleansed_count),
                        error_count    = COALESCE(%s, error_count)
                    WHERE run_id = %s
                    """,
                    (source, cleansed, error, run_id),
                )
            conn.commit()

    def finish_run(self, run_id: str, ok: bool) -> str:
        """
        Final status. A 'success' is downgraded to 'failed' if the
        reconciliation rule (source = cleansed + error) doesn't hold.
        """
        status = "success" if ok else "failed"
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                if ok:
                    cur.execute(
                        f"SELECT source_count, cleansed_count, error_count FROM {self.table} WHERE run_id = %s",
                        (run_id,),
                    )
                    row = cur.fetchone()
                    if row is None or None in row or row[0] != row[1] + row[2]:
                        status = "failed"
                cur.execute(
                    f"UPDATE {self.table} SET status = %s, finished_time = now() WHERE run_id = %s",
                    (status, run_id),
                )
            conn.commit()
        return status
