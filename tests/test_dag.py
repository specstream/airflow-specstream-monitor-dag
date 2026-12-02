"""DAG checks. They run where Airflow is installed (the official image); with SPECSTREAM_TEST_POSTGRES set to a
Postgres URI they also run the whole DAG once against the stand-in API and read the tables back."""

import os
import subprocess
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
DAGS = HERE.parent / "dags"
sys.path[:0] = [str(HERE), str(DAGS)]

try:
    import airflow  # noqa: F401
except ImportError:
    airflow = None


@unittest.skipIf(airflow is None, "Airflow is not installed")
class DagTest(unittest.TestCase):
    def dag(self):
        from airflow.models import DagBag

        bag = DagBag(dag_folder=str(DAGS))
        self.assertEqual(bag.import_errors, {})
        return bag.get_dag("specstream_monitors")

    def test_dag_loads(self):
        dag = self.dag()
        self.assertEqual(sorted(dag.task_ids), ["create_tables", "export_to_s3", "list_pages", "load_list_rows",
                                                "load_monitor_tiers", "load_searches"])
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.task_dict["load_list_rows"].upstream_task_ids, {"create_tables", "list_pages"})

    @unittest.skipUnless(os.environ.get("SPECSTREAM_TEST_POSTGRES"), "set SPECSTREAM_TEST_POSTGRES to run the DAG end to end")
    def test_dag_runs_end_to_end(self):
        from mock_lists import ListsMock

        if int(airflow.__version__.split(".")[0]) >= 3:
            # Airflow 3 runs dag.test() from the serialized DAG.
            subprocess.run(["airflow", "dags", "reserialize"], env={**os.environ, "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS)},
                           check=True, capture_output=True)
        os.environ["AIRFLOW_CONN_SPECSTREAM_POSTGRES"] = os.environ["SPECSTREAM_TEST_POSTGRES"]
        os.environ["AIRFLOW_VAR_SPECSTREAM_LISTS"] = '["/data/carriers/new", "/data/form-d"]'
        os.environ["AIRFLOW_VAR_SPECSTREAM_QUERIES"] = '["fmcsa registration rules 2026", "nulls"]'
        os.environ["AIRFLOW_VAR_SPECSTREAM_API_KEY"] = "test-key"
        with ListsMock() as mock:
            os.environ["SPECSTREAM_API_BASE"] = mock.base
            import specstream_monitors_dag as module

            os.environ["AIRFLOW_VAR_SPECSTREAM_MAX_CENTS"] = "0"
            module.dag.test()
            os.environ["AIRFLOW_VAR_SPECSTREAM_MAX_CENTS"] = "100"
            module.dag.test()
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        db = PostgresHook(postgres_conn_id="specstream_postgres")
        self.assertEqual(db.get_first("SELECT count(*), count(DISTINCT monitor) FROM specstream_monitor_tiers"), (16, 8))
        self.assertEqual(db.get_first("SELECT count(*) FROM specstream_list_prices")[0], 2)
        self.assertEqual(db.get_first("SELECT count(*) FROM specstream_list_rows")[0], 6)
        self.assertEqual(db.get_first("SELECT row->>'Legal name' FROM specstream_list_rows WHERE row_id = 'r1' LIMIT 1")[0], "Carrier 1 LLC")
        self.assertEqual(db.get_first("SELECT count(*) FROM specstream_search_results WHERE published IS NULL AND q = 'nulls'")[0], 2)


if __name__ == "__main__":
    unittest.main()
