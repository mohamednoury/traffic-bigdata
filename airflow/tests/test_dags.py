
import unittest

from airflow.models import DagBag


class TestTrafficDAGs(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder="/opt/airflow/dags",
            include_examples=False
        )

    def test_no_import_errors(self):
        self.assertEqual(self.dagbag.import_errors, {})

    def test_daily_report_exists(self):
        self.assertIsNotNone(
            self.dagbag.get_dag("traffic_daily_report")
        )

    def test_model_retraining_exists(self):
        self.assertIsNotNone(
            self.dagbag.get_dag("traffic_model_retraining")
        )

    def test_daily_report_schedule(self):
        dag = self.dagbag.get_dag("traffic_daily_report")
        self.assertEqual(dag.schedule_interval, "@daily")

    def test_retraining_schedule(self):
        dag = self.dagbag.get_dag("traffic_model_retraining")
        self.assertEqual(dag.schedule_interval, "@weekly")

    def test_daily_report_tasks(self):
        dag = self.dagbag.get_dag("traffic_daily_report")

        expected = {
            "collect_daily_data",
            "validate_data",
            "calculate_traffic_kpis",
            "generate_report",
            "save_report"
        }

        self.assertEqual(set(dag.task_ids), expected)

    def test_retraining_tasks(self):
        dag = self.dagbag.get_dag("traffic_model_retraining")

        expected = {
            "load_gold_data",
            "preprocess_data",
            "train_model",
            "evaluate_model",
            "save_model"
        }

        self.assertEqual(set(dag.task_ids), expected)

    def test_daily_report_dependencies(self):
        dag = self.dagbag.get_dag("traffic_daily_report")

        chain = [
            "collect_daily_data",
            "validate_data",
            "calculate_traffic_kpis",
            "generate_report",
            "save_report"
        ]

        for current, following in zip(chain, chain[1:]):
            self.assertEqual(
                dag.get_task(current).downstream_task_ids,
                {following}
            )

    def test_retraining_dependencies(self):
        dag = self.dagbag.get_dag("traffic_model_retraining")

        chain = [
            "load_gold_data",
            "preprocess_data",
            "train_model",
            "evaluate_model",
            "save_model"
        ]

        for current, following in zip(chain, chain[1:]):
            self.assertEqual(
                dag.get_task(current).downstream_task_ids,
                {following}
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
