
import unittest

from traffic_utils.reporting import (
    validate_data,
    calculate_kpis
)


class TestReporting(unittest.TestCase):

    def setUp(self):
        self.records = [
            {"road": "R1", "speed": 20, "vehicles": 40},
            {"road": "R1", "speed": 30, "vehicles": 20},
            {"road": "R2", "speed": 55, "vehicles": 15},
            {"road": "R3", "speed": -10, "vehicles": 30}
        ]

    def test_invalid_speed(self):
        self.assertEqual(
            len(validate_data(self.records)), 3
        )

    def test_empty_data(self):
        with self.assertRaises(ValueError):
            validate_data([])

    def test_negative_vehicles(self):
        with self.assertRaises(ValueError):
            validate_data([
                {"road": "R1", "speed": 20, "vehicles": -5}
            ])

    def test_average_speed(self):
        result = calculate_kpis(
            validate_data(self.records)
        )
        self.assertEqual(result["average_speed"], 35)

    def test_total_vehicles(self):
        result = calculate_kpis(
            validate_data(self.records)
        )
        self.assertEqual(result["total_vehicles"], 75)

    def test_congestion(self):
        result = calculate_kpis(
            validate_data(self.records)
        )
        self.assertEqual(result["congested_roads"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
