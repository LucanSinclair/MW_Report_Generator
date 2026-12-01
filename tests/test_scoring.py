import unittest

from scoring import _required_mean, _weighted_proportion_raw


class ScoringFormulaTests(unittest.TestCase):
    def test_weighted_damage_is_a_percentage_of_all_valid_points(self) -> None:
        raw = _weighted_proportion_raw(
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
            {1: 1.0, 2: 1.5, 3: 2.0},
        )
        self.assertEqual(raw, 10.0)

    def test_weighted_modification_is_sample_size_invariant(self) -> None:
        weights = {1: 0.5, 2: 1.0}
        self.assertEqual(_weighted_proportion_raw([0, 1], weights), 25.0)
        self.assertEqual(_weighted_proportion_raw([0, 0, 1, 1], weights), 25.0)

    def test_fixed_component_mean_requires_every_value(self) -> None:
        self.assertEqual(_required_mean([80.0, 60.0]), 70.0)
        self.assertIsNone(_required_mean([80.0, None]))


if __name__ == "__main__":
    unittest.main()
