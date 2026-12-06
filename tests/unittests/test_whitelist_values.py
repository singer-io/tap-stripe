import unittest

from tap_stripe import apply_whitelist


class TestWhitelistValues(unittest.TestCase):
    def test_nested_whitelist_retains_present_falsy_values(self):
        values = {"refunded": False, "amount": 0, "description": "", "metadata": {}, "tags": [], "name": None}
        whitelist = [["data", key] for key in values]
        record = {"id": "event_example", "data": {**values, "other": "exclude"}}

        self.assertEqual(apply_whitelist(record, whitelist), {"id": "event_example", "data": values})

    def test_nested_whitelist_ignores_missing_paths(self):
        record = {"id": "event_example", "data": {"object": "charge"}}
        whitelist = [["data", "missing"], ["data", "object", "description"]]

        self.assertEqual(apply_whitelist(record, whitelist), {"id": "event_example"})
