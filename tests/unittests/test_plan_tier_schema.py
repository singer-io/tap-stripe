"""Regression coverage for expanded Stripe plan tiers."""

import unittest

from singer import Transformer, resolve_schema_references

from tap_stripe import load_schemas, load_shared_schema_refs


class TestPlanTierSchema(unittest.TestCase):
    def test_expanded_plan_tiers_remain_objects(self):
        plans = load_schemas()["plans"]["schema"]
        schema = resolve_schema_references(plans, load_shared_schema_refs())
        tiers = [{"flat_amount": 0, "unit_amount": 125, "up_to": None},
                 "legacy tier", None]

        with Transformer() as transformer:
            record = transformer.transform({"id": "plan_test", "tiers": tiers}, schema)

        self.assertEqual(record["tiers"], tiers)
