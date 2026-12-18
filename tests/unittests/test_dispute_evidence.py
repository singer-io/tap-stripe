"""Regression coverage for dispute evidence serialization."""

import unittest

from singer import Transformer

from tap_stripe import load_schemas


class TestDisputeEvidence(unittest.TestCase):
    def test_evidence_keeps_its_original_type(self):
        """Keep object evidence structured and accept legacy strings and null."""
        schema = load_schemas()["disputes"]["schema"]

        for evidence in ({"refund_policy": None}, "legacy evidence", None):
            with self.subTest(evidence=evidence), Transformer() as transformer:
                record = transformer.transform({"evidence": evidence}, schema)
                self.assertEqual(record["evidence"], evidence)
