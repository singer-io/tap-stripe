import unittest
from unittest import mock

from tap_stripe import Context, sync_sub_stream


class TestChildRecordShapes(unittest.TestCase):
    def test_syncs_plain_dictionary_subscription_items(self):
        item = {"id": "si_example", "object": "subscription_item"}
        for items in (item, [item]):
            with (
                self.subTest(items=items),
                mock.patch.object(Context, "get_catalog_entry", return_value={"schema": {}, "metadata": []}),
                mock.patch.object(Context, "updated_counts", {"subscription_items": 0}),
                mock.patch("tap_stripe.singer.write_record") as write_record,
            ):
                sync_sub_stream("subscription_items", {"items": items}, updates=True)

                write_record.assert_called_once()
                self.assertEqual(write_record.call_args.args[:2], ("subscription_items", item))
