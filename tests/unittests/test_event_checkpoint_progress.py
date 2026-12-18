import unittest
from unittest import mock

import singer

from tap_stripe import Context, write_bookmark_for_event_updates


class TestEventCheckpointProgress(unittest.TestCase):
    def test_shared_window_does_not_rewind_either_stream(self):
        for parent, child in ((200, 100), (100, 200)):
            with self.subTest(parent=parent, child=child):
                state = {
                    "bookmarks": {
                        "invoices_events": {"updates_created": parent},
                        "invoice_line_items_events": {"updates_created": child},
                    },
                }
                with (
                    mock.patch.object(Context, "state", state),
                    mock.patch.object(Context, "is_selected", return_value=True),
                    mock.patch("tap_stripe.singer.write_state"),
                ):
                    write_bookmark_for_event_updates(False, "invoices", "invoice_line_items", 150)
                self.assertEqual(
                    singer.get_bookmark(state, "invoices_events", "updates_created"), max(parent, 150)
                )
                self.assertEqual(
                    singer.get_bookmark(state, "invoice_line_items_events", "updates_created"), max(child, 150)
                )
