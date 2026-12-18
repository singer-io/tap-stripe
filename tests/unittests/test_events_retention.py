import unittest
from datetime import timedelta
from unittest import mock

from tap_stripe import Context, dt_to_epoch, sync_stream, utils


class TestEventsRetention(unittest.TestCase):
    def test_lookback_does_not_request_events_before_retention_cutoff(self):
        now = utils.strptime_with_tz("2022-05-01T00:00:00+00:00")
        cutoff = dt_to_epoch(now - timedelta(days=30))
        config = {"start_date": "2022-01-01T00:00:00Z", "lookback_window": 600}
        for bookmark in (cutoff - 1, cutoff + 300):
            with (
                self.subTest(bookmark=bookmark),
                mock.patch.object(Context, "config", config),
                mock.patch.object(Context, "state", {}),
                mock.patch.object(Context, "window_size", 30),
                mock.patch.object(Context, "get_catalog_entry", return_value={"metadata": []}),
                mock.patch("tap_stripe.get_bookmark_for_stream", return_value=bookmark),
                mock.patch("tap_stripe.utils.now", return_value=now),
                mock.patch("tap_stripe.paginate", return_value=[]) as paginate,
                mock.patch("tap_stripe.singer.write_state"),
            ):
                sync_stream("events")
                self.assertEqual(paginate.call_args_list[0].args[2], cutoff)
