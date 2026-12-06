import unittest
from datetime import timedelta
from unittest import mock

from tap_stripe import Context, dt_to_epoch, sync_stream, utils


class TestChildWindowBoundary(unittest.TestCase):
    def test_child_only_sync_includes_parent_at_next_window_start(self):
        start = utils.strptime_with_tz("2022-02-01T00:00:00+00:00")
        boundary = dt_to_epoch(start + timedelta(days=1))
        parent = mock.Mock()
        parent.to_dict_recursive.return_value = {"id": "in_boundary", "created": boundary}

        def paginate(_sdk_object, _key, lower, upper, _stream, _options):
            if lower <= boundary < upper:
                yield parent

        with (
            mock.patch.object(Context, "config", {}),
            mock.patch.object(Context, "state", {}),
            mock.patch.object(Context, "window_size", 1),
            mock.patch.object(Context, "get_catalog_entry", return_value={"metadata": []}),
            mock.patch.object(Context, "is_selected", return_value=True),
            mock.patch("tap_stripe.get_bookmark_for_stream", return_value=dt_to_epoch(start)),
            mock.patch("tap_stripe.get_bookmark_for_sub_stream", return_value=dt_to_epoch(start)),
            mock.patch("tap_stripe.utils.now", return_value=start + timedelta(days=2)),
            mock.patch("tap_stripe.paginate", side_effect=paginate),
            mock.patch("tap_stripe.singer.write_state"),
            mock.patch("tap_stripe.sync_sub_stream") as sync_child,
        ):
            sync_stream("invoice_line_items", is_sub_stream=True)

        sync_child.assert_called_once_with("invoice_line_items", parent)
