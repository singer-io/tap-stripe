import unittest
from datetime import timedelta
from unittest import mock

import singer
import stripe

from tap_stripe import Context, dt_to_epoch, sync_event_updates, utils


class TestEventDeletionCheckpoint(unittest.TestCase):
    def test_deleted_parent_advances_event_bookmark_without_syncing_children(self):
        now = utils.strptime_with_tz("2022-05-01T00:00:00+00:00")
        created = dt_to_epoch(now - timedelta(days=1))
        event = stripe.Event.construct_from({
            "type": "customer.subscription.deleted",
            "created": created,
            "data": {"object": {"id": "sub_test", "object": "subscription"}},
        }, None)
        response = mock.MagicMock()
        response.__len__.return_value = 1
        response.auto_paging_iter.return_value = iter([event])
        empty = mock.MagicMock()
        empty.auto_paging_iter.return_value = iter([])
        state = {}

        with (
            mock.patch.object(Context, "config", {"start_date": "2022-04-29T00:00:00Z"}),
            mock.patch.object(Context, "state", state),
            mock.patch.object(Context, "updated_counts", {"subscriptions": 0}),
            mock.patch.object(Context, "event_update_window_size", 7),
            mock.patch.object(Context, "is_selected", return_value=True),
            mock.patch.object(Context, "get_catalog_entry", return_value={"metadata": [], "schema": {}}),
            mock.patch("tap_stripe.utils.now", return_value=now),
            mock.patch("stripe.Event.list", side_effect=[response, empty]),
            mock.patch("tap_stripe.singer.write_record") as write_record,
            mock.patch("tap_stripe.singer.write_state"),
            mock.patch("tap_stripe.sync_sub_stream") as sync_child,
        ):
            sync_event_updates("subscriptions", False)

        write_record.assert_called_once()
        sync_child.assert_not_called()
        self.assertEqual(singer.get_bookmark(state, "subscriptions_events", "updates_created"), created)
