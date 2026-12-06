"""Regression coverage for payout transaction checkpoint replay."""

from datetime import timedelta
from unittest import mock

import pytest
import stripe

from tap_stripe import Context, dt_to_epoch, sync_event_updates, utils


@pytest.mark.parametrize(("reconciliation_status", "expected"), [
    ("completed", ["po_first", "po_second"]),
    ("in_progress", ["po_first", "po_second", "po_first", "po_second", "po_first"]),
])
def test_payout_replay_preserves_new_events_and_unreconciled_payouts(
    reconciliation_status, expected
):
    now = utils.strptime_with_tz("2022-05-01T00:00:00+00:00")
    created = dt_to_epoch(now - timedelta(days=1))

    def payout_event(identifier):
        return stripe.Event.construct_from({
            "id": f"evt_{identifier}",
            "type": "payout.updated",
            "created": created,
            "data": {"object": {
                "id": f"po_{identifier}",
                "object": "payout",
                "automatic": True,
                "reconciliation_status": reconciliation_status,
            }},
        }, None)

    events = [payout_event("first")]

    def list_events(**parameters):
        matching = events if parameters["created[gte]"] <= created < parameters["created[lt]"] else []
        page = mock.MagicMock()
        page.__len__.return_value = len(matching)
        page.auto_paging_iter.return_value = iter(matching)
        return page

    with (
        mock.patch.object(Context, "config", {"start_date": "2022-04-29T00:00:00Z"}),
        mock.patch.object(Context, "state", {}),
        mock.patch.object(Context, "event_update_window_size", 7),
        mock.patch.object(Context, "is_selected", return_value=True),
        mock.patch.object(Context, "get_catalog_entry", return_value={"metadata": [], "schema": {}}),
        mock.patch("tap_stripe.utils.now", return_value=now),
        mock.patch("stripe.Event.list", side_effect=list_events),
        mock.patch("tap_stripe.singer.write_state"),
        mock.patch("tap_stripe.sync_sub_stream") as sync_child,
    ):
        sync_event_updates("payout_transactions", True)
        events.insert(0, payout_event("second"))
        sync_event_updates("payout_transactions", True)
        sync_event_updates("payout_transactions", True)

    assert [call.args[1].id for call in sync_child.call_args_list] == expected
