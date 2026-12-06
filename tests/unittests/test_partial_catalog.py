from datetime import datetime, timezone
from unittest.mock import Mock

from stripe import Event, ListObject

from tap_stripe import Context, sync, sync_event_updates


def test_sync_parent_when_child_is_omitted_from_catalog(monkeypatch):
    catalog = {
        "streams": [
            {
                "tap_stream_id": "invoices",
                "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}],
                "schema": {"type": "object"},
                "key_properties": ["id"],
            }
        ]
    }
    monkeypatch.setattr(Context, "catalog", catalog)
    monkeypatch.setattr(Context, "stream_map", {})
    monkeypatch.setattr(Context, "config", {"start_date": "2026-01-01T00:00:00Z"})
    monkeypatch.setattr(Context, "state", {})
    monkeypatch.setattr(Context, "new_counts", {})
    monkeypatch.setattr(Context, "updated_counts", {})
    monkeypatch.setattr("tap_stripe.utils.now", lambda: datetime(2026, 1, 2, tzinfo=timezone.utc))
    paginate = Mock(return_value=iter(()))
    monkeypatch.setattr("tap_stripe.paginate", paginate)
    write_schema = Mock()
    monkeypatch.setattr("tap_stripe.singer.write_schema", write_schema)
    monkeypatch.setattr("tap_stripe.singer.write_state", Mock())
    monkeypatch.setattr("tap_stripe.sync_event_updates", Mock())

    sync()

    write_schema.assert_called_once_with("invoices", {"type": "object"}, ["id"])
    paginate.assert_called_once()
    assert Context.state == {"bookmarks": {"invoices": {"date": int(datetime(2026, 1, 2, tzinfo=timezone.utc).timestamp())}}}


def test_sync_child_events_when_parent_is_omitted_from_catalog(monkeypatch):
    child = "invoice_line_items"
    catalog = {
        "streams": [
            {
                "tap_stream_id": child,
                "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}],
                "schema": {"type": "object"},
            }
        ]
    }
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    event = Event.construct_from(
        {
            "id": "evt_1",
            "type": "invoice.updated",
            "created": int(now.timestamp()) - 1,
            "data": {"object": {"object": "invoice", "id": "in_1"}},
        },
        None,
    )
    response = ListObject.construct_from({"data": [event], "has_more": False}, None)
    empty = ListObject.construct_from({"data": [], "has_more": False}, None)
    monkeypatch.setattr(Context, "catalog", catalog)
    monkeypatch.setattr(Context, "stream_map", {})
    monkeypatch.setattr(Context, "config", {"start_date": "2026-01-01T00:00:00Z"})
    monkeypatch.setattr(Context, "state", {})
    monkeypatch.setattr("tap_stripe.utils.now", lambda: now)
    monkeypatch.setattr(Event, "list", Mock(side_effect=[response, empty]))
    write_record = Mock()
    sync_child = Mock()
    monkeypatch.setattr("tap_stripe.singer.write_record", write_record)
    monkeypatch.setattr("tap_stripe.singer.write_state", Mock())
    monkeypatch.setattr("tap_stripe.sync_sub_stream", sync_child)

    sync_event_updates(child, is_sub_stream=True)

    sync_child.assert_called_once_with(child, event.data.object, updates=True)
    write_record.assert_not_called()
    assert Context.state["bookmarks"] == {
        f"{child}_events": {"updates_created": event.created},
    }
