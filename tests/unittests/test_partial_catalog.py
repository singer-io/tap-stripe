from datetime import datetime, timezone
from unittest.mock import Mock

from tap_stripe import Context, sync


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
