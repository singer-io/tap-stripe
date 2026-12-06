from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from tap_stripe import Context, sync_event_updates


@pytest.mark.parametrize("child_only", [False, True])
def test_expired_invoice_events_clear_legacy_date_bookmarks(monkeypatch, child_only):
    parent = "invoices"
    child = "invoice_line_items"
    stale = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp())
    streams = [child] if child_only else [parent, child]
    bookmarks = {stream: {"date": stale} for stream in (parent, child)}
    bookmarks.update({f"{stream}_events": {"updates_created": stale} for stream in (parent, child)})
    monkeypatch.setattr(Context, "state", {"bookmarks": bookmarks})
    monkeypatch.setattr(Context, "config", {"start_date": "2025-01-01T00:00:00Z"})
    monkeypatch.setattr(Context, "is_selected", lambda stream: stream in streams)
    monkeypatch.setattr("tap_stripe.utils.now", lambda: datetime(2026, 3, 1, tzinfo=timezone.utc))
    monkeypatch.setattr("tap_stripe.singer.write_state", Mock())

    with pytest.raises(Exception, match="older than 30 days"):
        sync_event_updates(child if child_only else parent, child_only)

    for stream in streams:
        assert bookmarks[stream] == {}
        assert f"{stream}_events" not in bookmarks
    if child_only:
        assert bookmarks[parent] == {"date": stale}
        assert bookmarks[f"{parent}_events"] == {"updates_created": stale}
