from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
from stripe.stripe_object import StripeObject

from tap_stripe import Context, load_schemas, sync_stream


@pytest.mark.parametrize(("stream", "field"), [("customers", "subscriptions"), ("subscriptions", "items")])
def test_sync_stream_accepts_null_relationship(monkeypatch, stream, field):
    entry = {
        "metadata": [{"breadcrumb": [field], "metadata": {"selected": True}}],
        "schema": load_schemas()[stream]["schema"],
    }
    monkeypatch.setattr(Context, "get_catalog_entry", lambda _: entry)
    monkeypatch.setattr(Context, "is_selected", lambda _: False)
    monkeypatch.setattr(Context, "config", {"start_date": "2026-01-01T00:00:00Z"})
    monkeypatch.setattr(Context, "state", {})
    monkeypatch.setattr(Context, "new_counts", {stream: 0})
    now = datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc)
    monkeypatch.setattr("tap_stripe.utils.now", lambda: now)
    record = StripeObject.construct_from(
        {"id": "record_1", "created": 1767225601, field: None},
        None,
    )
    monkeypatch.setattr("tap_stripe.paginate", Mock(return_value=iter([record])))
    write_record = Mock()
    monkeypatch.setattr("tap_stripe.singer.write_record", write_record)
    monkeypatch.setattr("tap_stripe.singer.write_state", Mock())

    sync_stream(stream)

    write_record.assert_called_once()
    assert write_record.call_args.args[1][field] is None
    assert Context.new_counts[stream] == 1
