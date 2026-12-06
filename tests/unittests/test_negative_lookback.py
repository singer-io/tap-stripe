from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from tap_stripe import Context, sync_stream


@pytest.mark.parametrize("lookback", [-60, "-60"])
def test_negative_lookback_cannot_skip_balance_transactions(monkeypatch, lookback):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    bookmark = int(start.timestamp())
    state = {"bookmarks": {"balance_transactions": {"created": bookmark}}}
    monkeypatch.setattr(Context, "config", {"start_date": start.isoformat(), "lookback_window": lookback})
    monkeypatch.setattr(Context, "state", state)
    monkeypatch.setattr(Context, "get_catalog_entry", lambda stream: {"metadata": []})
    monkeypatch.setattr("tap_stripe.utils.now", lambda: now)
    paginate = Mock(return_value=iter(()))
    write_state = Mock()
    monkeypatch.setattr("tap_stripe.paginate", paginate)
    monkeypatch.setattr("tap_stripe.singer.write_state", write_state)

    with pytest.raises(ValueError, match="lookback_window.*non-negative"):
        sync_stream("balance_transactions")

    paginate.assert_not_called()
    write_state.assert_not_called()
    assert state["bookmarks"]["balance_transactions"]["created"] == bookmark
