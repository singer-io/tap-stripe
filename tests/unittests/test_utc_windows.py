from datetime import datetime, timedelta, timezone

import pytest

from tap_stripe import dt_to_epoch, epoch_to_dt


@pytest.mark.parametrize(
    "start",
    [
        datetime(2026, 3, 7, 17, tzinfo=timezone.utc),
        datetime(2026, 10, 31, 16, tzinfo=timezone.utc),
    ],
)
def test_date_windows_use_utc(start):
    window_start = epoch_to_dt(dt_to_epoch(start))
    assert window_start == start
    assert dt_to_epoch(window_start + timedelta(days=1)) == dt_to_epoch(start) + 86400

    window_end = epoch_to_dt(dt_to_epoch(start) + 86400)
    assert dt_to_epoch(window_end - timedelta(days=30)) == dt_to_epoch(window_end) - 30 * 86400
