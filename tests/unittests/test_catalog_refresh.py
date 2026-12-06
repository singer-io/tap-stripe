from types import SimpleNamespace
from unittest.mock import Mock

from tap_stripe import Context, main


def test_main_uses_selection_from_each_run(monkeypatch):
    def args(selected):
        catalog = {
            "streams": [
                {
                    "tap_stream_id": "charges",
                    "metadata": [{"breadcrumb": [], "metadata": {"selected": selected}}],
                }
            ]
        }
        return SimpleNamespace(config={}, state={}, discover=False, catalog=Mock(to_dict=lambda: catalog))

    monkeypatch.setattr(Context, "catalog", {})
    monkeypatch.setattr(Context, "stream_map", {})
    monkeypatch.setattr("tap_stripe.configure_stripe_client", Mock())
    monkeypatch.setattr("tap_stripe.utils.parse_args", Mock(side_effect=[args(True), args(False)]))
    monkeypatch.setattr(Context, "print_counts", Mock())
    selections = []
    monkeypatch.setattr("tap_stripe.sync", lambda: selections.append(Context.is_selected("charges")))

    main()
    main()

    assert selections == [True, False]
