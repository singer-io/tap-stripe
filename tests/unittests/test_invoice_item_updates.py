import unittest
from unittest import mock
import datetime
import stripe
from stripe.error import InvalidRequestError
from tap_stripe import Context, sync, sync_event_updates, sync_editable_invoice_items, \
    invoice_may_have_invoice_items, new_refreshed_invoice_items, \
    INVOICE_ITEM_EVENT_TYPES, INVOICE_ITEM_RESYNC_EVENT_TYPE

START_DATE = "2022-02-17T00:00:00Z"
START_DATE_EPOCH = 1645056000
ITEM_DATE = 1645142300  # 2022-02-17T23:58:20Z
NOW = datetime.datetime(2022, 2, 20, 8, 30, 50, tzinfo=datetime.timezone.utc)
NOW_EPOCH = int(NOW.timestamp())

INVOICE_ITEM_LINE = {"id": "il_1", "object": "line_item", "type": "invoiceitem", "invoice_item": "ii_1"}
SUBSCRIPTION_LINE = {"id": "il_2", "object": "line_item", "type": "subscription"}

CATALOG = {
    "streams": [{
        "tap_stream_id": "invoice_items",
        "schema": {
            "type": "object",
            "properties": {
                "id": {"type": ["null", "string"]},
                "invoice": {"type": ["null", "string"]},
                "date": {"type": ["null", "string"], "format": "date-time"},
                "updated": {"type": ["null", "string"], "format": "date-time"},
                "updated_by_event_type": {"type": ["null", "string"]},
                "metadata": {"type": ["null", "object"], "properties": {}}
            }
        },
        "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}],
        "key_properties": ["id"]
    }]
}


class MockList:
    """Stands for the list object returned by the `list` call of the SDK."""

    def __init__(self, items):
        self.items = items

    def __len__(self):
        return len(self.items)

    def auto_paging_iter(self):
        return iter(self.items)


def invoice_item(item_id, invoice=None, metadata=None):
    return stripe.InvoiceItem.construct_from(
        {"id": item_id, "object": "invoiceitem", "date": ITEM_DATE, "invoice": invoice,
         "metadata": metadata or {}},
        "test_secret")


def invoice(invoice_id, lines=None, has_more=False, status=None):
    values = {"id": invoice_id, "object": "invoice",
              "lines": {"object": "list", "data": lines or [], "has_more": has_more}}
    if status:
        values["status"] = status
    return stripe.Invoice.construct_from(values, "test_secret")


def event(event_id, event_type, created, data_object):
    return stripe.Event.construct_from(
        {"id": event_id, "object": "event", "type": event_type, "created": created,
         "data": {"object": data_object}},
        "test_secret")


def written_records(mock_write_record):
    """Returns the (stream, record) pairs passed to singer.write_record."""
    return [(call[0][0], call[0][1]) for call in mock_write_record.call_args_list]


def stored_fingerprints():
    return Context.state["bookmarks"]["invoice_items_events"]["item_fingerprints"]


def stored_handled_events():
    return Context.state["bookmarks"]["invoice_items_events"]["handled_invoice_events"]


class InvoiceItemUpdatesBase(unittest.TestCase):

    def setUp(self):
        Context.config = {"client_secret": "test_secret", "account_id": "test_account",
                          "start_date": START_DATE}
        Context.state = {}
        Context.catalog = CATALOG
        Context.stream_map = {}
        Context.new_counts = {"invoice_items": 0}
        Context.updated_counts = {"invoice_items": 0}

        for target in ("singer.utils.now", "singer.write_state"):
            patcher = mock.patch(target, return_value=NOW)
            patcher.start()
            self.addCleanup(patcher.stop)

    def tearDown(self):
        Context.catalog = {}
        Context.stream_map = {}
        Context.new_counts = {}
        Context.updated_counts = {}


@mock.patch("singer.write_record")
@mock.patch("stripe.Invoice.list")
@mock.patch("stripe.InvoiceItem.list")
class TestSyncEditableInvoiceItems(InvoiceItemUpdatesBase):
    """
    Verify that the invoice items that can still be edited are fetched, and written only when
    they are not the same as in the previous sync.
    """

    def test_first_sync_writes_and_stores_fingerprints(self, mock_item_list, mock_invoice_list,
                                                       mock_write_record):
        """
        Test that without fingerprints in the state the pending invoice items are written as
        updates and that their fingerprints are stored.
        """
        mock_item_list.return_value = MockList([invoice_item("ii_1", metadata={"test_value": "bob"})])
        mock_invoice_list.return_value = MockList([])

        refreshed = sync_editable_invoice_items()

        mock_item_list.assert_called_once_with(
            limit=100, stripe_account="test_account", expand=["data.plan.tiers"], pending=True,
            **{"created[gte]": START_DATE_EPOCH})
        mock_invoice_list.assert_called_once_with(
            limit=100, stripe_account="test_account", status="draft",
            **{"created[gte]": START_DATE_EPOCH})

        records = written_records(mock_write_record)
        self.assertEqual(len(records), 1)
        stream, record = records[0]
        self.assertEqual(stream, "invoice_items")
        self.assertEqual(record["id"], "ii_1")
        self.assertEqual(record["metadata"], {"test_value": "bob"})
        self.assertEqual(record["updated"], "2022-02-20T08:30:50.000000Z")
        self.assertEqual(record["updated_by_event_type"], INVOICE_ITEM_RESYNC_EVENT_TYPE)
        self.assertEqual(refreshed["items"], {"ii_1"})
        self.assertEqual(refreshed["invoices"], set())
        self.assertEqual(refreshed["previous"], {})
        self.assertEqual(Context.updated_counts["invoice_items"], 1)

        self.assertEqual(list(stored_fingerprints()), ["ii_1"])
        self.assertEqual(len(stored_fingerprints()["ii_1"]), 12)

    def test_unchanged_invoice_item_is_not_written(self, mock_item_list, mock_invoice_list,
                                                   mock_write_record):
        """
        Test that an invoice item that did not change since the previous sync is not written
        again, whatever the time of the sync, and is still reported as fetched.
        """
        mock_invoice_list.return_value = MockList([])
        mock_item_list.return_value = MockList([invoice_item("ii_1")])
        sync_editable_invoice_items()
        first_fingerprints = dict(stored_fingerprints())
        mock_write_record.reset_mock()

        later = NOW + datetime.timedelta(hours=1)
        with mock.patch("singer.utils.now", return_value=later):
            mock_item_list.return_value = MockList([invoice_item("ii_1")])
            refreshed = sync_editable_invoice_items()

        mock_write_record.assert_not_called()
        self.assertEqual(refreshed["items"], {"ii_1"})
        self.assertEqual(stored_fingerprints(), first_fingerprints)
        self.assertEqual(Context.updated_counts["invoice_items"], 1)

    def test_changed_invoice_item_is_written(self, mock_item_list, mock_invoice_list,
                                             mock_write_record):
        """
        Test that an invoice item edited since the previous sync is written once with its
        current state, and that the invoice items which did not change are not.
        """
        mock_invoice_list.return_value = MockList([])
        mock_item_list.return_value = MockList([invoice_item("ii_1"), invoice_item("ii_2")])
        sync_editable_invoice_items()
        first_fingerprints = dict(stored_fingerprints())
        mock_write_record.reset_mock()

        mock_item_list.return_value = MockList([
            invoice_item("ii_1", metadata={"test_value": "bob"}), invoice_item("ii_2")])
        sync_editable_invoice_items()

        records = written_records(mock_write_record)
        self.assertEqual(len(records), 1)
        _, record = records[0]
        self.assertEqual(record["id"], "ii_1")
        self.assertEqual(record["metadata"], {"test_value": "bob"})
        self.assertEqual(record["updated_by_event_type"], INVOICE_ITEM_RESYNC_EVENT_TYPE)
        self.assertNotEqual(stored_fingerprints()["ii_1"], first_fingerprints["ii_1"])
        self.assertEqual(stored_fingerprints()["ii_2"], first_fingerprints["ii_2"])

    def test_invoice_item_no_longer_editable_is_forgotten(self, mock_item_list, mock_invoice_list,
                                                          mock_write_record):
        """
        Test that the fingerprint of an invoice item that is not editable anymore is removed
        from the state.
        """
        mock_invoice_list.return_value = MockList([])
        mock_item_list.return_value = MockList([invoice_item("ii_1"), invoice_item("ii_2")])
        sync_editable_invoice_items()
        self.assertEqual(set(stored_fingerprints()), {"ii_1", "ii_2"})

        mock_item_list.return_value = MockList([invoice_item("ii_2")])
        sync_editable_invoice_items()

        self.assertEqual(set(stored_fingerprints()), {"ii_2"})

    def test_draft_invoice_items(self, mock_item_list, mock_invoice_list, mock_write_record):
        """
        Test that the invoice items of the draft invoices are fetched and written once.
        """
        pending = MockList([invoice_item("ii_pending")])
        of_draft = MockList([invoice_item("ii_draft", invoice="in_draft"), invoice_item("ii_pending")])
        mock_item_list.side_effect = [pending, of_draft]
        mock_invoice_list.return_value = MockList([invoice("in_draft", [INVOICE_ITEM_LINE])])

        refreshed = sync_editable_invoice_items()

        self.assertEqual(mock_item_list.call_count, 2)
        mock_item_list.assert_called_with(
            limit=100, stripe_account="test_account", expand=["data.plan.tiers"], invoice="in_draft")
        self.assertEqual([record["id"] for _, record in written_records(mock_write_record)],
                         ["ii_pending", "ii_draft"])
        self.assertEqual(refreshed["items"], {"ii_pending", "ii_draft"})
        self.assertEqual(refreshed["invoices"], {"in_draft"})
        self.assertEqual(set(stored_fingerprints()), {"ii_pending", "ii_draft"})

    def test_subscription_only_draft_invoice_is_not_listed(self, mock_item_list, mock_invoice_list,
                                                           mock_write_record):
        """
        Test that a draft invoice having only subscription lines does not cost an API call,
        neither here nor when its events are synced.
        """
        mock_item_list.return_value = MockList([])
        mock_invoice_list.return_value = MockList([invoice("in_sub", [SUBSCRIPTION_LINE])])

        refreshed = sync_editable_invoice_items()

        mock_item_list.assert_called_once()
        self.assertEqual(mock_item_list.call_args[1]["pending"], True)
        self.assertEqual(refreshed["invoices"], {"in_sub"})
        mock_write_record.assert_not_called()

    def test_events_bookmark_is_kept(self, mock_item_list, mock_invoice_list, mock_write_record):
        """
        Test that storing the fingerprints does not touch the bookmark of the events.
        """
        Context.state = {"bookmarks": {"invoice_items": {"date": NOW_EPOCH},
                                       "invoice_items_events": {"updates_created": NOW_EPOCH - 60}}}
        mock_item_list.return_value = MockList([invoice_item("ii_1")])
        mock_invoice_list.return_value = MockList([])

        sync_editable_invoice_items()

        self.assertEqual(Context.state["bookmarks"]["invoice_items"], {"date": NOW_EPOCH})
        self.assertEqual(Context.state["bookmarks"]["invoice_items_events"]["updates_created"],
                         NOW_EPOCH - 60)
        self.assertEqual(set(stored_fingerprints()), {"ii_1"})


@mock.patch("singer.write_record")
@mock.patch("stripe.InvoiceItem.list")
@mock.patch("stripe.Event.list")
class TestSyncInvoiceItemEvents(InvoiceItemUpdatesBase):
    """
    Verify how sync_event_updates handles the events of the invoice_items stream.
    """
    BOOKMARK = NOW_EPOCH - 3600

    def setUp(self):
        super().setUp()
        Context.state = {"bookmarks": {"invoice_items_events": {"updates_created": self.BOOKMARK}}}

    def test_event_types_filter(self, mock_event_list, mock_item_list, mock_write_record):
        """
        Test that the events are requested with the list of types: `invoiceitem.*` does not
        cover the invoice events replacing the retired `invoiceitem.updated` event, and the
        `invoiceitem.created` event would overwrite what sync_stream wrote with an older state.
        """
        mock_event_list.return_value = MockList([])

        sync_event_updates("invoice_items", False)

        _, kwargs = mock_event_list.call_args
        self.assertEqual(kwargs["types"], INVOICE_ITEM_EVENT_TYPES)
        self.assertNotIn("type", kwargs)
        for event_type in ("invoiceitem.deleted", "invoice.created", "invoice.updated", "invoice.finalized"):
            self.assertIn(event_type, kwargs["types"])
        self.assertNotIn("invoiceitem.created", kwargs["types"])

    def test_wildcard_type_filter_for_other_streams(self, mock_event_list, mock_item_list,
                                                    mock_write_record):
        """
        Test that the other streams still request the events with the wildcard type.
        """
        Context.state = {}
        Context.config["start_date"] = "2022-02-19T00:00:00Z"
        mock_event_list.return_value = MockList([])

        sync_event_updates("charges", False)

        _, kwargs = mock_event_list.call_args
        self.assertEqual(kwargs["type"], "charge.*")
        self.assertNotIn("types", kwargs)

    def test_invoice_event_writes_current_invoice_items(self, mock_event_list, mock_item_list,
                                                        mock_write_record):
        """
        Test that an invoice event writes the current state of the invoice items of the invoice,
        that the invoice is listed once and that the bookmark moves to the latest event.
        """
        finalized = event("evt_2", "invoice.finalized", self.BOOKMARK + 20,
                          invoice("in_1", [INVOICE_ITEM_LINE], status="open"))
        created = event("evt_1", "invoice.created", self.BOOKMARK + 10,
                        invoice("in_1", [INVOICE_ITEM_LINE], status="draft"))
        mock_event_list.side_effect = [MockList([finalized, created]), MockList([])]
        mock_item_list.return_value = MockList([invoice_item("ii_1", invoice="in_1")])

        sync_event_updates("invoice_items", False)

        mock_item_list.assert_called_once_with(
            limit=100, stripe_account="test_account", expand=["data.plan.tiers"], invoice="in_1")
        records = written_records(mock_write_record)
        self.assertEqual(len(records), 1)
        stream, record = records[0]
        self.assertEqual(stream, "invoice_items")
        self.assertEqual(record["id"], "ii_1")
        self.assertEqual(record["invoice"], "in_1")
        self.assertEqual(record["updated_by_event_type"], "invoice.finalized")
        self.assertEqual(Context.state["bookmarks"]["invoice_items_events"]["updates_created"],
                         self.BOOKMARK + 20)

    def test_unchanged_invoice_item_of_invoice_event_is_not_written(self, mock_event_list,
                                                                    mock_item_list,
                                                                    mock_write_record):
        """
        Test that the invoice item of an invoice event is not written when it is the same as in
        the previous sync, and that the fingerprints stay in the state.
        """
        with mock.patch("stripe.Invoice.list") as mock_invoice_list:
            mock_invoice_list.return_value = MockList([invoice("in_1", [INVOICE_ITEM_LINE])])
            mock_item_list.side_effect = [MockList([]),
                                          MockList([invoice_item("ii_1", invoice="in_1")])]
            sync_editable_invoice_items()
        fingerprints = dict(stored_fingerprints())
        mock_write_record.reset_mock()
        mock_item_list.reset_mock(side_effect=True)

        # In the next sync the invoice is not a draft anymore, the invoice item did not change
        refreshed = new_refreshed_invoice_items(fingerprints)
        finalized = event("evt_1", "invoice.finalized", self.BOOKMARK + 10,
                          invoice("in_1", [INVOICE_ITEM_LINE], status="open"))
        mock_event_list.side_effect = [MockList([finalized]), MockList([])]
        mock_item_list.return_value = MockList([invoice_item("ii_1", invoice="in_1")])

        sync_event_updates("invoice_items", False, refreshed)

        mock_item_list.assert_called_once()
        mock_write_record.assert_not_called()
        self.assertEqual(refreshed["items"], {"ii_1"})
        self.assertEqual(stored_fingerprints(), fingerprints)

    def test_subscription_only_invoice_is_not_listed(self, mock_event_list, mock_item_list,
                                                     mock_write_record):
        """
        Test that an invoice having only subscription lines does not cost an API call.
        """
        created = event("evt_1", "invoice.created", self.BOOKMARK + 10,
                        invoice("in_1", [SUBSCRIPTION_LINE]))
        mock_event_list.side_effect = [MockList([created]), MockList([])]

        sync_event_updates("invoice_items", False)

        mock_item_list.assert_not_called()
        mock_write_record.assert_not_called()

    def test_invoice_updated_event_lists_only_draft_invoices(self, mock_event_list, mock_item_list,
                                                             mock_write_record):
        """
        Test that an `invoice.updated` event fetches the invoice items only while the invoice is
        a draft: afterwards they are frozen and `invoice.finalized` covers the transition.
        """
        for status, expected_calls in (("open", 0), ("paid", 0), ("void", 0), ("draft", 1), (None, 1)):
            with self.subTest(status=status):
                # Every status is a sync of its own, not the same event read again
                Context.state = {"bookmarks": {"invoice_items_events": {"updates_created": self.BOOKMARK}}}
                mock_item_list.reset_mock()
                updated = event("evt_1", "invoice.updated", self.BOOKMARK + 10,
                                invoice("in_1", [INVOICE_ITEM_LINE], status=status))
                mock_event_list.side_effect = [MockList([updated]), MockList([])]
                mock_item_list.return_value = MockList([])

                sync_event_updates("invoice_items", False)

                self.assertEqual(mock_item_list.call_count, expected_calls)

    def test_invoice_event_before_bookmark_is_skipped(self, mock_event_list, mock_item_list,
                                                      mock_write_record):
        """
        Test that an invoice event older than the bookmark does not fetch the invoice items.
        """
        old = event("evt_1", "invoice.created", self.BOOKMARK - 10, invoice("in_1", [INVOICE_ITEM_LINE]))
        mock_event_list.side_effect = [MockList([old]), MockList([])]

        sync_event_updates("invoice_items", False)

        mock_item_list.assert_not_called()
        mock_write_record.assert_not_called()

    def test_deleted_invoice_is_skipped(self, mock_event_list, mock_item_list, mock_write_record):
        """
        Test that the sync continues when the invoice of an event does not exist anymore.
        """
        created = event("evt_1", "invoice.created", self.BOOKMARK + 10, invoice("in_1", has_more=True))
        mock_event_list.side_effect = [MockList([created]), MockList([])]
        mock_item_list.side_effect = InvalidRequestError("No such invoice: 'in_1'", "invoice")

        sync_event_updates("invoice_items", False)

        mock_item_list.assert_called_once()
        mock_write_record.assert_not_called()

    def test_other_invoice_item_list_error_is_raised(self, mock_event_list, mock_item_list,
                                                     mock_write_record):
        """
        Test that an unexpected error is not swallowed, as updates would be silently missed.
        """
        created = event("evt_1", "invoice.created", self.BOOKMARK + 10, invoice("in_1", has_more=True))
        mock_event_list.side_effect = [MockList([created]), MockList([])]
        mock_item_list.side_effect = InvalidRequestError("Invalid boolean: maybe", "pending")

        with self.assertRaises(InvalidRequestError):
            sync_event_updates("invoice_items", False)

    def test_stale_snapshot_is_skipped_and_delete_is_kept(self, mock_event_list, mock_item_list,
                                                          mock_write_record):
        """
        Test that the event of an invoice item already fetched with its current state is dropped,
        that the delete events are kept and that the other invoice item events are written.
        """
        refreshed = new_refreshed_invoice_items()
        refreshed["items"].update({"ii_fresh", "ii_deleted"})
        deleted = event("evt_3", "invoiceitem.deleted", self.BOOKMARK + 30, invoice_item("ii_deleted"))
        other = event("evt_2", "invoiceitem.updated", self.BOOKMARK + 20, invoice_item("ii_other"))
        stale = event("evt_1", "invoiceitem.updated", self.BOOKMARK + 10, invoice_item("ii_fresh"))
        mock_event_list.side_effect = [MockList([deleted, other, stale]), MockList([])]

        sync_event_updates("invoice_items", False, refreshed)

        mock_item_list.assert_not_called()
        records = written_records(mock_write_record)
        self.assertEqual([(record["id"], record["updated_by_event_type"]) for _, record in records],
                         [("ii_deleted", "invoiceitem.deleted"), ("ii_other", "invoiceitem.updated")])

    def test_fingerprints_are_kept(self, mock_event_list, mock_item_list, mock_write_record):
        """
        Test that moving the bookmark of the events does not touch the fingerprints.
        """
        Context.state["bookmarks"]["invoice_items_events"]["item_fingerprints"] = {"ii_1": "abc"}
        created = event("evt_1", "invoice.created", self.BOOKMARK + 30,
                        invoice("in_1", [SUBSCRIPTION_LINE]))
        mock_event_list.side_effect = [MockList([created]), MockList([])]

        sync_event_updates("invoice_items", False)

        self.assertEqual(Context.state["bookmarks"]["invoice_items_events"],
                         {"updates_created": self.BOOKMARK + 30,
                          "item_fingerprints": {"ii_1": "abc"},
                          "handled_invoice_events": ["evt_1"]})

    def test_invoice_event_read_again_is_not_handled_twice(self, mock_event_list, mock_item_list,
                                                           mock_write_record):
        """
        Test that the invoice items of a finalized invoice are written by the sync reading the
        event and not by the next ones: the bookmark is inclusive, so the event is read again
        while no newer event moves the bookmark, and the invoice items are not editable anymore
        so their fingerprints are gone.
        """
        finalized = event("evt_1", "invoice.finalized", self.BOOKMARK + 20,
                          invoice("in_1", [INVOICE_ITEM_LINE], status="open"))
        mock_event_list.side_effect = [MockList([finalized]), MockList([])] * 3
        mock_item_list.return_value = MockList([invoice_item("ii_1", invoice="in_1")])

        for _ in range(3):
            sync_event_updates("invoice_items", False)

        mock_item_list.assert_called_once()
        self.assertEqual(len(written_records(mock_write_record)), 1)
        self.assertEqual(stored_handled_events(), ["evt_1"])
        self.assertEqual(Context.state["bookmarks"]["invoice_items_events"]["updates_created"],
                         self.BOOKMARK + 20)

    def test_new_invoice_event_of_the_bookmark_second_is_handled(self, mock_event_list,
                                                                 mock_item_list, mock_write_record):
        """
        Test that an invoice event created in the same second as the ones the previous sync
        handled is not skipped with them, and that all of them are kept for the next sync.
        """
        Context.state["bookmarks"]["invoice_items_events"]["handled_invoice_events"] = ["evt_1"]
        new = event("evt_2", "invoice.finalized", self.BOOKMARK,
                    invoice("in_2", [INVOICE_ITEM_LINE], status="open"))
        handled = event("evt_1", "invoice.finalized", self.BOOKMARK,
                        invoice("in_1", [INVOICE_ITEM_LINE], status="open"))
        mock_event_list.side_effect = [MockList([new, handled]), MockList([])]
        mock_item_list.return_value = MockList([invoice_item("ii_2", invoice="in_2")])

        sync_event_updates("invoice_items", False)

        mock_item_list.assert_called_once_with(
            limit=100, stripe_account="test_account", expand=["data.plan.tiers"], invoice="in_2")
        self.assertEqual([record["id"] for _, record in written_records(mock_write_record)],
                         ["ii_2"])
        self.assertEqual(stored_handled_events(), ["evt_1", "evt_2"])

    def test_only_newest_invoice_events_are_kept(self, mock_event_list, mock_item_list,
                                                 mock_write_record):
        """
        Test that the state keeps the invoice events of the second the bookmark moves to, not
        the older ones, and that it is not changed by a delete event, which is written as it is
        and does not move the bookmark.
        """
        Context.state["bookmarks"]["invoice_items_events"]["handled_invoice_events"] = ["evt_0"]
        deleted = event("evt_4", "invoiceitem.deleted", self.BOOKMARK + 30, invoice_item("ii_9"))
        finalized = event("evt_3", "invoice.finalized", self.BOOKMARK + 20,
                          invoice("in_1", [INVOICE_ITEM_LINE], status="open"))
        updated = event("evt_2", "invoice.updated", self.BOOKMARK + 20,
                        invoice("in_1", [INVOICE_ITEM_LINE], status="open"))
        created = event("evt_1", "invoice.created", self.BOOKMARK + 10,
                        invoice("in_1", [INVOICE_ITEM_LINE], status="draft"))
        mock_event_list.side_effect = [MockList([deleted, finalized, updated, created]),
                                       MockList([])]
        mock_item_list.return_value = MockList([invoice_item("ii_1", invoice="in_1")])

        sync_event_updates("invoice_items", False)

        self.assertEqual(Context.state["bookmarks"]["invoice_items_events"],
                         {"updates_created": self.BOOKMARK + 20,
                          "handled_invoice_events": ["evt_2", "evt_3"]})

    def test_no_invoice_event_keeps_nothing(self, mock_event_list, mock_item_list,
                                            mock_write_record):
        """
        Test that the events kept by the previous sync are dropped once they are not read again.
        """
        Context.state["bookmarks"]["invoice_items_events"]["handled_invoice_events"] = ["evt_0"]
        mock_event_list.return_value = MockList([])

        sync_event_updates("invoice_items", False)

        self.assertEqual(stored_handled_events(), [])


class TestInvoiceMayHaveInvoiceItems(unittest.TestCase):
    """
    Verify that an invoice is ruled out only when all its lines are known to be subscription lines.
    """

    def test_lines(self):
        subscription = {"id": "il_1", "type": "subscription"}
        subscription_parent = {"id": "il_2", "parent": {"type": "subscription_item_details"}}
        invoice_item_line = {"id": "il_3", "type": "invoiceitem", "invoice_item": "ii_1"}
        invoice_item_parent = {"id": "il_4", "parent": {"type": "invoice_item_details"}}
        unknown = {"id": "il_5"}

        cases = [
            ("no lines", {"id": "in_1"}, True),
            ("legacy lines", {"lines": {"invoiceitems": [], "subscriptions": []}}, True),
            ("more lines than the ones in the event",
             {"lines": {"data": [subscription], "has_more": True}}, True),
            ("invoice item line", {"lines": {"data": [subscription, invoice_item_line]}}, True),
            ("invoice item parent", {"lines": {"data": [invoice_item_parent]}}, True),
            ("unknown line", {"lines": {"data": [unknown]}}, True),
            ("subscription lines",
             {"lines": {"data": [subscription, subscription_parent], "has_more": False}}, False),
            ("empty lines", {"lines": {"data": [], "has_more": False}}, False),
        ]
        for name, invoice_obj, expected in cases:
            with self.subTest(name):
                self.assertEqual(invoice_may_have_invoice_items(invoice_obj), expected)


@mock.patch("singer.write_schema")
@mock.patch("tap_stripe.sync_event_updates")
@mock.patch("tap_stripe.sync_editable_invoice_items")
@mock.patch("tap_stripe.sync_stream")
class TestSyncOrder(InvoiceItemUpdatesBase):
    """
    Verify that sync() fetches the editable invoice items after the new ones and before the
    events, and gives what was fetched to the event sync.
    """

    def test_invoice_items_sync_order(self, mock_sync_stream, mock_sync_editable,
                                      mock_sync_event_updates, mock_write_schema):
        calls = mock.Mock()
        calls.attach_mock(mock_sync_stream, "sync_stream")
        calls.attach_mock(mock_sync_editable, "sync_editable")
        calls.attach_mock(mock_sync_event_updates, "sync_event_updates")

        sync()

        self.assertEqual(calls.mock_calls, [
            mock.call.sync_stream("invoice_items", False),
            mock.call.sync_editable(),
            mock.call.sync_event_updates("invoice_items", False, mock_sync_editable.return_value),
        ])
