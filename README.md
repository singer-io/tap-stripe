# tap-stripe

This is a [Singer](https://singer.io) tap that produces JSON-formatted data
following the [Singer
spec](https://github.com/singer-io/getting-started/blob/master/SPEC.md).

## Installation

See the getting-started guide:

https://github.com/singer-io/getting-started

## Usage

This section dives into basic usage of `tap-stripe` by walking through extracting
data from the api.

### Create the configuration file

Create a config file containing the stripe credentials, e.g.:

```json
{
  "client_secret": "sk_live_xxxxxxxxxxxxxxxxxxxxxxxx",
  "account_id": "acct_xxxxxxxxxxxxxxxx",
  "start_date": "2017-01-01T00:00:00Z",
  "request_timeout": 300,
  "lookback_window": 600,
  "event_date_window_size": 7,
  "date_window_size": 30
}
```

### Discovery mode

The tap can be invoked in discovery mode to find the available stripe entities.

```bash
$ tap-stripe --config config.json --discover

```

A discovered catalog is output, with a JSON-schema description of each table. A
source table directly corresponds to a Singer stream.

### Field selection

In sync mode, `tap-stripe` consumes the catalog and looks for streams that have been
marked as _selected_ in their associated metadata entries.

Redirect output from the tap's discovery mode to a file so that it can be
modified:

```bash
$ tap-stripe --config config.json --discover > catalog.json
```

Then edit `catalog.json` to make selections. The stream's metadata entry (associated
with `"breadcrumb": []`) gets a top-level `selected` flag, as does its columns' metadata
entries.

```diff
[
  {
    "breadcrumb": [],
    "metadata": {
      "valid-replication-keys": [
        "created"
      ],
      "table-key-properties": [
        "id"
      ],
      "forced-replication-method": "INCREMENTAL",
+      "selected": "true"
    }
  },
]
```

### Sync mode

With a `catalog.json` that describes field and table selections, the tap can be invoked in sync mode:

```bash
$ tap-stripe --config config.json --catalog catalog.json
```

Messages are written to standard output following the Singer specification. The
resultant stream of JSON data can be consumed by a Singer target.

### Updates of the `invoice_items` stream

The updates of the other streams are read from the Stripe events. Stripe retired the
`invoiceitem.updated` event and emits no event when an invoice item is edited, so the tap
fetches the invoice items again from the API:

- The invoice items of the invoices reported by the `invoice.created`, `invoice.finalized` and,
  while the invoice is a draft, `invoice.updated` events. These records have the type of the
  invoice event in `updated_by_event_type`.
- In every sync, the invoice items that can still be edited: the pending ones and the ones
  attached to a draft invoice, both created after the `start_date`. These records have
  `invoiceitem.resync` in `updated_by_event_type`.

Invoice items have no modification time, so the tap keeps a short hash of each editable invoice
item in the state, under `bookmarks.invoice_items_events.item_fingerprints`, and writes an
invoice item only when its hash is not the one of the previous sync. The state grows with the
number of invoice items that are pending or attached to a draft invoice.

The events are read again from the time of the newest one, so the tap also keeps the ids of the
newest invoice events in the state, under `bookmarks.invoice_items_events.handled_invoice_events`,
and does not fetch the invoice items of an invoice twice for the same event.

The `invoiceitem.created` event is not used: new invoice items are already written with their
current state, and the event would overwrite it with the state at creation time.

---

Copyright &copy; 2018 Stitch
