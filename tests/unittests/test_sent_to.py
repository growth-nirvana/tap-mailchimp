"""reports_sent_to: every recipient of a campaign, read until the campaign is settled."""
import datetime
import unittest
from unittest.mock import MagicMock

from singer.catalog import Catalog, CatalogEntry, Schema
from singer import metadata

import importlib

sync_mod = importlib.import_module("tap_mailchimp.sync")
from tap_mailchimp.schema import STREAMS, get_schemas


def _catalog(selected):
    schemas, field_metadata = get_schemas()
    catalog = Catalog([])
    for name in ("campaigns", "unsubscribes", "reports_sent_to"):
        mdata = metadata.to_map(field_metadata[name])
        mdata = metadata.write(mdata, (), "selected", name in selected)
        catalog.streams.append(CatalogEntry(tap_stream_id=name, stream=name,
                                            schema=Schema.from_dict(schemas[name]),
                                            metadata=metadata.to_list(mdata),
                                            key_properties=STREAMS[name]["key_properties"]))
    return catalog


class SentToTest(unittest.TestCase):
    def setUp(self):
        old = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=90)).isoformat()
        new = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=2)).isoformat()
        self.pages = {
            "/campaigns": {"campaigns": [{"id": "c_old", "send_time": old},
                                         {"id": "c_new", "send_time": new}], "total_items": 2},
            "/reports/c_old/sent-to": {"sent_to": [{"campaign_id": "c_old", "email_id": "a", "status": "sent"},
                                                   {"campaign_id": "c_old", "email_id": "b", "status": "hard"}],
                                       "total_items": 2},
            "/reports/c_new/sent-to": {"sent_to": [{"campaign_id": "c_new", "email_id": "a", "status": "sent"}],
                                       "total_items": 1},
        }
        self.client = MagicMock()
        self.client.page_size = 1000
        self.client.max_concurrency = 1
        self.calls = []

        def get(path, params=None, endpoint=None):
            self.calls.append(path)
            return self.pages[path]
        self.client.get.side_effect = get
        self.written = []
        self._orig = sync_mod.singer.write_record
        sync_mod.singer.write_record = lambda stream, record: self.written.append((stream, record))

    def tearDown(self):
        sync_mod.singer.write_record = self._orig

    def _run(self, state):
        catalog = _catalog({"reports_sent_to"})
        endpoint = {"path": "/campaigns", "params": {}, "store_ids": True,
                    "children": {"reports_sent_to": {"path": "/reports/{}/sent-to", "data_path": "sent_to",
                                                     "settled_after_days": 30}}}
        streams = {"selected_streams": ["reports_sent_to"], "last_stream": None}
        sync_mod.sync_stream(self.client, catalog, state, "2015-01-01T00:00:00Z", streams, {},
                             "campaigns", endpoint)

    def test_every_recipient_then_old_campaigns_settle(self):
        state = {}
        self._run(state)
        rows = [r for s, r in self.written if s == "reports_sent_to"]
        self.assertEqual(sorted((r["campaign_id"], r["email_id"]) for r in rows),
                         [("c_new", "a"), ("c_old", "a"), ("c_old", "b")])
        self.assertEqual(state["bookmarks"]["reports_sent_to"]["c_old"]["settled"], True)
        self.assertNotIn("settled", state["bookmarks"]["reports_sent_to"].get("c_new", {}))
        # Campaigns themselves are read (a dependant) but not written.
        self.assertFalse([1 for s, _ in self.written if s == "campaigns"])

        self.written.clear()
        self.calls.clear()
        self._run(state)
        self.assertNotIn("/reports/c_old/sent-to", self.calls)
        self.assertIn("/reports/c_new/sent-to", self.calls)

    def test_is_settled(self):
        now = datetime.datetime(2026, 12, 25, tzinfo=datetime.timezone.utc)
        self.assertTrue(sync_mod.is_settled("2026-11-01T10:00:00+00:00", 30, now))
        self.assertFalse(sync_mod.is_settled("2026-12-20T10:00:00+00:00", 30, now))
        self.assertFalse(sync_mod.is_settled(None, 30, now))
        self.assertFalse(sync_mod.is_settled("not a date", 30, now))


if __name__ == "__main__":
    unittest.main()
