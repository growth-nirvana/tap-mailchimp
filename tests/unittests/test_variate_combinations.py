"""A/B campaigns: each test combination's rows are read under its own id, written under the parent's."""
import unittest
from unittest.mock import MagicMock

from singer.catalog import Catalog, CatalogEntry, Schema
from singer import metadata

import importlib

sync_mod = importlib.import_module("tap_mailchimp.sync")
from tap_mailchimp.schema import STREAMS, get_schemas


def _catalog(names, selected):
    schemas, field_metadata = get_schemas()
    catalog = Catalog([])
    for name in names:
        mdata = metadata.to_map(field_metadata[name])
        mdata = metadata.write(mdata, (), "selected", name in selected)
        catalog.streams.append(CatalogEntry(tap_stream_id=name, stream=name,
                                            schema=Schema.from_dict(schemas[name]),
                                            metadata=metadata.to_list(mdata),
                                            key_properties=STREAMS[name]["key_properties"]))
    return catalog


class VariateCombinationTest(unittest.TestCase):
    def setUp(self):
        sync_mod.COMBINATION_PARENTS.clear()
        self.params = []
        self.client = MagicMock()
        self.client.page_size = 1000
        self.client.max_concurrency = 1
        self.written = []
        self._orig = sync_mod.singer.write_record
        sync_mod.singer.write_record = lambda stream, record: self.written.append((stream, record))

    def tearDown(self):
        sync_mod.singer.write_record = self._orig
        sync_mod.COMBINATION_PARENTS.clear()

    def _campaigns(self):
        def get(path, params=None, endpoint=None):
            self.params.append(params)
            return {"campaigns": [
                {"id": "reg", "type": "regular", "send_time": "2026-08-01T00:00:00+00:00"},
                {"id": "ab", "type": "variate", "send_time": "2026-09-02T12:45:00+00:00",
                 "variate_settings": {"winning_campaign_id": "win",
                                      "combinations": [{"id": "c1", "recipients": 2},
                                                       {"id": "c2", "recipients": 2}]}},
            ], "total_items": 2}
        self.client.get.side_effect = get
        send_times = {}
        ids = sync_mod.sync_endpoint(self.client, _catalog(("campaigns",), {"campaigns"}), {},
                                     "2015-01-01T00:00:00Z", "campaigns", True, "/campaigns",
                                     "campaigns", {}, ["campaigns"], None, None,
                                     send_times=send_times)
        return ids, send_times

    def test_combination_ids_follow_their_parent(self):
        ids, send_times = self._campaigns()
        self.assertEqual(ids, ["reg", "ab", "win", "c1", "c2"])
        self.assertEqual(send_times["c2"], "2026-09-02T12:45:00+00:00")
        self.assertEqual(sync_mod.COMBINATION_PARENTS, {"c1": "ab", "c2": "ab"})
        self.assertIn("campaigns.variate_settings.combinations.id", self.params[0]["fields"])
        rows = [r for s, r in self.written if s == "campaigns"]
        self.assertEqual([r["id"] for r in rows], ["reg", "ab"])
        self.assertFalse(any("combination_id" in r or "variate_settings" in r for r in rows))

    def test_child_rows_read_under_a_combination_are_the_parents(self):
        self._campaigns()
        self.written.clear()
        self.client.get.side_effect = lambda path, params=None, endpoint=None: {
            "sent_to": [{"campaign_id": "c1", "email_id": "m1", "status": "sent"}], "total_items": 1}
        sync_mod.sync_endpoint(self.client, _catalog(("reports_sent_to",), {"reports_sent_to"}), {},
                               "2015-01-01T00:00:00Z", "reports_sent_to", True,
                               "/reports/c1/sent-to", "sent_to", {}, ["reports_sent_to", "c1"],
                               None, None)
        rows = [r for s, r in self.written if s == "reports_sent_to"]
        self.assertEqual(rows, [{"campaign_id": "ab", "combination_id": "c1",
                                 "email_id": "m1", "status": "sent"}])

    def test_regular_rows_are_unchanged(self):
        self._campaigns()
        record = {"campaign_id": "reg", "email_id": "m1"}
        self.assertEqual(sync_mod.attribute_combination(dict(record)), record)

    def test_combination_id_is_never_asked_of_mailchimp(self):
        catalog = _catalog(("reports_email_activity", "unsubscribes", "reports_sent_to"),
                           {"reports_email_activity", "unsubscribes", "reports_sent_to"})
        for name, key in (("reports_email_activity", "emails"), ("unsubscribes", "unsubscribes"),
                          ("reports_sent_to", "sent_to")):
            fields = sync_mod.format_selected_fields(catalog, name, key)
            self.assertNotIn("combination_id", fields)
            self.assertIn(key + ".campaign_id", fields)


if __name__ == "__main__":
    unittest.main()
