"""A/B campaigns: the winning variate-child campaign's id is carried with its parent's."""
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
    for name in ("campaigns",):
        mdata = metadata.to_map(field_metadata[name])
        mdata = metadata.write(mdata, (), "selected", name in selected)
        catalog.streams.append(CatalogEntry(tap_stream_id=name, stream=name,
                                            schema=Schema.from_dict(schemas[name]),
                                            metadata=metadata.to_list(mdata),
                                            key_properties=STREAMS[name]["key_properties"]))
    return catalog


class VariateWinnerTest(unittest.TestCase):
    def setUp(self):
        self.params = []
        self.client = MagicMock()
        self.client.page_size = 1000
        self.client.max_concurrency = 1

        def get(path, params=None, endpoint=None):
            self.params.append(params)
            return {"campaigns": [
                {"id": "reg", "type": "regular", "send_time": "2026-08-01T00:00:00+00:00"},
                {"id": "ab", "type": "variate", "send_time": "2026-09-02T12:45:00+00:00",
                 "variate_settings": {"winning_campaign_id": "win"}},
                {"id": "ab2", "type": "variate", "send_time": "2026-09-03T12:45:00+00:00",
                 "variate_settings": {"winning_campaign_id": ""}},
            ], "total_items": 3}
        self.client.get.side_effect = get
        self.written = []
        self._orig = sync_mod.singer.write_record
        sync_mod.singer.write_record = lambda stream, record: self.written.append((stream, record))

    def tearDown(self):
        sync_mod.singer.write_record = self._orig

    def test_winner_id_follows_its_parent(self):
        send_times = {}
        ids = sync_mod.sync_endpoint(self.client, _catalog({"campaigns"}), {}, "2015-01-01T00:00:00Z",
                                     "campaigns", True, "/campaigns", "campaigns", {}, ["campaigns"],
                                     None, None, send_times=send_times)
        self.assertEqual(ids, ["reg", "ab", "win", "ab2"])
        self.assertEqual(send_times["win"], "2026-09-02T12:45:00+00:00")
        self.assertIn("campaigns.variate_settings.winning_campaign_id", self.params[0]["fields"])
        # Only the campaigns Mailchimp listed are written, without variate_settings.
        rows = [r for s, r in self.written if s == "campaigns"]
        self.assertEqual([r["id"] for r in rows], ["reg", "ab", "ab2"])
        self.assertFalse(any("variate_settings" in r for r in rows))

    def test_other_streams_ask_for_no_extra_field(self):
        self.assertNotIn("variate_settings",
                         sync_mod.format_selected_fields(_catalog({"campaigns"}), "campaigns", "campaigns"))


if __name__ == "__main__":
    unittest.main()
