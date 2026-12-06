"""The aria branch: the data center from the key, a refused key, segment_id on segment members,
list members oldest change first, and no pre-signed URL in the log."""
import unittest
from unittest.mock import MagicMock, patch

from singer.catalog import Catalog, CatalogEntry, Schema

import importlib

sync_mod = importlib.import_module("tap_mailchimp.sync")
from tap_mailchimp.client import MailchimpAuthError, MailchimpClient, data_center
from tap_mailchimp.schema import STREAMS, get_schemas


def _response(status, body=None):
    response = MagicMock()
    response.status_code = status
    response.json.return_value = body or {}
    response.text = "body"
    return response


class DataCenterTest(unittest.TestCase):
    def test_from_the_key(self):
        self.assertEqual(data_center({"api_key": "not-a-real-key-us21"}), "us21")

    def test_dc_wins(self):
        self.assertEqual(data_center({"api_key": "abc-us21", "dc": "us6"}), "us6")

    def test_key_without_suffix_fails_without_the_key(self):
        with self.assertRaises(MailchimpAuthError) as caught:
            data_center({"api_key": "not_a_real_key"})
        self.assertNotIn("not_a_real_key", str(caught.exception))

    def test_base_url(self):
        client = MailchimpClient({"api_key": " key-us14 "})
        with patch.object(client._MailchimpClient__session, "request", return_value=_response(200, {"ok": 1})) as request:
            client.get("/lists", endpoint="lists")
        self.assertEqual(request.call_args.args[1], "https://us14.api.mailchimp.com/3.0/lists")
        self.assertEqual(request.call_args.kwargs["auth"], ("", "key-us14"))


class RefusedKeyTest(unittest.TestCase):
    def test_401_is_an_auth_error_naming_mailchimps_title_not_the_key(self):
        client = MailchimpClient({"api_key": "secretkey-us1"})
        refused = _response(401, {"title": "API Key Invalid", "detail": "Your API key may be invalid"})
        with patch.object(client._MailchimpClient__session, "request", return_value=refused) as request:
            with self.assertRaises(MailchimpAuthError) as caught:
                client.get("/", endpoint="ping")
        self.assertEqual(request.call_count, 1)  # never retried
        self.assertIn("HTTP 401: API Key Invalid", str(caught.exception))
        self.assertNotIn("secretkey", str(caught.exception))


class LoggedUrlTest(unittest.TestCase):
    def test_archive_url_logged_without_its_signature(self):
        client = MailchimpClient({"api_key": "k-us1"})
        url = "https://bucket.s3.amazonaws.com/archive.tar.gz?X-Amz-Signature=abc&X-Amz-Credential=def"
        with patch.object(client._MailchimpClient__session, "request", return_value=_response(200)), \
                patch("tap_mailchimp.client.LOGGER") as logger:
            client.request("GET", url=url, s3=True, endpoint="s3")
        logged = " ".join(str(a) for a in logger.info.call_args.args)
        self.assertIn("https://bucket.s3.amazonaws.com/archive.tar.gz", logged)
        self.assertNotIn("Signature", logged)


def _catalog(*names):
    schemas, field_metadata = get_schemas()
    streams = []
    for name in names:
        mdata = [dict(m) for m in field_metadata[name]]
        for m in mdata:
            m["metadata"] = {**m["metadata"], "selected": True}
        streams.append(CatalogEntry(tap_stream_id=name, stream=name, schema=Schema.from_dict(schemas[name]),
                                    metadata=mdata, key_properties=STREAMS[name]["key_properties"]))
    return Catalog(streams)


class SegmentMembersTest(unittest.TestCase):
    def test_keys(self):
        self.assertEqual(STREAMS["list_segment_members"]["key_properties"], ["list_id", "segment_id", "id"])
        self.assertEqual(STREAMS["list_segments"]["key_properties"], ["list_id", "id"])

    def test_each_row_names_its_segment_and_mailchimp_is_not_asked_for_it(self):
        catalog = _catalog("list_segment_members")
        client = MagicMock()
        client.page_size = 1000
        client.get.return_value = {"members": [{"id": "m1", "list_id": "L1", "email_address": "a@b.c", "_links": []}]}
        written = []
        with patch.object(sync_mod.singer, "write_record", side_effect=lambda s, r: written.append(r)), \
                patch.object(sync_mod.singer, "write_schema"):
            sync_mod.sync_stream(client, catalog, {}, "2020-01-01T00:00:00Z",
                                 {"selected_streams": ["list_segment_members"], "last_stream": None}, {},
                                 "list_segment_members",
                                 {"path": "/lists/{}/segments/{}/members", "data_path": "members",
                                  "parent_ids": {"segment_id": 1}},
                                 id_path=["L1", 42])
        self.assertEqual(written[0]["segment_id"], "42")
        self.assertEqual(client.get.call_args.args[0], "/lists/L1/segments/42/members")
        fields = client.get.call_args.kwargs["params"]["fields"].split(",")
        self.assertNotIn("members.segment_id", fields)
        self.assertIn("members.email_address", fields)


class ListMembersOrderTest(unittest.TestCase):
    def test_oldest_change_first_from_the_bookmark(self):
        catalog = _catalog("lists", "list_members")
        client = MagicMock()
        client.page_size = 1000
        client.adjusted_start_date = False

        def get(path, **kwargs):
            if path == "/lists":
                return {"lists": [{"id": "L1", "_links": []}]}
            return {"members": [{"id": "m1", "list_id": "L1", "last_changed": "2026-12-01T00:00:00+00:00", "_links": []}]}

        client.get.side_effect = get
        state = {"bookmarks": {"lists": {"L1": {"list_members": {"datetime": "2026-11-01T00:00:00Z"}}}}}
        with patch.object(sync_mod.singer, "write_record"), patch.object(sync_mod.singer, "write_schema"), \
                patch.object(sync_mod.singer, "write_state"):
            sync_mod.sync(client, catalog, state, "2020-01-01T00:00:00Z")
        members = [c for c in client.get.call_args_list if c.args[0] == "/lists/L1/members"][0]
        params = members.kwargs["params"]
        self.assertEqual((params["sort_field"], params["sort_dir"]), ("last_changed", "ASC"))
        self.assertEqual(params["since_last_changed"], "2026-11-01T00:00:00Z")
        self.assertEqual(state["bookmarks"]["lists"]["L1"]["list_members"]["datetime"], "2026-12-01T00:00:00+00:00")


if __name__ == "__main__":
    unittest.main()
