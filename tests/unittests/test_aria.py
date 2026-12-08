"""The aria branch: the data center from the key, a refused key, segment_id on segment members,
list members oldest change first, and no pre-signed URL in the log."""
import json
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

from singer.catalog import Catalog, CatalogEntry, Schema

import importlib

sync_mod = importlib.import_module("tap_mailchimp.sync")
from tap_mailchimp.client import (ClientRateLimitError, MailchimpAuthError, MailchimpClient,
                                  MailchimpForbiddenError, data_center)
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
        self.assertIn("error 401 Unauthorized: API Key Invalid", str(caught.exception))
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
        state = {"bookmarks": {"list_members": {"L1": {"datetime": "2026-11-01T00:00:00Z"}}}}
        with patch.object(sync_mod.singer, "write_record"), patch.object(sync_mod.singer, "write_schema"), \
                patch.object(sync_mod.singer, "write_state"):
            sync_mod.sync(client, catalog, state, "2020-01-01T00:00:00Z")
        members = [c for c in client.get.call_args_list if c.args[0] == "/lists/L1/members"][0]
        params = members.kwargs["params"]
        self.assertEqual((params["sort_field"], params["sort_dir"]), ("last_changed", "ASC"))
        self.assertEqual(params["since_last_changed"], "2026-11-01T00:00:00Z")
        # Under the stream's own name: the runner's checkpoints read bookmarks by stream.
        self.assertEqual(state["bookmarks"]["list_members"]["L1"]["datetime"], "2026-12-01T00:00:00+00:00")
        self.assertNotIn("lists", state["bookmarks"])


class RequestFailedTest(unittest.TestCase):
    def _lines(self, logger):
        return [c.args[1] for c in logger.error.call_args_list if c.args and c.args[0] == "REQUEST FAILED %s"]

    def test_refused_key_logs_one_line(self):
        client = MailchimpClient({"api_key": "secretkey-us1"})
        refused = _response(401, {"title": "API Key Invalid"})
        with patch.object(client._MailchimpClient__session, "request", return_value=refused), \
                patch("tap_mailchimp.client.LOGGER") as logger:
            with self.assertRaises(MailchimpAuthError):
                client.get("/lists", endpoint="lists")
        lines = self._lines(logger)
        self.assertEqual(len(lines), 1)
        self.assertEqual(json.loads(lines[0]), {"tap": "tap-mailchimp", "stream": "lists", "status": 401,
                                                "error": "API_Key_Invalid", "attempts": 1})
        self.assertNotIn("secretkey", lines[0])

    def test_rate_limit_retried_then_one_line_with_attempts(self):
        client = MailchimpClient({"api_key": "k-us1"})
        limited = _response(429, {"title": "Too Many Requests"})
        with patch.object(client._MailchimpClient__session, "request", return_value=limited) as request, \
                patch("time.sleep"), patch("tap_mailchimp.client.LOGGER") as logger:
            with self.assertRaises(ClientRateLimitError):
                client.get("/campaigns", endpoint="campaigns")
        self.assertEqual(request.call_count, 6)
        line = json.loads(self._lines(logger)[-1])
        self.assertEqual((line["status"], line["attempts"], line["stream"]), (429, 6, "campaigns"))

    def test_server_error_recovers_without_a_line(self):
        client = MailchimpClient({"api_key": "k-us1"})
        answers = [_response(503), _response(200, {"lists": []})]
        with patch.object(client._MailchimpClient__session, "request", side_effect=answers), \
                patch("time.sleep"), patch("tap_mailchimp.client.LOGGER") as logger:
            self.assertEqual(client.get("/lists", endpoint="lists"), {"lists": []})
        self.assertEqual(self._lines(logger), [])

    def test_forbidden_is_not_a_failure_line(self):
        client = MailchimpClient({"api_key": "k-us1"})
        with patch.object(client._MailchimpClient__session, "request", return_value=_response(403)), \
                patch("tap_mailchimp.client.LOGGER") as logger:
            with self.assertRaises(MailchimpForbiddenError):
                client.get("/automations", endpoint="automations")
        self.assertEqual(self._lines(logger), [])


class FetchPagesTest(unittest.TestCase):
    def _client(self, total, concurrency, page_size=2):
        client = MagicMock()
        client.page_size = page_size
        client.max_concurrency = concurrency
        state = {"active": 0, "peak": 0}
        lock = threading.Lock()

        def get(path, params, endpoint):
            with lock:
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            time.sleep(0.01)
            with lock:
                state["active"] -= 1
            start = params["offset"]
            return {"members": list(range(start, min(start + page_size, total))), "total_items": total}

        client.get.side_effect = get
        return client, state

    def test_pages_in_order_side_by_side_bounded(self):
        client, state = self._client(total=21, concurrency=4)
        pages = list(sync_mod.fetch_pages(client, "/lists/L1/members", {"fields": "x"}, "members", "list_members"))
        self.assertEqual([r for page in pages for r in page], list(range(21)))
        self.assertEqual(client.get.call_count, 11)
        self.assertGreater(state["peak"], 1)
        self.assertLessEqual(state["peak"], 4)

    def test_one_at_a_time(self):
        client, state = self._client(total=7, concurrency=1)
        pages = list(sync_mod.fetch_pages(client, "/lists", {}, "members", "lists"))
        self.assertEqual([r for page in pages for r in page], list(range(7)))
        self.assertEqual(state["peak"], 1)

    def test_short_first_page_is_the_only_one(self):
        client, _ = self._client(total=1, concurrency=4)
        self.assertEqual(list(sync_mod.fetch_pages(client, "/lists", {}, "members", "lists")), [[0]])
        self.assertEqual(client.get.call_count, 1)

    def test_concurrency_capped_at_mailchimps_ten(self):
        self.assertEqual(MailchimpClient({"api_key": "k-us1", "max_concurrency": 50}).max_concurrency, 10)
        self.assertEqual(MailchimpClient({"api_key": "k-us1"}).max_concurrency, 1)


class EmailActivitySinceTest(unittest.TestCase):
    def test_no_bookmark_is_start_date(self):
        self.assertEqual(sync_mod.email_activity_since(None, "2026-01-01T00:00:00Z", 1), "2026-01-01T00:00:00Z")

    def test_lookback_before_the_bookmark(self):
        self.assertEqual(sync_mod.email_activity_since("2026-12-05T10:00:00+00:00", "2026-01-01T00:00:00Z", 1),
                         "2026-12-04T10:00:00Z")

    def test_never_before_start_date(self):
        self.assertEqual(sync_mod.email_activity_since("2026-01-01T10:00:00+00:00", "2026-01-01T00:00:00Z", 3),
                         "2026-01-01T00:00:00Z")

    def test_no_lookback_is_the_bookmark(self):
        self.assertEqual(sync_mod.email_activity_since("2026-12-05T10:00:00+00:00", "2026-01-01T00:00:00Z", 0),
                         "2026-12-05T10:00:00+00:00")

    def test_batch_operations_read_from_the_lookback(self):
        catalog = _catalog("reports_email_activity")
        client = MagicMock()
        client.email_activity_lookback_days = 1
        client.post.return_value = {"id": "b1"}
        state = {"bookmarks": {"reports_email_activity": {"c1": "2026-12-05T10:00:00+00:00"}}}
        with patch.object(sync_mod, "poll_email_activity", side_effect=RuntimeError("stop")), \
                patch.object(sync_mod.singer, "write_state"):
            with self.assertRaises(RuntimeError):
                sync_mod.sync_email_activity(client, catalog, state, "2026-01-01T00:00:00Z", ["c1", "c2"])
        operations = client.post.call_args.kwargs["json"]["operations"]
        self.assertEqual([o["params"]["since"] for o in operations], ["2026-12-04T10:00:00Z", "2026-01-01T00:00:00Z"])


class EmailActivityArchiveTest(unittest.TestCase):
    def test_each_activity_a_row_in_order_and_bookmarked_per_campaign(self):
        import io
        import tarfile

        def op(campaign, emails, status=200):
            return {"operation_id": campaign, "status_code": status,
                    "response": json.dumps({"emails": emails, "_links": []})}

        ops = [op("c1", [{"campaign_id": "c1", "email_id": "e1", "list_id": "L1", "_links": [],
                          "activity": [{"action": "open", "timestamp": "2026-12-01T00:00:00+00:00"},
                                       {"action": "click", "timestamp": "2026-12-02T00:00:00+00:00", "url": "u"}]}]),
               op("c2", [], status=404)]
        buf = io.BytesIO()
        with tarfile.open(mode="w:gz", fileobj=buf) as tar:
            data = json.dumps(ops).encode()
            info = tarfile.TarInfo("1.json")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
        buf.seek(0)
        archive = MagicMock()
        archive.raw = buf
        client = MagicMock()
        client.request.return_value.__enter__.return_value = archive
        written, state = [], {}
        with patch.object(sync_mod.singer, "write_record", side_effect=lambda s, r: written.append(r)), \
                patch.object(sync_mod.singer, "write_schema"), patch.object(sync_mod.singer, "write_state"):
            failed = sync_mod.stream_email_activity(client, _catalog("reports_email_activity"), state, "https://s3/x")
        self.assertEqual([(r["action"], r["campaign_id"], r["email_id"]) for r in written],
                         [("open", "c1", "e1"), ("click", "c1", "e1")])
        self.assertEqual(failed, ["c2"])
        self.assertEqual(state["bookmarks"]["reports_email_activity"], {"c1": "2026-12-02T00:00:00+00:00"})


if __name__ == "__main__":
    unittest.main()


class OAuthTokenTest(unittest.TestCase):
    """An OAuth access token (Hotglue's, or the runner's sign-in): the data center from Mailchimp's
    metadata, then a Bearer header on every API call; API keys keep Basic auth."""

    def test_metadata_then_bearer(self):
        client = MailchimpClient({"access_token": " tok123 "})
        answers = [_response(200, {"dc": "us6", "api_endpoint": "https://us6.api.mailchimp.com"}), _response(200, {"ok": 1})]
        with patch.object(client._MailchimpClient__session, "request", side_effect=answers) as request:
            client.get("/lists", endpoint="lists")
        first, second = request.call_args_list
        self.assertEqual(first.args[1], "https://login.mailchimp.com/oauth2/metadata")
        self.assertEqual(first.kwargs["headers"]["Authorization"], "OAuth tok123")
        self.assertEqual(second.args[1], "https://us6.api.mailchimp.com/3.0/lists")
        self.assertEqual(second.kwargs["headers"]["Authorization"], "Bearer tok123")
        self.assertNotIn("auth", second.kwargs)

    def test_dc_given_skips_metadata(self):
        client = MailchimpClient({"access_token": "tok123", "dc": "us21"})
        with patch.object(client._MailchimpClient__session, "request", return_value=_response(200, {"ok": 1})) as request:
            client.get("/", endpoint="ping")
        self.assertEqual(request.call_count, 1)
        self.assertEqual(request.call_args.args[1], "https://us21.api.mailchimp.com/3.0/")
        self.assertEqual(request.call_args.kwargs["headers"]["Authorization"], "Bearer tok123")

    def test_token_wins_over_key(self):
        client = MailchimpClient({"access_token": "tok123", "api_key": "key-us1", "dc": "us2"})
        with patch.object(client._MailchimpClient__session, "request", return_value=_response(200, {"ok": 1})) as request:
            client.get("/", endpoint="ping")
        self.assertEqual(request.call_args.kwargs["headers"]["Authorization"], "Bearer tok123")
        self.assertNotIn("auth", request.call_args.kwargs)

    def test_revoked_token_in_a_200_is_an_auth_error_without_the_token(self):
        client = MailchimpClient({"access_token": "secret-token-value"})
        revoked = _response(200, {"error": "invalid_token", "error_description": "Unable to load login and user"})
        with patch.object(client._MailchimpClient__session, "request", return_value=revoked) as request:
            with self.assertRaises(MailchimpAuthError) as caught:
                client.get("/lists", endpoint="lists")
        self.assertEqual(request.call_count, 1)
        self.assertIn("invalid_token", str(caught.exception))
        self.assertIn("sign in to Mailchimp again", str(caught.exception))
        self.assertNotIn("secret-token-value", str(caught.exception))

    def test_refused_token_401_says_sign_in(self):
        client = MailchimpClient({"access_token": "tok", "dc": "us1"})
        with patch.object(client._MailchimpClient__session, "request", return_value=_response(401, {"title": "API Key Invalid"})):
            with self.assertRaises(MailchimpAuthError) as caught:
                client.get("/", endpoint="ping")
        self.assertIn("refused the sign-in", str(caught.exception))
