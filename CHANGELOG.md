# Changelog

# 1.5.0+aria.3 (growth-nirvana, the `aria` branch)
  * New stream `reports_sent_to` (`GET /reports/{campaign_id}/sent-to`): every recipient of each sent campaign, with or without activity (status sent/hard/soft, open_count, last_open, absplit_group), keyed (campaign_id, email_id). Fivetran's `campaign_recipient` equivalent; `reports_email_activity` has rows only for opens, clicks and bounces
  * A campaign sent more than 30 days ago is read once more and then marked settled (`bookmarks.reports_sent_to.<campaign id>.settled`) and skipped, so a run doesn't re-read every recipient ever sent. Only when the stream is selected; other streams are unchanged
  * A/B (variate) campaigns: each sent parent's `variate_settings.winning_campaign_id` (the "variate-child" campaign Mailchimp sends to the rest of the audience, which `/campaigns?status=sent` never lists) is added to the campaign ids, so its `reports_email_activity`, `unsubscribes` and `reports_sent_to` are read too. The parent's own email activity is empty once the winner is sent. The `campaigns` stream itself is unchanged (variate_settings is read, not written)
  * A/B test combinations: each variate parent's `variate_settings.combinations[].id` is read too. Mailchimp keeps the test phase's email activity, unsubscribes and recipients under the combination's id (`/reports/{combination id}/...`), not the parent's, so they are read that way and written under the parent's `campaign_id` with the new `combination_id` column set (null on every other row), as Fivetran's `campaign_recipient(_activity)` have them

# 1.5.0+aria.2 (growth-nirvana, the `aria` branch)
  * `access_token` (an OAuth token: Mailchimp's never expire) signs in as well as `api_key`, and wins when both are set: API calls send `Authorization: Bearer <token>`; the data center comes from `dc` when given, else from Mailchimp's OAuth metadata (`api_endpoint`)
  * A revoked token (metadata answers 200 `{"error": "invalid_token"}`, or a 401) fails at once as an auth error saying to sign in again, never the token or Mailchimp's answer

# 1.5.0+aria.1 (growth-nirvana, the `aria` branch)
  * `max_concurrency` (1-10, Mailchimp's limit per key): after the first page, a collection's pages are fetched side by side and still written in order (at most that many pages held)
  * One `REQUEST FAILED {json}` line per request given up on (tap, stream, status, Mailchimp's title as one word, attempts, seconds), never the key or URL; 429/5xx/timeouts still retried with back-off first
  * `list_members` bookmarks live under `bookmarks.list_members.<list id>` (were under `lists`), so a state's bookmark for a stream is that stream's own progress
  * `email_activity_lookback_days`: each campaign's activity is re-read from its bookmark less this many days (never before start_date)
  * The email activity archive: each operation's response is dropped once its rows are out

# 1.4.0+aria.1 (growth-nirvana, the `aria` branch)
  * `api_key` alone signs in: the data center comes from the key's `-<dc>` suffix (`dc` still wins)
  * A refused key (HTTP 401) fails at once with Mailchimp's title, never retried, never the key
  * `list_members`: oldest change first (`sort_field=last_changed`), so the bookmark never passes a member a later page holds
  * `list_segment_members` rows carry `segment_id`; keys `list_id, segment_id, id` (`list_segments`: `list_id, id`)
  * `batch_wait_seconds`: how long to wait for a `reports_email_activity` batch (default 12 hours)
  * The batch archive's pre-signed URL is logged without its signature


# 1.4.0
  * Allow nullable object fields (e.g. `merge_fields`, `interests`) in stream JSON Schemas [#77](https://github.com/singer-io/tap-mailchimp/pull/77)
  * Raise a descriptive error when OAuth metadata response is missing `api_endpoint` instead of a silent `KeyError`
  * Adds standard metadata
  * Bump dependencies requests to 2.34.2 and singer-python to 6.8.0
  * Exclude 403-inaccessible streams from catalog during discovery

# 1.3.3
  * Bump requests to 2.33.0 for security updates [#72](https://github.com/singer-io/tap-mailchimp/pull/72)


## 1.3.2
  * Bump dependency versions for twistlock compliance [#67](https://github.com/singer-io/tap-mailchimp/pull/67)

## 1.3.1
  * Fix the JSONDecodeError exception [#66](https://github.com/singer-io/tap-mailchimp/pull/66)

## 1.3.0
  * Updates to run on python 3.11.7 [#65](https://github.com/singer-io/tap-mailchimp/pull/65)

## 1.2.1
  * Fixed Date Window Validation Error [#62](https://github.com/singer-io/tap-mailchimp/pull/62)

## 1.2.0
  * Date Window Implementation for reports_email_activity [#61](https://github.com/singer-io/tap-mailchimp/pull/61)

## 1 1 3
  * Request Timeout Implementation [#43](https://github.com/singer-io/tap-mailchimp/pull/43)
## 1.1.2
  * Update error message when campaign export jobs exceed the timeout to indicate it is not actually an error [#38](https://github.com/singer-io/tap-mailchimp/pull/38)

## 1.1.1
  * Add 'last_changed' as a replication key to stream 'list_members' [#31](https://github.com/singer-io/tap-mailchimp/pull/31)

## 1.1.0
  * Filter fields on the request, rather than after the response is returned [#29](https://github.com/singer-io/tap-mailchimp/pull/29)

## 1.0.3
  * Fix resume batch logic [#27](https://github.com/singer-io/tap-mailchimp/pull/27)

## 1.0.2
  * Check for current bookmark in `reports_email_activity` stream [#25](https://github.com/singer-io/tap-mailchimp/pull/25)

## 1.0.1
  * Request chunks of campaigns for email_activty reports [#21](https://github.com/singer-io/tap-mailchimp/pull/21)

## 1.0.0
  * Add `list_id` as a primary key for the `list_members` stream
  * Clean up logging

## 0.1.1
  * Improve logging to make the `reports_email_activity` sync more traceable [#18](https://github.com/singer-io/tap-mailchimp/pull/18)

## 0.1.0
  * Add `page_size` to config options to control number of records per request [#12](https://github.com/singer-io/tap-mailchimp/pull/12)

## 0.0.4
  * Raise a ClientRateLimitError when Mailchimp returns a 429 so it can run backoff

## 0.0.3
 * Use get to access dictionary [commit](https://github.com/singer-io/tap-mailchimp/commit/56dfb08eba92031cff1fb5c06237a2b00d1671d6)
