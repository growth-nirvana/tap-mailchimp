import json
import re

import backoff
import requests
import singer
from requests.adapters import HTTPAdapter
from requests.exceptions import ConnectionError, Timeout # pylint: disable=redefined-builtin
from singer import metrics

LOGGER = singer.get_logger()

REQUEST_TIMEOUT = 300
TAP_NAME = 'tap-mailchimp'
# Mailchimp allows 10 simultaneous connections per API key.
MAX_CONCURRENCY = 10
# What a REQUEST FAILED line may carry of Mailchimp's error title: code-like words only.
_ERROR_CODE = re.compile(r'^[A-Za-z][A-Za-z0-9 ]{0,60}$')

class MailchimpError(Exception):
    """A failed response: its HTTP status and Mailchimp's short title, never the key."""
    status = None
    title = None

    def __init__(self, message='', status=None, title=None):
        super().__init__(message)
        self.status = status
        self.title = title

class MailchimpForbiddenError(MailchimpError):
    pass

class ClientRateLimitError(MailchimpError):
    pass

class Server5xxError(MailchimpError):
    pass

class MailchimpAuthError(MailchimpError):
    """Mailchimp refused the API key or access token (401). Never carries the key."""

def request_failure(endpoint, status=None, title=None, attempts=1, seconds=None):
    """The fields of one REQUEST FAILED line: the tap, stream, HTTP status, a short error code
    (Mailchimp's title as one word), attempts and seconds. Never the key, URL or message."""
    out = {'tap': TAP_NAME, 'attempts': int(attempts)}
    if endpoint:
        out['stream'] = re.sub(r'[^A-Za-z0-9_]', '_', str(endpoint))[:128]
    if status is not None:
        out['status'] = int(status)
    if isinstance(title, str) and _ERROR_CODE.match(title):
        out['error'] = re.sub(r'\s+', '_', title.strip())
    if seconds is not None:
        out['seconds'] = round(float(seconds), 1)
    return out

def log_request_failed(endpoint, status=None, title=None, attempts=1, seconds=None):
    # One line: the runner reads the last REQUEST FAILED line a tap logs.
    LOGGER.error('REQUEST FAILED %s', json.dumps(
        request_failure(endpoint, status, title, attempts, seconds), sort_keys=True))

def _gave_up(details):
    """backoff's on_giveup: the retried request failed for the last time."""
    error = details.get('exception')
    log_request_failed(details.get('kwargs', {}).get('endpoint'),
                       getattr(error, 'status', None),
                       getattr(error, 'title', None) or (type(error).__name__ if error else None),
                       details.get('tries', 1),
                       details.get('elapsed'))

METADATA_URL = 'https://login.mailchimp.com/oauth2/metadata'
_DC = re.compile(r'^[a-z]+[0-9]+$')

def data_center(config):
    """The data center an API key belongs to: `dc` when given, else the key's suffix
    (Mailchimp keys end in -<dc>, e.g. ...-us21)."""
    if config.get('dc'):
        return str(config['dc']).strip()
    key = str(config.get('api_key') or '').strip()
    _, sep, suffix = key.rpartition('-')
    if not sep or not re.fullmatch(r'[a-z]+[0-9]+', suffix):
        raise MailchimpAuthError(
            'The Mailchimp API key has no data center suffix (keys end in -us1, -us21, ...); '
            'copy the whole key from Account > Extras > API keys')
    return suffix

def _title(response):
    """Mailchimp's short error title ("API Key Invalid"), never the request or the key."""
    try:
        title = (response.json() or {}).get('title')
    except ValueError:
        title = None
    return title if isinstance(title, str) else None

# pylint: disable=R0902
class MailchimpClient:
    def __init__(self, config):
        self.__user_agent = config.get('user_agent')
        # An OAuth access token (Mailchimp's never expire) or an API key; the token wins.
        self.__access_token = (config.get('access_token') or '').strip() or None
        self.__api_key = (config.get('api_key') or '').strip() or None
        self.__session = requests.Session()
        # Pages of one endpoint are fetched side by side (sync.fetch_pages), at most this many at
        # once; Mailchimp allows 10 connections per key.
        self.max_concurrency = max(1, min(MAX_CONCURRENCY, int(config.get('max_concurrency') or 1)))
        adapter = HTTPAdapter(pool_connections=MAX_CONCURRENCY, pool_maxsize=MAX_CONCURRENCY)
        self.__session.mount('https://', adapter)
        self.__base_url = None
        self.page_size = int(config.get('page_size', '1000'))
        # How long to wait for a batch (reports_email_activity) to finish: a runner whose run has
        # a time limit stops waiting first, so the run fails as itself and the next one resumes
        # the batch from the state.
        self.batch_wait_seconds = int(config.get('batch_wait_seconds') or 43200)
        # reports_email_activity re-reads this many days before each campaign's bookmark.
        self.email_activity_lookback_days = float(config.get('email_activity_lookback_days') or 0)

        # performs date-window calculation for fetching campaigns
        try:
            date_window_duration = int(config.get('email_activity_date_window') or 0)
            self.adjusted_start_date = False if date_window_duration == 0 else \
                (singer.utils.now().date() - singer.utils.datetime.timedelta(days = date_window_duration))
        # Raises TypeError for None / Null Value
        # Raises ValueError for "" / bool value
        except (ValueError, TypeError):
            LOGGER.info("Invalid Value: %s, for date windowing", config.get('email_activity_date_window', 0))
            LOGGER.critical("Date windowing disabled")
            self.adjusted_start_date = False
        # Set request timeout to config param `request_timeout` value.
        # If value is 0,"0","" or not passed then it set default to 300 seconds.
        config_request_timeout = config.get('request_timeout')
        if config_request_timeout and float(config_request_timeout):
            self.__request_timeout = float(config_request_timeout)
        else:
            self.__request_timeout = REQUEST_TIMEOUT

        if not self.__access_token and self.__api_key:
            self.__base_url = 'https://{}.api.mailchimp.com'.format(
                data_center(config))
        elif self.__access_token and config.get('dc') and _DC.match(str(config['dc']).strip()):
            # The data center is known (the runner read it at sign-in): no metadata call.
            self.__base_url = 'https://{}.api.mailchimp.com'.format(str(config['dc']).strip())

    def __enter__(self):
        return self

    def __exit__(self, type, value, traceback): # pylint: disable=redefined-builtin
        self.__session.close()

    def get_base_url(self):
        """An OAuth token's API endpoint (https://<dc>.api.mailchimp.com), from Mailchimp's
        metadata. A refused token is an auth error; the token and the answer are never logged."""
        data = self.request('GET', url=METADATA_URL, endpoint='base_url')
        # The metadata endpoint can answer 200 with {"error": "invalid_token"} for a revoked
        # token, so the body says whether it worked, not the status.
        if not isinstance(data, dict) or not data.get('api_endpoint'):
            error = data.get('error') if isinstance(data, dict) else None
            log_request_failed('base_url', 401, error if isinstance(error, str) else 'no_api_endpoint')
            raise MailchimpAuthError(
                'Mailchimp refused the sign-in ({}); sign in to Mailchimp again'.format(
                    error if isinstance(error, str) and re.fullmatch(r'[a-z_]{1,40}', error) else 'no API endpoint'),
                401, error if isinstance(error, str) else None)
        self.__base_url = str(data['api_endpoint']).rstrip('/')

    @backoff.on_exception(backoff.expo,
                          Timeout, # Backoff for request timeout
                          max_tries=5,
                          factor=2,
                          on_giveup=_gave_up)
    @backoff.on_exception(backoff.expo,
                          (Server5xxError, ClientRateLimitError, ConnectionError),
                          max_tries=6,
                          factor=3,
                          on_giveup=_gave_up)
    def request(self, method, path=None, url=None, s3=False, **kwargs):
        if url is None and self.__base_url is None:
            self.get_base_url()

        if url is None and path:
            url = self.__base_url + '/3.0' + path

        # Left in kwargs for backoff's handlers (the REQUEST FAILED line names the stream).
        endpoint = kwargs.get('endpoint')
        kwargs = {k: v for k, v in kwargs.items() if k != 'endpoint'}

        if 'headers' not in kwargs:
            kwargs['headers'] = {}

        if not s3:
            if self.__access_token:
                # Mailchimp's metadata endpoint takes "OAuth <token>"; the API takes a Bearer token.
                scheme = 'OAuth' if url == METADATA_URL else 'Bearer'
                kwargs['headers']['Authorization'] = '{} {}'.format(scheme, self.__access_token)
            elif self.__api_key:
                kwargs['auth'] = ('', self.__api_key)
            else:
                raise Exception('`access_token` or `api_key` required')

        if self.__user_agent:
            kwargs['headers']['User-Agent'] = self.__user_agent

        if s3:
            kwargs['stream'] = True

        with metrics.http_request_timer(endpoint) as timer:
            # The batch archive is a pre-signed S3 URL: log where it is, never its signature.
            logged_url = url.split('?', 1)[0] if s3 else url
            LOGGER.info("Executing %s request to %s with params: %s", method, logged_url, kwargs.get('params'))
            response = self.__session.request(method, url, timeout=self.__request_timeout, **kwargs) # Pass request timeout
            timer.tags[metrics.Tag.http_status_code] = response.status_code

        status = response.status_code
        if status >= 500:
            raise Server5xxError('Mailchimp server error {}'.format(status), status, _title(response))

        if status == 429:
            raise ClientRateLimitError('Mailchimp rate limit (status 429 Too Many Requests)', status, _title(response))

        if status >= 400:
            title = _title(response)
            if status != 403:  # 403: discovery leaves the stream out; not a failure
                log_request_failed(endpoint, status, title)
            if status == 401:
                if self.__access_token:
                    raise MailchimpAuthError(
                        'Mailchimp refused the sign-in (error 401 Unauthorized{}); sign in to Mailchimp again'.format(
                            ': ' + title if title else ''), status, title)
                raise MailchimpAuthError(
                    'Mailchimp refused the API key (error 401 Unauthorized{}); add a working key'.format(
                        ': ' + title if title else ''), status, title)
            if status == 403:
                raise MailchimpForbiddenError(
                    'HTTP-error-code: 403, Error: {}'.format(response.text), status, title)

        response.raise_for_status()

        if s3:
            return response

        return response.json()

    def get(self, path, **kwargs):
        return self.request('GET', path=path, **kwargs)

    def post(self, path, **kwargs):
        return self.request('POST', path=path, **kwargs)
