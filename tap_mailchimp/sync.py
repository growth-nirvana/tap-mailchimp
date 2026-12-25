import datetime
import json
import time
import random
import tarfile
from collections import deque
from concurrent.futures import ThreadPoolExecutor

import singer
from singer import metrics, metadata, Transformer
from singer.utils import strptime_to_utc, should_sync_field
from requests.exceptions import HTTPError

LOGGER = singer.get_logger()

MIN_RETRY_INTERVAL = 2 # 2 seconds
MAX_RETRY_INTERVAL = 300 # 5 minutes
MAX_RETRY_ELAPSED_TIME = 43200 # 12 hours

# Break up reports_email_activity batches to iterate over chunks
EMAIL_ACTIVITY_BATCH_SIZE = 100

# A campaign's recipients (reports_sent_to) are read again every run until the campaign was sent
# this many days ago; read once after that, they are settled and skipped (bookmark
# reports_sent_to.<campaign id>.settled), so a run does not re-read every recipient ever sent.
SENT_TO_SETTLED_DAYS = 30

# A/B (variate) test combination id -> its parent campaign id. Mailchimp reports a test
# combination's email activity, unsubscribes and recipients under the combination's own id
# (/reports/{combination id}/...), not under the parent's. Rows read that way are written
# under the parent's campaign_id with the combination's id in combination_id, as Fivetran does.
COMBINATION_PARENTS = {}

# Fields the tap fills itself: never asked of Mailchimp.
TAP_FILLED_FIELDS = {'combination_id'}

def attribute_combination(record):
    """A row read under a test combination's id is the parent campaign's row."""
    parent = COMBINATION_PARENTS.get(record.get('campaign_id'))
    if parent:
        record['combination_id'] = record['campaign_id']
        record['campaign_id'] = parent
    return record

class BatchExpiredError(Exception):
    pass

def next_sleep_interval(previous_sleep_interval):
    min_interval = previous_sleep_interval or MIN_RETRY_INTERVAL
    max_interval = previous_sleep_interval * 2 or MIN_RETRY_INTERVAL
    return min(MAX_RETRY_INTERVAL, random.randint(min_interval, max_interval))

def write_schema(catalog, stream_name):
    stream = catalog.get_stream(stream_name)
    schema = stream.schema.to_dict()
    singer.write_schema(stream_name, schema, stream.key_properties)

def process_records(catalog,
                    stream_name,
                    records,
                    persist=True,
                    bookmark_field=None,
                    max_bookmark_field=None):
    stream = catalog.get_stream(stream_name)
    schema = stream.schema.to_dict()
    stream_metadata = metadata.to_map(stream.metadata)
    with metrics.record_counter(stream_name) as counter, Transformer() as transformer:
        for record in records:
            if bookmark_field:
                if max_bookmark_field is None or \
                   record[bookmark_field] > max_bookmark_field:
                    max_bookmark_field = record[bookmark_field]
            if persist:
                record = transformer.transform(record,
                                               schema,
                                               stream_metadata)
                singer.write_record(stream_name, record)
                counter.increment()
        return max_bookmark_field

def get_bookmark(state, path, default):
    dic = state
    for key in ['bookmarks'] + path:
        if key in dic:
            dic = dic[key]
        else:
            return default
    return dic

def nested_set(dic, path, value):
    for key in path[:-1]:
        dic = dic.setdefault(key, {})
    dic[path[-1]] = value

def write_bookmark(state, path, value):
    nested_set(state, ['bookmarks'] + path, value)
    singer.write_state(state)

def sync_endpoint(client,
                  catalog,
                  state,
                  start_date,
                  stream_name,
                  persist,
                  path,
                  data_key,
                  static_params,
                  bookmark_path,
                  bookmark_query_field,
                  bookmark_field,
                  parent_ids=None,
                  send_times=None):
    bookmark_path = bookmark_path + ['datetime']
    last_datetime = get_bookmark(state, bookmark_path, start_date)
    ids = []
    max_bookmark_field = last_datetime

    def transform(record):
        _id = record.get('id')
        if _id:
            ids.append(_id)
            if send_times is not None:
                send_times[_id] = record.get('send_time')
        # An A/B (variate) campaign sends its winner as a separate "variate-child" campaign,
        # which /campaigns?status=sent never lists, and the parent's own email activity is
        # empty once the winner is sent. Carry the winner's id along with the parent's, so
        # its activity and recipients are read too.
        variate = record.pop('variate_settings', None) or {}
        winner = variate.get('winning_campaign_id')
        if stream_name == 'campaigns' and winner and winner != _id and winner not in ids:
            ids.append(winner)
            if send_times is not None:
                send_times[winner] = record.get('send_time')
        # Each test combination's own activity, unsubscribes and recipients (the test phase,
        # before the winner went out) are read under the combination's id and written under
        # the parent's.
        if stream_name == 'campaigns' and _id:
            for combination in variate.get('combinations') or []:
                combination_id = (combination or {}).get('id')
                if combination_id and combination_id != _id and combination_id not in ids:
                    COMBINATION_PARENTS[combination_id] = _id
                    ids.append(combination_id)
                    if send_times is not None:
                        send_times[combination_id] = record.get('send_time')
        attribute_combination(record)
        record.pop('_links', None)
        # Ids of the parents the path was built from (list_segment_members' segment_id).
        for field, value in (parent_ids or {}).items():
            record[field] = str(value)
        return record

    write_schema(catalog, stream_name)

    params = dict(static_params)
    if bookmark_query_field:
        params[bookmark_query_field] = last_datetime
    params['fields'] = format_selected_fields(
        catalog, stream_name, data_key, skip=set(parent_ids or {}),
        extra_fields=[data_key + '.variate_settings.winning_campaign_id',
                      data_key + '.variate_settings.combinations.id']
        if stream_name == 'campaigns' else None)
    LOGGER.info('%s - Syncing %s%s', stream_name, path,
                ' since {}'.format(last_datetime) if bookmark_query_field else '')

    for raw_records in fetch_pages(client, path, params, data_key, stream_name):
        max_bookmark_field = process_records(catalog,
                                             stream_name,
                                             map(transform, raw_records),
                                             persist=persist,
                                             bookmark_field=bookmark_field,
                                             max_bookmark_field=max_bookmark_field)

        if bookmark_field:
            write_bookmark(state,
                           bookmark_path,
                           max_bookmark_field)

    return ids

def fetch_pages(client, path, params, data_key, stream_name):
    """Every page of a collection, in order, each a list of records.

    The first page says how many items there are (total_items); the rest are fetched side by
    side, client.max_concurrency at a time (Mailchimp allows 10 connections per key), and still
    yielded in offset order, so bookmarks written after each page only move forward. At most
    max_concurrency pages are held at once. Without total_items, pages are read one by one until
    a short page."""
    page_size = client.page_size

    def get(offset):
        return client.get(path, params={**params, 'count': page_size, 'offset': offset},
                          endpoint=stream_name)

    first = get(0)
    records = first.get(data_key) or []
    total = first.get('total_items')
    yield records
    if len(records) < page_size:
        return
    if not isinstance(total, int) or client.max_concurrency <= 1:
        offset = page_size
        while True:
            records = get(offset).get(data_key) or []
            yield records
            if len(records) < page_size:
                return
            offset += page_size
    offsets = list(range(page_size, total, page_size))
    pages = len(offsets) + 1
    with ThreadPoolExecutor(max_workers=client.max_concurrency) as pool:
        pending = deque()
        upcoming = iter(offsets)
        for offset in upcoming:
            pending.append((offset, pool.submit(get, offset)))
            if len(pending) >= client.max_concurrency:
                break
        done = 1
        while pending:
            offset, future = pending.popleft()
            records = future.result().get(data_key) or []
            done += 1
            if done % 10 == 0 or done == pages:
                LOGGER.info('%s - %s: page %s of %s (%s items)', stream_name, path, done, pages, total)
            nxt = next(upcoming, None)
            if nxt is not None:
                pending.append((nxt, pool.submit(get, nxt)))
            yield records

def get_dependants(endpoint_config):
    dependants = endpoint_config.get('dependants', [])
    for stream_name, child_endpoint_config in endpoint_config.get('children', {}).items():
        dependants.append(stream_name)
        dependants += get_dependants(child_endpoint_config)
    return dependants

def sync_stream(client,
                catalog,
                state,
                start_date,
                streams_to_sync,
                id_bag,
                stream_name,
                endpoint_config,
                bookmark_path=None,
                id_path=None):
    if not bookmark_path:
        bookmark_path = [stream_name]
    if not id_path:
        id_path = []

    send_times = {}
    dependants = get_dependants(endpoint_config)
    should_stream, should_persist = should_sync_stream(streams_to_sync,
                                                       dependants,
                                                       stream_name)
    if should_stream:
        path = endpoint_config.get('path').format(*id_path)
        stream_ids = sync_endpoint(client,
                                   catalog,
                                   state,
                                   start_date,
                                   stream_name,
                                   should_persist,
                                   path,
                                   endpoint_config.get('data_path', stream_name),
                                   endpoint_config.get('params', {}),
                                   bookmark_path,
                                   endpoint_config.get('bookmark_query_field'),
                                   endpoint_config.get('bookmark_field'),
                                   parent_ids={field: id_path[index] for field, index
                                               in endpoint_config.get('parent_ids', {}).items()},
                                   send_times=send_times)

        if endpoint_config.get('store_ids'):
            id_bag[stream_name] = stream_ids

        children = endpoint_config.get('children')
        if children:
            for child_stream_name, child_endpoint_config in children.items():
                settled_days = child_endpoint_config.get('settled_after_days')
                for _id in stream_ids:
                    if settled_days is not None and \
                       get_bookmark(state, [child_stream_name, _id, 'settled'], False):
                        continue
                    sync_stream(client,
                                catalog,
                                state,
                                start_date,
                                streams_to_sync,
                                id_bag,
                                child_stream_name,
                                child_endpoint_config,
                                # Under the child's own name (bookmarks.list_members.<list id>), so
                                # a state's bookmark for a stream is that stream's progress only.
                                bookmark_path=[child_stream_name] + id_path + [_id],
                                id_path=id_path + [_id])
                    if settled_days is not None and \
                       child_stream_name in streams_to_sync['selected_streams'] and \
                       is_settled(send_times.get(_id), settled_days):
                        write_bookmark(state, [child_stream_name, _id, 'settled'], True)

def is_settled(send_time, days, now=None):
    """True when send_time (an ISO date-time) is more than `days` days before now."""
    if not send_time:
        return False
    try:
        sent = strptime_to_utc(send_time)
    except (ValueError, TypeError):
        return False
    now = now or datetime.datetime.now(datetime.timezone.utc)
    return now - sent > datetime.timedelta(days=days)

def get_batch_info(client, batch_id):
    try:
        return client.get(
            '/batches/{}'.format(batch_id),
            endpoint='get_batch_info')
    except HTTPError as e:
        if e.response.status_code == 404:
            raise BatchExpiredError('Batch {} expired'.format(batch_id)) from e
        raise e

def write_activity_batch_bookmark(state, batch_id):
    write_bookmark(state, ['reports_email_activity_last_run_id'], batch_id)

def poll_email_activity(client, state, batch_id):
    sleep = 0
    start_time = time.time()
    while True:
        data = get_batch_info(client, batch_id)

        ## needs to update frequently for target-stitch to capture state
        write_activity_batch_bookmark(state, batch_id)

        progress = ''
        if data['total_operations'] > 0:
            progress = ' ({}/{} {:.2f}%)'.format(
                data['finished_operations'],
                data['total_operations'],
                (data['finished_operations'] / data['total_operations']) * 100.0)

        LOGGER.info('reports_email_activity - Job polling: %s - %s%s',
                    data['id'],
                    data['status'],
                    progress)

        if data['status'] == 'finished':
            return data
        elif (time.time() - start_time) > client.batch_wait_seconds:
            message = 'Mailchimp campaigns export is still in progress after {} seconds. Will continue with this export on the next sync.'.format(client.batch_wait_seconds)
            LOGGER.error(message)
            raise Exception(message)

        sleep = next_sleep_interval(sleep)
        LOGGER.info('campaigns - status: %s, sleeping for %s seconds',
                    data['status'],
                    sleep)
        time.sleep(sleep)

def stream_email_activity(client, catalog, state, archive_url):
    stream_name = 'reports_email_activity'

    def transform_activities(records):
        for record in records:
            if 'activity' in record:
                if '_links' in record:
                    del record['_links']
                record_template = dict(record)
                del record_template['activity']

                for activity in record['activity']:
                    new_activity = dict(record_template)
                    for key, value in activity.items():
                        new_activity[key] = value
                    yield attribute_combination(new_activity)

    write_schema(catalog, stream_name)

    failed_campaign_ids = []
    with client.request('GET', url=archive_url, s3=True, endpoint='s3') as response:
        with tarfile.open(mode='r|gz', fileobj=response.raw) as tar:
            file = tar.next()
            while file:
                if file.isfile():
                    try:
                        rawoperations = tar.extractfile(file)
                        file_content = rawoperations.read().decode('utf-8')
                        operations = json.loads(file_content)
                        file_content = ''  # parsed: free the text before the records go out
                    except json.JSONDecodeError as e:
                        if e.args[0] == 'Expecting value: line 1 column 1 (char 0)' and len(file_content.strip()) == 0:
                            LOGGER.info("Skipping the empty file: %s", file.name)
                            operations = []
                        else:
                            raise Exception("Invalid file format: %s" % file.name) from e

                    # Oldest first, each operation's response dropped once its records are out,
                    # so a file of big campaigns is held once (parsed), not twice.
                    operations.reverse()
                    i = -1
                    while operations:
                        operation = operations.pop()
                        i += 1
                        campaign_id = operation['operation_id']
                        last_bookmark = state.get('bookmarks', {}).get(stream_name, {}).get(campaign_id)
                        LOGGER.info("reports_email_activity - [batch operation %s] Processing records for campaign %s", i, campaign_id)
                        if operation['status_code'] != 200:
                            failed_campaign_ids.append(campaign_id)
                        else:
                            body = json.loads(operation.pop('response'))
                            email_activities = body.pop('emails')
                            del body
                            max_bookmark_field = process_records(
                                catalog,
                                stream_name,
                                transform_activities(email_activities),
                                bookmark_field='timestamp',
                                max_bookmark_field=last_bookmark)
                            write_bookmark(state,
                                           [stream_name, campaign_id],
                                           max_bookmark_field)
                file = tar.next()
    return failed_campaign_ids

def email_activity_since(bookmark, start_date, lookback_days):
    """Where a campaign's activity is read from: its bookmark (the latest event seen) less
    lookback_days, for events Mailchimp records late; never before start_date. No bookmark:
    start_date. Rows read twice are the same events (the loader keeps one per key)."""
    if not bookmark:
        return start_date
    if not lookback_days:
        return bookmark
    since = strptime_to_utc(bookmark) - datetime.timedelta(days=lookback_days)
    since = max(since, strptime_to_utc(start_date))
    return since.strftime('%Y-%m-%dT%H:%M:%SZ')

def sync_email_activity(client, catalog, state, start_date, campaign_ids, batch_id=None):
    if batch_id:
        LOGGER.info('reports_email_activity - Picking up previous run: %s', batch_id)
    else:
        LOGGER.info('reports_email_activity - Starting sync')

        extra_fields = ['emails.activity']

        formatted_field_names = format_selected_fields(catalog, 'reports_email_activity', 'emails', extra_fields)

        operations = []
        for campaign_id in campaign_ids:
            since = email_activity_since(
                get_bookmark(state, ['reports_email_activity', campaign_id], None),
                start_date, client.email_activity_lookback_days)
            operations.append({
                'method': 'GET',
                'path': '/reports/{}/email-activity'.format(campaign_id),
                'operation_id': campaign_id,
                'params': {
                    'since': since,
                    'fields': formatted_field_names
                }
            })

        data = client.post(
            '/batches',
            json={
                'operations': operations
            },
            endpoint='create_actvity_export')

        batch_id = data['id']

        LOGGER.info('reports_email_activity - Job running: %s', batch_id)

        write_activity_batch_bookmark(state, batch_id)

    data = poll_email_activity(client, state, batch_id)

    LOGGER.info('reports_email_activity - Batch job complete: took %.2fs minutes',
                (strptime_to_utc(data['completed_at']) - strptime_to_utc(data['submitted_at'])).total_seconds() / 60)

    failed_campaign_ids = stream_email_activity(client,
                                                catalog,
                                                state,
                                                data['response_body_url'])
    if failed_campaign_ids:
        LOGGER.warning("reports_email_activity - operations failed for campaign_ids: %s", failed_campaign_ids)

    write_activity_batch_bookmark(state, None)

def get_selected_streams(catalog):
    selected_streams = set()
    for stream in catalog.streams:
        mdata = metadata.to_map(stream.metadata)
        root_metadata = mdata.get(())
        if root_metadata and root_metadata.get('selected') is True:
            selected_streams.add(stream.tap_stream_id)
    return list(selected_streams)

def format_selected_fields(catalog, stream_name, data_key, extra_fields=None, skip=()):
    """Given a catalog with selected metadata return a comma separated string
    of the `data_key.field_name` for every selected field in the catalog plus
    the `extra_fields` defined below

    The result of this function is expected to be passed to the API as the
    value of the `fields` parameter

    We add '<data_key>' to the beginning of all the selected fields because
    fields are nested under the '<data_key>' key in the response object.
    """
    mdata = metadata.to_map(catalog.get_stream(stream_name).metadata)
    fields = catalog.get_stream(stream_name).schema.properties.keys()
    formatted_field_names = []
    for field in fields:
        if field in skip or field in TAP_FILLED_FIELDS:  # filled by the tap, not Mailchimp
            continue
        field_metadata = mdata.get(('properties', field))
        if should_sync_field(field_metadata.get('inclusion'), field_metadata.get('selected')):
            formatted_field_names.append(data_key+'.'+field)

    default_fields = ['_links', 'total_items', 'constraints', data_key+'.'+'_links']
    formatted_field_names += default_fields
    if extra_fields:
        formatted_field_names += extra_fields
    return ",".join(formatted_field_names)



def should_sync_stream(streams_to_sync, dependants, stream_name):
    selected_streams = streams_to_sync['selected_streams']
    should_persist = stream_name in selected_streams
    last_stream = streams_to_sync['last_stream']
    if last_stream == stream_name or last_stream is None:
        if last_stream is not None:
            streams_to_sync['last_stream'] = None
            return True, should_persist
        if should_persist or set(dependants).intersection(selected_streams):
            return True, should_persist
    return False, should_persist

def chunk_campaigns(sorted_campaigns, chunk_bookmark):
    chunk_start = chunk_bookmark * EMAIL_ACTIVITY_BATCH_SIZE
    chunk_end = chunk_start + EMAIL_ACTIVITY_BATCH_SIZE

    if chunk_bookmark > 0:
        LOGGER.info("reports_email_activity - Resuming requests starting at campaign_id %s (index %s) in chunks of %s",
                    sorted_campaigns[chunk_start],
                    chunk_start,
                    EMAIL_ACTIVITY_BATCH_SIZE)

    done = False
    while not done:
        current_chunk = sorted_campaigns[chunk_start:chunk_end]
        done = len(current_chunk) == 0
        if not done:
            end_index = min(chunk_end, len(sorted_campaigns))
            LOGGER.info("reports_email_activity - Will request for campaign_ids from %s to %s (index %s to %s)",
                        sorted_campaigns[chunk_start],
                        sorted_campaigns[end_index - 1],
                        chunk_start,
                        end_index - 1)
            yield current_chunk
        chunk_start = chunk_end
        chunk_end += EMAIL_ACTIVITY_BATCH_SIZE

def write_email_activity_chunk_bookmark(state, current_bookmark, current_index, sorted_campaigns):
    # Bookmark next chunk because the current chunk will be saved in batch_id
    # Index is relative to current bookmark
    next_chunk = current_bookmark + current_index + 1
    if next_chunk * EMAIL_ACTIVITY_BATCH_SIZE < len(sorted_campaigns):
        write_bookmark(state, ['reports_email_activity_next_chunk'], next_chunk)
    else:
        write_bookmark(state, ['reports_email_activity_next_chunk'], 0)

def check_and_resume_email_activity_batch(client, catalog, state, start_date):
    batch_id = get_bookmark(state, ['reports_email_activity_last_run_id'], None)

    if batch_id:
        try:
            data = get_batch_info(client, batch_id)
            if data['status'] == 'finished' and not data['response_body_url']:
                LOGGER.info('reports_email_activity - Previous run from state (%s) is empty, retrying.',
                            batch_id)
                return
        except BatchExpiredError:
            LOGGER.info('reports_email_activity - Previous run from state expired: %s',
                        batch_id)
            return

        # Resume from bookmarked job_id, then if completed, issue a new batch for processing.
        campaigns = [] # Don't need a list of campaigns if resuming
        sync_email_activity(client, catalog, state, start_date, campaigns, batch_id)

def fetch_recent_campaigns(client, catalog, state, campaigns_config):
    return sync_endpoint(client, catalog, state,
                         client.adjusted_start_date,  # adjusted start date
                         "campaigns", False, # persist set to false (fetch campaign id's only)
                         campaigns_config.get('path'),
                         campaigns_config.get( 'data_path', "campaigns"),
                         campaigns_config.get('params', {}), ["campaigns"],
                         "since_send_time", #new bookmark_query_field
                         None)

def sync_reports_email_activity(streams_to_sync, id_bag, client, catalog, state, start_date, campaign_config):
    should_stream, _ = should_sync_stream(
        streams_to_sync, [], 'reports_email_activity')
    if client.adjusted_start_date:
        LOGGER.info("Fetching Campaigns since %s for email activty", client.adjusted_start_date)
        campaign_ids = fetch_recent_campaigns(client, catalog, state, campaign_config)
    else:
        campaign_ids = id_bag.get('campaigns')
    if should_stream and campaign_ids:
        # Resume previous batch, if necessary
        check_and_resume_email_activity_batch(
            client, catalog, state, start_date)
        # Chunk batch_ids, bookmarking the chunk number
        sorted_campaigns = sorted(campaign_ids)
        chunk_bookmark = int(get_bookmark(
            state, ['reports_email_activity_next_chunk'], 0))
        for i, campaign_chunk in enumerate(chunk_campaigns(sorted_campaigns, chunk_bookmark)):
            write_email_activity_chunk_bookmark(
                state, chunk_bookmark, i, sorted_campaigns)
            sync_email_activity(client, catalog, state,
                                start_date, campaign_chunk)
        # Start from the beginning next time
        write_bookmark(state, ['reports_email_activity_next_chunk'], 0)
## TODO: is current_stream being updated?

def sync(client, catalog, state, start_date):
    streams_to_sync = {
        'selected_streams': get_selected_streams(catalog),
        'last_stream': state.get('current_stream')
    }

    if not streams_to_sync['selected_streams']:
        return

    id_bag = {}

    endpoints = {
        'lists': {
            'path': '/lists',
            'params': {
                'sort_field': 'date_created',
                'sort_dir': 'ASC'
            },
            'children': {
                'list_members': {
                    'path': '/lists/{}/members',
                    'data_path': 'members',
                    # Oldest change first: the bookmark (the latest last_changed seen) never
                    # passes a member a later page still holds, so a sync cut short resumes
                    # without a gap.
                    'params': {
                        'sort_field': 'last_changed',
                        'sort_dir': 'ASC'
                    },
                    'bookmark_query_field': 'since_last_changed',
                    'bookmark_field': 'last_changed'
                },
                'list_segments': {
                    'path': '/lists/{}/segments',
                    'data_path': 'segments',
                    'children': {
                        'list_segment_members': {
                            'path': '/lists/{}/segments/{}/members',
                            'data_path': 'members',
                            # A member is in many segments: each row names its segment.
                            'parent_ids': {'segment_id': 1}
                        }
                    }
                }
            }
        },
        'campaigns': {
            'dependants': [
                'reports_email_activity'
            ],
            'path': '/campaigns',
            'params': {
                'status': 'sent',
                'sort_field': 'send_time',
                'sort_dir': 'ASC'
            },
            'store_ids': True,
            'children': {
                'unsubscribes': {
                    'path': '/reports/{}/unsubscribed'
                },
                'reports_sent_to': {
                    'path': '/reports/{}/sent-to',
                    'data_path': 'sent_to',
                    'settled_after_days': SENT_TO_SETTLED_DAYS
                }
            }
        },
        'automations': {
            'path': '/automations'
        }
    }

    for stream_name, endpoint_config in endpoints.items():
        sync_stream(client,
                    catalog,
                    state,
                    start_date,
                    streams_to_sync,
                    id_bag,
                    stream_name,
                    endpoint_config)

    sync_reports_email_activity(streams_to_sync, id_bag, client, catalog, state, start_date, endpoints["campaigns"])
