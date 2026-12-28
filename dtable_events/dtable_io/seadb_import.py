"""Import Excel or CSV data into an existing ScaleDB table."""
import csv
import json
import logging
import math
import re
import struct
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from random import choice
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from zipfile import ZipFile

import requests
from dateutil.parser import isoparse, parse as parse_date
from openpyxl import load_workbook

from dtable_events.app.config import SEADB_PASSWORD, SEADB_SERVER_URL, SEADB_USER
from dtable_events.dtable_io.excel import parse_multiple_select
from dtable_events.dtable_io.utils import DTABLE_IO_DIR
from dtable_events.utils.constants import VALID_OPTION_TAGS

logger = logging.getLogger(__name__)
IMPORT_ROOT = Path(DTABLE_IO_DIR) / 'import-seadb-excel'
BATCH_SIZE = 500
QUERY_BATCH_SIZE = 2000
MAX_ROWS = 50000
MAX_COLUMNS = 500
MAX_CELLS = 1000000
MAX_UNCOMPRESSED_SIZE = 100 * 1024 * 1024
SUPPORTED_TYPES = {'text', 'default', 'long-text', 'number', 'rate', 'float64', 'float32',
                   'int64', 'bool', 'checkbox', 'date', 'datetime', 'single-select', 'multiple-select'}
MATCH_TYPES = SUPPORTED_TYPES - {'long-text', 'multiple-select'}


class InvalidImport(ValueError):
    error_code = 'invalid_file'


class TableNotFound(InvalidImport):
    error_code = 'table_not_found'


class ConnectionTable(InvalidImport):
    error_code = 'connection_table'


class InvalidMatchingColumns(InvalidImport):
    error_code = 'invalid_matching_columns'


class SchemaChanged(InvalidImport):
    error_code = 'schema_changed'


class NoMatchingColumns(InvalidImport):
    error_code = 'no_matching_columns'


def _identifier(name):
    return '`%s`' % name.replace('`', '``')


def _column_timezone(column, default_timezone):
    name = (column.get('data') or {}).get('timezone')
    if name:
        try:
            return ZoneInfo(name)
        except (ZoneInfoNotFoundError, TypeError, ValueError):
            pass
    return ZoneInfo(default_timezone)


def _first_instant_of_day(local, zone):
    first, last = sorted(local.replace(tzinfo=zone, fold=fold).astimezone(timezone.utc) for fold in (0, 1))
    if first.astimezone(zone).replace(tzinfo=None) >= local or last.astimezone(zone).replace(tzinfo=None) < local:
        raise InvalidImport('Invalid date')
    # The two offsets bracket the gap; find when the local day begins.
    while last - first > timedelta(microseconds=1):
        middle = first + (last - first) // 2
        if middle.astimezone(zone).replace(tzinfo=None) < local:
            first = middle
        else:
            last = middle
    if last.astimezone(zone).date() != local.date():
        raise InvalidImport('Invalid date')
    return last


def _convert(value, column, default_timezone):
    if value is None or value == '':
        return None
    kind = column['type']
    if kind in ('number', 'rate', 'float64', 'float32', 'int64'):
        if isinstance(value, bool):
            value = int(value)
        if kind == 'int64':
            try:
                number = Decimal(str(value))
            except InvalidOperation:
                return None
            if not number.is_finite():
                return None
            if number != number.to_integral_value() or not -(2**63) <= number < 2**63:
                raise InvalidImport('Invalid number')
            number = int(number)
            # The row API decodes JSON numbers as float64 before converting them to int64.
            if int(float(number)) != number:
                raise InvalidImport('Number cannot be represented exactly')
            return number
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(number):
            return None
        if kind == 'float32':
            try:
                number = struct.unpack('!f', struct.pack('!f', number))[0]
            except OverflowError:
                raise InvalidImport('Invalid number')
        return number
    if kind in ('bool', 'checkbox'):
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in ('true', 'yes', 'y', '1', 'on', 'checked', '√', 'enabled', '是', '完成'):
            return True
        return False
    if kind in ('date', 'datetime'):
        try:
            data = column.get('data') or {}
            if isinstance(value, datetime):
                parsed = value
            elif isinstance(value, date):
                parsed = datetime.combine(value, datetime.min.time())
            else:
                text = str(value).strip()
                if re.match(r'^\d{4}-\d{2}-\d{2}(?:$|[T ])', text):
                    try:
                        parsed = isoparse(text)
                    except ValueError:
                        parsed = parse_date(text, yearfirst=True, dayfirst=False)
                elif re.match(r'^\d{4}[-/.]\d{1,2}[-/.]\d{1,2}(?:$|[T ])', text):
                    parsed = parse_date(text, yearfirst=True, dayfirst=False)
                else:
                    parsed = parse_date(text, dayfirst=(data.get('format') or '').startswith('DD'))
        except (ValueError, TypeError, OverflowError, KeyError):
            return None
        try:
            if parsed.tzinfo is None:
                local = parsed
                zone = _column_timezone(column, default_timezone)
                parsed = parsed.replace(tzinfo=zone)
                if parsed.astimezone(timezone.utc).astimezone(parsed.tzinfo).replace(tzinfo=None) != local:
                    fmt = data.get('format') or 'YYYY-MM-DD'
                    if local.time() != datetime.min.time() or fmt.endswith((' HH:mm', ' HH:mm:ss')):
                        raise InvalidImport('Invalid date')
                    parsed = _first_instant_of_day(local, zone)
            return parsed.astimezone(timezone.utc).isoformat()
        except (ValueError, TypeError, OverflowError, KeyError):
            raise InvalidImport('Invalid date')
    if kind == 'multiple-select':
        return list(dict.fromkeys(parse_multiple_select(str(value).strip())))
    value = str(value).strip()
    if len(value.encode('utf-8')) > 100000:
        raise InvalidImport('Text exceeds the column limit')
    return value


def _parse_rows(source_rows, target_columns, default_timezone, is_csv=False):
    header_row = next(source_rows, ())
    header_names = list(header_row)
    if len(header_names) > MAX_COLUMNS:
        raise InvalidImport('Invalid column names')
    name_to_column = {
        column['name']: column for column in target_columns
        if column['type'] in SUPPORTED_TYPES and column['key'] != '_pk' and column['name'] in header_names
    }
    if is_csv:
        # Base selects columns by raw header, then looks up the last stripped header.
        header_names = [name.strip() for name in header_names]
    name_to_index = {name: index for index, name in enumerate(header_names)}
    matched_columns = [(name_to_index[name], column)
                       for name, column in name_to_column.items() if name in name_to_index]
    if not matched_columns:
        raise NoMatchingColumns('No matching columns in the file')

    def iter_parsed_rows():
        total_cell_count = len(header_names)
        has_data_rows = False
        for row_number, row_values in enumerate(source_rows, start=2):
            total_cell_count += max(len(header_names), len(row_values))
            if row_number > MAX_ROWS + 1 or len(row_values) > MAX_COLUMNS or total_cell_count > MAX_CELLS:
                raise InvalidImport('File exceeds the row or column limit')
            if not any(value is not None and value != '' for value in row_values):
                continue
            parsed_row = {}
            for column_index, column in matched_columns:
                try:
                    value = row_values[column_index] if column_index < len(row_values) else None
                    if is_csv and value == '' and column['type'] in ('bool', 'checkbox'):
                        value = False
                    parsed_row[column['name']] = _convert(value, column, default_timezone)
                except InvalidImport as error:
                    error.row_number = row_number
                    error.column_name = column['name']
                    raise
            has_data_rows = True
            yield parsed_row
        if not has_data_rows:
            raise InvalidImport('File has no data rows')

    return [column for _, column in matched_columns], iter_parsed_rows()


@contextmanager
def _open_rows(path, target_columns, default_timezone):
    if path.suffix == '.csv':
        try:
            with path.open('r', encoding='utf-8-sig', newline='') as source:
                first_line = source.readline()
                delimiter = ';' if first_line.count(';') > first_line.count(',') else ','
                source.seek(0)
                yield _parse_rows(csv.reader(source, delimiter=delimiter), target_columns, default_timezone, is_csv=True)
        except (UnicodeError, csv.Error) as error:
            raise InvalidImport('Invalid CSV file') from error
        return
    try:
        with ZipFile(path) as archive:
            if sum(item.file_size for item in archive.infolist()) > MAX_UNCOMPRESSED_SIZE:
                raise InvalidImport('Workbook is too large')
        workbook = load_workbook(path, read_only=True, data_only=True, keep_links=False)
    except InvalidImport:
        raise
    except Exception as error:
        raise InvalidImport('Invalid workbook') from error
    try:
        if not workbook.sheetnames:
            raise InvalidImport('Empty workbook')
        sheet = workbook[workbook.sheetnames[0]]
        # Worksheet dimensions in uploaded files can be stale or incorrect.
        sheet.reset_dimensions()
        yield _parse_rows(sheet.iter_rows(values_only=True), target_columns, default_timezone)
    finally:
        workbook.close()


def _request(session, method, url, data, deadline):
    remaining = deadline - time.time()
    if remaining <= 0:
        raise TimeoutError('Import timed out')
    response = session.request(method, url, json=data, timeout=min(35, remaining), allow_redirects=False)
    response.raise_for_status()
    return response.json()


def _ensure_options(session, base_url, table_id, columns, rows, deadline):
    for column in columns:
        if column['type'] not in ('single-select', 'multiple-select'):
            continue
        options = {option['name']: option['id'] for option in ((column.get('data') or {}).get('options') or [])}
        values = set()
        for row in rows:
            value = row.get(column['name'])
            values.update(value if isinstance(value, list) else [value] if value else [])
        for name in sorted(values - options.keys()):
            color = choice(VALID_OPTION_TAGS)
            result = _request(session, 'POST', base_url + '/column-options', {
                'table_id': table_id, 'column_key': column['key'], 'option_name': name,
                'option_data': {'color': color['color'], 'textColor': color['text_color'], 'borderColor': color['border_color']},
            }, deadline)
            options[name] = result['option_id']


def _get_table(session, base_url, table_id, deadline):
    metadata = _request(session, 'GET', base_url + '/metadata', None, deadline)
    table = next((item for item in metadata.get('tables', [])
                  if str(item.get('id') or item.get('_id') or item.get('table_id') or '') == table_id), None)
    if not table or not table.get('name'):
        return None
    columns = [
        {'key': column.get('key') or column.get('column_key') or '',
         'name': column['name'], 'type': column['type'], 'data': column.get('data') or {}}
        for column in table.get('columns') or [] if column.get('name') and column.get('type')
    ]
    return {'name': table['name'], 'columns': columns}


def _check_table(session, base_url, payload, columns, deadline):
    table = _get_table(session, base_url, payload['table_id'], deadline)
    if not table or table.get('name') != payload['table_name']:
        raise SchemaChanged('The table has changed')
    table_columns = table.get('columns', [])
    if any(column.get('name') == '_connection_source_key' for column in table_columns):
        raise SchemaChanged('Cannot import into a connection table')
    key_to_column = {column.get('key') or column.get('column_key'): column for column in table_columns}
    for column in columns:
        current_column = key_to_column.get(column['key'])
        if current_column is None:
            raise SchemaChanged('The columns have changed')
        if (current_column.get('name') != column['name']
                or current_column.get('type') != column['type']
                or (current_column.get('data') or {}) != (column.get('data') or {})):
            raise SchemaChanged('The columns have changed')


def _date_match_value(value, column, default_timezone):
    data = column.get('data') or {}
    zone = _column_timezone(column, default_timezone)
    local = datetime.fromisoformat(value).astimezone(zone)
    fmt = data.get('format') or 'YYYY-MM-DD'
    value = (local.year, local.month, local.day)
    if fmt.endswith(' HH:mm:ss'):
        return value + (local.hour, local.minute, local.second)
    if fmt.endswith(' HH:mm'):
        return value + (local.hour, local.minute)
    return value


def _match_key(row, columns, default_timezone):
    values = []
    for column in columns:
        value = row[column['name']]
        if column['type'] in ('date', 'datetime') and value is not None:
            value = _date_match_value(value, column, default_timezone)
        elif value == '':
            value = None
        values.append(value)
    return tuple(values)


def _stored_value(value, column):
    kind = column['type']
    if kind in ('date', 'datetime') and value:
        parsed = isoparse(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat()
    if kind in ('checkbox', 'bool'):
        return None if value is None else bool(value)
    if kind == 'float32' and value is not None and value != '':
        # Query JSON may use a short decimal; compare at storage precision.
        return struct.unpack('!f', struct.pack('!f', value))[0]
    return value if value != '' else None


def _match_filter(match_columns, wanted_keys):
    # Use one selective column to narrow the query. Always compare the full tuple in Python.
    predicate, parameters = '', []
    for index, column in enumerate(match_columns):
        if column['type'] not in ('text', 'default', 'single-select', 'number', 'rate', 'float64', 'int64'):
            continue
        if (column.get('data') or {}).get('compressed'):
            continue
        values = dict.fromkeys(key[index] for key in wanted_keys)
        if None in values or len(values) > BATCH_SIZE or len(values) <= len(parameters):
            continue
        predicate = '%s IN (%s)' % (_identifier(column['name']), ', '.join('?' for _ in values))
        parameters = list(values)
    return predicate, parameters


def _query_rows(session, base_url, table_name, columns, where, parameters, limit, deadline):
    selected = ', '.join(_identifier(column['name']) for column in columns)
    sql = 'SELECT `_pk`, %s FROM %s' % (selected, _identifier(table_name))
    if where:
        sql += ' WHERE ' + where
    result = _request(session, 'POST', base_url + '/query', {
        'sql': sql + ' ORDER BY `_pk` ASC LIMIT %d' % limit,
        'parameters': parameters, 'convert_keys': True,
    }, deadline)
    page = result.get('results')
    if result.get('success') is not True or not isinstance(page, list) or len(page) > limit:
        raise RuntimeError('Invalid ScaleDB query response')
    if any(type(row.get('_pk')) is not int for row in page):
        raise RuntimeError('Invalid ScaleDB primary key')
    return page


def _existing_rows(session, base_url, table_name, columns, match_columns, wanted_keys, default_timezone, deadline):
    predicate, parameters = _match_filter(match_columns, wanted_keys)
    # Without a usable filter, scan only matching columns before loading matched rows in full.
    scan_columns = columns if predicate else match_columns
    match_column_names = {column['name'] for column in match_columns}
    extra_columns = [column for column in scan_columns if column['name'] not in match_column_names]
    matched_rows = {}
    last_pk = None
    while len(matched_rows) < len(wanted_keys):
        cursor = '`_pk` > %d' % last_pk if last_pk is not None else ''
        where = ' AND '.join(filter(None, (cursor, predicate)))
        page = _query_rows(session, base_url, table_name, scan_columns, where, parameters, QUERY_BATCH_SIZE, deadline)
        if not page:
            break
        next_pk = page[-1]['_pk']
        if last_pk is not None and next_pk <= last_pk:
            raise RuntimeError('Invalid ScaleDB primary key cursor')
        last_pk = next_pk
        for row in page:
            normalized = {column['name']: _stored_value(row.get(column['name']), column) for column in match_columns}
            key = _match_key(normalized, match_columns, default_timezone)
            if key in wanted_keys and key not in matched_rows:
                normalized.update({column['name']: _stored_value(row.get(column['name']), column)
                                   for column in extra_columns})
                matched_rows[key] = (row['_pk'], normalized)
        if len(page) < QUERY_BATCH_SIZE:
            break

    if not predicate and len(match_columns) < len(columns):
        pks = [pk for pk, _ in matched_rows.values()]
        for offset in range(0, len(pks), BATCH_SIZE):
            batch = pks[offset:offset + BATCH_SIZE]
            # SeaDB decodes JSON parameters as float64. Keep the validated integer PKs exact.
            where = '`_pk` IN (%s)' % ', '.join(map(str, batch))
            rows = _query_rows(session, base_url, table_name, columns, where, [], len(batch), deadline)
            if len(rows) != len(batch):
                raise RuntimeError('ScaleDB rows changed during import')
            for row in rows:
                normalized = {column['name']: _stored_value(row.get(column['name']), column) for column in columns}
                key = _match_key(normalized, match_columns, default_timezone)
                if key not in matched_rows or matched_rows[key][0] != row['_pk']:
                    raise RuntimeError('ScaleDB rows changed during import')
                matched_rows[key] = (row['_pk'], normalized)
    return matched_rows


def _changed_fields(row, existing, columns, date_match_column_names):
    """Compare rows whose normalized matching keys are already equal."""
    changed = {}
    for column in columns:
        name = column['name']
        if name in date_match_column_names:
            continue
        value, previous = row[name], existing[name]
        if column['type'] == 'multiple-select':
            equal = set(value or []) == set(previous or [])
        else:
            equal = value == previous
        if not equal:
            changed[name] = value
    return changed


def _create_import_preview(session, base_url, payload, preview_path, deadline):
    source_path = preview_path.with_suffix('.' + payload['file_type'])
    partial_path = preview_path.with_suffix('.jsonl.tmp')
    try:
        table = _get_table(session, base_url, payload['table_id'], deadline)
        if not table:
            raise TableNotFound('Table not found')
        if any(column['name'] == '_connection_source_key' for column in table['columns']):
            raise ConnectionTable('Cannot import into a connection table')
        with _open_rows(source_path, table['columns'], payload['timezone']) as (columns, rows):
            with partial_path.open('w', encoding='utf-8') as target:
                metadata = {'columns': columns, 'table_name': table['name'], 'timezone': payload['timezone'],
                            'username': payload['username'], 'table_id': payload['table_id'], 'total_row_count': MAX_ROWS}
                # Reserve the header length using the maximum row count, then rewrite it with the actual count.
                metadata_line = json.dumps(metadata, ensure_ascii=False)
                target.write(metadata_line + '\n')
                row_count = 0
                for row_count, row in enumerate(rows, start=1):
                    target.write(json.dumps(row, ensure_ascii=False) + '\n')
                metadata['total_row_count'] = row_count
                target.seek(0)
                target.write(json.dumps(metadata, ensure_ascii=False).ljust(len(metadata_line)) + '\n')
        partial_path.rename(preview_path)
    finally:
        for path in (source_path, partial_path):
            try:
                path.unlink(missing_ok=True)
            except OSError:
                logger.exception('Failed to remove ScaleDB import file %s', path)


def _get_insert_update_rows(session, base_url, payload, columns, rows, deadline):
    """Calculate changes against current table data without writing."""
    allowed_keys = {column['key'] for column in columns if column['type'] in MATCH_TYPES and column['key'] != '_pk'}
    if not payload['match_keys'] or not payload['match_keys'].issubset(allowed_keys):
        raise InvalidMatchingColumns('Invalid matching columns')
    match_columns = [column for column in columns if column['key'] in payload['match_keys']]
    _check_table(session, base_url, payload, columns, deadline)
    unique_rows = {}
    for row in rows:
        unique_rows.setdefault(_match_key(row, match_columns, payload['timezone']), row)
    existing_rows = _existing_rows(session, base_url, payload['table_name'], columns, match_columns,
                                   unique_rows, payload['timezone'], deadline)
    date_match_column_names = {column['name'] for column in match_columns
                               if column['type'] in ('date', 'datetime')}
    inserts, updates = [], []
    for key, row in unique_rows.items():
        match = existing_rows.get(key)
        if match:
            changes = _changed_fields(row, match[1], columns, date_match_column_names)
            if changes:
                updates.append({'pk': match[0], 'row': changes})
        else:
            inserts.append(row)
    return inserts, updates


def _check_import(session, base_url, payload, columns, rows, deadline, state):
    inserts, updates = _get_insert_update_rows(session, base_url, payload, columns, rows, deadline)
    state['inserted_row_count'] = len(inserts)
    state['updated_row_count'] = len(updates)


def _append_import(session, base_url, payload, columns, rows, deadline, state, task_id, tasks_status_map):
    _check_table(session, base_url, payload, columns, deadline)
    _ensure_options(session, base_url, payload['table_id'], columns, rows, deadline)
    _append_rows(session, base_url, payload['table_id'], rows, deadline, state, task_id, tasks_status_map)


def _update_import(session, base_url, payload, columns, rows, deadline, state, task_id, tasks_status_map):
    inserts, updates = _get_insert_update_rows(session, base_url, payload, columns, rows, deadline)
    _check_table(session, base_url, payload, columns, deadline)
    _ensure_options(session, base_url, payload['table_id'], columns,
                    inserts + [update['row'] for update in updates], deadline)
    for offset in range(0, len(updates), BATCH_SIZE):
        batch = updates[offset:offset + BATCH_SIZE]
        result = _request(session, 'PUT', base_url + '/rows',
                          {'table_id': payload['table_id'], 'updates': batch}, deadline)
        if result.get('success') is not True:
            raise RuntimeError('ScaleDB update failed')
        state['updated_row_count'] += len(batch)
        tasks_status_map[task_id] = dict(state)

    _append_rows(session, base_url, payload['table_id'], inserts, deadline, state, task_id, tasks_status_map)


def _append_rows(session, base_url, table_id, rows, deadline, state, task_id, tasks_status_map):
    for offset in range(0, len(rows), BATCH_SIZE):
        batch = rows[offset:offset + BATCH_SIZE]
        result = _request(session, 'POST', base_url + '/rows', {'table_id': table_id, 'rows': batch}, deadline)
        if result.get('inserted_row_count') != len(batch):
            raise RuntimeError('ScaleDB insert returned an unexpected row count')
        state['inserted_row_count'] += len(batch)
        tasks_status_map[task_id] = dict(state)


def import_seadb_excel(payload, task_id, tasks_status_map, timeout):
    deadline = time.time() + timeout
    action = payload['action']
    preview_path = IMPORT_ROOT / payload['database_uuid'] / (payload['file_id'] + '.jsonl')
    base_url = '%s/api/v1/%s' % (SEADB_SERVER_URL.rstrip('/'), payload['database_uuid'])
    state = {'status': 'running', 'inserted_row_count': 0, 'updated_row_count': 0,
             'database_uuid': payload['database_uuid'], 'username': payload['username'], 'action': action}
    tasks_status_map[task_id] = dict(state)
    try:
        with requests.Session() as session:
            session.auth = (SEADB_USER, SEADB_PASSWORD)
            if action == 'preview':
                _create_import_preview(session, base_url, payload, preview_path, deadline)
            else:
                with preview_path.open('r', encoding='utf-8') as source:
                    metadata = json.loads(source.readline())
                    rows = [json.loads(line) for line in source]
                columns = metadata['columns']
                payload = {**payload, 'table_name': metadata['table_name'], 'timezone': metadata['timezone'],
                           'match_keys': set(payload['match_keys'])}
                if action == 'check':
                    _check_import(session, base_url, payload, columns, rows, deadline, state)
                elif action == 'append':
                    _append_import(session, base_url, payload, columns, rows, deadline, state, task_id, tasks_status_map)
                else:
                    _update_import(session, base_url, payload, columns, rows, deadline, state, task_id, tasks_status_map)
        state['status'] = 'success'
    except Exception as error:
        logger.exception('ScaleDB Excel import %s failed', task_id)
        state['status'] = 'failed'
        state['error_code'] = (error.error_code if isinstance(error, InvalidImport) else
                               'timeout' if isinstance(error, (TimeoutError, requests.Timeout)) else 'import_failed')
        if isinstance(error, InvalidImport) and hasattr(error, 'row_number'):
            state['error_row'] = error.row_number
            state['error_column'] = error.column_name
    finally:
        if action in ('append', 'update'):
            try:
                preview_path.unlink(missing_ok=True)
            except OSError:
                logger.exception('Failed to remove ScaleDB import preview for task %s', task_id)
        state['completed_at'] = time.time()
        tasks_status_map[task_id] = dict(state)
