"""Import Excel or CSV data into an existing ScaleDB table."""
import csv
import logging
import math
import re
import struct
import time
from random import choice
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from zipfile import ZipFile

import requests
from dateutil.parser import isoparse, parse as parse_date
from openpyxl import load_workbook

from dtable_events.app.config import IO_SERVER_TASK_TIMEOUT, SEADB_PASSWORD, SEADB_SERVER_URL, SEADB_USER
from dtable_events.dtable_io.utils import DTABLE_IO_DIR
from dtable_events.utils.constants import VALID_OPTION_TAGS

logger = logging.getLogger(__name__)
IMPORT_ROOT = Path(DTABLE_IO_DIR) / 'import-seadb-excel'
BATCH_SIZE = 500
MAX_ROWS = 50000
MAX_COLUMNS = 500
MAX_CELLS = 1000000
MAX_UNCOMPRESSED_SIZE = 100 * 1024 * 1024
SYSTEM_COLUMNS = {'_pk', '_connection_source_key', '_connection_source_modified_time', '_connection_source_label'}
SUPPORTED_TYPES = {'text', 'default', 'long-text', 'number', 'rate', 'float64', 'float32',
                   'int64', 'bool', 'checkbox', 'date', 'datetime', 'single-select', 'multiple-select'}


class InvalidImport(ValueError):
    pass


class SchemaChanged(InvalidImport):
    pass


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
        return list(dict.fromkeys(part.strip() for part in re.split(r'[,，\n]', str(value)) if part.strip()))
    value = str(value).strip()
    if len(value.encode('utf-8')) > 100000:
        raise InvalidImport('Text exceeds the column limit')
    return value


def _parse_rows(source, columns, match_keys, default_timezone, is_csv=False):
    header = next(source, ())
    names = list(header)
    if len(names) > MAX_COLUMNS:
        raise InvalidImport('Invalid column names')
    by_name = {column['name']: column for column in columns if column['type'] in SUPPORTED_TYPES and column['name'] not in SYSTEM_COLUMNS}
    if is_csv:
        # Base selects columns by raw header, then looks up the last stripped header.
        by_name = {name: column for name, column in by_name.items() if name in names}
        names = [name.strip() for name in names]
    last_index = {name: index for index, name in enumerate(names)}
    matched = [(index, by_name[name]) for index, name in enumerate(names) if name in by_name and last_index[name] == index]
    if not matched or not set(match_keys).issubset({column['key'] for _, column in matched}):
        raise InvalidImport('Matching columns are missing from the file')
    rows = []
    cell_count = len(names)
    for row_number, values in enumerate(source, start=2):
        cell_count += max(len(names), len(values))
        if row_number > MAX_ROWS + 1 or len(values) > MAX_COLUMNS or cell_count > MAX_CELLS:
            raise InvalidImport('File exceeds the row or column limit')
        if not any(value is not None and value != '' for value in values):
            continue
        row = {}
        for index, column in matched:
            try:
                value = values[index] if index < len(values) else None
                if is_csv and value == '' and column['type'] in ('bool', 'checkbox'):
                    value = False
                row[column['name']] = _convert(value, column, default_timezone)
            except InvalidImport as error:
                error.row_number = row_number
                error.column_name = column['name']
                raise
        rows.append(row)
    if not rows:
        raise InvalidImport('File has no data rows')
    return [column for _, column in matched], rows


def read_rows(path, columns, match_keys, default_timezone):
    if path.suffix == '.csv':
        try:
            with path.open('r', encoding='utf-8-sig', newline='') as source:
                first_line = source.readline()
                delimiter = ';' if first_line.count(';') > first_line.count(',') else ','
                source.seek(0)
                return _parse_rows(csv.reader(source, delimiter=delimiter), columns, match_keys, default_timezone, is_csv=True)
        except (UnicodeError, csv.Error) as error:
            raise InvalidImport('Invalid CSV file') from error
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
        return _parse_rows(sheet.iter_rows(values_only=True), columns, match_keys, default_timezone)
    finally:
        workbook.close()


def _request(session, method, url, data, deadline, auth=None):
    remaining = deadline - time.time()
    if remaining <= 0:
        raise TimeoutError('Import timed out')
    response = session.request(method, url, json=data, timeout=min(35, remaining), allow_redirects=False, auth=auth)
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


def _check_table(session, base_url, payload, columns, deadline):
    metadata = _request(session, 'GET', base_url + '/metadata', None, deadline, auth=(SEADB_USER, SEADB_PASSWORD))
    table = next((item for item in metadata.get('tables', [])
                  if str(item.get('id') or item.get('_id') or item.get('table_id') or item.get('name')) == payload['table_id']), None)
    if not table or table.get('name') != payload['table_name']:
        raise SchemaChanged('The table has changed')
    current = {column.get('key') or column.get('column_key'): column for column in table.get('columns', [])}
    if any(not current.get(column['key']) or current[column['key']].get('name') != column['name']
           or current[column['key']].get('type') != column['type']
           or (current[column['key']].get('data') or {}) != (column.get('data') or {}) for column in columns):
        raise SchemaChanged('The columns have changed')
    if any(column.get('name') == '_connection_source_key' for column in table.get('columns', [])):
        raise SchemaChanged('Cannot import into a connection table')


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


def _existing_rows(session, base_url, table_name, columns, keys, wanted, default_timezone, deadline):
    selected = ', '.join(_identifier(column['name']) for column in columns)
    sql = 'SELECT `_pk`, %s FROM %s' % (selected, _identifier(table_name))
    found = {}
    last_pk = None
    while len(found) < len(wanted):
        cursor = ' WHERE `_pk` > %d' % last_pk if last_pk is not None else ''
        result = _request(session, 'POST', base_url + '/query', {
            'sql': sql + cursor + ' ORDER BY `_pk` ASC LIMIT %d' % BATCH_SIZE,
            'parameters': [], 'convert_keys': True,
        }, deadline)
        page = result.get('results')
        if result.get('success') is not True or not isinstance(page, list) or len(page) > BATCH_SIZE:
            raise RuntimeError('Invalid ScaleDB query response')
        if not page:
            break
        next_pk = page[-1].get('_pk')
        if type(next_pk) is not int or (last_pk is not None and next_pk <= last_pk):
            raise RuntimeError('Invalid ScaleDB primary key cursor')
        last_pk = next_pk
        for row in page:
            normalized = {column['name']: _stored_value(row.get(column['name']), column) for column in keys}
            key = _match_key(normalized, keys, default_timezone)
            if key in wanted and key not in found:
                normalized.update({column['name']: _stored_value(row.get(column['name']), column)
                                   for column in columns if column['name'] not in normalized})
                found[key] = (row['_pk'], normalized)
        if len(page) < BATCH_SIZE:
            break
    return found


def _changed_fields(row, existing, columns, keys, default_timezone):
    changed = {}
    key_names = {column['name'] for column in keys}
    for column in columns:
        name = column['name']
        value, previous = row[name], existing[name]
        if column['type'] == 'multiple-select':
            equal = set(value or []) == set(previous or [])
        elif column['type'] in ('bool', 'checkbox'):
            equal = bool(value) == bool(previous)
        elif name in key_names and column['type'] in ('date', 'datetime'):
            equal = _match_key(row, [column], default_timezone) == _match_key(existing, [column], default_timezone)
        else:
            equal = value == previous
        if not equal:
            changed[name] = value
    return changed


def import_seadb_excel(payload, task_id, tasks_status_map, timeout=IO_SERVER_TASK_TIMEOUT):
    deadline = time.time() + timeout
    path = IMPORT_ROOT / payload['database_uuid'] / (payload['file_id'] + '.' + payload.get('file_type', 'xlsx'))
    state = {'status': 'running', 'inserted_row_count': 0, 'updated_row_count': 0,
             'database_uuid': payload['database_uuid'], 'username': payload['username']}
    tasks_status_map[task_id] = dict(state)
    try:
        columns, rows = read_rows(path, payload['columns'], payload['match_keys'], payload['timezone'])
        state['total_row_count'] = len(rows)
        tasks_status_map[task_id] = dict(state)
        keys = [column for column in columns if column['key'] in payload['match_keys']]
        base_url = '%s/api/v1/%s' % (SEADB_SERVER_URL.rstrip('/'), payload['database_uuid'])
        action = payload.get('action', 'import')
        with requests.Session() as session:
            session.headers['Authorization'] = 'Bearer ' + payload['write_token']
            _check_table(session, base_url, payload, columns, deadline)
            if action == 'preview':
                state['preview_columns'] = [{'key': column['key'], 'name': column['name'], 'type': column['type']} for column in columns]
                state['preview_rows'] = [
                    {column['name']: (datetime.fromisoformat(row[column['name']]).astimezone(
                        _column_timezone(column, payload['timezone'])).isoformat(sep=' ')
                        if column['type'] in ('date', 'datetime') and row[column['name']] else row[column['name']])
                     for column in columns} for row in rows[:200]
                ]
            else:
                unique = {}
                if keys:
                    for row in rows:
                        unique.setdefault(_match_key(row, keys, payload['timezone']), row)
                    existing = _existing_rows(session, base_url, payload['table_name'], columns, keys, unique, payload['timezone'], deadline)
                    inserts, updates = [], []
                    for key, row in unique.items():
                        match = existing.get(key)
                        if match:
                            changes = _changed_fields(row, match[1], columns, keys, payload['timezone'])
                            if changes:
                                updates.append({'pk': match[0], 'row': changes})
                        elif payload['can_add_rows']:
                            inserts.append(row)
                else:
                    inserts, updates = rows, []
                if action == 'check':
                    state['inserted_row_count'] = len(inserts)
                    state['updated_row_count'] = len(updates)
                else:
                    _check_table(session, base_url, payload, columns, deadline)
                    _ensure_options(session, base_url, payload['table_id'], columns,
                                    inserts + [update['row'] for update in updates], deadline)
                    for offset in range(0, max(len(inserts), len(updates)), BATCH_SIZE):
                        _flush(session, base_url, payload['table_id'], inserts[offset:offset + BATCH_SIZE],
                               updates[offset:offset + BATCH_SIZE], deadline, state, task_id, tasks_status_map)
        state['status'] = 'success'
    except Exception as error:
        logger.exception('ScaleDB Excel import %s failed', task_id)
        state['status'] = 'failed'
        state['error_code'] = ('schema_changed' if isinstance(error, SchemaChanged) else
                               'invalid_file' if isinstance(error, InvalidImport) else
                               'timeout' if isinstance(error, (TimeoutError, requests.Timeout)) else 'import_failed')
        if isinstance(error, InvalidImport) and hasattr(error, 'row_number'):
            state['error_row'] = error.row_number
            state['error_column'] = error.column_name
    finally:
        path.unlink(missing_ok=True)
        tasks_status_map[task_id] = dict(state)


def _flush(session, base_url, table_id, inserts, updates, deadline, state, task_id, tasks_status_map):
    if updates:
        result = _request(session, 'PUT', base_url + '/rows', {'table_id': table_id, 'updates': updates}, deadline)
        if result.get('success') is not True:
            raise RuntimeError('ScaleDB update failed')
        state['updated_row_count'] += len(updates)
        updates.clear()
        tasks_status_map[task_id] = dict(state)
    if inserts:
        result = _request(session, 'POST', base_url + '/rows', {'table_id': table_id, 'rows': inserts}, deadline)
        if result.get('inserted_row_count') != len(inserts):
            raise RuntimeError('ScaleDB insert returned an unexpected row count')
        state['inserted_row_count'] += len(inserts)
        inserts.clear()
        tasks_status_map[task_id] = dict(state)
