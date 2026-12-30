import ast
import importlib.util
import json
import math
import os
import sys
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch
from zipfile import ZipFile

import pytest
import requests
from openpyxl import Workbook


@pytest.fixture(scope='module')
def excel_module():
    # Load the Base parser without its service dependencies, as in test_excel_import.py.
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/excel.py'
    tree = ast.parse(path.read_text())
    tree.body = [node for node in tree.body
                 if (isinstance(node, ast.FunctionDef)
                     and node.name in ('parse_multiple_select', 'parse_number', 'parse_checkbox'))
                 or (isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
                     and node.targets[0].id in ('CHECKBOX_TUPLE', 'CHECKBOX_TRUE_LIST'))]
    module = ModuleType('dtable_events.dtable_io.excel')
    module.math = math
    exec(compile(tree, str(path), 'exec'), module.__dict__)
    return module


@pytest.fixture
def importer(tmp_path, excel_module):
    config = ModuleType('dtable_events.app.config')
    config.SEADB_SERVER_URL = 'http://seadb'
    config.SEADB_USER = 'metadata-user'
    config.SEADB_PASSWORD = 'metadata-password'
    utils = ModuleType('dtable_events.dtable_io.utils')
    utils.DTABLE_IO_DIR = str(tmp_path)
    constants_path = Path(__file__).resolve().parents[1] / 'dtable_events/utils/constants.py'
    spec = importlib.util.spec_from_file_location('dtable_events.utils.constants', constants_path)
    constants = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(constants)
    with patch.dict(sys.modules, {'dtable_events.app.config': config, 'dtable_events.dtable_io.utils': utils,
                                  'dtable_events.dtable_io.excel': excel_module,
                                  'dtable_events.utils.constants': constants}):
        path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/seadb_import.py'
        spec = importlib.util.spec_from_file_location('seadb_import_test_module', path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


def workbook(path, rows):
    book = Workbook()
    sheet = book.active
    for row in rows:
        sheet.append(row)
    book.save(path)
    book.close()


def read_rows(importer, path, target_columns, default_timezone):
    with importer._open_rows(path, target_columns, default_timezone) as (matched_columns, rows):
        return matched_columns, list(rows)


def read_parsed_file(path):
    with path.with_suffix('.jsonl').open(encoding='utf-8') as source:
        return json.loads(source.readline()), [json.loads(line) for line in source]


COLUMNS = [
    {'key': 'name', 'name': 'Name', 'type': 'text', 'data': {}},
    {'key': 'amount', 'name': 'Amount', 'type': 'int64', 'data': {}},
    {'key': 'status', 'name': 'Status', 'type': 'single-select', 'data': {'options': [{'id': 'done', 'name': 'Done'}]}},
    {'key': 'date', 'name': 'Date', 'type': 'datetime', 'data': {'timezone': 'Asia/Shanghai'}},
]


def test_parse_first_sheet_converts_number_and_timezone(importer, tmp_path):
    path = tmp_path / 'input.xlsx'
    workbook(path, [['Name', 'Amount', 'Date', 'ignored'], ['Alpha', '9007199254740994', '2026-12-23 12:00', 'x']])
    columns, rows = read_rows(importer, path, COLUMNS, 'UTC')
    assert [column['name'] for column in columns] == ['Name', 'Amount', 'Date']
    assert rows == [{'Name': 'Alpha', 'Amount': 9007199254740994.0, 'Date': '2026-12-23T04:00:00+00:00'}]


def test_invalid_numeric_text_and_oversized_text(importer, tmp_path):
    path = tmp_path / 'input.xlsx'
    workbook(path, [['Name', 'Amount'], ['Alpha', 'not a number']])
    assert read_rows(importer, path, COLUMNS, 'UTC')[1] == [{'Name': 'Alpha', 'Amount': None}]
    with pytest.raises(importer.InvalidImport):
        importer._convert('你' * 33334, COLUMNS[0], 'UTC')


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('value', ['123.5', '9007199254740993', '9223372036854775808', '-9223372036854775809'])
def test_int64_import_uses_base_number_conversion(importer, excel_module, tmp_path, file_type, value):
    path = tmp_path / ('input.' + file_type)
    if file_type == 'xlsx':
        workbook(path, [['Amount'], [value]])
    else:
        path.write_text('Amount\n' + value + '\n', encoding='utf-8')
    _, rows = read_rows(importer, path, COLUMNS, 'UTC')
    assert rows == [{'Amount': excel_module.parse_number(value)}]
    assert isinstance(rows[0]['Amount'], float)


@pytest.mark.parametrize('column_type', ['text', 'default', 'long-text', 'single-select'])
def test_whitespace_only_text_is_normalized_to_null(importer, column_type):
    assert importer._convert(' \n\t ', {'type': column_type}, 'UTC') is None


def test_preview_reports_no_matching_headers(importer):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Unknown\nAlice\n', encoding='utf-8')
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'timezone': 'UTC', 'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'preview', statuses)
    assert statuses['preview']['error_code'] == 'no_matching_columns'
    assert not list(path.parent.iterdir())


@pytest.mark.parametrize('column_type', ['number', 'rate', 'float64', 'float32', 'int64'])
@pytest.mark.parametrize('value', ['abc', 'NaN', 'Infinity'])
def test_invalid_numeric_text_is_empty_like_base(importer, column_type, value):
    assert importer._convert(value, {'type': column_type}, 'UTC') is None


@pytest.mark.parametrize('column_type', ['number', 'rate', 'float64', 'float32', 'int64'])
@pytest.mark.parametrize('value,expected', [(True, 1), (False, 0)])
def test_boolean_numeric_values_match_base(importer, column_type, value, expected):
    assert importer._convert(value, {'type': column_type}, 'UTC') == expected


def test_xlsx_headers_match_exactly_and_last_duplicate_wins(importer, tmp_path):
    path = tmp_path / 'input.xlsx'
    columns = [COLUMNS[0], {'key': 'spaced', 'name': ' Name ', 'type': 'text', 'data': {}}]
    workbook(path, [['Name', ' Name ', 'Name'], ['first', 'spaced', 'last']])
    assert read_rows(importer, path, columns, 'UTC')[1] == [
        {'Name': 'last', ' Name ': 'spaced'}]
    workbook(path, [[' Name '], ['spaced']])
    with pytest.raises(importer.InvalidImport):
        read_rows(importer, path, [COLUMNS[0]], 'UTC')


def test_csv_header_lookup_matches_base(importer, tmp_path):
    path = tmp_path / 'input.csv'
    columns = [COLUMNS[0], {'key': 'spaced', 'name': ' Name ', 'type': 'text', 'data': {}}]
    path.write_text('Name, Name \nfirst,last\n', encoding='utf-8')
    matched, rows = read_rows(importer, path, columns, 'UTC')
    assert [column['name'] for column in matched] == ['Name']
    assert rows == [{'Name': 'last'}]
    path.write_text(' Name \nspaced\n', encoding='utf-8')
    with pytest.raises(importer.InvalidImport):
        read_rows(importer, path, [COLUMNS[0]], 'UTC')


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
def test_parser_uses_target_column_order_and_last_duplicate_header(importer, tmp_path, file_type):
    path = tmp_path / ('input.' + file_type)
    if file_type == 'xlsx':
        workbook(path, [['Amount', 'Name', 'Amount'], [1, 'Alice', 2]])
    else:
        path.write_text('Amount,Name,Amount\n1,Alice,2\n', encoding='utf-8')
    matched_columns, rows = read_rows(importer, path, COLUMNS, 'UTC')
    assert [column['name'] for column in matched_columns] == ['Name', 'Amount']
    assert rows == [{'Name': 'Alice', 'Amount': 2}]


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
def test_parser_excludes_primary_key_and_unsupported_columns(importer, tmp_path, file_type):
    path = tmp_path / ('input.' + file_type)
    target_columns = [
        {'key': '_pk', 'name': 'ID', 'type': 'int64'},
        COLUMNS[0],
        {'key': 'files', 'name': 'Files', 'type': 'file'},
    ]
    if file_type == 'xlsx':
        workbook(path, [['ID', 'Name', 'Files'], [99, 'Alice', 'ignored']])
    else:
        path.write_text('ID,Name,Files\n99,Alice,ignored\n', encoding='utf-8')
    matched_columns, rows = read_rows(importer, path, target_columns, 'UTC')
    assert matched_columns == [COLUMNS[0]]
    assert rows == [{'Name': 'Alice'}]


def test_stale_worksheet_dimensions_do_not_hide_rows(importer, tmp_path):
    path = tmp_path / 'input.xlsx'
    workbook(path, [['Name'], ['Alpha'], ['Beta']])
    with ZipFile(path) as archive:
        files = {name: archive.read(name) for name in archive.namelist()}
    sheet = 'xl/worksheets/sheet1.xml'
    files[sheet] = files[sheet].replace(b'<dimension ref="A1:A3"', b'<dimension ref="A1:A1"')
    with ZipFile(path, 'w') as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    _, rows = read_rows(importer, path, COLUMNS, 'UTC')
    assert [row['Name'] for row in rows] == ['Alpha', 'Beta']


def test_oversized_stale_worksheet_dimensions_do_not_reject_file(importer, tmp_path):
    path = tmp_path / 'input.xlsx'
    workbook(path, [['Name'], ['Alpha']])
    with ZipFile(path) as archive:
        files = {name: archive.read(name) for name in archive.namelist()}
    sheet = 'xl/worksheets/sheet1.xml'
    files[sheet] = files[sheet].replace(b'<dimension ref="A1:A2"', b'<dimension ref="A1:ZZ100000"')
    with ZipFile(path, 'w') as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    assert read_rows(importer, path, COLUMNS, 'UTC')[1] == [{'Name': 'Alpha'}]


@pytest.mark.parametrize('limit,maximum,rows', [
    ('MAX_ROWS', 2, [['Name'], ['Alpha'], ['Beta'], ['Gamma']]),
    ('MAX_COLUMNS', 1, [['Name', 'Status'], ['Alpha', 'Done']]),
    ('MAX_CELLS', 3, [['Name', 'Status'], ['Alpha', 'Done']]),
])
def test_xlsx_actual_size_limits_still_apply(importer, tmp_path, monkeypatch, limit, maximum, rows):
    path = tmp_path / 'input.xlsx'
    workbook(path, rows)
    monkeypatch.setattr(importer, limit, maximum)
    with pytest.raises(importer.InvalidImport):
        read_rows(importer, path, COLUMNS, 'UTC')


class Response:
    def __init__(self, data):
        self.data = data

    def raise_for_status(self):
        pass

    def json(self):
        return self.data


class Session:
    def __init__(self, metadata, rows=None):
        self.rows = rows or []
        self.headers = {}
        self.metadata = metadata
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def request(self, method, url, json, **kwargs):
        self.calls.append((method, url, deepcopy(json)))
        assert kwargs.get('auth') is None
        if url.endswith('/metadata'):
            return Response(self.metadata)
        if url.endswith('/column-options'):
            return Response({'option_id': 'new'})
        if url.endswith('/query'):
            sql = json['sql']
            cursor = sql.split(' WHERE `_pk` > ')
            after = int(cursor[1].split()[0]) if len(cursor) > 1 else -1
            rows = [row for row in self.rows if row['_pk'] > after]
            if ' IN (' in sql:
                field, values = sql.split(' IN (')
                name = field.split('`')[-2]
                allowed = json['parameters'] or [int(pk) for pk in values.split(')')[0].split(',')]
                rows = [row for row in rows if row.get(name) in allowed]
            return Response({'success': True, 'results': rows[:int(sql.split()[-1])]})
        if method == 'PUT':
            return Response({'success': True})
        return Response({'inserted_row_count': len(json['rows'])})


def import_uploaded_file(importer, payload, task_id, statuses):
    if payload['action'] != 'preview':
        # Build the preview against the original schema; the test session represents the later task.
        preview_session = Session({'tables': [{'id': payload['table_id'], 'name': payload['table_name'],
                                               'columns': payload['columns']}]})
        preview_statuses = {}
        with patch.object(importer.requests, 'Session', return_value=preview_session):
            importer.import_seadb_excel({**payload, 'action': 'preview', 'match_keys': []}, 'preview', preview_statuses, 3600)
        assert preview_statuses['preview']['status'] == 'success'
    importer.import_seadb_excel(payload, task_id, statuses, 3600)


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('action', ['check', 'update'])
def test_whitespace_only_description_does_not_update_unchanged_rows(importer, file_type, action):
    path = importer.IMPORT_ROOT / 'database' / ('input.' + file_type)
    path.parent.mkdir(parents=True)
    columns = [COLUMNS[0], {'key': 'description', 'name': 'Description', 'type': 'text',
                            'data': {'compressed': True}}]
    names = ['first', 'second', 'third', 'fourth', 'fifth']
    incoming = [['Name', 'Description'], ['first changed', None]] + [[name, '   '] for name in names[1:]]
    if file_type == 'xlsx':
        workbook(path, incoming)
    else:
        path.write_text('Name;Description\nfirst changed;\n' + ''.join(name + ';   \n' for name in names[1:]),
                        encoding='utf-8')
    existing = [{'_pk': index, 'Name': name, 'Description': None} for index, name in enumerate(names, 1)]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, existing)
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'], 'timezone': 'UTC',
               'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (1, 0)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([] if action == 'check' else [
        ('POST', {'table_id': 'table', 'rows': [{'Name': 'first changed', 'Description': None}]})])


def test_multiple_select_uses_base_delimiters(importer):
    column = {'type': 'multiple-select'}
    assert importer._convert('Sales, East，West', column, 'UTC') == ['Sales, East', 'West']
    assert importer._convert('Sales, East, Sales', column, 'UTC') == ['Sales', 'East']
    assert importer._convert('Sales\nEast', column, 'UTC') == ['Sales\nEast']


def test_new_select_options_use_base_palette(importer):
    columns = [
        {'key': 'status', 'name': 'Status', 'type': 'single-select',
         'data': {'options': [{'id': 'existing', 'name': 'Existing'}]}},
        {'key': 'tags', 'name': 'Tags', 'type': 'multiple-select', 'data': {'options': []}},
    ]
    rows = [{'Status': 'Existing', 'Tags': ['First']},
            {'Status': 'New', 'Tags': ['First', 'Second']}]
    colors = importer.VALID_OPTION_TAGS[:3]
    session = Session({})
    with patch.object(importer, 'choice', side_effect=colors) as choose:
        importer._ensure_options(session, 'http://seadb/api/v1/database', 'table', columns, rows, importer.time.time() + 10)
    created = [data for _, url, data in session.calls if url.endswith('/column-options')]
    assert [item['option_name'] for item in created] == ['New', 'First', 'Second']
    assert [item['option_data'] for item in created] == [
        {'color': color['color'], 'textColor': color['text_color'], 'borderColor': color['border_color']}
        for color in colors
    ]
    assert choose.call_count == 3


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('mode', ['append', 'update'])
@pytest.mark.parametrize('column_type', ['single-select', 'multiple-select'])
def test_import_with_null_select_options(importer, file_type, mode, column_type):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'xlsx':
        workbook(path, [['Name', 'Choice'], ['existing', 'Alpha'], ['new', 'Beta']])
    else:
        path.write_text('Name,Choice\nexisting,Alpha\nnew,Beta\n', encoding='utf-8')
    columns = [COLUMNS[0], {'key': 'choice', 'name': 'Choice', 'type': column_type, 'data': {'options': None}}]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]},
                      [{'_pk': 1, 'Name': 'existing', 'Choice': None}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'] if mode == 'update' else [],
               'timezone': 'UTC', 'action': mode, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
        (1, 1) if mode == 'update' else (2, 0))
    assert [data['option_name'] for _, url, data in session.calls if url.endswith('/column-options')] == ['Alpha', 'Beta']


def test_all_import_requests_use_service_credentials(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Name,Status\nexisting,Alpha\nnew,Beta\n', encoding='utf-8')
    columns = [COLUMNS[0], {'key': 'status', 'name': 'Status', 'type': 'single-select', 'data': {'options': []}}]
    metadata = {'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'], 'timezone': 'UTC',
               'action': 'update', 'file_type': 'csv'}
    calls = []

    def send(prepared, **kwargs):
        calls.append(prepared)
        if prepared.url.endswith('/metadata'):
            return Response(metadata)
        if prepared.url.endswith('/query'):
            return Response({'success': True, 'results': [{'_pk': 1, 'Name': 'existing', 'Status': None}]})
        if prepared.url.endswith('/column-options'):
            return Response({'option_id': 'new'})
        if prepared.method == 'PUT':
            return Response({'success': True})
        return Response({'inserted_row_count': 1})

    session = requests.Session()
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session), patch.object(session, 'send', side_effect=send):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (1, 1)
    assert {(request.method, request.url.rsplit('/', 1)[-1]) for request in calls} == {
        ('GET', 'metadata'), ('POST', 'query'), ('POST', 'column-options'), ('PUT', 'rows'), ('POST', 'rows'),
    }
    expected = requests.Request('GET', 'http://seadb', auth=('metadata-user', 'metadata-password')).prepare()
    assert all(request.headers['Authorization'] == expected.headers['Authorization'] for request in calls)


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('mode,action', [('append', 'preview'), ('update', 'preview'), ('update', 'check'),
                                         ('append', 'append'), ('update', 'update')])
def test_unparseable_date_is_empty_in_import_actions(importer, file_type, mode, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'xlsx':
        workbook(path, [['Name', 'Date'], ['existing', 'not-a-date']])
    else:
        path.write_text('Name,Date\nexisting,not-a-date\n', encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing', 'Date': '2026-12-05T12:00:00Z'}])
    match_keys = ['name'] if mode == 'update' and action != 'preview' else []
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': match_keys,
               'timezone': 'UTC', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        _, rows = read_parsed_file(path)
        assert rows == [{'Name': 'existing', 'Date': None}]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
            (1, 0) if mode == 'append' else (0, 1))
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action not in ('append', 'update'):
        assert writes == []
    elif mode == 'append':
        assert writes == [('POST', {'table_id': 'table', 'rows': [{'Name': 'existing', 'Date': None}]})]
    else:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Date': None}}]})]


@pytest.mark.parametrize('action', ['check', 'update'])
def test_unparseable_matching_date_matches_empty_value(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name', 'Date'], ['updated', 'not-a-date']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'before', 'Date': None}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['date'],
               'timezone': 'UTC', 'action': action, 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'updated'}}]})]
                      if action == 'update' else [])


@pytest.mark.parametrize('column_type', ['bool', 'checkbox'])
@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('action', ['preview', 'check', 'update'])
def test_checkbox_matching_treats_empty_as_false(importer, column_type, file_type, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'xlsx':
        workbook(path, [['Name', 'Flag'], ['Null updated', None], ['False updated', False], ['Ignored', False]])
    else:
        path.write_text('Name,Flag\nNull updated\nFalse updated,\nIgnored,false\n', encoding='utf-8')
    columns = [COLUMNS[0], {'key': 'flag', 'name': 'Flag', 'type': column_type, 'data': {}}]
    existing = [{'_pk': 1, 'Name': 'Old null', 'Flag': None}, {'_pk': 2, 'Name': 'Old false', 'Flag': False}]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, existing)
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': [] if action == 'preview' else ['flag'],
               'timezone': 'UTC', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        _, rows = read_parsed_file(path)
        assert [row['Flag'] for row in rows] == [False, False, False]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [
        {'pk': 1, 'row': {'Name': 'Null updated'}},
    ]})] if action == 'update' else [])


@pytest.mark.parametrize('column_type', ['bool', 'checkbox'])
@pytest.mark.parametrize('value,previous,expected', [
    (False, None, {}), (None, False, {}), (None, None, {}), ('', False, {}),
    (None, True, {'Flag': False}), (True, None, {'Flag': True}),
])
def test_checkbox_diff_treats_empty_as_false(importer, column_type, value, previous, expected):
    column = {'name': 'Flag', 'type': column_type}
    incoming = {'Flag': importer._convert(value, column, 'UTC')}
    stored = {'Flag': importer._stored_value(previous, column)}
    assert importer._changed_fields(incoming, stored, [column], set()) == expected


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('action', ['check', 'update'])
@pytest.mark.parametrize('include_checkbox', [True, False])
def test_blank_checkbox_clears_checked_value_but_missing_header_does_not(importer, file_type, action, include_checkbox):
    path = importer.IMPORT_ROOT / 'database' / ('input.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'xlsx':
        rows = [['Name', 'Flag'], ['Alice', None], ['Bob', None], ['Carol', '  ']]
        workbook(path, rows if include_checkbox else [[row[0]] for row in rows])
    else:
        content = 'Name,Flag\nAlice\nBob,\nCarol,  \n' if include_checkbox else 'Name\nAlice\nBob\nCarol\n'
        path.write_text(content, encoding='utf-8')
    columns = [COLUMNS[0], {'key': 'flag', 'name': 'Flag', 'type': 'bool', 'data': {}}]
    existing = [{'_pk': 1, 'Name': 'Alice', 'Flag': True}, {'_pk': 2, 'Name': 'Bob', 'Flag': False},
                {'_pk': 3, 'Name': 'Carol', 'Flag': None}]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, existing)
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'],
               'timezone': 'UTC', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert statuses['task']['inserted_row_count'] == 0
    assert statuses['task']['updated_row_count'] == int(include_checkbox)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Flag': False}}]})]
                      if action == 'update' and include_checkbox else [])


@pytest.mark.parametrize('file_type,value', [('csv', True), ('xlsx', True), ('xlsx', False)])
@pytest.mark.parametrize('mode,action', [('append', 'preview'), ('update', 'preview'), ('update', 'check'),
                                         ('append', 'append'), ('update', 'update')])
def test_import_actions_use_base_csv_headers_and_boolean_numbers(importer, file_type, value, mode, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'xlsx':
        workbook(path, [['Name', 'Amount'], ['existing', value]])
    else:
        path.write_text('Name, Name ,Amount\nignored,existing,1\n', encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing', 'Amount': 7}])
    match_keys = ['name'] if mode == 'update' and action != 'preview' else []
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': match_keys,
               'timezone': 'UTC', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        _, rows = read_parsed_file(path)
        assert rows == [{'Name': 'existing', 'Amount': int(value)}]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
            (1, 0) if mode == 'append' else (0, 1))
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action not in ('append', 'update'):
        assert writes == []
    elif mode == 'append':
        assert writes == [('POST', {'table_id': 'table', 'rows': [{'Name': 'existing', 'Amount': int(value)}]})]
    else:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Amount': int(value)}}]})]


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('mode,action', [('append', 'preview'), ('update', 'preview'), ('update', 'check'),
                                         ('append', 'append'), ('update', 'update')])
def test_import_actions_handle_invalid_numbers_and_duplicate_headers(importer, file_type, mode, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'xlsx':
        workbook(path, [['Name', 'Amount', 'Name'], ['ignored', 'abc', 'existing']])
    else:
        path.write_text('Name,Amount,Name\nignored,abc,existing\n', encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing', 'Amount': 7}])
    match_keys = ['name'] if mode == 'update' and action != 'preview' else []
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': match_keys,
               'timezone': 'UTC', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    metadata_requests = [url for _, url, _ in session.calls if url.endswith('/metadata')]
    assert len(metadata_requests) == {'preview': 1, 'check': 1, 'append': 1, 'update': 2}[action]
    if action == 'preview':
        _, rows = read_parsed_file(path)
        assert rows == [{'Name': 'existing', 'Amount': None}]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
            (1, 0) if mode == 'append' else (0, 1))
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action not in ('append', 'update'):
        assert writes == []
    elif mode == 'append':
        assert writes == [('POST', {'table_id': 'table', 'rows': [{'Name': 'existing', 'Amount': None}]})]
    else:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Amount': None}}]})]


def test_update_matches_first_existing_row_adds_unmatched_and_creates_options(importer, tmp_path):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name', 'Status'], ['existing', 'Done'], ['new', 'New'], ['existing', 'New']])
    table = {'id': 'table', 'name': 'Table', 'columns': COLUMNS}
    session = Session({'tables': [table]}, [{'_pk': 9007199254740993, 'Name': 'existing', 'Status': None}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'],
               'timezone': 'UTC', 'action': 'update', 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert statuses['task']['updated_row_count'] == 1
    assert statuses['task']['inserted_row_count'] == 1
    assert not path.exists()
    option = next(data for _, url, data in session.calls if url.endswith('/column-options'))
    assert option['option_name'] == 'New'
    update = next(data for method, url, data in session.calls if method == 'PUT' and url.endswith('/rows'))
    assert update['updates'] == [{'pk': 9007199254740993, 'row': {'Status': 'Done'}}]
    inserted = next(data for method, url, data in session.calls if method == 'POST' and url.endswith('/rows'))
    assert inserted['rows'] == [{'Name': 'new', 'Status': 'New'}]


@pytest.mark.parametrize('action', ['check', 'update'])
def test_float32_match_uses_stored_column_precision(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Value,Name\n0.1,after\n', encoding='utf-8')
    columns = [{'key': 'value', 'name': 'Value', 'type': 'float32', 'data': {}}, COLUMNS[0]]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]},
                      [{'_pk': 1, 'Value': 0.1, 'Name': 'before'}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['value'],
               'timezone': 'UTC', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'after'}}]})]
                      if action == 'update' else [])


def test_unchanged_float32_is_not_updated(importer):
    column = {'key': 'value', 'name': 'Value', 'type': 'float32', 'data': {}}
    incoming = {'Value': importer._convert('0.1', column, 'UTC')}
    existing = {'Value': importer._stored_value(0.1, column)}
    assert importer._changed_fields(incoming, existing, [column], set()) == {}
    assert importer._stored_value(None, column) is None


def test_bulk_query_uses_exact_integer_cursor(importer):
    first_pk = 9007199254740993
    existing_pk = first_pk + importer.QUERY_BATCH_SIZE
    rows = [{'_pk': first_pk + index, 'Name': 'other'} for index in range(importer.QUERY_BATCH_SIZE)]
    rows.append({'_pk': existing_pk, 'Name': 'existing'})
    session = Session({}, rows)
    result = importer._existing_rows(session, 'http://seadb/base', 'Table', COLUMNS[:1], COLUMNS[:1],
                                     {('other',): {}, ('existing',): {}}, 'UTC', float('inf'))
    assert result[('existing',)][0] == existing_pk
    assert len(session.calls) == 2
    assert 'WHERE `_pk` > %d' % (existing_pk - 1) in session.calls[-1][2]['sql']
    assert session.calls[-1][2]['parameters'] == ['other', 'existing']


def test_composite_query_filters_candidates_but_matches_the_whole_key(importer):
    rows = [{'_pk': index, 'Name': 'other', 'Amount': 1} for index in range(1000)]
    rows += [{'_pk': 1001, 'Name': "O'Brien", 'Amount': 2}, {'_pk': 1002, 'Name': "O'Brien", 'Amount': 1}]
    session = Session({}, rows)
    wanted = {("O'Brien", 1): {}, ('missing', 1): {}}
    found = importer._existing_rows(session, 'http://seadb/base', 'Table', COLUMNS[:2], COLUMNS[:2], wanted, 'UTC', float('inf'))
    assert list(found) == [("O'Brien", 1)] and found[("O'Brien", 1)][0] == 1002
    assert len(session.calls) == 1
    query = session.calls[0][2]
    assert 'WHERE `Name` IN (?, ?)' in query['sql']
    assert query['parameters'] == ["O'Brien", 'missing']


def test_large_composite_key_set_filters_by_column_with_few_distinct_values(importer):
    rows = [{'_pk': index, 'Name': 'other', 'Amount': 1} for index in range(1000)]
    rows += [{'_pk': 1001, 'Name': 'existing', 'Amount': 1, 'Status': 'Done'},
             {'_pk': 1002, 'Name': 'existing', 'Amount': 1000, 'Status': 'New'}]
    session = Session({}, rows)
    wanted = {('existing', amount): {} for amount in range(importer.BATCH_SIZE + 1)}
    found = importer._existing_rows(session, 'http://seadb/base', 'Table', COLUMNS[:3], COLUMNS[:2],
                                    wanted, 'UTC', float('inf'))
    assert found == {('existing', 1): (1001, {'Name': 'existing', 'Amount': 1, 'Status': 'Done'})}
    assert len(session.calls) == 1
    query = session.calls[0][2]
    assert 'WHERE `Name` IN (?)' in query['sql']
    assert query['parameters'] == ['existing']
    assert '`Status`' in query['sql']


@pytest.mark.parametrize('compressed', [False, True])
def test_large_key_set_scans_only_keys_and_loads_matching_rows_by_pk(importer, compressed):
    columns = deepcopy(COLUMNS[:2])
    columns[0]['data']['compressed'] = compressed
    rows = [{'_pk': index, 'Name': 'other'} for index in range(importer.QUERY_BATCH_SIZE)]
    rows.append({'_pk': 9007199254740993, 'Name': '1', 'Amount': 42})
    session = Session({}, rows)
    wanted = {(str(i),): {} for i in range(importer.BATCH_SIZE + 1)}
    found = importer._existing_rows(session, 'http://seadb/base', 'Table', columns, columns[:1], wanted, 'UTC', float('inf'))
    assert found == {('1',): (9007199254740993, {'Name': '1', 'Amount': 42})}
    queries = [data['sql'] for _, _, data in session.calls]
    assert len(queries) == 3
    assert all('`Amount`' not in sql for sql in queries[:2])
    assert all(sql.endswith('LIMIT %d' % importer.QUERY_BATCH_SIZE) for sql in queries[:2])
    assert 'WHERE `_pk` IN (9007199254740993)' in queries[2]


def test_scan_aborts_if_a_matched_row_changes_key_before_detail_fetch(importer):
    session = Session({}, [{'_pk': 1, 'Name': None, 'Amount': 10}])
    request = session.request

    def change_key_on_fetch(method, url, json, **kwargs):
        if '`_pk` IN' in json['sql']:
            session.rows[0]['Name'] = 'changed'
        return request(method, url, json, **kwargs)

    session.request = change_key_on_fetch
    with pytest.raises(RuntimeError, match='rows changed'):
        importer._existing_rows(session, 'http://seadb/base', 'Table', COLUMNS[:2], COLUMNS[:1], {(None,): {}}, 'UTC', float('inf'))


@pytest.mark.parametrize('action', ['check', 'update'])
def test_update_actions_add_unmatched_rows_without_can_add_rows(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name'], ['existing'], ['new']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing'}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'],
               'timezone': 'UTC', 'action': action, 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (1, 0)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('POST', {'table_id': 'table', 'rows': [{'Name': 'new'}]})] if action == 'update' else [])


@pytest.mark.parametrize('action', ['preview', 'check', 'append', 'update'])
def test_ordinary_table_imports_connection_named_columns(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['ID', 'Name', '_connection_source_label', '_connection_source_modified_time'],
                    [99, 'After', 'existing', '2026-12-05 12:00'],
                    [100, 'New', 'new', '2026-12-05 12:00']])
    columns = [{'key': '_pk', 'name': 'ID', 'type': 'int64', 'data': {}}, COLUMNS[0],
               {'key': 'label', 'name': '_connection_source_label', 'type': 'text', 'data': {}},
               {'key': 'modified', 'name': '_connection_source_modified_time', 'type': 'datetime', 'data': {}}]
    existing = {'_pk': 1, 'Name': 'Before', '_connection_source_label': 'existing',
                '_connection_source_modified_time': '2026-12-05T00:00:00Z'}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, [existing])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['label'] if action in ('check', 'update') else [],
               'timezone': 'UTC', 'action': action, 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    state = statuses['task']
    assert state['status'] == 'success'
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action == 'preview':
        metadata, rows = read_parsed_file(path)
        assert [column['key'] for column in metadata['columns']] == ['name', 'label', 'modified']
        assert rows[0]['_connection_source_label'] == 'existing'
        assert not writes
    elif action == 'check':
        assert (state['inserted_row_count'], state['updated_row_count']) == (1, 1)
        assert not writes
    elif action == 'append':
        assert (state['inserted_row_count'], state['updated_row_count']) == (2, 0)
        assert [method for method, _ in writes] == ['POST']
        assert all('ID' not in row for row in writes[0][1]['rows'])
    else:
        assert (state['inserted_row_count'], state['updated_row_count']) == (1, 1)
        assert writes == [
            ('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {
                'Name': 'After', '_connection_source_modified_time': '2026-12-05T12:00:00+00:00'}}]}),
            ('POST', {'table_id': 'table', 'rows': [{'Name': 'New', '_connection_source_label': 'new',
                '_connection_source_modified_time': '2026-12-05T12:00:00+00:00'}]}),
        ]


@pytest.mark.parametrize('action', ['check', 'append', 'update'])
def test_connection_table_rejects_queued_tasks(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name', 'Status', '_connection_source_key', '_connection_source_label', '_connection_source_modified_time'],
                    ['existing', 'New', 'source', 'Source', '2026-12-05 12:00']])
    connection_columns = COLUMNS + [
        {'key': 'source', 'name': '_connection_source_key', 'type': 'text'},
        {'key': 'label', 'name': '_connection_source_label', 'type': 'text'},
        {'key': 'modified', 'name': '_connection_source_modified_time', 'type': 'datetime'},
    ]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': connection_columns}]},
                      [{'_pk': 1, 'Name': 'existing', 'Status': None}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'] if action in ('check', 'update') else [],
               'timezone': 'UTC', 'action': action, 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'failed'
    assert statuses['task']['error_code'] == 'schema_changed'
    assert not any(url.endswith(('/rows', '/column-options', '/query')) for _, url, _ in session.calls)
    assert not path.exists()


def test_table_converted_during_scan_is_rechecked_before_writing(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name', 'Status'], ['existing', 'New']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': list(COLUMNS)}]},
                      [{'_pk': 1, 'Name': 'existing', 'Status': None}])
    original_request = session.request

    def request_and_convert(method, url, json, **kwargs):
        response = original_request(method, url, json, **kwargs)
        if url.endswith('/query'):
            session.metadata['tables'][0]['columns'].append(
                {'key': 'source', 'name': '_connection_source_key', 'type': 'text'})
        return response

    session.request = request_and_convert
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'],
               'timezone': 'UTC', 'action': 'update', 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'failed'
    assert statuses['task']['error_code'] == 'schema_changed'
    assert not any(url.endswith(('/rows', '/column-options')) for _, url, _ in session.calls)


def test_date_matching_uses_column_precision_and_timezone(importer):
    column = {'key': 'date', 'name': 'Date', 'type': 'datetime',
              'data': {'timezone': 'America/New_York', 'format': 'YYYY-MM-DD'}}
    row = {'Date': '2026-03-08T17:00:00+00:00'}
    other = {'Date': '2026-03-08T20:00:00+00:00'}
    assert importer._match_key(row, [column], 'UTC') == importer._match_key(other, [column], 'UTC')
    other['Date'] = '2026-03-09T04:00:00+00:00'
    assert importer._match_key(row, [column], 'UTC') != importer._match_key(other, [column], 'UTC')

    column['data']['format'] = 'YYYY-MM-DD HH:mm'
    row['Date'] = '2026-11-01T05:30:42+00:00'
    other['Date'] = '2026-11-01T06:30:44+00:00'
    assert importer._match_key(row, [column], 'UTC') == importer._match_key(other, [column], 'UTC')
    other['Date'] = '2026-11-01T06:31:00+00:00'
    assert importer._match_key(row, [column], 'UTC') != importer._match_key(other, [column], 'UTC')

    column['data']['format'] = 'YYYY-MM-DD HH:mm:ss'
    other['Date'] = '2026-11-01T06:30:42+00:00'
    assert importer._match_key(row, [column], 'UTC') == importer._match_key(other, [column], 'UTC')
    other['Date'] = '2026-11-01T06:30:44+00:00'
    assert importer._match_key(row, [column], 'UTC') != importer._match_key(other, [column], 'UTC')


@pytest.mark.parametrize('fmt,zone,maximum,instant', [
    ('YYYY-MM-DD', 'UTC', '9999-12-31', '9999-12-31T00:00:00Z'),
    ('YYYY-MM-DD', 'Asia/Shanghai', '9999-12-31', '9999-12-30T16:00:00Z'),
    ('YYYY-MM-DD', 'America/New_York', '9999-12-31', '9999-12-31T05:00:00Z'),
    ('YYYY-MM-DD HH:mm', 'UTC', '9999-12-31 23:59', '9999-12-31T23:59:00Z'),
    ('YYYY-MM-DD HH:mm:ss', 'UTC', '9999-12-31 23:59:59', '9999-12-31T23:59:59Z'),
])
@pytest.mark.parametrize('matches', [True, False])
@pytest.mark.parametrize('action', ['check', 'update'])
def test_date_matching_handles_maximum_date(importer, fmt, zone, maximum, instant, matches, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Date,Name\n%s,Updated\n' % (maximum if matches else '2026-12-25'), encoding='utf-8')
    columns = [{'key': 'date', 'name': 'Date', 'type': 'datetime', 'data': {'format': fmt, 'timezone': zone}}, COLUMNS[0]]
    existing = {'_pk': 1, 'Date': instant, 'Name': 'Before'}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, [existing])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'],
               'timezone': 'UTC', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
        (0, 1) if matches else (1, 0)
    )
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action == 'check':
        assert writes == []
    elif matches:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'Updated'}}]})]
    else:
        assert writes[0][0] == 'POST'
        assert writes[0][1]['rows'][0]['Name'] == 'Updated'


@pytest.mark.parametrize('action', ['check', 'update'])
@pytest.mark.parametrize('has_matching_row', [True, False])
def test_date_matching_distinguishes_historical_transition_minutes(importer, action, has_matching_row):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Date,Name\n1914-01-01 00:16:35,Updated\n', encoding='utf-8')
    columns = [{'key': 'date', 'name': 'Date', 'type': 'datetime',
                'data': {'format': 'YYYY-MM-DD HH:mm', 'timezone': 'Africa/Lagos'}}, COLUMNS[0]]
    existing = [{'_pk': 1, 'Date': '1908-07-01T00:00:10Z', 'Name': 'First'}]
    if has_matching_row:
        existing.append({'_pk': 2, 'Date': '1913-12-31T23:46:35Z', 'Name': 'Second'})
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, existing)
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'],
               'timezone': 'UTC', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
        (0, 1) if has_matching_row else (1, 0)
    )
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action == 'check':
        assert writes == []
    elif has_matching_row:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 2, 'row': {'Name': 'Updated'}}]})]
    else:
        assert writes == [('POST', {'table_id': 'table', 'rows': [
            {'Date': '1913-12-31T23:46:35+00:00', 'Name': 'Updated'}]})]


@pytest.mark.parametrize('action', ['check', 'update'])
def test_distinct_historical_transition_minutes_are_not_deduplicated(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Date,Name\n1908-07-01 00:13:45,First\n1914-01-01 00:16:35,Second\n', encoding='utf-8')
    columns = [{'key': 'date', 'name': 'Date', 'type': 'datetime',
                'data': {'format': 'YYYY-MM-DD HH:mm', 'timezone': 'Africa/Lagos'}}, COLUMNS[0]]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]})
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'],
               'timezone': 'UTC', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (2, 0)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('POST', {'table_id': 'table', 'rows': [
        {'Date': '1908-07-01T00:00:10+00:00', 'Name': 'First'},
        {'Date': '1913-12-31T23:46:35+00:00', 'Name': 'Second'},
    ]})] if action == 'update' else [])


@pytest.mark.parametrize('action', ['check', 'update'])
def test_date_matching_scans_minimum_date_without_overflow(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Date,Name\n2026-12-28,Updated\n', encoding='utf-8')
    columns = [{'key': 'date', 'name': 'Date', 'type': 'datetime',
                'data': {'format': 'YYYY-MM-DD', 'timezone': 'Asia/Shanghai'}}, COLUMNS[0]]
    existing = [{'_pk': 1, 'Date': '0001-01-01T00:00:00Z', 'Name': 'Minimum'},
                {'_pk': 2, 'Date': '2026-12-27T16:00:00Z', 'Name': 'Before'}]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, existing)
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'],
               'timezone': 'UTC', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 2, 'row': {'Name': 'Updated'}}]})]
                      if action == 'update' else [])


@pytest.mark.parametrize('instant', ['2026-10-25T00:30:00Z', '2026-10-25T01:30:00Z'])
@pytest.mark.parametrize('action', ['check', 'update'])
def test_date_matching_during_repeated_midnight(importer, instant, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Date,Name\n2026-10-25,Updated\n', encoding='utf-8')
    columns = [{'key': 'date', 'name': 'Date', 'type': 'datetime',
                'data': {'format': 'YYYY-MM-DD', 'timezone': 'Atlantic/Azores'}}, COLUMNS[0]]
    existing = {'_pk': 1, 'Date': instant, 'Name': 'Before'}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, [existing])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'],
               'timezone': 'UTC', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'Updated'}}]})]
                      if action == 'update' else [])


def test_nonexistent_local_time_and_float32_overflow_are_rejected(importer):
    column = {'type': 'datetime', 'data': {'timezone': 'America/New_York'}}
    with pytest.raises(importer.InvalidImport):
        importer._convert('2026-03-08 02:30', column, 'UTC')
    with pytest.raises(importer.InvalidImport):
        importer._convert('1e100', {'type': 'float32'}, 'UTC')


@pytest.mark.parametrize('zone,value,expected', [
    ('America/Sao_Paulo', '2018-11-04', '2018-11-04T03:00:00+00:00'),
    ('America/Toronto', '1919-03-31', '1919-03-31T04:30:00+00:00'),
    ('Asia/Kathmandu', '1986-01-01', '1985-12-31T18:30:00+00:00'),
])
def test_date_only_uses_first_valid_instant_when_midnight_is_skipped(importer, zone, value, expected):
    column = {'type': 'datetime', 'data': {'format': 'YYYY-MM-DD', 'timezone': zone}}
    assert importer._convert(value, column, 'UTC') == expected


def test_skipped_calendar_day_and_nonexistent_clock_time_are_rejected(importer):
    column = {'type': 'datetime', 'data': {'format': 'YYYY-MM-DD', 'timezone': 'Pacific/Apia'}}
    with pytest.raises(importer.InvalidImport):
        importer._convert('2011-12-30', column, 'UTC')
    column['data'] = {'format': 'YYYY-MM-DD HH:mm', 'timezone': 'America/Sao_Paulo'}
    with pytest.raises(importer.InvalidImport):
        importer._convert('2018-11-04 00:00', column, 'UTC')


@pytest.mark.parametrize('browser_timezone,local_value', [
    ('America/Los_Angeles', '2026-12-05T04:00:00'),
    (None, '2026-12-05T12:00:00'),
])
def test_import_uses_column_and_browser_timezones(importer, browser_timezone, local_value):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    columns = [COLUMNS[0],
               {'key': 'fixed', 'name': 'Fixed', 'type': 'datetime',
                'data': {'format': 'YYYY-MM-DD HH:mm', 'timezone': 'America/New_York'}},
               {'key': 'local', 'name': 'Local', 'type': 'datetime', 'data': {'format': 'YYYY-MM-DD HH:mm'}}]
    existing = {'_pk': 1, 'Name': 'Alice', 'Fixed': '2026-12-05T12:00:00Z', 'Local': '2026-12-05T12:00:00Z'}
    import_path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    import_path.parent.mkdir(parents=True)
    workbook(import_path, [['Name', 'Fixed', 'Local'],
                           ['Alice', datetime.fromisoformat('2026-12-05T07:00:00'), datetime.fromisoformat(local_value)]])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, [existing])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'],
               'timezone': browser_timezone or 'UTC', 'action': 'update', 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 0)
    assert not any(url.endswith('/rows') for _, url, _ in session.calls)


@pytest.mark.parametrize('action', ['preview', 'check', 'update'])
@pytest.mark.parametrize('offset_text', [False, True])
def test_import_unavailable_column_timezone_uses_browser_timezone(importer, action, offset_text):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    columns = [COLUMNS[0], {'key': 'date', 'name': 'Date', 'type': 'datetime',
                            'data': {'format': 'YYYY-MM-DD HH:mm', 'timezone': 'No/Such_Zone'}}]
    existing = {'_pk': 1, 'Name': 'Before', 'Date': '2026-12-05T12:00:00Z'}
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    value = '2026-12-05T12:00:00+00:00' if offset_text else datetime(2026, 12, 5, 4)
    workbook(path, [['Name', 'Date'], ['Updated', value]])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, [existing])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': [] if action == 'preview' else ['date'],
               'timezone': 'America/Los_Angeles', 'action': action, 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        metadata, rows = read_parsed_file(path)
        assert metadata['timezone'] == 'America/Los_Angeles'
        assert rows[0]['Date'] == '2026-12-05T12:00:00+00:00'
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'Updated'}}]})]
                      if action == 'update' else [])


@pytest.mark.parametrize('zone,value,instant', [
    ('America/New_York', '2026-11-01T01:30:00-04:00', '2026-11-01T05:30:00+00:00'),
    ('America/New_York', '2026-11-01T01:30:00-05:00', '2026-11-01T06:30:00+00:00'),
    ('Europe/Paris', '1911-03-10T23:48:00+00:00', '1911-03-10T23:48:00+00:00'),
])
def test_import_preserves_offsets_for_ambiguous_local_times(importer, tmp_path, zone, value, instant):
    column = {'key': 'date', 'name': 'Date', 'type': 'datetime',
              'data': {'format': 'YYYY-MM-DD HH:mm', 'timezone': zone}}
    path = tmp_path / 'ambiguous.xlsx'
    workbook(path, [['Date'], [value]])
    _, rows = read_rows(importer, path, [column], 'UTC')
    assert rows == [{'Date': instant}]


@pytest.mark.parametrize('action', ['check', 'append', 'update'])
def test_schema_change_aborts_before_any_write(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name'], ['Alpha']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': []}]})
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'] if action != 'append' else [],
               'timezone': 'UTC', 'action': action, 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'failed'
    assert statuses['task']['error_code'] == 'schema_changed'
    assert not any(url.endswith('/rows') for _, url, _ in session.calls)
    assert not path.exists()


def test_import_status_is_scoped_and_consumed_only_on_completion():
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_task_manager_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    for action in ('preview', 'check', 'append', 'update'):
        result = {'status': 'running', 'database_uuid': 'database', 'username': 'user', 'action': action}
        manager.tasks_status_map['task'] = result
        assert manager.query_status('task', 'database', 'user') == (False, result)
        result['status'] = 'success'
        assert manager.query_status('task', 'other', 'user') is None
        assert manager.query_status('task', 'database', 'other') is None
        assert manager.query_status('task', 'database', 'user') == (True, result)
        assert manager.query_status('task', 'database', 'user') is None


def test_shared_status_keeps_export_and_import_tasks_separate():
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_task_manager_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    preview = {'status': 'success', 'database_uuid': 'database', 'username': 'user', 'action': 'preview'}
    exported = {'status': 'running', 'filename': 'export.xlsx'}
    manager.tasks_status_map.update(preview=preview, export=exported)

    assert manager.query_status('preview') is None
    assert manager.query_status('preview', 'database', None) is None
    assert manager.query_status('preview', 'other', 'user') is None
    assert manager.query_status('export', 'database', 'user') is None
    assert manager.query_status('preview', 'database', 'user') == (True, preview)
    assert manager.query_status('preview', 'database', 'user') is None
    assert manager.query_status('export') == (False, exported)
    exported['status'] = 'success'
    assert manager.query_status('export') == (True, exported)
    assert manager.query_status('export') is None
    preview['status'] = 'failed'
    manager.tasks_status_map['preview'] = preview
    assert manager.query_status('preview', 'database', 'user') == (True, preview)
    assert manager.query_status('preview', 'database', 'user') is None


def test_import_and_export_status_endpoints_reject_wrong_task_type():
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/request_handler.py'
    tree = ast.parse(path.read_text())
    names = {'query_seadb_import_status', 'query_seadb_export_status'}
    functions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    for function in functions:
        function.decorator_list = []
    spec = importlib.util.spec_from_file_location('seadb_task_manager_test', path.parent / 'task_seadb_manager.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    manager.tasks_status_map['preview'] = {'status': 'success', 'database_uuid': 'database',
                                           'username': 'user', 'action': 'preview'}
    manager.tasks_status_map['export'] = {'status': 'success', 'filename': 'export.xlsx'}
    request = SimpleNamespace(args={'task_id': 'preview'})
    context = {'request': request, 'check_auth_token': lambda request: (True, None), 'seadb_task_manager': manager,
               'make_response': lambda response: response, 'dtable_io_logger': SimpleNamespace(debug=lambda error: None)}
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(path), 'exec'), context)

    assert context['query_seadb_export_status']() == ('task_id invalid.', 400)
    assert 'preview' in manager.tasks_status_map
    request.args = {'task_id': 'export'}
    assert context['query_seadb_import_status']() == ('task_id invalid.', 400)
    request.args.update(database_uuid='database', username='user')
    assert context['query_seadb_import_status']() == ('task_id invalid.', 400)
    assert 'export' in manager.tasks_status_map
    assert context['query_seadb_export_status']() == (
        {'is_finished': True, 'result': {'status': 'success', 'filename': 'export.xlsx'}}, 200)
    assert context['query_seadb_export_status']() == ('task_id invalid.', 400)


def test_import_status_includes_counts_only_for_successful_checks():
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/request_handler.py'
    tree = ast.parse(path.read_text())
    function = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == 'query_seadb_import_status')
    function.decorator_list = []
    manager_path = path.parent / 'task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_task_manager_test', manager_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    result = {'database_uuid': 'database', 'username': 'user', 'action': 'check',
              'inserted_row_count': 0, 'updated_row_count': 2}
    request = SimpleNamespace(args={'task_id': 'task', 'database_uuid': 'database', 'username': 'user'})
    context = {'request': request, 'check_auth_token': lambda request: (True, None), 'seadb_task_manager': manager,
               'make_response': lambda response: response}
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(path), 'exec'), context)
    status = context['query_seadb_import_status']
    manager.tasks_status_map['task'] = {'status': 'queued', 'database_uuid': 'database', 'username': 'user'}
    assert status() == ({'is_finished': False}, 200)
    for action in ('preview', 'append', 'update'):
        manager.tasks_status_map['task'] = dict(result, status='success', action=action)
        assert status() == ({'is_finished': True}, 200)
    manager.tasks_status_map['task'] = dict(result, status='running')
    assert status() == ({'is_finished': False}, 200)
    manager.tasks_status_map['task']['status'] = 'success'
    assert status() == ({'is_finished': True, 'inserted_row_count': 0, 'updated_row_count': 2}, 200)
    assert status() == ('task_id invalid.', 400)
    manager.tasks_status_map['task'] = dict(result, status='failed', error_code='invalid_file', error_row=2, error_column='Name')
    assert status() == ({'error_code': 'invalid_file', 'error_row': 2, 'error_column': 'Name'}, 500)


@pytest.mark.parametrize('column_type', ['bool', 'checkbox'])
@pytest.mark.parametrize('value,expected', [
    ('√', True), ('x', False), ('y', True), ('n', False), ('yes', True), ('no', False),
    ('enabled', True), ('disabled', False), ('是', True), ('否', False), ('完成', True), ('未完成', False),
    ('on', True), ('checked', True), (True, True), (False, False), ('True', True), ('true', True),
    (None, False), ('', False), ('  ', False), (' yes ', True), ('unknown', False),
    (1, False), ('1', False), ('YES', False), ('TRUE', False), ('Checked', False),
])
def test_checkbox_values_match_base(importer, column_type, value, expected):
    assert importer._convert(value, {'type': column_type}, 'UTC') is expected


def test_iso_date_is_not_reinterpreted_as_day_first(importer):
    column = {'type': 'datetime', 'data': {'format': 'DD/MM/YYYY', 'timezone': 'UTC'}}
    assert importer._convert('2026-12-05', column, 'UTC') == '2026-12-05T00:00:00+00:00'
    assert importer._convert('05/12/2026', column, 'UTC') == '2026-12-05T00:00:00+00:00'


@pytest.mark.parametrize('value', ['2026-1-5', '2026-01-5', '2026-1-05', '2026/1/5'])
def test_unpadded_year_first_date_is_not_reinterpreted_as_day_first(importer, value):
    column = {'type': 'datetime', 'data': {'format': 'DD/MM/YYYY', 'timezone': 'UTC'}}
    assert importer._convert(value, column, 'UTC') == '2026-01-05T00:00:00+00:00'


@pytest.mark.parametrize('value,expected', [
    ('2026-12-05 8:00', '2026-12-05T08:00:00+00:00'),
    ('2026-12-05 ', '2026-12-05T00:00:00+00:00'),
    (' 2026-01-05 8:00 ', '2026-01-05T08:00:00+00:00'),
    ('2026-12-05T08:00:00+02:00', '2026-12-05T06:00:00+00:00'),
])
def test_year_first_date_accepts_whitespace_and_unpadded_time(importer, value, expected):
    column = {'type': 'datetime', 'data': {'format': 'DD/MM/YYYY HH:mm', 'timezone': 'UTC'}}
    assert importer._convert(value, column, 'UTC') == expected


@pytest.mark.parametrize('value', ['not-a-date', '2026-02-30 8:00', '2026-13-01', '0000-01-01'])
@pytest.mark.parametrize('column_type', ['date', 'datetime'])
def test_unparseable_date_is_empty_like_base(importer, value, column_type):
    column = {'type': 'datetime', 'data': {'format': 'DD/MM/YYYY HH:mm', 'timezone': 'UTC'}}
    column['type'] = column_type
    assert importer._convert(value, column, 'UTC') is None


@pytest.mark.parametrize('date_format,incoming_date,existing_date', [
    ('YYYY-MM-DD', '2026-12-05T00:00:00+00:00', '2026-12-05T15:42:00Z'),
    ('YYYY-MM-DD HH:mm', '2026-12-05T15:42:00+00:00', '2026-12-05T15:42:59Z'),
    ('YYYY-MM-DD HH:mm:ss', '2026-12-05T15:42:00+00:00', '2026-12-05T15:42:00.500Z'),
])
def test_update_preserves_date_precision_and_unchanged_selects(importer, date_format, incoming_date, existing_date):
    date_column = {'key': 'date', 'name': 'Date', 'type': 'datetime', 'data': {'format': date_format}}
    multi_column = {'key': 'tags', 'name': 'Tags', 'type': 'multiple-select', 'data': {'options': [
        {'id': 'a', 'name': 'Alpha'}, {'id': 'b', 'name': 'Beta'}]}}
    columns = [date_column, COLUMNS[2], multi_column]
    existing = {'Date': existing_date, 'Status': 'Done', 'Tags': ['Beta', 'Alpha']}
    existing = {col['name']: importer._stored_value(existing[col['name']], col) for col in columns}
    incoming = {'Date': incoming_date, 'Status': 'Done', 'Tags': ['Alpha', 'Beta']}
    assert importer._match_key(incoming, [date_column], 'UTC') == importer._match_key(existing, [date_column], 'UTC')
    with patch.object(importer, '_match_key', side_effect=AssertionError('Matching keys must not be recomputed')):
        assert importer._changed_fields(incoming, existing, columns, {'Date'}) == {}
        assert importer._changed_fields(incoming, existing, columns, set()) == {'Date': incoming_date}
        incoming['Status'] = 'New'
        assert importer._changed_fields(incoming, existing, columns, {'Date'}) == {'Status': 'New'}


@pytest.mark.parametrize('action', ['preview', 'check', 'update'])
@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
def test_actions_only_create_options_for_rows_actually_written(importer, action, file_type):
    database_id = 'safe-database-name'
    file_id = 'safe-file-name'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'xlsx':
        workbook(path, [['Name', 'Status'], ['existing', 'Done'], ['existing', 'Skipped'], ['new', 'Added']])
    else:
        path.write_text('Name;Status\nexisting;Done\nexisting;Skipped\nnew;Added\n', encoding='utf-8-sig')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing', 'Status': 'Done'}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [] if action == 'preview' else ['name'],
               'timezone': 'UTC', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert not path.exists()
    writes = [(method, url, data) for method, url, data in session.calls if url.endswith(('/rows', '/column-options'))]
    if action == 'preview':
        metadata, rows = read_parsed_file(path)
        assert len(rows) == 3
        assert [column['key'] for column in metadata['columns']] == ['name', 'status']
        assert not writes
    elif action == 'check':
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (1, 0)
        assert not writes
    else:
        assert [data['option_name'] for _, url, data in writes if url.endswith('/column-options')] == ['Added']
        assert not any(method == 'PUT' for method, _, _ in writes)
        assert len([1 for _, url, _ in session.calls if url.endswith('/query')]) == 1


def test_first_duplicate_target_row_wins_across_pages(importer):
    rows = [{'_pk': index, 'Name': 'other'} for index in range(1, 500)]
    rows += [{'_pk': 500, 'Name': 'existing'}, {'_pk': 501, 'Name': 'existing'}]
    session = Session({}, rows)
    found = importer._existing_rows(session, 'http://seadb/base', 'Table', COLUMNS[:1], COLUMNS[:1],
                                    {('existing',): {}}, 'UTC', float('inf'))
    assert found[('existing',)][0] == 500
    assert len(session.calls) == 1


def test_failed_scan_does_not_write_rows_or_create_options(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name', 'Status'], ['existing', 'New']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    original = session.request
    def request(method, url, json, **kwargs):
        if url.endswith('/query'):
            raise importer.requests.Timeout()
        return original(method, url, json, **kwargs)
    session.request = request
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'],
               'timezone': 'UTC', 'action': 'update', 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['error_code'] == 'timeout'
    assert not path.exists()
    assert not any(url.endswith(('/rows', '/column-options')) for _, url, _ in session.calls)


def test_preview_stores_utc_dates_and_column_timezone(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Date'], ['2026-12-05 09:30']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [],
               'timezone': 'UTC', 'action': 'preview', 'file_type': 'xlsx'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    metadata, rows = read_parsed_file(path)
    assert metadata['columns'] == [COLUMNS[3]]
    assert rows[0]['Date'] == '2026-12-05T01:30:00+00:00'


@pytest.mark.parametrize('content', [
    'Name,Status\n"A, B",Done\n',
    'Name;Status\n"A, B";Done\n',
])
def test_csv_delimiters_bom_and_quoted_fields(importer, tmp_path, content):
    path = tmp_path / 'input.csv'
    path.write_text(content, encoding='utf-8-sig', newline='')
    columns, rows = read_rows(importer, path, COLUMNS, 'UTC')
    assert [column['name'] for column in columns] == ['Name', 'Status']
    assert rows == [{'Name': 'A, B', 'Status': 'Done'}]


def test_csv_multiline_fields_and_invalid_values(importer, tmp_path):
    path = tmp_path / 'input.csv'
    path.write_text('Name,Amount\r\n"Alpha\r\nBeta",10\r\n', encoding='utf-8')
    assert read_rows(importer, path, COLUMNS, 'UTC')[1] == [{'Name': 'Alpha\r\nBeta', 'Amount': 10}]
    path.write_text('Name,Amount\nAlice,invalid\n', encoding='utf-8')
    assert read_rows(importer, path, COLUMNS, 'UTC')[1] == [{'Name': 'Alice', 'Amount': None}]
    path.write_bytes(b'Name\n\xff\n')
    with pytest.raises(importer.InvalidImport):
        read_rows(importer, path, COLUMNS, 'UTC')


def test_csv_rejects_row_and_column_limits(importer, tmp_path, monkeypatch):
    path = tmp_path / 'input.csv'
    monkeypatch.setattr(importer, 'MAX_ROWS', 2)
    path.write_text('Name\nA\nB\nC\n', encoding='utf-8')
    with pytest.raises(importer.InvalidImport):
        read_rows(importer, path, COLUMNS, 'UTC')
    monkeypatch.setattr(importer, 'MAX_COLUMNS', 2)
    path.write_text('Name,Status,Amount\nA,Done,1\n', encoding='utf-8')
    with pytest.raises(importer.InvalidImport):
        read_rows(importer, path, COLUMNS, 'UTC')


@pytest.mark.parametrize('file_type', ['csv', 'xlsx'])
def test_row_limit_counts_data_rows_without_header(importer, tmp_path, monkeypatch, file_type):
    path = tmp_path / ('input.' + file_type)
    monkeypatch.setattr(importer, 'MAX_ROWS', 2)
    rows = [['Name'], ['Alpha'], ['Beta']]
    if file_type == 'csv':
        path.write_text('Name\nAlpha\nBeta\n', encoding='utf-8')
    else:
        workbook(path, rows)
    assert len(read_rows(importer, path, COLUMNS, 'UTC')[1]) == 2


def test_csv_accepts_50000_data_rows(importer, tmp_path):
    path = tmp_path / 'input.csv'
    path.write_text('Name\n' + 'Alpha\n' * 50000, encoding='utf-8')
    assert len(read_rows(importer, path, COLUMNS, 'UTC')[1]) == 50000
    with path.open('a', encoding='utf-8') as output:
        output.write('Extra\n')
    with pytest.raises(importer.InvalidImport):
        read_rows(importer, path, COLUMNS, 'UTC')


def test_csv_update_writes_only_changed_fields(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Name,Status\nexisting,New\nnew,Done\n', encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing', 'Status': 'Done'}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'],
               'timezone': 'UTC', 'action': 'update', 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['updated_row_count'], statuses['task']['inserted_row_count']) == (1, 1)
    update = next(data for method, url, data in session.calls if method == 'PUT' and url.endswith('/rows'))
    assert update['updates'] == [{'pk': 1, 'row': {'Status': 'New'}}]
    assert not path.exists()


def test_import_task_endpoint_validates_file_type_and_action():
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/request_handler.py'
    tree = ast.parse(path.read_text())
    node = next(item for item in tree.body if isinstance(item, ast.FunctionDef) and item.name == 'add_import_seadb_excel_task')
    node.decorator_list = []
    queued = []
    payload = {'database_uuid': '00000000-0000-0000-0000-000000000001',
               'file_id': '00000000-0000-0000-0000-000000000002', 'username': 'user',
               'table_id': 'table', 'timezone': 'UTC', 'file_type': 'csv', 'action': 'preview'}
    utils_path = path.with_name('utils.py')
    utils_tree = ast.parse(utils_path.read_text())
    file_name_check = next(item for item in utils_tree.body if isinstance(item, ast.FunctionDef) and item.name == 'is_plain_file_name')
    env = {'os': os, 'request': SimpleNamespace(get_json=lambda **kwargs: payload),
           'check_auth_token': lambda request: (True, None), 'make_response': lambda result: result,
           'seadb_task_manager': SimpleNamespace(add_import_task=lambda item: queued.append(item.copy()) or 'task')}
    exec(compile(ast.Module(body=[file_name_check], type_ignores=[]), str(utils_path), 'exec'), env)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), 'exec'), env)
    endpoint = env[node.name]
    valid_payload = payload
    for payload in (None, [], 'invalid'):
        assert endpoint()[1] == 400
    payload = valid_payload
    assert endpoint() == ({'task_id': 'task'}, 200)
    assert queued[0]['file_type'] == 'csv'
    payload.pop('file_type')
    assert endpoint()[1] == 400
    payload['file_type'] = '../../outside'
    assert endpoint()[1] == 400
    payload['file_type'] = 'csv'
    payload['action'] = 'unknown'
    assert endpoint()[1] == 400
    assert len(queued) == 1

    payload['action'] = 'preview'
    for key in ('database_uuid', 'file_id'):
        original = payload[key]
        for value in ('../outside', '/tmp/outside'):
            payload[key] = value
            assert endpoint()[1] == 400
        payload[key] = original
    assert len(queued) == 1

    payload['file_id'] = 'safe-file-name'
    assert endpoint() == ({'task_id': 'task'}, 200)
    assert queued[-1]['file_id'] == 'safe-file-name'

    payload['file_id'] = 'preview-file'
    for action, keys in (('append', []), ('check', ['name']), ('update', ['name'])):
        payload.update(action=action, match_keys=keys)
        assert endpoint() == ({'task_id': 'task'}, 200)
        assert queued[-1]['action'] == action
    for action in ('preview', 'append', 'check', 'update'):
        payload['action'] = action
        for key in ('database_uuid', 'file_id'):
            original = payload.pop(key)
            assert endpoint()[1] == 400
            for value in (None, 1, '', '../outside', '/tmp/outside'):
                payload[key] = value
                assert endpoint()[1] == 400
            payload[key] = original
    assert len(queued) == 5


def test_invalid_csv_fails_and_removes_temporary_file(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_bytes(b'Name\n\xff\n')
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [],
               'timezone': 'UTC', 'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'task', statuses)
    assert statuses['task']['error_code'] == 'invalid_file'
    assert not path.exists()


@pytest.mark.parametrize('file_type', ['csv', 'xlsx'])
def test_preview_is_parsed_once_and_reused_by_check_and_update(importer, file_type):
    database_id = 'database'
    path = importer.IMPORT_ROOT / database_id / ('input.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'csv':
        path.write_text('Name,Date\nAlice,2026-12-05 09:30\n', encoding='utf-8')
    else:
        workbook(path, [['Name', 'Date'], ['Alice', '2026-12-05 09:30']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': database_id, 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'timezone': 'UTC',
               'file_type': file_type, 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session), patch.object(importer, '_open_rows', wraps=importer._open_rows) as read:
        importer.import_seadb_excel(payload, 'preview', statuses, 3600)
        assert statuses['preview']['status'] == 'success'
        assert 'preview_rows' not in statuses['preview']
        assert 'preview_columns' not in statuses['preview']
        assert not path.exists()
        for task, action, keys in (('check1', 'check', ['name']), ('check2', 'check', ['name']),
                                   ('update', 'update', ['name'])):
            next_payload = {'database_uuid': database_id, 'file_id': 'input', 'username': 'user', 'table_id': 'table',
                            'match_keys': keys, 'action': action}
            importer.import_seadb_excel(next_payload, task, statuses, 3600)
            assert statuses[task]['status'] == 'success'
        assert read.call_count == 1
        inserted = next(data for method, url, data in session.calls if method == 'POST' and url.endswith('/rows'))
        assert inserted['rows'][0]['Date'] == '2026-12-05T01:30:00+00:00'


def test_check_is_read_only_and_update_recalculates_current_changes(importer):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Name,Amount,Status\nexisting,10,Done\nnew,20,New\n', encoding='utf-8')
    columns = COLUMNS[:3]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]},
                      [{'_pk': 1, 'Name': 'existing', 'Amount': 0, 'Status': 'Done'}])
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'check'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        import_uploaded_file(importer, payload, 'check', statuses)
        assert statuses['check']['status'] == 'success'
        assert (statuses['check']['inserted_row_count'], statuses['check']['updated_row_count']) == (1, 1)
        assert all(url.endswith(('/metadata', '/query')) for _, url, _ in session.calls)
        assert path.with_suffix('.jsonl').exists()
        assert sum(url.endswith('/metadata') for _, url, _ in session.calls) == 1

        # Another writer changes both records after the check. Update must not reuse its result.
        session.rows = [{'_pk': 1, 'Name': 'existing', 'Amount': 10, 'Status': 'Done'},
                        {'_pk': 2, 'Name': 'new', 'Amount': 0, 'Status': 'Done'}]
        session.calls.clear()
        importer.import_seadb_excel({**payload, 'action': 'update'}, 'update', statuses, 3600)

    assert statuses['update']['status'] == 'success'
    assert (statuses['update']['inserted_row_count'], statuses['update']['updated_row_count']) == (0, 1)
    assert sum(url.endswith('/metadata') for _, url, _ in session.calls) == 2
    options = [data['option_name'] for _, url, data in session.calls if url.endswith('/column-options')]
    assert options == ['New']
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 2, 'row': {'Amount': 20, 'Status': 'New'}}]})]
    assert not path.with_suffix('.jsonl').exists()


def test_preview_writes_each_row_before_reading_the_next(importer):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    serialized = []
    original_dumps = importer.json.dumps

    @importer.contextmanager
    def open_rows(*args):
        def rows():
            yield {'Name': 'first'}
            assert not path.with_suffix('.jsonl').exists()
            assert serialized == ['first']
            yield {'Name': 'second'}
        yield [COLUMNS[0]], rows()

    def dumps(value, **kwargs):
        if 'Name' in value:
            serialized.append(value['Name'])
        return original_dumps(value, **kwargs)

    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    with patch.object(importer, '_open_rows', open_rows), patch.object(importer.json, 'dumps', side_effect=dumps), \
            patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'preview', statuses, 3600)
    assert statuses['preview']['status'] == 'success'
    assert [(method, url.rsplit('/', 1)[-1]) for method, url, _ in session.calls] == [('GET', 'metadata')]
    metadata, rows = read_parsed_file(path)
    assert metadata['total_row_count'] == 2
    assert rows == [{'Name': 'first'}, {'Name': 'second'}]


@pytest.mark.parametrize('row_count', [1, 11, 100])
def test_preview_counts_rows_with_non_ascii_metadata(importer, monkeypatch, row_count):
    monkeypatch.setattr(importer, 'MAX_ROWS', 100)
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('姓名\n' + ''.join('用户%s\n' % index for index in range(row_count)), encoding='utf-8')
    column = {'key': 'name', 'name': '姓名', 'type': 'text', 'data': {}}
    session = Session({'tables': [{'id': 'table', 'name': '人员', 'columns': [column]}]})
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': '人员', 'columns': [column], 'match_keys': [], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'preview', statuses, 3600)
    assert statuses['preview']['status'] == 'success'
    metadata, rows = read_parsed_file(path)
    assert metadata['total_row_count'] == row_count
    assert metadata['table_name'] == '人员'
    assert metadata['columns'] == [column]
    assert rows == [{'姓名': '用户%s' % index} for index in range(row_count)]


@pytest.mark.parametrize('file_type', ['csv', 'xlsx'])
def test_preview_discards_partial_file_on_late_row_error(importer, file_type):
    path = importer.IMPORT_ROOT / 'database' / ('input.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'csv':
        path.write_text('Name,Amount\nfirst,1\nsecond,2\n%s,3\n' % ('😀' * 25001), encoding='utf-8')
    else:
        workbook(path, [['Name', 'Amount'], ['first', 1], ['second', 2], ['😀' * 25001, 3]])
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'timezone': 'UTC',
               'file_type': file_type, 'action': 'preview'}
    statuses = {}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'preview', statuses, 3600)
    assert statuses['preview']['status'] == 'failed'
    assert statuses['preview']['error_code'] == 'invalid_file'
    assert statuses['preview']['error_row'] == 4
    assert statuses['preview']['error_column'] == 'Name'
    assert not path.exists()
    assert not path.with_suffix('.jsonl').exists()


@pytest.mark.parametrize('update_count, insert_count, fail_at', [
    (0, 0, None), (0, 3, None), (3, 0, None), (3, 5, None), (3, 5, 2), (3, 5, 4),
])
def test_import_writes_update_batches_before_insert_batches(importer, update_count, insert_count, fail_at):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    rows = [('existing%s' % index, 1) for index in range(update_count)]
    rows += [('new%s' % index, 1) for index in range(insert_count)]
    # Keep one unchanged row so an import with no writes still has valid input.
    rows.append(('unchanged', 0))
    path.write_text('Name,Amount\n' + ''.join('%s,%s\n' % row for row in rows), encoding='utf-8')
    columns = COLUMNS[:2]
    existing = [{'_pk': index + 1, 'Name': 'existing%s' % index, 'Amount': 0}
                for index in range(update_count)]
    existing.append({'_pk': update_count + 1, 'Name': 'unchanged', 'Amount': 0})
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': columns}]}, existing)
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'update'}
    statuses, writes, progress = {}, [], []
    request = session.request

    def send(method, url, json, **kwargs):
        response = request(method, url, json, **kwargs)
        if url.endswith('/rows'):
            writes.append((method, len(json['updates'] if method == 'PUT' else json['rows'])))
            progress.append((statuses['task']['updated_row_count'], statuses['task']['inserted_row_count']))
            if len(writes) == fail_at:
                return Response({'success': False, 'inserted_row_count': 0})
        return response

    with patch.object(importer, 'BATCH_SIZE', 2), \
            patch.object(importer.requests, 'Session', return_value=session), \
            patch.object(session, 'request', side_effect=send):
        import_uploaded_file(importer, payload, 'task', statuses)

    expected = [('PUT', min(2, update_count - offset)) for offset in range(0, update_count, 2)]
    expected += [('POST', min(2, insert_count - offset)) for offset in range(0, insert_count, 2)]
    assert writes == (expected[:fail_at] if fail_at else expected)
    updated, inserted = 0, 0
    for index, (method, count) in enumerate(writes):
        assert progress[index] == (updated, inserted)
        if index + 1 == fail_at:
            break
        if method == 'PUT':
            updated += count
        else:
            inserted += count
    state = statuses['task']
    assert state['status'] == ('failed' if fail_at else 'success')
    assert (state['updated_row_count'], state['inserted_row_count']) == (updated, inserted)
    if fail_at:
        assert state['error_code'] == 'import_failed'


def test_import_after_preview_includes_rows_beyond_200(importer):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Name\n' + ''.join('Row %s\n' % index for index in range(205)), encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'preview', statuses, 3600)
        metadata, rows = read_parsed_file(path)
        assert metadata['total_row_count'] == len(rows) == 205
        importer.import_seadb_excel({**payload, 'action': 'append'}, 'import', statuses, 3600)
    assert statuses['import']['status'] == 'success'
    assert statuses['import']['inserted_row_count'] == 205
    inserted = next(data for method, url, data in session.calls if method == 'POST' and url.endswith('/rows'))
    assert inserted['rows'][-1] == {'Name': 'Row 204'}


def test_preview_reuse_checks_schema_and_matching_columns(importer):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Name\nAlice\n', encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'preview', statuses, 3600)
        followup = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
                    'match_keys': ['date'], 'action': 'check'}
        importer.import_seadb_excel(followup, 'missing', statuses, 3600)
        assert statuses['missing']['error_code'] == 'invalid_matching_columns'
        followup.update(action='append', match_keys=[])
        session.metadata['tables'][0]['columns'] = []
        importer.import_seadb_excel(followup, 'changed', statuses, 3600)
        assert statuses['changed']['error_code'] == 'schema_changed'
        assert not any(url.endswith('/rows') for _, url, _ in session.calls)


def test_cleanup_removes_abandoned_imports_but_keeps_active_tasks_and_fresh_files(importer):
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_task_manager_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    directory = importer.IMPORT_ROOT / 'database'
    directory.mkdir(parents=True)
    now = module.time.time()
    expired = now - module.IMPORT_TTL - 1
    for name in ('old.jsonl', 'upload.csv', 'partial.jsonl.tmp', 'running.jsonl'):
        file = directory / name
        file.touch()
        os.utime(file, (expired, expired))
    (directory / 'fresh.jsonl').touch()
    manager.tasks_status_map.update(old={'status': 'success', 'completed_at': expired}, running={'status': 'running'},
                                    recent={'status': 'failed', 'completed_at': now}, export={'status': 'success'})
    with patch.dict(sys.modules, {'dtable_events.dtable_io.seadb_import': importer}):
        manager._cleanup_imports()
    assert set(manager.tasks_status_map) == {'running', 'recent', 'export'}
    assert {file.name for file in directory.iterdir()} == {'fresh.jsonl'}


def test_preview_ownership_and_queued_file_lifetime(importer):
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_manager_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    manager.init(1, 3600)
    parsed_path = importer.IMPORT_ROOT / 'database' / 'parsed.jsonl'
    parsed_path.parent.mkdir(parents=True)
    parsed_path.write_text('\n'.join(map(importer.json.dumps, [
        {'columns': [COLUMNS[0]], 'timezone': 'UTC', 'table_name': 'Table', 'total_row_count': 1, 'username': 'user', 'table_id': 'table'}, {'Name': 'Alice'},
    ])) + '\n', encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': 'database', 'username': 'user', 'table_id': 'table',
               'file_id': 'parsed', 'action': 'append', 'match_keys': []}
    with patch.dict(sys.modules, {'dtable_events.dtable_io.seadb_import': importer}), \
            patch.object(importer.requests, 'Session', return_value=session):
        for key, value in (('username', 'other'), ('database_uuid', 'other'), ('table_id', 'other'), ('file_id', 'other')):
            assert manager.add_import_task({**payload, key: value}) is None
        task = manager.add_import_task(payload)
        assert manager.tasks_map[task][1] == (payload, task, manager.tasks_status_map, 3600)
        assert parsed_path.exists()
        function, args = manager.tasks_map.pop(task)
        function(*args)
        assert not parsed_path.exists()
        assert manager.tasks_status_map[task]['status'] == 'success'
        assert any(method == 'POST' and url.endswith('/rows') and data['rows'] == [{'Name': 'Alice'}]
                   for method, url, data in session.calls)
        assert manager.add_import_task(payload) is None


@pytest.mark.parametrize('action,match_keys', [('append', []), ('update', ['name'])])
@pytest.mark.parametrize('schema_changed', [False, True])
def test_confirmed_import_removes_preview_after_task_finishes(importer, action, match_keys, schema_changed):
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_manager_confirm_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    manager.init(1, 3600)
    parsed_path = importer.IMPORT_ROOT / 'database' / 'parsed.jsonl'
    parsed_path.parent.mkdir(parents=True)
    parsed_path.write_text('\n'.join(map(importer.json.dumps, [
        {'columns': [COLUMNS[0]], 'timezone': 'UTC', 'table_name': 'Table', 'total_row_count': 1, 'username': 'user', 'table_id': 'table'}, {'Name': 'Alice'},
    ])) + '\n', encoding='utf-8')
    payload = {'database_uuid': 'database', 'username': 'user', 'table_id': 'table', 'file_id': 'parsed'}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    with patch.dict(sys.modules, {'dtable_events.dtable_io.seadb_import': importer}), \
            patch.object(importer.requests, 'Session', return_value=session):
        check = manager.add_import_task({**payload, 'action': 'check', 'match_keys': ['name']})
        assert parsed_path.exists()
        task = manager.add_import_task({**payload, 'action': action, 'match_keys': match_keys})
        assert parsed_path.exists()
        assert len(manager.tasks_map[task][1]) == 4
        repeated_check = manager.add_import_task({**payload, 'action': 'check', 'match_keys': ['name']})
        function, args = manager.tasks_map.pop(repeated_check)
        function(*args)
        assert manager.tasks_status_map[repeated_check]['status'] == 'success'
        assert parsed_path.exists()
        if schema_changed:
            session.metadata['tables'][0]['columns'] = []
        function, args = manager.tasks_map.pop(task)
        function(*args)
        assert not parsed_path.exists()
        assert manager.tasks_status_map[task]['status'] == ('failed' if schema_changed else 'success')
        assert any(url.endswith('/rows') for _, url, _ in session.calls) is not schema_changed
        if schema_changed:
            assert manager.tasks_status_map[task]['error_code'] == 'schema_changed'
            session.metadata['tables'][0]['columns'] = COLUMNS
        function, args = manager.tasks_map.pop(check)
        function(*args)
        assert manager.tasks_status_map[check]['status'] == 'failed'
        assert manager.tasks_status_map[check]['error_code'] == 'import_failed'


@pytest.mark.parametrize('action,match_keys', [('append', []), ('update', ['name'])])
def test_full_import_queue_keeps_preview_available(importer, action, match_keys):
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_manager_queue_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    manager.init(1, 3600)
    parsed_path = importer.IMPORT_ROOT / 'database' / 'parsed.jsonl'
    parsed_path.parent.mkdir(parents=True)
    parsed_path.write_text('{"username": "user", "table_id": "table"}\n', encoding='utf-8')
    payload = {'database_uuid': 'database', 'username': 'user', 'table_id': 'table', 'file_id': 'parsed',
               'action': action, 'match_keys': match_keys}
    for index in range(manager.tasks_queue.maxsize):
        manager.tasks_queue.put_nowait(index)
    with patch.dict(sys.modules, {'dtable_events.dtable_io.seadb_import': importer}):
        with pytest.raises(module.queue.Full):
            manager.add_import_task(payload)
        assert parsed_path.exists()
        assert manager.tasks_map == {}
        assert manager.tasks_status_map == {}
        manager.tasks_queue.get_nowait()
        task = manager.add_import_task({**payload, 'action': 'check', 'match_keys': ['name']})
        assert parsed_path.exists()
        assert len(manager.tasks_map[task][1]) == 4



@pytest.mark.parametrize('action,match_keys', [('check', ['name']), ('append', []), ('update', ['name'])])
def test_queued_import_fails_if_preview_file_is_deleted(importer, action, match_keys):
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_manager_cancel_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    manager.init(1, 3600)
    parsed_path = importer.IMPORT_ROOT / 'database' / 'parsed.jsonl'
    parsed_path.parent.mkdir(parents=True)
    parsed_path.write_text('\n'.join(map(importer.json.dumps, [
        {'columns': [COLUMNS[0]], 'timezone': 'UTC', 'table_name': 'Table', 'total_row_count': 1,
         'username': 'user', 'table_id': 'table'}, {'Name': 'Alice'},
    ])) + '\n', encoding='utf-8')
    payload = {'database_uuid': 'database', 'username': 'user', 'table_id': 'table',
               'file_id': 'parsed', 'action': action, 'match_keys': match_keys}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    with patch.dict(sys.modules, {'dtable_events.dtable_io.seadb_import': importer}), \
            patch.object(importer.requests, 'Session', return_value=session):
        task = manager.add_import_task(payload)
        parsed_path.unlink()
        assert manager.add_import_task(payload) is None
        function, args = manager.tasks_map.pop(task)
        function(*args)
        assert manager.tasks_status_map[task]['status'] == 'failed'
        assert manager.tasks_status_map[task]['error_code'] == 'import_failed'
        assert 'completed_at' in manager.tasks_status_map[task]
        assert not session.calls


def test_preview_cleanup_failure_does_not_hide_import_result(importer, caplog):
    path = importer.IMPORT_ROOT / 'database' / 'parsed.jsonl'
    path.parent.mkdir(parents=True)
    path.write_text('\n'.join(map(importer.json.dumps, [
        {'columns': [COLUMNS[0]], 'timezone': 'UTC', 'table_name': 'Table', 'total_row_count': 1}, {'Name': 'Alice'},
    ])) + '\n', encoding='utf-8')
    payload = {'database_uuid': 'database', 'file_id': 'parsed', 'username': 'user', 'table_id': 'table',
               'action': 'append', 'match_keys': []}
    statuses = {}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    with patch.object(importer.requests, 'Session', return_value=session), \
            patch.object(Path, 'unlink', side_effect=PermissionError('denied')):
        importer.import_seadb_excel(payload, 'task', statuses, 3600)
    assert statuses['task']['status'] == 'success'
    assert path.exists()
    assert 'Failed to remove ScaleDB import preview' in caplog.text


@pytest.mark.parametrize('cleanup_suffix,error_code', [
    ('.csv', None),
    ('.csv', 'invalid_file'),
    ('.jsonl.tmp', 'invalid_file'),
])
def test_preview_generation_cleanup_failure_preserves_task_result(importer, caplog, cleanup_suffix, error_code):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Name,Amount\nAlice,1\n%s,2\n' % ('😀' * 25001 if error_code == 'invalid_file' else 'Bob'), encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'preview'}
    failed_path = path.with_suffix(cleanup_suffix)
    unlink = Path.unlink

    def remove(file, **kwargs):
        if file == failed_path:
            raise PermissionError('denied')
        return unlink(file, **kwargs)

    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session), patch.object(Path, 'unlink', remove):
        importer.import_seadb_excel(payload, 'task', statuses, 3600)
    state = statuses['task']
    assert state['status'] == ('failed' if error_code else 'success')
    assert 'completed_at' in state
    assert failed_path.exists()
    other_path = path.with_suffix('.jsonl.tmp') if cleanup_suffix == '.csv' else path
    assert not other_path.exists()
    assert path.with_suffix('.jsonl').exists() is (error_code is None)
    assert 'Failed to remove ScaleDB import file' in caplog.text
    if error_code:
        assert state['error_code'] == error_code
    if error_code == 'invalid_file':
        assert (state['error_row'], state['error_column']) == (3, 'Name')
    if not error_code:
        metadata, rows = read_parsed_file(path)
        assert metadata['total_row_count'] == len(rows) == 2


def test_write_requires_an_existing_preview(importer):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Name\nAlice\n', encoding='utf-8')
    payload = {'database_uuid': 'database', 'file_id': 'input', 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'timezone': 'UTC',
               'file_type': 'csv', 'action': 'append'}
    statuses = {}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses, 3600)
    assert statuses['task']['status'] == 'failed'
    assert statuses['task']['error_code'] == 'import_failed'
    assert path.exists()
    assert not session.calls


@pytest.mark.parametrize('id_field', ['id', '_id', 'table_id'])
@pytest.mark.parametrize('file_type', ['csv', 'xlsx'])
def test_preview_fetches_and_normalizes_current_schema_without_web_metadata(importer, id_field, file_type):
    path = importer.IMPORT_ROOT / 'database' / ('input.' + file_type)
    path.parent.mkdir(parents=True)
    if file_type == 'csv':
        path.write_text('Name,Amount\nAlice,1.5\n', encoding='utf-8')
    else:
        workbook(path, [['Name', 'Amount'], ['Alice', 1.5]])
    table = {id_field: 'table', 'name': 'Renamed table', 'columns': [
        {'column_key': 'name', 'name': 'Name', 'type': 'text', 'data': None},
        {'key': 'amount', 'name': 'Amount', 'type': 'float64'},
        {'name': 'Incomplete column'},
        COLUMNS[2],
    ]}
    session = Session({'tables': [table]})
    payload = {'database_uuid': 'database', 'table_id': 'table', 'file_id': 'input', 'username': 'user',
               'timezone': 'UTC', 'file_type': file_type, 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'preview', statuses, 3600)
    assert statuses['preview']['status'] == 'success'
    assert [(method, url.rsplit('/', 1)[-1]) for method, url, _ in session.calls] == [('GET', 'metadata')]
    metadata, rows = read_parsed_file(path)
    assert metadata['table_name'] == 'Renamed table'
    assert metadata['table_id'] == 'table'
    assert metadata['columns'] == [COLUMNS[0], {'key': 'amount', 'name': 'Amount', 'type': 'float64', 'data': {}}]
    assert rows == [{'Name': 'Alice', 'Amount': 1.5}]
    assert not path.exists()


@pytest.mark.parametrize('failure,error_code', [
    ('missing', 'table_not_found'), ('name_only', 'table_not_found'),
    ('connection', 'connection_table'), ('timeout', 'timeout'), ('deadline', 'timeout'),
])
def test_preview_metadata_failure_cleans_upload_without_parsing_or_writing(importer, failure, error_code):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Name\nAlice\n', encoding='utf-8')
    tables = [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]
    if failure == 'missing':
        tables = []
    elif failure == 'name_only':
        tables[0].update(id='other', name='table')
    elif failure == 'connection':
        tables[0]['columns'] = COLUMNS + [{'key': 'source', 'name': '_connection_source_key', 'type': 'text'}]
    session = Session({'tables': tables})
    if failure == 'timeout':
        session.request = Mock(side_effect=requests.Timeout)
    payload = {'database_uuid': 'database', 'table_id': 'table', 'file_id': 'input', 'username': 'user',
               'timezone': 'UTC', 'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session), patch.object(importer, '_open_rows') as parse:
        importer.import_seadb_excel(payload, 'preview', statuses, 0 if failure == 'deadline' else 3600)
    parse.assert_not_called()
    assert statuses['preview']['status'] == 'failed'
    assert statuses['preview']['error_code'] == error_code
    assert not list(path.parent.iterdir())
    assert all(url.endswith('/metadata') for _, url, _ in session.calls)


@pytest.mark.parametrize('action', ['check', 'update'])
@pytest.mark.parametrize('column_type,match_key', [
    ('text', 'missing'), ('text', '_pk'), ('multiple-select', 'name'), ('long-text', 'name'),
])
def test_invalid_matching_columns_are_rejected_by_worker_before_query_or_write(importer, action, column_type, match_key):
    path = importer.IMPORT_ROOT / 'database' / 'input.csv'
    path.parent.mkdir(parents=True)
    path.write_text('Name\nAlice\n', encoding='utf-8')
    column = {**COLUMNS[0], 'type': column_type}
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': [column]}]})
    preview = {'database_uuid': 'database', 'table_id': 'table', 'file_id': 'input', 'username': 'user',
               'timezone': 'UTC', 'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(preview, 'preview', statuses, 3600)
        assert statuses['preview']['status'] == 'success'
        session.calls.clear()
        importer.import_seadb_excel({
            'database_uuid': 'database', 'table_id': 'table', 'file_id': 'input', 'username': 'user',
            'action': action, 'match_keys': [match_key],
        }, 'task', statuses, 3600)
    assert statuses['task']['status'] == 'failed'
    assert statuses['task']['error_code'] == 'invalid_matching_columns'
    assert not session.calls
    assert path.with_suffix('.jsonl').exists() is (action == 'check')
