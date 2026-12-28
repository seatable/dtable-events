import ast
import importlib.util
import os
import sys
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch
from zipfile import ZipFile

import pytest
import requests
from openpyxl import Workbook


@pytest.fixture
def importer(tmp_path):
    config = ModuleType('dtable_events.app.config')
    config.IO_SERVER_TASK_TIMEOUT = 3600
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


COLUMNS = [
    {'key': 'name', 'name': 'Name', 'type': 'text', 'data': {}},
    {'key': 'amount', 'name': 'Amount', 'type': 'int64', 'data': {}},
    {'key': 'status', 'name': 'Status', 'type': 'single-select', 'data': {'options': [{'id': 'done', 'name': 'Done'}]}},
    {'key': 'date', 'name': 'Date', 'type': 'datetime', 'data': {'timezone': 'Asia/Shanghai'}},
]


def test_parse_first_sheet_preserves_int64_and_timezone(importer, tmp_path):
    path = tmp_path / 'input.xlsx'
    workbook(path, [['Name', 'Amount', 'Date', 'ignored'], ['Alpha', '9007199254740994', '2026-12-23 12:00', 'x']])
    columns, rows = importer.read_rows(path, COLUMNS, ['name'], 'UTC')
    assert [column['name'] for column in columns] == ['Name', 'Amount', 'Date']
    assert rows == [{'Name': 'Alpha', 'Amount': 9007199254740994, 'Date': '2026-12-23T04:00:00+00:00'}]


def test_missing_matching_column_and_unrepresentable_values_are_rejected(importer, tmp_path):
    path = tmp_path / 'input.xlsx'
    workbook(path, [['Name', 'Amount'], ['Alpha', 'not a number']])
    assert importer.read_rows(path, COLUMNS, ['name'], 'UTC')[1] == [{'Name': 'Alpha', 'Amount': None}]
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, COLUMNS, ['status'], 'UTC')
    with pytest.raises(importer.InvalidImport):
        importer._convert('9007199254740993', COLUMNS[1], 'UTC')
    with pytest.raises(importer.InvalidImport):
        importer._convert('你' * 33334, COLUMNS[0], 'UTC')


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
    assert importer.read_rows(path, columns, ['name', 'spaced'], 'UTC')[1] == [
        {'Name': 'last', ' Name ': 'spaced'}]
    workbook(path, [[' Name '], ['spaced']])
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, [COLUMNS[0]], ['name'], 'UTC')


def test_csv_header_lookup_matches_base(importer, tmp_path):
    path = tmp_path / 'input.csv'
    columns = [COLUMNS[0], {'key': 'spaced', 'name': ' Name ', 'type': 'text', 'data': {}}]
    path.write_text('Name, Name \nfirst,last\n', encoding='utf-8')
    matched, rows = importer.read_rows(path, columns, ['name'], 'UTC')
    assert [column['name'] for column in matched] == ['Name']
    assert rows == [{'Name': 'last'}]
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, columns, ['spaced'], 'UTC')
    path.write_text(' Name \nspaced\n', encoding='utf-8')
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, [COLUMNS[0]], ['name'], 'UTC')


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
    _, rows = importer.read_rows(path, COLUMNS, [], 'UTC')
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
    assert importer.read_rows(path, COLUMNS, [], 'UTC')[1] == [{'Name': 'Alpha'}]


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
        importer.read_rows(path, COLUMNS, [], 'UTC')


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
        if url.endswith('/metadata'):
            assert kwargs.get('auth') == ('metadata-user', 'metadata-password')
            return Response(self.metadata)
        assert kwargs.get('auth') is None
        if url.endswith('/column-options'):
            return Response({'option_id': 'new'})
        if url.endswith('/query'):
            cursor = json['sql'].split(' WHERE `_pk` > ')
            after = int(cursor[1].split()[0]) if len(cursor) > 1 else -1
            return Response({'success': True, 'results': [row for row in self.rows if row['_pk'] > after][:500]})
        if method == 'PUT':
            return Response({'success': True})
        return Response({'inserted_row_count': len(json['rows'])})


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
               'can_add_rows': True, 'timezone': 'UTC', 'write_token': 'token', 'action': 'import', 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
        (1, 1) if mode == 'update' else (2, 0))
    assert [data['option_name'] for _, url, data in session.calls if url.endswith('/column-options')] == ['Alpha', 'Beta']


def test_metadata_uses_service_credentials_without_overriding_write_token(importer):
    metadata = {'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]}
    payload = {'table_id': 'table', 'table_name': 'Table'}
    with requests.Session() as session:
        session.headers['Authorization'] = 'Bearer table-token'
        with patch.object(session, 'send', return_value=Response(metadata)) as send:
            importer._check_table(session, 'http://seadb/api/v1/database', payload, COLUMNS, importer.time.time() + 10)
            metadata_request = send.call_args.args[0]
            expected = requests.Request('GET', 'http://seadb', auth=('metadata-user', 'metadata-password')).prepare()
            assert metadata_request.headers['Authorization'] == expected.headers['Authorization']
            importer._request(session, 'POST', 'http://seadb/api/v1/database/query', {}, importer.time.time() + 10)
            assert send.call_args.args[0].headers['Authorization'] == 'Bearer table-token'


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('mode', ['append', 'update'])
@pytest.mark.parametrize('action', ['preview', 'check', 'import'])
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
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': match_keys, 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        assert statuses['task']['preview_rows'] == [{'Name': 'existing', 'Date': None}]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
            (1, 0) if mode == 'append' else (0, 1))
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action != 'import':
        assert writes == []
    elif mode == 'append':
        assert writes == [('POST', {'table_id': 'table', 'rows': [{'Name': 'existing', 'Date': None}]})]
    else:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Date': None}}]})]


@pytest.mark.parametrize('action', ['check', 'import'])
def test_unparseable_matching_date_matches_empty_value(importer, action):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name', 'Date'], ['updated', 'not-a-date']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'before', 'Date': None}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['date'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'updated'}}]})]
                      if action == 'import' else [])


@pytest.mark.parametrize('column_type', ['bool', 'checkbox'])
@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('action', ['preview', 'check', 'import'])
def test_checkbox_matching_distinguishes_empty_from_false(importer, column_type, file_type, action):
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
               'can_add_rows': True, 'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        assert [row['Flag'] for row in statuses['task']['preview_rows']] == [None, False, False]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 2)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [
        {'pk': 1, 'row': {'Name': 'Null updated'}}, {'pk': 2, 'row': {'Name': 'False updated'}},
    ]})] if action == 'import' else [])


@pytest.mark.parametrize('file_type,value', [('csv', True), ('xlsx', True), ('xlsx', False)])
@pytest.mark.parametrize('mode', ['append', 'update'])
@pytest.mark.parametrize('action', ['preview', 'check', 'import'])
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
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': match_keys, 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        assert statuses['task']['preview_rows'] == [{'Name': 'existing', 'Amount': int(value)}]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
            (1, 0) if mode == 'append' else (0, 1))
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action != 'import':
        assert writes == []
    elif mode == 'append':
        assert writes == [('POST', {'table_id': 'table', 'rows': [{'Name': 'existing', 'Amount': int(value)}]})]
    else:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Amount': int(value)}}]})]


@pytest.mark.parametrize('file_type', ['xlsx', 'csv'])
@pytest.mark.parametrize('mode', ['append', 'update'])
@pytest.mark.parametrize('action', ['preview', 'check', 'import'])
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
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': match_keys, 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        assert statuses['task']['preview_rows'] == [{'Name': 'existing', 'Amount': None}]
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
            (1, 0) if mode == 'append' else (0, 1))
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action != 'import':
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
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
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


@pytest.mark.parametrize('action', ['check', 'import'])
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
               'table_name': 'Table', 'columns': columns, 'match_keys': ['value'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'after'}}]})]
                      if action == 'import' else [])


def test_unchanged_float32_is_not_updated(importer):
    column = {'key': 'value', 'name': 'Value', 'type': 'float32', 'data': {}}
    incoming = {'Value': importer._convert('0.1', column, 'UTC')}
    existing = {'Value': importer._stored_value(0.1, column)}
    assert importer._changed_fields(incoming, existing, [column], [], 'UTC') == {}
    assert importer._stored_value(None, column) is None


def test_bulk_query_uses_exact_integer_cursor(importer):
    rows = [{'_pk': 9007199254740993 + index, 'Name': 'other'} for index in range(500)]
    rows.append({'_pk': 9007199254741493, 'Name': 'existing'})
    session = Session({}, rows)
    result = importer._existing_rows(session, 'http://seadb/base', 'Table', COLUMNS[:1], COLUMNS[:1],
                                     {('existing',): {}}, 'UTC', float('inf'))
    assert result[('existing',)][0] == 9007199254741493
    assert len(session.calls) == 2
    assert 'WHERE `_pk` > 9007199254741492' in session.calls[-1][2]['sql']
    assert session.calls[-1][2]['parameters'] == []


def test_update_without_add_permission_does_not_insert_unmatched(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name'], ['existing'], ['new']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing'}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'], 'can_add_rows': False,
               'timezone': 'UTC', 'write_token': 'token'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert statuses['task']['updated_row_count'] == 0
    assert statuses['task']['inserted_row_count'] == 0
    assert not any(method == 'POST' and url.endswith('/rows') for method, url, _ in session.calls)


@pytest.mark.parametrize('action', ['preview', 'check', 'import'])
@pytest.mark.parametrize('can_add_rows', [True, False])
def test_connection_table_rejects_queued_tasks(importer, action, can_add_rows):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name', 'Status'], ['existing', 'New']])
    connection_columns = COLUMNS + [{'key': 'source', 'name': '_connection_source_key', 'type': 'text'}]
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': connection_columns}]},
                      [{'_pk': 1, 'Name': 'existing', 'Status': None}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'], 'can_add_rows': can_add_rows,
               'timezone': 'UTC', 'write_token': 'token', 'action': action}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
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
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': 'import'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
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
@pytest.mark.parametrize('action', ['check', 'import'])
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
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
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


@pytest.mark.parametrize('action', ['check', 'import'])
@pytest.mark.parametrize('can_add_rows', [True, False])
@pytest.mark.parametrize('has_matching_row', [True, False])
def test_date_matching_distinguishes_historical_transition_minutes(importer, action, can_add_rows, has_matching_row):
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
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'], 'can_add_rows': can_add_rows,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (
        (0, 1) if has_matching_row else (1, 0) if can_add_rows else (0, 0)
    )
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    if action == 'check' or (not has_matching_row and not can_add_rows):
        assert writes == []
    elif has_matching_row:
        assert writes == [('PUT', {'table_id': 'table', 'updates': [{'pk': 2, 'row': {'Name': 'Updated'}}]})]
    else:
        assert writes == [('POST', {'table_id': 'table', 'rows': [
            {'Date': '1913-12-31T23:46:35+00:00', 'Name': 'Updated'}]})]


@pytest.mark.parametrize('action', ['check', 'import'])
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
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (2, 0)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('POST', {'table_id': 'table', 'rows': [
        {'Date': '1908-07-01T00:00:10+00:00', 'Name': 'First'},
        {'Date': '1913-12-31T23:46:35+00:00', 'Name': 'Second'},
    ]})] if action == 'import' else [])


@pytest.mark.parametrize('action', ['check', 'import'])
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
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 2, 'row': {'Name': 'Updated'}}]})]
                      if action == 'import' else [])


@pytest.mark.parametrize('instant', ['2026-10-25T00:30:00Z', '2026-10-25T01:30:00Z'])
@pytest.mark.parametrize('can_add_rows', [True, False])
@pytest.mark.parametrize('action', ['check', 'import'])
def test_date_matching_during_repeated_midnight(importer, instant, can_add_rows, action):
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
               'table_name': 'Table', 'columns': columns, 'match_keys': ['date'], 'can_add_rows': can_add_rows,
               'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'Updated'}}]})]
                      if action == 'import' else [])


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
               'table_name': 'Table', 'columns': columns, 'match_keys': ['name'], 'can_add_rows': True,
               'timezone': browser_timezone or 'UTC', 'write_token': 'token'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 0)
    assert not any(url.endswith('/rows') for _, url, _ in session.calls)


@pytest.mark.parametrize('action', ['preview', 'check', 'import'])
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
               'can_add_rows': True, 'timezone': 'America/Los_Angeles', 'write_token': 'token', 'action': action}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    if action == 'preview':
        assert statuses['task']['preview_rows'][0]['Date'] == '2026-12-05 04:00:00-08:00'
    else:
        assert (statuses['task']['inserted_row_count'], statuses['task']['updated_row_count']) == (0, 1)
    writes = [(method, data) for method, url, data in session.calls if url.endswith('/rows')]
    assert writes == ([('PUT', {'table_id': 'table', 'updates': [{'pk': 1, 'row': {'Name': 'Updated'}}]})]
                      if action == 'import' else [])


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
    _, rows = importer.read_rows(path, [column], [], 'UTC')
    assert rows == [{'Date': instant}]


def test_schema_change_aborts_before_any_write(importer, tmp_path):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Name'], ['Alpha']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': []}]})
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'failed'
    assert statuses['task']['error_code'] == 'schema_changed'
    assert not any(url.endswith('/rows') for _, url, _ in session.calls)
    assert not path.exists()


def test_task_status_is_scoped_to_database_and_submitter():
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/task_seadb_manager.py'
    spec = importlib.util.spec_from_file_location('seadb_task_manager_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    manager = module.SeaDBTaskManager()
    manager.tasks_status_map['task'] = {'status': 'success', 'database_uuid': 'database', 'username': 'user'}
    assert manager.query_import_status('task', 'other', 'user') is None
    assert manager.query_import_status('task', 'database', 'other') is None
    assert 'task' in manager.tasks_status_map
    finished, result = manager.query_import_status('task', 'database', 'user')
    assert finished and result['status'] == 'success'
    assert 'task' not in manager.tasks_status_map


@pytest.mark.parametrize('value,expected', [('√', True), ('x', False), ('y', True), ('n', False),
    ('enabled', True), ('disabled', False), ('是', True), ('否', False), ('完成', True), ('未完成', False), ('unknown', False)])
def test_checkbox_values_match_base(importer, value, expected):
    assert importer._convert(value, {'type': 'checkbox'}, 'UTC') is expected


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


def test_update_preserves_date_precision_and_unchanged_selects(importer):
    date_column = {'key': 'date', 'name': 'Date', 'type': 'datetime', 'data': {'format': 'YYYY-MM-DD'}}
    multi_column = {'key': 'tags', 'name': 'Tags', 'type': 'multiple-select', 'data': {'options': [
        {'id': 'a', 'name': 'Alpha'}, {'id': 'b', 'name': 'Beta'}]}}
    columns = [date_column, COLUMNS[2], multi_column]
    existing = {'Date': '2026-12-05T15:42:00Z', 'Status': 'Done', 'Tags': ['Beta', 'Alpha']}
    existing = {col['name']: importer._stored_value(existing[col['name']], col) for col in columns}
    incoming = {'Date': '2026-12-05T00:00:00+00:00', 'Status': 'Done', 'Tags': ['Alpha', 'Beta']}
    assert importer._changed_fields(incoming, existing, columns, [date_column], 'UTC') == {}
    incoming['Status'] = 'New'
    assert importer._changed_fields(incoming, existing, columns, [date_column], 'UTC') == {'Status': 'New'}


@pytest.mark.parametrize('action', ['preview', 'check', 'import'])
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
               'can_add_rows': True, 'timezone': 'UTC', 'write_token': 'token', 'action': action, 'file_type': file_type}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert not path.exists()
    writes = [(method, url, data) for method, url, data in session.calls if url.endswith(('/rows', '/column-options'))]
    if action == 'preview':
        assert len(statuses['task']['preview_rows']) == 3
        assert [column['key'] for column in statuses['task']['preview_columns']] == ['name', 'status']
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
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['error_code'] == 'timeout'
    assert not path.exists()
    assert not any(url.endswith(('/rows', '/column-options')) for _, url, _ in session.calls)


def test_preview_dates_use_the_column_timezone(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.xlsx')
    path.parent.mkdir(parents=True)
    workbook(path, [['Date'], ['2026-12-05 09:30']])
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]})
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'action': 'preview'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['preview_rows'][0]['Date'] == '2026-12-05 09:30:00+08:00'


@pytest.mark.parametrize('content', [
    'Name,Status\n"A, B",Done\n',
    'Name;Status\n"A, B";Done\n',
])
def test_csv_delimiters_bom_and_quoted_fields(importer, tmp_path, content):
    path = tmp_path / 'input.csv'
    path.write_text(content, encoding='utf-8-sig', newline='')
    columns, rows = importer.read_rows(path, COLUMNS, ['name'], 'UTC')
    assert [column['name'] for column in columns] == ['Name', 'Status']
    assert rows == [{'Name': 'A, B', 'Status': 'Done'}]


def test_csv_multiline_fields_and_invalid_values(importer, tmp_path):
    path = tmp_path / 'input.csv'
    path.write_text('Name,Amount\r\n"Alpha\r\nBeta",10\r\n', encoding='utf-8')
    assert importer.read_rows(path, COLUMNS, ['name'], 'UTC')[1] == [{'Name': 'Alpha\r\nBeta', 'Amount': 10}]
    path.write_text('Name,Amount\nAlice,invalid\n', encoding='utf-8')
    assert importer.read_rows(path, COLUMNS, ['name'], 'UTC')[1] == [{'Name': 'Alice', 'Amount': None}]
    path.write_bytes(b'Name\n\xff\n')
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, COLUMNS, ['name'], 'UTC')


def test_csv_rejects_row_and_column_limits(importer, tmp_path, monkeypatch):
    path = tmp_path / 'input.csv'
    monkeypatch.setattr(importer, 'MAX_ROWS', 2)
    path.write_text('Name\nA\nB\nC\n', encoding='utf-8')
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, COLUMNS, [], 'UTC')
    monkeypatch.setattr(importer, 'MAX_COLUMNS', 2)
    path.write_text('Name,Status,Amount\nA,Done,1\n', encoding='utf-8')
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, COLUMNS, [], 'UTC')


@pytest.mark.parametrize('file_type', ['csv', 'xlsx'])
def test_row_limit_counts_data_rows_without_header(importer, tmp_path, monkeypatch, file_type):
    path = tmp_path / ('input.' + file_type)
    monkeypatch.setattr(importer, 'MAX_ROWS', 2)
    rows = [['Name'], ['Alpha'], ['Beta']]
    if file_type == 'csv':
        path.write_text('Name\nAlpha\nBeta\n', encoding='utf-8')
    else:
        workbook(path, rows)
    assert len(importer.read_rows(path, COLUMNS, [], 'UTC')[1]) == 2


def test_csv_accepts_50000_data_rows(importer, tmp_path):
    path = tmp_path / 'input.csv'
    path.write_text('Name\n' + 'Alpha\n' * 50000, encoding='utf-8')
    assert len(importer.read_rows(path, COLUMNS, [], 'UTC')[1]) == 50000
    with path.open('a', encoding='utf-8') as output:
        output.write('Extra\n')
    with pytest.raises(importer.InvalidImport):
        importer.read_rows(path, COLUMNS, [], 'UTC')


def test_csv_update_writes_only_changed_fields(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_text('Name,Status\nexisting,New\nnew,Done\n', encoding='utf-8')
    session = Session({'tables': [{'id': 'table', 'name': 'Table', 'columns': COLUMNS}]},
                      [{'_pk': 1, 'Name': 'existing', 'Status': 'Done'}])
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': ['name'], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'file_type': 'csv'}
    statuses = {}
    with patch.object(importer.requests, 'Session', return_value=session):
        importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['status'] == 'success'
    assert (statuses['task']['updated_row_count'], statuses['task']['inserted_row_count']) == (1, 1)
    update = next(data for method, url, data in session.calls if method == 'PUT' and url.endswith('/rows'))
    assert update['updates'] == [{'pk': 1, 'row': {'Status': 'New'}}]
    assert not path.exists()


def test_import_task_endpoint_validates_file_type_and_action():
    path = Path(__file__).resolve().parents[1] / 'dtable_events/dtable_io/request_handler.py'
    tree = ast.parse(path.read_text())
    node = next(item for item in tree.body if isinstance(item, ast.FunctionDef) and item.name == 'add_seadb_import_task')
    node.decorator_list = []
    queued = []
    payload = {'database_uuid': '00000000-0000-0000-0000-000000000001',
               'file_id': '00000000-0000-0000-0000-000000000002', 'username': 'user',
               'table_id': 'table', 'table_name': 'Table', 'write_token': 'token', 'timezone': 'UTC',
               'columns': [], 'match_keys': [], 'can_add_rows': True, 'file_type': 'csv', 'action': 'preview'}
    utils_path = path.with_name('utils.py')
    utils_tree = ast.parse(utils_path.read_text())
    file_name_check = next(item for item in utils_tree.body if isinstance(item, ast.FunctionDef) and item.name == 'is_plain_file_name')
    env = {'os': os, 'request': SimpleNamespace(get_json=lambda **kwargs: payload),
           'check_auth_token': lambda request: (True, None), 'make_response': lambda result: result,
           'seadb_task_manager': SimpleNamespace(add_import_task=lambda item: queued.append(item.copy()) or 'task')}
    exec(compile(ast.Module(body=[file_name_check], type_ignores=[]), str(utils_path), 'exec'), env)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), 'exec'), env)
    endpoint = env['add_seadb_import_task']
    assert endpoint() == ({'task_id': 'task'}, 200)
    assert queued[0]['file_type'] == 'csv'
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


def test_invalid_csv_fails_and_removes_temporary_file(importer):
    database_id = '00000000-0000-0000-0000-000000000001'
    file_id = '00000000-0000-0000-0000-000000000002'
    path = importer.IMPORT_ROOT / database_id / (file_id + '.csv')
    path.parent.mkdir(parents=True)
    path.write_bytes(b'Name\n\xff\n')
    payload = {'database_uuid': database_id, 'file_id': file_id, 'username': 'user', 'table_id': 'table',
               'table_name': 'Table', 'columns': COLUMNS, 'match_keys': [], 'can_add_rows': True,
               'timezone': 'UTC', 'write_token': 'token', 'file_type': 'csv', 'action': 'preview'}
    statuses = {}
    importer.import_seadb_excel(payload, 'task', statuses)
    assert statuses['task']['error_code'] == 'invalid_file'
    assert not path.exists()
