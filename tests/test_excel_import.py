"""Unit tests for the Excel/CSV import-update parsing and diff logic.

These tests exercise the pure layer of ``dtable_events/dtable_io/excel.py``:
parse -> diff -> decide which rows/values get sent to the backend. This is the
layer where the ``''`` vs ``None`` (empty string vs JSON null) bug lived: the
Go dtable-server rejects an empty string for number/rate/duration columns
(``validateRowData`` -> ``formatTextToNumber("") == nil`` -> error), while the
JS server silently accepted it. The regression guarded here is that
unparseable/empty number values become ``None`` (serialized to ``null``) rather
than ``''``.

The module is loaded via AST (``load_definitions``) instead of importing it,
because ``import dtable_events.dtable_io.excel`` pulls in app config and the
dtable-server / dtable-db clients which require Redis / MySQL / seafile.

The actual HTTP hops (dtable-web -> dtable-events -> dtable-db/dtable-server)
are integration-level and are covered by the seafile-test-deploy suite
(``dtable_events/tests/test.sh``), not here.
"""

import ast
import math
import re
import warnings
from datetime import datetime
from pathlib import Path
import unittest


SOURCE = Path(__file__).resolve().parents[1] / 'dtable_events'
EXCEL_PATH = SOURCE / 'dtable_io' / 'excel.py'


# The extracted functions only reference these two ColumnTypes members.
class ColumnTypes:
    NUMBER = 'number'
    DATE = 'date'


FUNCTION_NAMES = {
    'parse_number',
    'parse_duration',
    'parse_checkbox',
    'parse_multiple_select',
    'parse_image',
    'parse_long_text',
    'parse_collaborator',
    'parse_row',
    'get_cell_value',
    'get_dtable_row_data',
    'get_update_row_data',
    'get_insert_update_rows',
}

# Module-level constants the extracted functions resolve at runtime.
CONSTANT_NAMES = {
    'CHECKBOX_TUPLE',
    'CHECKBOX_STRING_LIST',
    'CHECKBOX_TRUE_LIST',
    'HREF_REG',
    'LINK_REG_1',
    'LINK_REG_2',
    'IMAGE_REG_1',
    'IMAGE_REG_2',
    'UPDATE_TYPE_LIST',
}


def load_definitions(path, function_names, constant_names, namespace):
    # excel.py contains a docstring with an invalid escape sequence (line 1712)
    # that Python flags as a SyntaxWarning when the source is parsed. Ignore it.
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', SyntaxWarning)
        tree = ast.parse(path.read_text())

    def keep(node):
        if isinstance(node, (ast.ClassDef, ast.FunctionDef)):
            return node.name in function_names
        if isinstance(node, ast.Assign):
            return (len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id in constant_names)
        return False

    tree.body = [node for node in tree.body if keep(node)]
    exec(compile(tree, str(path), 'exec'), namespace)
    return namespace


_FUNCS = load_definitions(
    EXCEL_PATH, FUNCTION_NAMES, CONSTANT_NAMES, {
        're': re,
        'math': math,
        'datetime': datetime,
        'ColumnTypes': ColumnTypes,
        # parse_row / get_dtable_row_data call format_date_in_query; keep it
        # the identity so surrounding diff/key logic is what's under test.
        'format_date_in_query': lambda value, format_str=None: value,
        'parse_geolocation_from_tree': lambda location_tree, cell_value: cell_value,
    })

parse_number = _FUNCS['parse_number']
parse_duration = _FUNCS['parse_duration']
parse_checkbox = _FUNCS['parse_checkbox']
parse_multiple_select = _FUNCS['parse_multiple_select']
parse_long_text = _FUNCS['parse_long_text']
parse_row = _FUNCS['parse_row']
get_cell_value = _FUNCS['get_cell_value']
get_dtable_row_data = _FUNCS['get_dtable_row_data']
get_update_row_data = _FUNCS['get_update_row_data']
get_insert_update_rows = _FUNCS['get_insert_update_rows']


class ParseNumberTest(unittest.TestCase):
    def test_valid_values_become_float(self):
        self.assertEqual(parse_number('123'), 123.0)
        self.assertEqual(parse_number('1.5'), 1.5)
        self.assertEqual(parse_number('-3'), -3.0)
        self.assertEqual(parse_number(42), 42.0)
        self.assertEqual(parse_number(0), 0.0)

    def test_unparseable_values_become_none(self):
        for value in ('N/A', 'abc', '', None):
            with self.subTest(value=value):
                self.assertIsNone(parse_number(value))

    def test_non_finite_values_become_none(self):
        # NaN / overflow to Infinity are valid Python floats but not valid JSON,
        # so they must be normalized to None (null) to avoid breaking the batch
        # update during serialization.
        for value in ('NaN', 'nan', 'Infinity', '-Infinity', '1e309', '-1e309'):
            with self.subTest(value=value):
                self.assertIsNone(parse_number(value))


class ParseDurationTest(unittest.TestCase):
    def test_hms_format(self):
        self.assertEqual(parse_duration('1:30:00'), 5400)
        self.assertEqual(parse_duration('0:00:30'), 30)

    def test_plain_seconds(self):
        self.assertEqual(parse_duration('5400'), 5400.0)

    def test_zero_is_not_treated_as_empty(self):
        # Regression: `if not parsed_value` used to treat 0.0 as falsy and
        # fall through to the ':'.split() branch, losing the value.
        self.assertEqual(parse_duration('0'), 0.0)

    def test_unparseable_value_becomes_none(self):
        self.assertIsNone(parse_duration('abc'))

    def test_non_finite_value_becomes_none(self):
        self.assertIsNone(parse_duration('NaN'))
        self.assertIsNone(parse_duration('1e309'))


class ParseRowTest(unittest.TestCase):
    def test_number_and_rate(self):
        self.assertEqual(parse_row('number', '123', {}), 123.0)
        self.assertEqual(parse_row('rate', '3.5', {}), 3.5)
        self.assertIsNone(parse_row('number', 'N/A', {}))
        self.assertIsNone(parse_row('number', '1e309', {}))
        self.assertIsNone(parse_row('number', 'NaN', {}))

    def test_duration(self):
        self.assertEqual(parse_row('duration', '1:30:00', {}), 5400)
        self.assertIsNone(parse_row('duration', 'abc', {}))
        self.assertIsNone(parse_row('duration', 'NaN', {}))

    def test_date(self):
        self.assertEqual(
            parse_row('date', '2021-01-01', {}, column_data={'format': 'YYYY-MM-DD'}),
            '2021-01-01')

    def test_text_is_stripped(self):
        self.assertEqual(parse_row('text', '  hello  ', {}), 'hello')

    def test_checkbox(self):
        self.assertIs(parse_row('checkbox', '√', {}), True)
        self.assertIs(parse_row('checkbox', 'x', {}), False)

    def test_multiple_select(self):
        self.assertEqual(parse_row('multiple-select', 'a,b', {}), ['a', 'b'])

    def test_single_select(self):
        self.assertEqual(parse_row('single-select', 'opt', {}), 'opt')

    def test_collaborator(self):
        name_to_email = {'Alice': 'alice@example.com', 'Bob': 'bob@example.com'}
        self.assertEqual(
            parse_row('collaborator', 'Alice,Bob', name_to_email),
            ['alice@example.com', 'bob@example.com'])

    def test_unsupported_columns_return_none(self):
        for column_type in ('file', 'link', 'button', 'creator', 'formula', 'auto-number'):
            with self.subTest(column_type=column_type):
                self.assertIsNone(parse_row(column_type, 'x', {}))


class GetUpdateRowDataTest(unittest.TestCase):
    def test_empty_number_cell_sends_none_not_empty_string(self):
        update = get_update_row_data(
            {'n': None}, {'_id': 'id-1', 'n': 100.0}, {'n': 'number'})
        self.assertEqual(update['row_id'], 'id-1')
        self.assertIn('n', update['row'])
        self.assertIsNone(update['row']['n'])

    def test_unparseable_number_cell_sends_none(self):
        update = get_update_row_data(
            {'n': None}, {'_id': 'id-1', 'n': 5.0}, {'n': 'number'})
        self.assertIsNone(update['row']['n'])

    def test_equal_number_cell_is_not_updated(self):
        self.assertIsNone(
            get_update_row_data({'n': 100.0}, {'_id': 'id-1', 'n': 100.0}, {'n': 'number'}))

    def test_zero_vs_none_is_updated(self):
        update = get_update_row_data(
            {'n': 0.0}, {'_id': 'id-1', 'n': None}, {'n': 'number'})
        self.assertEqual(update['row']['n'], 0.0)

    def test_empty_text_cell_sends_none(self):
        update = get_update_row_data(
            {'t': None}, {'_id': 'id-1', 't': 'hello'}, {'t': 'text'})
        self.assertIsNone(update['row']['t'])

    def test_checkbox_empty_maps_to_false(self):
        # empty checkbox cell -> False, so no update when dtable already False
        self.assertIsNone(
            get_update_row_data({'c': None}, {'_id': 'id-1', 'c': False}, {'c': 'checkbox'}))
        update = get_update_row_data(
            {'c': True}, {'_id': 'id-1', 'c': False}, {'c': 'checkbox'})
        self.assertIs(update['row']['c'], True)

    def test_multiple_select_order_is_ignored(self):
        self.assertIsNone(
            get_update_row_data(
                {'m': ['a', 'b']}, {'_id': 'id-1', 'm': ['b', 'a']}, {'m': 'multiple-select'}))
        update = get_update_row_data(
            {'m': ['a']}, {'_id': 'id-1', 'm': []}, {'m': 'multiple-select'})
        self.assertEqual(update['row']['m'], ['a'])


class GetInsertUpdateRowsTest(unittest.TestCase):
    def setUp(self):
        self.dtable_col_name_to_column = {
            'Name': {'type': 'text', 'data': None},
            'Count': {'type': 'number', 'data': None},
        }
        self.key_columns = ['Name']

    def test_update_when_key_matches_and_value_differs(self):
        excel_rows = [{'Name': 'A', 'Count': 10.0}]
        dtable_rows = [{'_id': 'id-A', 'Name': 'A', 'Count': 5.0}]
        insert_rows, update_rows, _ = get_insert_update_rows(
            self.dtable_col_name_to_column, excel_rows, dtable_rows, self.key_columns)
        self.assertEqual(insert_rows, [])
        self.assertEqual(update_rows, [{'row_id': 'id-A', 'row': {'Count': 10.0}}])

    def test_insert_when_key_does_not_match(self):
        excel_rows = [{'Name': 'B', 'Count': 3.0}]
        dtable_rows = [{'_id': 'id-A', 'Name': 'A', 'Count': 5.0}]
        insert_rows, update_rows, _ = get_insert_update_rows(
            self.dtable_col_name_to_column, excel_rows, dtable_rows, self.key_columns)
        self.assertEqual(update_rows, [])
        self.assertEqual(insert_rows, [{'Name': 'B', 'Count': 3.0}])

    def test_empty_number_cell_clears_value_via_none(self):
        excel_rows = [{'Name': 'A', 'Count': None}]
        dtable_rows = [{'_id': 'id-A', 'Name': 'A', 'Count': 5.0}]
        insert_rows, update_rows, _ = get_insert_update_rows(
            self.dtable_col_name_to_column, excel_rows, dtable_rows, self.key_columns)
        self.assertEqual(insert_rows, [])
        self.assertEqual(len(update_rows), 1)
        self.assertIn('Count', update_rows[0]['row'])
        self.assertIsNone(update_rows[0]['row']['Count'])

    def test_equal_rows_produce_no_update(self):
        excel_rows = [{'Name': 'A', 'Count': 5.0}]
        dtable_rows = [{'_id': 'id-A', 'Name': 'A', 'Count': 5.0}]
        insert_rows, update_rows, _ = get_insert_update_rows(
            self.dtable_col_name_to_column, excel_rows, dtable_rows, self.key_columns)
        self.assertEqual(insert_rows, [])
        self.assertEqual(update_rows, [])

    def test_number_key_columns_match_consistently(self):
        key_columns = ['Count']
        excel_rows = [{'Name': 'A', 'Count': 5.0}]
        dtable_rows = [{'_id': 'id-A', 'Name': 'A', 'Count': 5.0}]
        insert_rows, update_rows, _ = get_insert_update_rows(
            self.dtable_col_name_to_column, excel_rows, dtable_rows, key_columns)
        self.assertEqual(insert_rows, [])
        self.assertEqual(update_rows, [])


class GetCellValueTest(unittest.TestCase):
    def test_none_becomes_empty_string_for_key_matching(self):
        self.assertEqual(get_cell_value({'n': None}, 'n', {'n': 'number'}), '')

    def test_whole_number_is_normalized(self):
        self.assertEqual(get_cell_value({'n': 123.0}, 'n', {'n': 'number'}), 123)

    def test_non_number_column_keeps_value(self):
        self.assertEqual(get_cell_value({'t': 'hello'}, 't', {'t': 'text'}), 'hello')


if __name__ == '__main__':
    unittest.main()
