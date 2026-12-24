"""Unit tests for common dataset column/value conversion.

The module is loaded via AST instead of importing it, because importing
``dtable_events.common_dataset.common_dataset_sync_utils`` pulls in app config
and the dtable-server / dtable-db clients which require Redis / MySQL / seafile.
"""

import ast
import logging
import re
from copy import deepcopy
from dateutil import parser
from pathlib import Path
import unittest


SOURCE = Path(__file__).resolve().parents[1] / 'dtable_events'
SYNC_UTILS_PATH = SOURCE / 'common_dataset' / 'common_dataset_sync_utils.py'


class ColumnTypes:
    TEXT = 'text'
    IMAGE = 'image'
    DATE = 'date'
    LONG_TEXT = 'long-text'
    CHECKBOX = 'checkbox'
    SINGLE_SELECT = 'single-select'
    MULTIPLE_SELECT = 'multiple-select'
    DEPARTMENT_SINGLE_SELECT = 'department-single-select'
    URL = 'url'
    DURATION = 'duration'
    NUMBER = 'number'
    FILE = 'file'
    COLLABORATOR = 'collaborator'
    EMAIL = 'email'
    FORMULA = 'formula'
    CREATOR = 'creator'
    LAST_MODIFIER = 'last-modifier'
    AUTO_NUMBER = 'auto-number'
    LINK = 'link'
    CTIME = 'ctime'
    MTIME = 'mtime'
    LINK_FORMULA = 'link-formula'
    RATE = 'rate'
    GEOLOCATION = 'geolocation'
    BUTTON = 'button'
    DIGITAL_SIGN = 'digital-sign'


FUNCTION_NAMES = {
    'fix_column_data',
    'merge_src_columns_with_db_metadata',
    'get_formula_array_text_value',
    'transfer_link_formula_array_column',
    'transfer_column',
    'is_column_need_update',
    'generate_synced_columns',
    'normalize_date_cell_value',
    'get_link_formula_converted_cell_value',
    'get_converted_cell_value',
    'get_converted_cell_value_with_check',
    'is_equal',
    'generate_single_row',
}

CONSTANT_NAMES = {
    'DATA_NEED_KEY_VALUES',
    'EXPECT_VALUE_TYPES',
}


def load_definitions(path, function_names, constant_names, namespace):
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
    SYNC_UTILS_PATH, FUNCTION_NAMES, CONSTANT_NAMES, {
        'deepcopy': deepcopy,
        're': re,
        'parser': parser,
        'ColumnTypes': ColumnTypes,
        'cds_logger': logging.getLogger(__name__),
    })

merge_src_columns_with_db_metadata = _FUNCS['merge_src_columns_with_db_metadata']
transfer_column = _FUNCS['transfer_column']
is_column_need_update = _FUNCS['is_column_need_update']
generate_synced_columns = _FUNCS['generate_synced_columns']
normalize_date_cell_value = _FUNCS['normalize_date_cell_value']
get_converted_cell_value = _FUNCS['get_converted_cell_value']
get_converted_cell_value_with_check = _FUNCS['get_converted_cell_value_with_check']
is_equal = _FUNCS['is_equal']
generate_single_row = _FUNCS['generate_single_row']


OPTIONS = [
    {'id': 'opt1', 'name': 'option-1', 'color': '#59CB74'},
    {'id': 'opt2', 'name': 'option-2', 'color': '#89D2EA'},
]


def make_formula_column(name, formula, result_type='array', array_type=None,
                        array_data=None, **extra_data):
    data = {
        'formula': formula,
        'result_type': result_type,
    }
    if array_type is not None:
        data['array_type'] = array_type
    if array_data is not None:
        data['array_data'] = array_data
    data.update(extra_data)
    return {
        'key': 'f1',
        'name': name,
        'type': ColumnTypes.FORMULA,
        'data': data,
    }


def make_db_metadata(formula, result_type='array', array_type=None,
                     array_data=None):
    data = {
        'formula': formula,
        'result_type': result_type,
    }
    if array_type is not None:
        data['array_type'] = array_type
    if array_data is not None:
        data['array_data'] = array_data
    return [{
        'key': 'f1',
        'name': formula,
        'type': ColumnTypes.FORMULA,
        'data': data,
    }]


class FormulaArrayConversionTest(unittest.TestCase):
    def test_formula_array_column_still_transfers_to_text(self):
        for array_type, array_data in [
            ('text', None),
            ('single-select', {'options': deepcopy(OPTIONS)}),
            ('multiple-select', {'options': deepcopy(OPTIONS)}),
            ('date', {'format': 'YYYY-MM-DD'}),
            ('number', {'format': 'number'}),
        ]:
            with self.subTest(array_type=array_type):
                src_col = make_formula_column(
                    'formula', '{link.col}', 'array', array_type,
                    deepcopy(array_data))
                dst_col = transfer_column(src_col)

                self.assertEqual(dst_col['type'], ColumnTypes.TEXT)
                self.assertIsNone(dst_col['data'])

    def test_link_text_formula_array_joins_all_values(self):
        src_col = make_formula_column(
            'link-title', '{link.title}', 'array', 'text')
        dst_col = transfer_column(src_col)

        value = get_converted_cell_value(['Alpha', 'Beta'], dst_col, src_col)
        checked_value, invalid_info = get_converted_cell_value_with_check(
            ['Alpha', 'Beta'], dst_col, src_col)

        self.assertEqual(value, 'Alpha, Beta')
        self.assertEqual(checked_value, 'Alpha, Beta')
        self.assertIsNone(invalid_info)

    def test_link_select_formula_array_maps_all_option_names(self):
        cases = [
            ('single-select', ['opt1', 'opt2'], 'option-1, option-2'),
            ('multiple-select', ['opt2', 'opt1'], 'option-2, option-1'),
            ('single-select', [{'display_value': 'opt1'}, {'display_value': 'opt2'}],
             'option-1, option-2'),
        ]
        for array_type, raw_value, expected in cases:
            with self.subTest(array_type=array_type, raw_value=raw_value):
                src_col = make_formula_column(
                    'link-select', '{link.select}', 'array', array_type,
                    {'options': deepcopy(OPTIONS)})
                dst_col = transfer_column(src_col)

                value, invalid_info = get_converted_cell_value_with_check(
                    raw_value, dst_col, src_col)

                self.assertEqual(dst_col['type'], ColumnTypes.TEXT)
                self.assertEqual(value, expected)
                self.assertIsNone(invalid_info)

    def test_missing_options_falls_back_to_joined_raw_values(self):
        src_col = make_formula_column(
            'link-select', '{link.select}', 'array', 'single-select')
        dst_col = transfer_column(src_col)

        value, invalid_info = get_converted_cell_value_with_check(
            ['opt1', 'opt2'], dst_col, src_col)

        self.assertEqual(value, 'opt1, opt2')
        self.assertIsNone(invalid_info)

    def test_same_table_select_formula_still_uses_option_name(self):
        src_col = make_formula_column(
            'single-select-name', '{single-select}', 'string',
            options=deepcopy(OPTIONS))
        dst_col = transfer_column(src_col)

        value = get_converted_cell_value('opt1', dst_col, src_col)

        self.assertEqual(dst_col['type'], ColumnTypes.TEXT)
        self.assertEqual(value, 'option-1')


class FormulaArrayMetadataMergeTest(unittest.TestCase):
    def test_uses_db_metadata_when_server_array_metadata_is_missing(self):
        src_col = make_formula_column(
            'link-select', '{link.select}', 'array')
        db_metadata = make_db_metadata(
            '{link.select}', 'array', 'single-select',
            {'options': deepcopy(OPTIONS)})

        merged_col = merge_src_columns_with_db_metadata(
            [src_col], db_metadata)[0]
        dst_col = transfer_column(merged_col)
        value, invalid_info = get_converted_cell_value_with_check(
            ['opt1', 'opt2'], dst_col, merged_col)

        self.assertEqual(dst_col['type'], ColumnTypes.TEXT)
        self.assertEqual(value, 'option-1, option-2')
        self.assertIsNone(invalid_info)

    def test_uses_db_options_when_server_options_are_stale(self):
        stale_options = [
            {'id': 'opt1', 'name': 'old-name-1', 'color': '#59CB74'},
            {'id': 'opt2', 'name': 'old-name-2', 'color': '#89D2EA'},
        ]
        src_col = make_formula_column(
            'link-select', '{link.select}', 'array', 'single-select',
            {'options': deepcopy(stale_options)})
        db_metadata = make_db_metadata(
            '{link.select}', 'array', 'single-select',
            {'options': deepcopy(OPTIONS)})

        merged_col = merge_src_columns_with_db_metadata(
            [src_col], db_metadata)[0]
        dst_col = transfer_column(merged_col)
        value = get_converted_cell_value(
            ['opt1', 'opt2'], dst_col, merged_col)

        self.assertEqual(value, 'option-1, option-2')

    def test_uses_db_array_metadata_when_result_type_is_stale_or_missing(self):
        result_type_cases = [
            ('stale_string', 'string'),
            ('missing', None),
            ('stale_number', 'number'),
            ('stale_bool', 'bool'),
            ('stale_date', 'date'),
        ]
        for array_type in (ColumnTypes.SINGLE_SELECT, ColumnTypes.MULTIPLE_SELECT):
            for case_name, result_type in result_type_cases:
                with self.subTest(array_type=array_type, case=case_name):
                    src_col = make_formula_column(
                        'link-select', '{link.select}', 'array')
                    db_metadata = make_db_metadata(
                        '{link.select}', 'array', array_type,
                        {'options': deepcopy(OPTIONS)})
                    if result_type:
                        src_col['data']['result_type'] = result_type
                        db_metadata[0]['data']['result_type'] = result_type
                    else:
                        src_col['data'].pop('result_type')
                        db_metadata[0]['data'].pop('result_type')

                    merged_col = merge_src_columns_with_db_metadata(
                        [src_col], db_metadata)[0]
                    dst_col = transfer_column(merged_col)
                    value, invalid_info = get_converted_cell_value_with_check(
                        ['opt1', 'opt2'], dst_col, merged_col)

                    self.assertEqual(dst_col['type'], ColumnTypes.TEXT)
                    self.assertEqual(value, 'option-1, option-2')
                    self.assertIsNone(invalid_info)

    def test_prefers_db_array_data_options_over_top_level_options(self):
        stale_options = [
            {'id': 'opt1', 'name': 'old-name-1', 'color': '#59CB74'},
            {'id': 'opt2', 'name': 'old-name-2', 'color': '#89D2EA'},
        ]
        src_col = make_formula_column(
            'link-select', '{link.select}', 'number',
            'single-select', {'options': deepcopy(stale_options)},
            options=deepcopy(stale_options))
        db_metadata = make_db_metadata(
            '{link.select}', 'number', 'single-select',
            {'options': deepcopy(OPTIONS)})

        merged_col = merge_src_columns_with_db_metadata(
            [src_col], db_metadata)[0]
        dst_col = transfer_column(merged_col)
        value, invalid_info = get_converted_cell_value_with_check(
            ['opt1', 'opt2'], dst_col, merged_col)

        self.assertEqual(dst_col['type'], ColumnTypes.TEXT)
        self.assertEqual(value, 'option-1, option-2')
        self.assertIsNone(invalid_info)

    def test_scalar_formula_without_db_array_metadata_keeps_scalar_behavior(self):
        cases = [
            ('number', '12.5', ColumnTypes.NUMBER, 12.5),
            ('bool', 'TRUE', ColumnTypes.CHECKBOX, True),
            ('date', '2024-01-04', ColumnTypes.DATE, '2024-01-04'),
        ]
        for result_type, raw_value, expected_type, expected_value in cases:
            with self.subTest(result_type=result_type):
                src_col = make_formula_column(
                    'scalar', 'formula', result_type)
                db_metadata = make_db_metadata(
                    'formula', result_type, None, None)

                merged_col = merge_src_columns_with_db_metadata(
                    [src_col], db_metadata)[0]
                dst_col = transfer_column(merged_col)
                value, invalid_info = get_converted_cell_value_with_check(
                    raw_value, dst_col, merged_col)

                self.assertEqual(dst_col['type'], expected_type)
                self.assertEqual(value, expected_value)
                self.assertIsNone(invalid_info)

    def test_falls_back_to_server_metadata_when_db_metadata_missing(self):
        src_col = make_formula_column(
            'link-select', '{link.select}', 'array', 'single-select',
            {'options': deepcopy(OPTIONS)})
        cases = [
            ('none', None),
            ('empty', []),
            ('missing_column', [{'key': 'other', 'data': {'array_type': 'text'}}]),
            ('data_none', [{'key': 'f1', 'data': None}]),
        ]
        for case_name, db_metadata in cases:
            with self.subTest(case=case_name):
                merged_col = merge_src_columns_with_db_metadata(
                    [src_col], db_metadata)[0]

                self.assertEqual(merged_col, src_col)
                self.assertIsNot(merged_col, src_col)

    def test_only_formula_column_uses_db_metadata(self):
        link_col = {
            'key': 'f1',
            'name': 'link',
            'type': ColumnTypes.LINK,
            'data': {'array_type': 'single-select',
                     'array_data': {'options': deepcopy(OPTIONS)}},
        }
        db_metadata = make_db_metadata(
            '{link.select}', 'array', 'text', None)

        merged_col = merge_src_columns_with_db_metadata(
            [link_col], db_metadata)[0]

        self.assertEqual(merged_col, link_col)


def make_duration_formula_column(data):
    return {
        'key': 'col1',
        'name': 'duration',
        'type': ColumnTypes.FORMULA,
        'data': data,
    }


class TransferFormulaDurationTest(unittest.TestCase):
    def test_formula_number_with_duration_format_becomes_duration(self):
        column = make_duration_formula_column({
            'result_type': 'number',
            'format': 'duration',
            'duration_format': 'h:mm',
            'formula': 'dateDif({start}, {end}, "S")',
        })
        transfered = transfer_column(column)
        self.assertEqual(transfered['type'], ColumnTypes.DURATION)
        self.assertEqual(transfered['data'], {
            'format': 'duration',
            'duration_format': 'h:mm',
        })

    def test_formula_duration_defaults_to_h_mm(self):
        column = make_duration_formula_column({
            'result_type': 'number',
            'format': 'duration',
        })
        transfered = transfer_column(column)
        self.assertEqual(transfered['type'], ColumnTypes.DURATION)
        self.assertEqual(transfered['data']['duration_format'], 'h:mm')

    def test_formula_duration_keeps_supported_formats(self):
        for fmt in ('h:mm', 'h:mm:ss'):
            with self.subTest(fmt=fmt):
                column = make_duration_formula_column({
                    'result_type': 'number',
                    'format': 'duration',
                    'duration_format': fmt,
                })
                transfered = transfer_column(column)
                self.assertEqual(transfered['type'], ColumnTypes.DURATION)
                self.assertEqual(transfered['data']['duration_format'], fmt)

    def test_formula_duration_falls_back_for_unsupported_formats(self):
        for fmt in ('h:mm:ss.s', 'h:mm:ss.ss', 'h:mm:ss.sss'):
            with self.subTest(fmt=fmt):
                column = make_duration_formula_column({
                    'result_type': 'number',
                    'format': 'duration',
                    'duration_format': fmt,
                })
                transfered = transfer_column(column)
                self.assertEqual(transfered['type'], ColumnTypes.DURATION)
                self.assertEqual(transfered['data']['duration_format'], 'h:mm')

    def test_first_column_formula_duration_falls_back_to_number(self):
        column = make_duration_formula_column({
            'result_type': 'number',
            'format': 'duration',
            'duration_format': 'h:mm',
            'formula': 'dateDif({start}, {end}, "S")',
        })
        transfered = transfer_column(column, is_first_column=True)
        self.assertEqual(transfered['type'], ColumnTypes.NUMBER)
        self.assertEqual(transfered['data']['format'], 'number')

    def test_first_column_link_formula_duration_falls_back_to_number(self):
        column = {
            'key': 'col1',
            'name': 'duration',
            'type': ColumnTypes.LINK_FORMULA,
            'data': {
                'result_type': 'number',
                'format': 'duration',
                'duration_format': 'h:mm',
            },
        }
        transfered = transfer_column(column, is_first_column=True)
        self.assertEqual(transfered['type'], ColumnTypes.NUMBER)
        self.assertEqual(transfered['data']['format'], 'number')

    def test_formula_number_without_duration_stays_number(self):
        column = make_duration_formula_column({
            'result_type': 'number',
            'format': 'percent',
            'precision': 1,
        })
        transfered = transfer_column(column)
        self.assertEqual(transfered['type'], ColumnTypes.NUMBER)
        self.assertEqual(transfered['data']['format'], 'percent')

    def test_link_formula_duration_becomes_duration(self):
        column = {
            'key': 'col1',
            'name': 'duration',
            'type': ColumnTypes.LINK_FORMULA,
            'data': {
                'result_type': 'number',
                'format': 'duration',
                'duration_format': 'h:mm:ss',
            },
        }
        transfered = transfer_column(column)
        self.assertEqual(transfered['type'], ColumnTypes.DURATION)
        self.assertEqual(transfered['data'], {
            'format': 'duration',
            'duration_format': 'h:mm:ss',
        })

    def test_duration_column_falls_back_for_unsupported_format(self):
        column = {
            'key': 'col1',
            'name': 'duration',
            'type': ColumnTypes.DURATION,
            'data': {
                'format': 'duration',
                'duration_format': 'h:mm:ss.sss',
            },
        }
        transfered = transfer_column(column)
        self.assertEqual(transfered['type'], ColumnTypes.DURATION)
        self.assertEqual(transfered['data']['duration_format'], 'h:mm')

    def test_first_column_duration_column_falls_back_to_number(self):
        column = {
            'key': 'col1',
            'name': 'duration',
            'type': ColumnTypes.DURATION,
            'data': {
                'format': 'duration',
                'duration_format': 'h:mm',
            },
        }
        transfered = transfer_column(column, is_first_column=True)
        self.assertEqual(transfered['type'], ColumnTypes.NUMBER)
        self.assertEqual(transfered['data']['format'], 'number')


class SyncExistingColumnTest(unittest.TestCase):
    def test_repairs_existing_number_column_to_duration(self):
        src_columns = [make_duration_formula_column({
            'result_type': 'number',
            'format': 'duration',
            'duration_format': 'h:mm',
        })]
        # Destination column created by the old buggy conversion.
        dst_columns = [{
            'key': 'col1',
            'name': 'duration',
            'type': ColumnTypes.NUMBER,
            'data': {'format': 'number'},
        }]
        to_be_updated, to_be_appended, to_be_kept, error = generate_synced_columns(
            src_columns, dst_columns)
        self.assertIsNone(error)
        self.assertEqual(to_be_appended, [])
        self.assertEqual(to_be_kept, [])
        self.assertEqual(len(to_be_updated), 1)
        updated = to_be_updated[0]
        self.assertEqual(updated['type'], ColumnTypes.DURATION)
        self.assertEqual(updated['data'], {
            'format': 'duration',
            'duration_format': 'h:mm',
        })

    def test_duration_column_with_same_format_needs_no_update(self):
        column = {
            'key': 'col1',
            'name': 'duration',
            'type': ColumnTypes.DURATION,
            'data': {'format': 'duration', 'duration_format': 'h:mm'},
        }
        self.assertFalse(is_column_need_update(column, deepcopy(column)))

    def test_generate_synced_columns_uses_first_column_key(self):
        src_first = make_duration_formula_column({
            'result_type': 'number',
            'format': 'duration',
            'duration_format': 'h:mm',
        })
        src_first['key'] = 'first'
        src_second = make_duration_formula_column({
            'result_type': 'number',
            'format': 'duration',
            'duration_format': 'h:mm',
        })
        src_second['key'] = 'second'
        src_second['name'] = 'duration2'
        to_be_updated, to_be_appended, to_be_kept, error = generate_synced_columns(
            [src_first, src_second], first_column_key='first')
        self.assertIsNone(error)
        self.assertEqual(to_be_updated, None)
        self.assertEqual(len(to_be_appended), 2)
        self.assertEqual(to_be_appended[0]['type'], ColumnTypes.NUMBER)
        self.assertEqual(to_be_appended[0]['data']['format'], 'number')
        self.assertEqual(to_be_appended[1]['type'], ColumnTypes.DURATION)
        self.assertEqual(to_be_appended[1]['data']['duration_format'], 'h:mm')


class DateConversionTest(unittest.TestCase):
    def make_date_column(self, data_format):
        return {
            'key': 'd1',
            'name': 'date',
            'type': ColumnTypes.DATE,
            'data': {'format': data_format},
        }

    def test_normalizes_iso_dates_without_timezone_conversion(self):
        cases = [
            ('1960-10-14T00:00:00+08:00', 'YYYY-MM-DD', '1960-10-14'),
            ('1960-10-14T00:00:00+01:00', 'YYYY-MM-DD', '1960-10-14'),
            ('2025-07-15T13:20:00+02:00', 'YYYY-MM-DD HH:mm', '2025-07-15 13:20'),
            ('2025-01-15T00:00:00Z', 'YYYY-MM-DD HH:mm', '2025-01-15 00:00'),
            ('2025-01-15T00:00:00+08:00', 'DD.MM.YYYY HH:mm', '2025-01-15 00:00'),
            ('2025-01-15T00:00:00+08:00', 'M/D/YYYY HH:mm', '2025-01-15 00:00'),
        ]
        for raw_value, data_format, expected in cases:
            with self.subTest(raw_value=raw_value, data_format=data_format):
                column = self.make_date_column(data_format)
                self.assertEqual(
                    normalize_date_cell_value(raw_value, column), expected)

    def test_keeps_clean_and_invalid_date_values(self):
        column = self.make_date_column('YYYY-MM-DD')
        for value in ('2025-01-15', None, '', 'not-a-date'):
            with self.subTest(value=value):
                self.assertEqual(normalize_date_cell_value(value, column), value)

    def test_date_column_conversion_returns_clean_value(self):
        src_col = self.make_date_column('YYYY-MM-DD')
        dst_col = transfer_column(src_col)
        value, invalid_info = get_converted_cell_value_with_check(
            '1960-10-14T00:00:00+08:00', dst_col, src_col)
        self.assertEqual(value, '1960-10-14')
        self.assertIsNone(invalid_info)

    def test_formula_date_conversion_returns_clean_value(self):
        cases = [
            ('YYYY-MM-DD', '1960-10-14T00:00:00+08:00', '1960-10-14'),
            ('YYYY-MM-DD HH:mm', '1960-10-14T12:30:00+08:00', '1960-10-14 12:30'),
        ]
        for data_format, raw_value, expected in cases:
            with self.subTest(data_format=data_format):
                src_col = make_formula_column(
                    'formula-date', 'formula', 'date', format=data_format)
                dst_col = transfer_column(src_col)
                value, invalid_info = get_converted_cell_value_with_check(
                    raw_value, dst_col, src_col)
                self.assertEqual(value, expected)
                self.assertIsNone(invalid_info)

    def test_link_formula_date_preserves_time_for_all_time_formats(self):
        src_col = {
            'key': 'lf1',
            'name': 'link-formula-date',
            'type': ColumnTypes.LINK_FORMULA,
            'data': {
                'result_type': 'array',
                'array_type': 'date',
                'array_data': {'format': 'DD.MM.YYYY HH:mm'},
            },
        }
        dst_col = transfer_column(src_col)
        value, invalid_info = get_converted_cell_value_with_check(
            ['2025-07-15T13:20:00+02:00'], dst_col, src_col)
        self.assertEqual(value, '2025-07-15 13:20')
        self.assertIsNone(invalid_info)

    def test_sync_does_not_repeat_update_for_equivalent_date_values(self):
        src_col = make_formula_column(
            'formula-date', 'formula', 'date', format='YYYY-MM-DD')
        dst_col = transfer_column(src_col)
        src_row = {'_id': 'row1', 'f1': '1960-10-14T00:00:00+08:00'}
        dst_row = {'_id': 'row1', 'f1': '1960-10-14T00:00:00+08:00'}

        update_row, _ = generate_single_row(
            src_row, [src_col], {'f1': dst_col}, dst_row=dst_row)
        self.assertEqual(update_row, {})

    def test_sync_updates_destination_when_date_changes(self):
        src_col = self.make_date_column('YYYY-MM-DD')
        dst_col = transfer_column(src_col)
        src_row = {'_id': 'row1', 'd1': '2025-01-16T00:00:00+08:00'}
        dst_row = {'_id': 'row1', 'd1': '2025-01-15T00:00:00+08:00'}

        update_row, _ = generate_single_row(
            src_row, [src_col], {'d1': dst_col}, dst_row=dst_row)
        self.assertEqual(update_row, {'d1': '2025-01-16'})

    def test_date_comparison_ignores_floating_timezone_suffix(self):
        column = self.make_date_column('YYYY-MM-DD')
        self.assertTrue(is_equal(
            normalize_date_cell_value('1960-10-14T00:00:00+08:00', column),
            normalize_date_cell_value('1960-10-14', column),
            ColumnTypes.DATE))


if __name__ == '__main__':
    unittest.main()
