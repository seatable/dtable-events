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
    'get_link_formula_converted_cell_value',
    'get_converted_cell_value',
    'get_converted_cell_value_with_check',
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
get_converted_cell_value = _FUNCS['get_converted_cell_value']
get_converted_cell_value_with_check = _FUNCS['get_converted_cell_value_with_check']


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


if __name__ == '__main__':
    unittest.main()
