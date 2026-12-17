"""Unit tests for asset filtering and SeaDoc document migration on export/import.

These helpers live in ``dtable_events/dtable_io/utils.py``. The whole module is
not imported because it pulls in seafile/redis/mysql clients, so the required
definitions are loaded via AST, following ``test_excel_import.py``.
"""

import ast
import hashlib
import json
import os
import sys
import tempfile
import types
import unittest
import uuid
from pathlib import Path


UTILS_PATH = Path(__file__).resolve().parents[1] / 'dtable_events' / 'dtable_io' / 'utils.py'

FUNCTION_NAMES = {
    'is_runtime_asset_path',
    'migrate_document_assets_local',
    'create_custom_asset_uuids_from_documents',
}
CONSTANT_NAMES = {
    'DOCUMENT_PLUGIN_FILE_RELATIVE_PATH',
    'DOCUMENT_CONFIG_FILE_NAME',
    'EXTERNAL_APPS_USER_DIRS',
    'RUNTIME_ASSET_ROOTS',
}


def load_definitions(path, function_names, constant_names, namespace):
    tree = ast.parse(path.read_text())

    def keep(node):
        if isinstance(node, ast.FunctionDef):
            return node.name in function_names
        if isinstance(node, ast.Assign):
            return (len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id in constant_names)
        return False

    tree.body = [node for node in tree.body if keep(node)]
    exec(compile(tree, str(path), 'exec'), namespace)
    return namespace


def load_helpers():
    # ``migrate_document_assets_local`` imports the logger from the package at
    # call time; stub the module so the extracted function can be exec'd.
    if 'dtable_events' not in sys.modules:
        sys.modules['dtable_events'] = types.ModuleType('dtable_events')
    io_module = sys.modules.get('dtable_events.dtable_io')
    if io_module is None:
        io_module = types.ModuleType('dtable_events.dtable_io')
        sys.modules['dtable_events.dtable_io'] = io_module
        sys.modules['dtable_events'].dtable_io = io_module
    if not hasattr(io_module, 'dtable_io_logger'):
        import logging
        io_module.dtable_io_logger = logging.getLogger('dtable_events.dtable_io')

    namespace = {
        'uuid4': uuid.uuid4,
        'os': os,
        'json': json,
        'UUID': uuid.UUID,
        'text': lambda sql: sql,
        'uuid_str_to_36_chars': lambda value: str(uuid.UUID(value)) if len(value) == 32 else value,
        'get_dtable_uuid_parent_path_md5': lambda dtable_uuid, parent_path: hashlib.md5(
            (dtable_uuid + '-' + parent_path.strip('/')).encode('utf-8')).hexdigest(),
    }
    return load_definitions(UTILS_PATH, FUNCTION_NAMES, CONSTANT_NAMES, namespace)


class AssetFilterTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.helpers = load_helpers()
        cls.is_runtime_asset_path = staticmethod(cls.helpers['is_runtime_asset_path'])

    def test_root_is_kept(self):
        self.assertTrue(self.is_runtime_asset_path(''))

    def test_runtime_roots_are_kept(self):
        for path in (
            'scripts',
            'scripts/main.py',
            'page-design',
            'page-design/page-1/page-1.json',
            'external-apps',
            'external-apps/app-1/page/page.json',
            'files',
            'files/plugins',
            'files/plugins/document',
            'files/plugins/document/doc-1/doc-1.sdoc',
            'files/plugins/document/doc-1/images/a.png',
        ):
            self.assertTrue(self.is_runtime_asset_path(path), path)

    def test_user_assets_are_dropped(self):
        for path in (
            'images',
            'images/a.png',
            'files/2024-01/report.pdf',
            'files/plugins/other-plugin/config.json',
            'custom',
            'custom/uuid.bin',
            'digital-signs',
            'collection-tables',
            'public',
            'emails',
            'restore',
            'external-apps/images/a.png',
            'external-apps/files/a.pdf',
            'external-apps/form_long_text_image/a.png',
        ):
            self.assertFalse(self.is_runtime_asset_path(path), path)

    def test_app_page_images_are_kept(self):
        self.assertTrue(self.is_runtime_asset_path('external-apps/app-1/images/a.png'))


class DocumentMigrationTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.helpers = load_helpers()
        cls.migrate = staticmethod(cls.helpers['migrate_document_assets_local'])
        cls.document_rel_path = cls.helpers['DOCUMENT_PLUGIN_FILE_RELATIVE_PATH']
        cls.config_name = cls.helpers['DOCUMENT_CONFIG_FILE_NAME']

    def _prepare_export(self, tmp_path, docs):
        document_dir = os.path.join(tmp_path, 'asset', self.document_rel_path)
        os.makedirs(document_dir)
        for doc_uuid in docs:
            doc_dir = os.path.join(document_dir, doc_uuid)
            os.makedirs(os.path.join(doc_dir, 'images'))
            for name in (doc_uuid + '.sdoc', doc_uuid + '.png'):
                with open(os.path.join(doc_dir, name), 'w') as fp:
                    fp.write(name)
        with open(os.path.join(document_dir, self.config_name), 'w') as fp:
            json.dump([{'doc_uuid': doc_uuid, 'doc_name': 'doc'} for doc_uuid in docs], fp)
        return document_dir

    def test_migrates_documents(self):
        old_uuids = [str(uuid.uuid4()), str(uuid.uuid4())]
        with tempfile.TemporaryDirectory() as tmp_path:
            document_dir = self._prepare_export(tmp_path, old_uuids)

            migrated = self.migrate('dst-dtable-uuid', tmp_path)

            self.assertEqual(len(migrated), 2)
            migrated_uuids = [doc['uuid'] for doc in migrated]
            self.assertEqual(len(set(migrated_uuids)), 2)
            for old_uuid, migrated_doc in zip(old_uuids, migrated):
                new_uuid = migrated_doc['uuid']
                self.assertNotEqual(old_uuid, new_uuid)
                self.assertEqual(migrated_doc['parent_path'], '')
                self.assertEqual(migrated_doc['file_name'], new_uuid + '.sdoc')
                self.assertFalse(os.path.isdir(os.path.join(document_dir, old_uuid)))
                new_doc_dir = os.path.join(document_dir, new_uuid)
                self.assertTrue(os.path.isfile(os.path.join(new_doc_dir, new_uuid + '.sdoc')))
                self.assertTrue(os.path.isfile(os.path.join(new_doc_dir, new_uuid + '.png')))
                self.assertTrue(os.path.isdir(os.path.join(new_doc_dir, 'images')))

            with open(os.path.join(document_dir, self.config_name)) as fp:
                documents_config = json.load(fp)
            self.assertEqual([doc['doc_uuid'] for doc in documents_config], migrated_uuids)

    def test_no_documents_config_is_noop(self):
        with tempfile.TemporaryDirectory() as tmp_path:
            self.assertEqual(self.migrate('dst-dtable-uuid', tmp_path), [])

    def test_missing_document_dir_keeps_config(self):
        doc_uuid = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as tmp_path:
            document_dir = os.path.join(tmp_path, 'asset', self.document_rel_path)
            os.makedirs(document_dir)
            with open(os.path.join(document_dir, self.config_name), 'w') as fp:
                json.dump([{'doc_uuid': doc_uuid}], fp)

            self.assertEqual(self.migrate('dst-dtable-uuid', tmp_path), [])
            with open(os.path.join(document_dir, self.config_name)) as fp:
                documents_config = json.load(fp)
            self.assertEqual(documents_config[0]['doc_uuid'], doc_uuid)


class FakeDBSession:
    def __init__(self):
        self.statements = []
        self.committed = False

    def execute(self, statement, params=None):
        self.statements.append(statement)

    def commit(self):
        self.committed = True


class CreateCustomAssetUUIDTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.helpers = load_helpers()
        cls.create = staticmethod(cls.helpers['create_custom_asset_uuids_from_documents'])

    def test_uuid_is_stored_without_dashes(self):
        dtable_uuid = '550e8400-e29b-41d4-a716-446655440000'
        doc_uuid = str(uuid.uuid4())
        session = FakeDBSession()

        self.create(dtable_uuid, [{'uuid': doc_uuid, 'parent_path': '', 'file_name': doc_uuid + '.sdoc'}], session)

        self.assertEqual(len(session.statements), 1)
        self.assertTrue(session.committed)
        self.assertIn(uuid.UUID(doc_uuid).hex, session.statements[0])

    def test_skips_without_documents(self):
        session = FakeDBSession()
        self.create('550e8400-e29b-41d4-a716-446655440000', [], session)
        self.assertEqual(session.statements, [])
        self.assertFalse(session.committed)


if __name__ == '__main__':
    unittest.main()
