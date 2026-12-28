"""Unit tests for selecting runtime assets during export.

The module is loaded via AST instead of imported, because importing
``dtable_events.dtable_io.utils`` pulls in app configuration and service
clients which require Redis / MySQL / seafile.
"""

import ast
import json
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import MagicMock, patch
from uuid import UUID


SOURCE = Path(__file__).resolve().parents[1] / 'dtable_events' / 'dtable_io' / 'utils.py'


def load_definitions(path, assignment_names, function_names):
    tree = ast.parse(path.read_text())
    selected = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets = {target.id for target in node.targets if isinstance(target, ast.Name)}
            if targets & set(assignment_names):
                selected.append(node)
        elif isinstance(node, ast.FunctionDef) and node.name in function_names:
            selected.append(node)
    tree.body = selected
    namespace = {}
    exec(compile(tree, str(path), 'exec'), namespace)
    return namespace


class RuntimeAssetPathTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.namespace = load_definitions(
            SOURCE,
            [
                'DOCUMENT_PLUGIN_FILE_RELATIVE_PATH',
                'EXTERNAL_APPS_USER_DIRS',
                'RUNTIME_ASSET_ROOTS',
            ],
            ['is_runtime_asset_path'],
        )
        cls.is_runtime_asset_path = staticmethod(cls.namespace['is_runtime_asset_path'])

    def test_runtime_roots_are_kept(self):
        kept_paths = [
            'scripts',
            'scripts/main.js',
            'page-design',
            'page-design/page-1/index.html',
            'external-apps',
            'external-apps/app-1/app.json',
            'files',
            'files/plugins',
            'files/plugins/document',
            'files/plugins/document/documents.json',
            'files/plugins/document/doc-uuid/doc-uuid.sdoc',
            'custom',
            'custom/plugin-whiteboard',
            'custom/plugin-whiteboard/board-1/data.json',
        ]
        for path in kept_paths:
            with self.subTest(path=path):
                self.assertTrue(self.is_runtime_asset_path(path))

    def test_user_assets_are_dropped(self):
        dropped_paths = [
            'images',
            'images/cover.png',
            'files/2026-12-24/file.xlsx',
            'files/plugins/other/file.txt',
            'custom/other.png',
            'custom/plugin-whiteboard-old/data.json',
            'external-apps/images/cover.png',
            'external-apps/files/upload.zip',
            'external-apps/form_long_text_image/image.png',
            'digital-signs/sign.png',
            'collection-tables/table.json',
            'public/form-image.png',
            'emails/mail.eml',
            'restore/backup.zip',
        ]
        for path in dropped_paths:
            with self.subTest(path=path):
                self.assertFalse(self.is_runtime_asset_path(path))

    def test_leading_and_trailing_slashes_are_normalized(self):
        self.assertTrue(self.is_runtime_asset_path('/scripts/main.js'))
        self.assertTrue(self.is_runtime_asset_path('/custom/plugin-whiteboard/'))
        self.assertFalse(self.is_runtime_asset_path('/custom/other.png'))


class MigrateDocumentAssetsLocalTest(unittest.TestCase):
    def test_migrates_document_files_and_poster_url(self):
        old_uuid = '11111111-1111-1111-1111-111111111111'
        new_uuid = '22222222-2222-2222-2222-222222222222'
        namespace = load_definitions(
            SOURCE,
            [
                'DOCUMENT_PLUGIN_FILE_RELATIVE_PATH',
                'DOCUMENT_CONFIG_FILE_NAME',
            ],
            ['migrate_document_assets_local'],
        )
        namespace.update({
            'os': os,
            'json': json,
            'uuid4': lambda: UUID(new_uuid),
            'DTABLE_WEB_SERVICE_URL': 'http://example.com',
        })

        with tempfile.TemporaryDirectory() as tmp_dir:
            document_dir = Path(tmp_dir) / 'asset' / 'files' / 'plugins' / 'document'
            old_doc_dir = document_dir / old_uuid
            old_doc_dir.mkdir(parents=True)
            (old_doc_dir / (old_uuid + '.sdoc')).write_text('{}')
            (old_doc_dir / (old_uuid + '.png')).write_bytes(b'png')
            (document_dir / 'documents.json').write_text(json.dumps([{
                'doc_uuid': old_uuid,
                'doc_name': 'Doc',
                'poster_url': 'http://old.example/workspace/1/asset/old-base/'
                              'files/plugins/document/%s/%s.png' % (old_uuid, old_uuid),
            }]))

            fake_io_module = types.SimpleNamespace(dtable_io_logger=MagicMock())
            with patch.dict(sys.modules, {'dtable_events.dtable_io': fake_io_module}):
                migrated = namespace['migrate_document_assets_local'](
                    'new-base-uuid', tmp_dir, workspace_id=3)

            new_doc_dir = document_dir / new_uuid
            self.assertFalse(old_doc_dir.exists())
            self.assertTrue((new_doc_dir / (new_uuid + '.sdoc')).exists())
            self.assertTrue((new_doc_dir / (new_uuid + '.png')).exists())
            config = json.loads((document_dir / 'documents.json').read_text())
            self.assertEqual(config[0]['doc_uuid'], new_uuid)
            self.assertEqual(
                config[0]['poster_url'],
                'http://example.com/workspace/3/asset/new-base-uuid/'
                'files/plugins/document/%s/%s.png' % (new_uuid, new_uuid),
            )
            self.assertEqual(migrated, [{
                'uuid': new_uuid,
                'parent_path': '',
                'file_name': new_uuid + '.sdoc',
            }])


if __name__ == '__main__':
    unittest.main()
