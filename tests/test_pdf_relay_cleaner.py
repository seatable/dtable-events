"""Unit tests for the PDF relay cleanup worker without deployment services."""
import ast
import json
import logging
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock


SOURCE = Path(__file__).resolve().parents[1] / 'dtable_events'
CLEANER_PATH = SOURCE / 'tasks' / 'pdf_relay_cleaner.py'
CONSTANT_NAMES = {
    'PDF_RELAY_CLEANUP_PREFIX',
    'PDF_RELAY_CLEANUP_DUE_KEY',
    'PDF_TASK_PREFIX',
    'PDF_RESULT_PREFIX',
    'PDF_RELAY_DIR',
    'PDF_RELAY_CLEANUP_RETRY_BACKOFF',
}


def load_cleaner(seafile_api):
    tree = ast.parse(CLEANER_PATH.read_text())
    kept = []
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == 'PdfRelayCleaner':
            kept.append(node)
        elif isinstance(node, ast.Assign):
            if (len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id in CONSTANT_NAMES):
                kept.append(node)
    tree.body = kept
    namespace = {
        'json': json,
        'logging': logging,
        'os': os,
        'time': SimpleNamespace(time=lambda: 1000),
        'seafile_api': seafile_api,
        'logger': logging.getLogger(__name__),
        'RedisClient': MagicMock(),
    }
    exec(compile(tree, str(CLEANER_PATH), 'exec'), namespace)
    return namespace


class FakeRedis(object):

    def __init__(self):
        self.data = {}
        self.zset = {}
        self.delete_calls = []
        self.zrem_calls = []
        self.zadd_calls = []
        self.fail_delete_keys = set()

    def get(self, key):
        return self.data.get(key)

    def delete(self, key):
        self.delete_calls.append(key)
        if key in self.fail_delete_keys:
            raise RuntimeError('delete failed')
        self.data.pop(key, None)

    def zrangebyscore(self, key, min_score, max_score, start=0, num=None):
        del min_score, max_score
        items = sorted(self.zset.items(), key=lambda item: item[1])
        return [item[0] for item in items][start:start + num]

    def zrem(self, key, member):
        self.zrem_calls.append((key, member))
        self.zset.pop(member, None)

    def zadd(self, key, mapping):
        self.zadd_calls.append((key, dict(mapping)))
        self.zset.update(mapping)


class PdfRelayCleanerTest(unittest.TestCase):

    def setUp(self):
        self.seafile_api = MagicMock()
        self.namespace = load_cleaner(self.seafile_api)
        self.cleaner_class = self.namespace['PdfRelayCleaner']
        self.redis = FakeRedis()
        self.cleaner = self.cleaner_class(redis_client=self.redis)

    def add_task(self, task_id, path=None):
        path = path or '/pdf-relay/%s.pdf' % task_id
        self.redis.data['pdf_relay_cleanup:%s' % task_id] = json.dumps({
            'task_id': task_id,
            'repo_id': 'repo-1',
            'path': path,
            'due_at': 500,
        })
        self.redis.data['pdf_task:%s' % task_id] = '{}'
        self.redis.data['pdf_task_result:%s' % task_id] = '{}'
        self.redis.zset[task_id] = 500
        return path

    def test_failed_delete_uses_fixed_backoff_and_does_not_block_later_items(self):
        failed_path = self.add_task('task-fail')
        ok_path = self.add_task('task-ok')

        def del_file(repo_id, parent_dir, filenames, username):
            del repo_id, parent_dir, username
            return -1 if 'task-fail' in filenames else 0

        self.seafile_api.del_file.side_effect = del_file
        self.seafile_api.get_file_id_by_path.return_value = 'file-id'

        self.cleaner.clean()

        self.assertEqual(self.seafile_api.del_file.call_count, 2)
        self.assertIn('pdf_relay_cleanup:task-fail', self.redis.data)
        self.assertIn('pdf_task:task-fail', self.redis.data)
        self.assertEqual(self.redis.zset['task-fail'], 1000 + 300)
        self.assertTrue(any(mapping.get('task-fail') == 1300 for _, mapping in self.redis.zadd_calls))

        self.assertNotIn('pdf_relay_cleanup:task-ok', self.redis.data)
        self.assertNotIn('pdf_task:task-ok', self.redis.data)
        self.assertNotIn('pdf_task_result:task-ok', self.redis.data)
        self.assertNotIn('task-ok', self.redis.zset)
        self.assertEqual(failed_path, '/pdf-relay/task-fail.pdf')
        self.assertEqual(ok_path, '/pdf-relay/task-ok.pdf')

    def test_cleanup_registration_is_retained_when_record_delete_fails(self):
        self.add_task('task-1')
        self.redis.fail_delete_keys.add('pdf_relay_cleanup:task-1')
        self.seafile_api.del_file.return_value = 0

        self.cleaner.clean()

        self.assertIn('pdf_relay_cleanup:task-1', self.redis.data)
        self.assertEqual(self.redis.zset['task-1'], 1300)
        self.assertTrue(any(mapping.get('task-1') == 1300 for _, mapping in self.redis.zadd_calls))

    def test_cleanup_retained_when_relay_delete_not_confirmed(self):
        self.add_task('task-1')
        self.seafile_api.del_file.return_value = -1
        self.seafile_api.get_file_id_by_path.return_value = 'still-there'

        self.cleaner.clean()

        self.assertIn('pdf_relay_cleanup:task-1', self.redis.data)
        self.assertEqual(self.redis.zset['task-1'], 1300)
        self.assertEqual(self.redis.zrem_calls, [])

    def test_missing_cleanup_record_removes_due_marker_and_records(self):
        self.redis.data['pdf_task:task-1'] = '{}'
        self.redis.data['pdf_task_result:task-1'] = '{}'
        self.redis.zset['task-1'] = 500

        self.cleaner.clean()

        self.assertNotIn('task-1', self.redis.zset)
        self.assertNotIn('pdf_task:task-1', self.redis.data)
        self.assertNotIn('pdf_task_result:task-1', self.redis.data)


if __name__ == '__main__':
    unittest.main()
