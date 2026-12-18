"""Unit tests for the PDF task file cleanup worker without deployment services."""
import ast
import logging
from pathlib import Path
from types import SimpleNamespace
import unittest


SOURCE = Path(__file__).resolve().parents[1] / 'dtable_events'
CLEANER_PATH = SOURCE / 'tasks' / 'pdf_task_file_cleaner.py'
CONSTANT_NAMES = {
    'PDF_TASK_FILE_CLEAN_BATCH_SIZE',
}


def load_cleaner():
    tree = ast.parse(CLEANER_PATH.read_text())
    kept = []
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == 'PdfTaskFileCleaner':
            kept.append(node)
        elif isinstance(node, ast.Assign):
            if (len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id in CONSTANT_NAMES):
                kept.append(node)
    tree.body = kept
    namespace = {
        'logging': logging,
        'time': SimpleNamespace(time=lambda: 1000),
        'text': lambda sql: sql,
        'logger': logging.getLogger(__name__),
        'init_db_session_class': lambda: None,
    }
    exec(compile(tree, str(CLEANER_PATH), 'exec'), namespace)
    return namespace


class FakeResult(object):

    def __init__(self, rows):
        self.rows = rows

    def __iter__(self):
        return iter(self.rows)


class FakeSession(object):

    def __init__(self, expired_ids, fail_ids=None, fail_select=False):
        self.expired_ids = list(expired_ids)
        self.fail_ids = set(fail_ids or [])
        self.fail_select = fail_select
        self.deleted = []
        self.committed = 0
        self.rolled_back = 0
        self.closed = 0
        self.select_sql = None
        self.select_params = None

    def execute(self, sql, params):
        if sql.startswith('SELECT'):
            self.select_sql = sql
            self.select_params = params
            if self.fail_select:
                raise RuntimeError('select failed')
            return FakeResult([(task_id,) for task_id in self.expired_ids])
        task_id = params['task_id']
        if task_id in self.fail_ids:
            raise RuntimeError('delete failed')
        self.deleted.append(task_id)
        return FakeResult([])

    def commit(self):
        self.committed += 1

    def rollback(self):
        self.rolled_back += 1

    def close(self):
        self.closed += 1


class PdfTaskFileCleanerTest(unittest.TestCase):

    def setUp(self):
        self.namespace = load_cleaner()
        self.cleaner_class = self.namespace['PdfTaskFileCleaner']

    def test_clean_scans_expired_rows_and_deletes_each(self):
        session = FakeSession(['task-1', 'task-2'])
        cleaner = self.cleaner_class(session_class=lambda: session, batch_size=50)

        cleaner.clean()

        self.assertEqual(session.deleted, ['task-1', 'task-2'])
        self.assertTrue(session.select_sql.startswith('SELECT task_id'))
        self.assertEqual(session.select_params, {'now': 1000, 'limit': 50})
        self.assertEqual(session.committed, 2)
        self.assertEqual(session.closed, 3)

    def test_delete_failure_does_not_block_later_items(self):
        session = FakeSession(['task-fail', 'task-ok'], fail_ids={'task-fail'})
        cleaner = self.cleaner_class(session_class=lambda: session)

        cleaner.clean()

        self.assertEqual(session.deleted, ['task-ok'])
        self.assertEqual(session.committed, 1)
        self.assertEqual(session.rolled_back, 1)
        self.assertEqual(session.closed, 3)

    def test_select_failure_stops_without_raising(self):
        session = FakeSession([], fail_select=True)
        cleaner = self.cleaner_class(session_class=lambda: session)

        cleaner.clean()

        self.assertEqual(session.deleted, [])
        self.assertEqual(session.closed, 1)


if __name__ == '__main__':
    unittest.main()
