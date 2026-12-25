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
    'PDF_TASK_FILE_CLEAN_TIME_BUDGET',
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
        'time': SimpleNamespace(time=lambda: 1000, monotonic=lambda: 0.0),
        'text': lambda sql: sql,
        'logger': logging.getLogger(__name__),
        'init_db_session_class': lambda: None,
    }
    exec(compile(tree, str(CLEANER_PATH), 'exec'), namespace)
    return namespace


class FakeClock(object):

    def __init__(self, now=1000, monotonic_value=0.0):
        self.now = now
        self.monotonic_value = monotonic_value

    def time(self):
        return self.now

    def monotonic(self):
        return self.monotonic_value


class FakeResult(object):

    def __init__(self, rows):
        self.rows = rows

    def __iter__(self):
        return iter(self.rows)


class FakeSession(object):

    def __init__(self, rows, fail_ids=None, fail_select=False):
        # rows is a list of (expires_at, task_id)
        self.rows = sorted(
            [(int(expires_at), task_id) for expires_at, task_id in rows],
            key=lambda item: (item[0], item[1]),
        )
        self.fail_ids = set(fail_ids or [])
        self.fail_select = fail_select
        self.deleted = []
        self.committed = 0
        self.rolled_back = 0
        self.closed = 0
        self.select_sql = None
        self.select_params = None
        self.select_calls = []

    def execute(self, sql, params):
        if sql.startswith('SELECT'):
            self.select_sql = sql
            self.select_params = params
            self.select_calls.append((sql, params))
            if self.fail_select:
                raise RuntimeError('select failed')
            last_expires_at = params.get('last_expires_at')
            last_task_id = params.get('last_task_id')
            matched = []
            for expires_at, task_id in self.rows:
                if expires_at > params['now']:
                    continue
                if last_expires_at is not None:
                    if not (
                        expires_at > last_expires_at
                        or (expires_at == last_expires_at and task_id > last_task_id)
                    ):
                        continue
                matched.append((task_id, expires_at))
            return FakeResult(matched[:params['limit']])
        task_id = params['task_id']
        if task_id in self.fail_ids:
            raise RuntimeError('delete failed')
        self.rows = [item for item in self.rows if item[1] != task_id]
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
        self.clock = FakeClock()
        self.namespace['time'] = self.clock

    def _cleaner(self, session, batch_size=100, time_budget=60):
        return self.cleaner_class(
            session_class=lambda: session,
            batch_size=batch_size,
            time_budget=time_budget,
        )

    def test_clean_scans_expired_rows_and_deletes_each(self):
        session = FakeSession([(900, 'task-1'), (900, 'task-2')])
        cleaner = self._cleaner(session, batch_size=50)

        cleaner.clean()

        self.assertEqual(session.deleted, ['task-1', 'task-2'])
        self.assertTrue(session.select_sql.startswith('SELECT task_id, expires_at'))
        self.assertEqual(session.select_params, {'now': 1000, 'limit': 50})
        self.assertEqual(session.committed, 2)
        self.assertEqual(session.closed, 3)

    def test_delete_failure_does_not_block_later_items(self):
        session = FakeSession(
            [(900, 'task-fail'), (900, 'task-ok')],
            fail_ids={'task-fail'},
        )
        cleaner = self._cleaner(session)

        cleaner.clean()

        self.assertEqual(session.deleted, ['task-ok'])
        self.assertEqual(session.committed, 1)
        self.assertEqual(session.rolled_back, 1)
        self.assertEqual(session.closed, 3)

    def test_failed_head_batch_does_not_block_next_batch_and_retries_later(self):
        rows = [(900, 'task-%03d' % i) for i in range(101)]
        failing_ids = {'task-%03d' % i for i in range(100)}
        session = FakeSession(rows, fail_ids=failing_ids)
        cleaner = self._cleaner(session, batch_size=100)

        cleaner.clean()

        self.assertEqual(session.deleted, ['task-100'])
        self.assertEqual(len(session.rows), 100)
        self.assertIsNone(cleaner._cursor)

        session.fail_ids.clear()
        cleaner.clean()

        self.assertEqual(session.rows, [])
        self.assertEqual(len(session.deleted), 101)

    def test_clean_processes_more_than_one_batch_per_run(self):
        rows = [(900, 'task-%03d' % i) for i in range(350)]
        session = FakeSession(rows)
        cleaner = self._cleaner(session, batch_size=100)

        cleaner.clean()

        self.assertEqual(len(session.deleted), 350)
        self.assertEqual(len(session.select_calls), 4)
        self.assertIsNone(cleaner._cursor)

    def test_time_budget_preserves_cursor_and_next_run_resumes(self):
        rows = [(900, 'task-%d' % i) for i in range(6)]
        session = FakeSession(rows)
        cleaner = self._cleaner(session, batch_size=2, time_budget=10)
        original_delete = cleaner._delete_task_file

        def delete_and_advance(task_id):
            original_delete(task_id)
            self.clock.monotonic_value += 6

        cleaner._delete_task_file = delete_and_advance

        cleaner.clean()
        self.assertEqual(session.deleted, ['task-0', 'task-1'])
        self.assertEqual(cleaner._cursor, (900, 'task-1'))

        cleaner.clean()
        self.assertEqual(session.deleted, ['task-0', 'task-1', 'task-2', 'task-3'])
        self.assertEqual(cleaner._cursor, (900, 'task-3'))

        cleaner.clean()
        self.assertEqual(session.deleted, ['task-0', 'task-1', 'task-2', 'task-3', 'task-4', 'task-5'])

        cleaner.clean()
        self.assertEqual(session.rows, [])
        self.assertIsNone(cleaner._cursor)

    def test_same_expires_at_sorted_by_task_id_and_cursor_does_not_skip(self):
        rows = [(900, 'task-b'), (900, 'task-a'), (900, 'task-c')]
        session = FakeSession(rows)
        cleaner = self._cleaner(session, batch_size=2, time_budget=60)

        first_page = cleaner._load_expired_rows(1000, None)
        self.assertEqual(first_page, [('task-a', 900), ('task-b', 900)])
        second_page = cleaner._load_expired_rows(1000, (900, 'task-b'))
        self.assertEqual(second_page, [('task-c', 900)])

        cleaner.clean()

        self.assertEqual(session.deleted, ['task-a', 'task-b', 'task-c'])

    def test_select_failure_stops_without_raising(self):
        session = FakeSession([], fail_select=True)
        cleaner = self._cleaner(session)

        cleaner.clean()

        self.assertEqual(session.deleted, [])
        self.assertEqual(session.closed, 1)


if __name__ == '__main__':
    unittest.main()
