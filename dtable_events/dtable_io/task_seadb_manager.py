import json
import logging
import queue
import threading
import time
import uuid

logger = logging.getLogger(__name__)
IMPORT_TTL = 24 * 3600


class SeaDBTaskManager(object):

    def __init__(self):
        self.tasks_map = {}
        self.tasks_status_map = {}
        self.tasks_queue = queue.Queue(10)
        self.conf = {}
        self._next_import_cleanup = 0

    def init(self, workers, io_task_timeout):
        self.conf['workers'] = workers
        self.conf['io_task_timeout'] = io_task_timeout

    def query_status(self, task_id, database_uuid=None, username=None):
        result = self.tasks_status_map.get(task_id)
        if not result or result.get('database_uuid') != database_uuid or result.get('username') != username:
            return None
        finished = result['status'] in ('success', 'failed')
        if finished:
            self.tasks_status_map.pop(task_id, None)
        return finished, result

    def add_export_task(self, payload):
        from dtable_events.dtable_io.seadb_export import export_seadb_view_to_excel

        task_id = str(uuid.uuid4())
        timeout = self.conf['io_task_timeout']
        self.tasks_status_map[task_id] = {
            'status': 'queued',
            'handled_row_count': 0,
            'filename': payload['filename'],
        }
        self.tasks_map[task_id] = (export_seadb_view_to_excel, (payload, task_id, self.tasks_status_map, timeout))
        try:
            self.tasks_queue.put_nowait(task_id)
        except queue.Full:
            self.tasks_map.pop(task_id, None)
            self.tasks_status_map.pop(task_id, None)
            raise
        return task_id

    def add_import_task(self, payload):
        from dtable_events.dtable_io.seadb_import import IMPORT_ROOT, import_seadb_excel

        task_id = str(uuid.uuid4())
        if payload['action'] != 'preview':
            preview_path = IMPORT_ROOT / payload['database_uuid'] / (payload['file_id'] + '.jsonl')
            try:
                with preview_path.open('r', encoding='utf-8') as source:
                    metadata = json.loads(source.readline())
                if metadata.get('username') != payload['username'] or metadata.get('table_id') != payload['table_id']:
                    return None
            except (FileNotFoundError, ValueError):
                return None
        self.tasks_status_map[task_id] = {'status': 'queued', 'database_uuid': payload['database_uuid'], 'username': payload['username']}
        self.tasks_map[task_id] = (import_seadb_excel, (payload, task_id, self.tasks_status_map, self.conf['io_task_timeout']))
        try:
            self.tasks_queue.put_nowait(task_id)
        except queue.Full:
            self.tasks_map.pop(task_id, None)
            self.tasks_status_map.pop(task_id, None)
            raise
        return task_id

    def _cleanup_imports(self):
        from dtable_events.dtable_io.seadb_import import IMPORT_ROOT

        cutoff = time.time() - IMPORT_TTL
        for task_id, state in self.tasks_status_map.copy().items():
            if 'completed_at' in state and state['completed_at'] < cutoff:
                self.tasks_status_map.pop(task_id, None)

        for path in IMPORT_ROOT.glob('*/*'):
            if path.suffix not in ('.jsonl', '.tmp', '.xlsx', '.csv'):
                continue
            try:
                if path.stat().st_mtime < cutoff:
                    path.unlink(missing_ok=True)
            except FileNotFoundError:
                continue
            except OSError:
                logger.exception('Failed to clean up an expired ScaleDB import file')

    def handle_tasks(self):
        from dtable_events.dtable_io import dtable_io_logger

        while True:
            try:
                if time.monotonic() >= self._next_import_cleanup:
                    self._next_import_cleanup = time.monotonic() + 3600
                    self._cleanup_imports()
                task_id = self.tasks_queue.get(timeout=2)
            except queue.Empty:
                continue
            except Exception as e:
                dtable_io_logger.error(e)
                continue

            try:
                task = self.tasks_map.pop(task_id, None)
                if not isinstance(task, tuple):
                    continue
                dtable_io_logger.info('Run ScaleDB IO task: %s', task_id)
                start_time = time.time()
                task[0](*task[1])
                dtable_io_logger.info('Run ScaleDB IO task %s cost %ds', task_id, int(time.time() - start_time))
            except Exception as e:
                dtable_io_logger.exception('Failed to handle ScaleDB IO task %s: %s', task_id, e)
                self.tasks_status_map.pop(task_id, None)
            finally:
                self.tasks_queue.task_done()

    def run(self):
        for index in range(self.conf['workers']):
            threading.Thread(
                target=self.handle_tasks, name=f'SeaDBTaskManager-{index + 1}', daemon=True,
            ).start()


seadb_task_manager = SeaDBTaskManager()
