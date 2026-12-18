# -*- coding: utf-8 -*-
import logging
import time
from threading import Thread

from apscheduler.schedulers.blocking import BlockingScheduler
from sqlalchemy import text

from dtable_events.db import init_db_session_class

logger = logging.getLogger(__name__)

__all__ = [
    'PdfTaskFileCleaner',
]

PDF_TASK_FILE_CLEAN_BATCH_SIZE = 100
PDF_TASK_FILE_CLEAN_TIME_BUDGET = 60


class PdfTaskFileCleaner(object):

    def __init__(self, session_class=None, batch_size=PDF_TASK_FILE_CLEAN_BATCH_SIZE,
                 time_budget=PDF_TASK_FILE_CLEAN_TIME_BUDGET):
        self._batch_size = int(batch_size)
        self._time_budget = max(0.0, float(time_budget))
        self._session_class = session_class or init_db_session_class()
        self._cursor = None

    def start(self):
        logging.info('Start pdf task file cleaner, cron = */15')
        PdfTaskFileCleanerTimer(self).start()

    def clean(self):
        now = int(time.time())
        deadline = time.monotonic() + self._time_budget
        while time.monotonic() < deadline:
            try:
                rows = self._load_expired_rows(now, self._cursor)
            except Exception as e:
                logger.exception('get expired pdf task files error: %s', e)
                return
            if not rows:
                self._cursor = None
                return
            for task_id, expires_at in rows:
                if time.monotonic() >= deadline:
                    return
                try:
                    self._delete_task_file(task_id)
                except Exception as e:
                    logger.exception('clean pdf task file %s error: %s', task_id, e)
                self._cursor = (expires_at, task_id)
            if len(rows) < self._batch_size:
                self._cursor = None
                return

    def _load_expired_rows(self, now, cursor=None):
        session = self._session_class()
        try:
            params = {'now': now, 'limit': self._batch_size}
            if cursor is None:
                sql = (
                    'SELECT task_id, expires_at FROM pdf_task_file '
                    'WHERE expires_at <= :now '
                    'ORDER BY expires_at, task_id '
                    'LIMIT :limit'
                )
            else:
                params['last_expires_at'], params['last_task_id'] = cursor
                sql = (
                    'SELECT task_id, expires_at FROM pdf_task_file '
                    'WHERE expires_at <= :now '
                    'AND (expires_at > :last_expires_at '
                    'OR (expires_at = :last_expires_at AND task_id > :last_task_id)) '
                    'ORDER BY expires_at, task_id '
                    'LIMIT :limit'
                )
            rows = session.execute(text(sql), params)
            return [(row[0], row[1]) for row in rows]
        finally:
            session.close()

    def _delete_task_file(self, task_id):
        session = self._session_class()
        try:
            session.execute(
                text('DELETE FROM pdf_task_file WHERE task_id = :task_id'),
                {'task_id': task_id},
            )
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()


class PdfTaskFileCleanerTimer(Thread):

    def __init__(self, cleaner):
        super(PdfTaskFileCleanerTimer, self).__init__()
        self.cleaner = cleaner

    def run(self):
        sched = BlockingScheduler()

        @sched.scheduled_job('cron', day_of_week='*', hour='*', minute='*/15', max_instances=1, coalesce=True)
        def timed_job():
            try:
                self.cleaner.clean()
            except Exception as e:
                logger.exception('pdf task file cleaner timed job error: %s', e)

        sched.start()
