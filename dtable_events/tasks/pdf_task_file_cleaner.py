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


class PdfTaskFileCleaner(object):

    def __init__(self, session_class=None, batch_size=100):
        self._batch_size = int(batch_size)
        self._session_class = session_class or init_db_session_class()

    def start(self):
        logging.info('Start pdf task file cleaner, cron = */15')
        PdfTaskFileCleanerTimer(self).start()

    def clean(self):
        now = int(time.time())
        try:
            task_ids = self._load_expired_task_ids(now)
        except Exception as e:
            logger.exception('get expired pdf task files error: %s', e)
            return
        for task_id in task_ids:
            try:
                self._delete_task_file(task_id)
            except Exception as e:
                logger.exception('clean pdf task file %s error: %s', task_id, e)

    def _load_expired_task_ids(self, now):
        session = self._session_class()
        try:
            rows = session.execute(
                text(
                    'SELECT task_id FROM pdf_task_file '
                    'WHERE expires_at <= :now '
                    'ORDER BY expires_at '
                    'LIMIT :limit'
                ),
                {'now': now, 'limit': self._batch_size},
            )
            return [row[0] for row in rows]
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
