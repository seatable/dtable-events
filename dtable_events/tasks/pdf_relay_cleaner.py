# -*- coding: utf-8 -*-
import json
import logging
import os
import time
from threading import Thread

from apscheduler.schedulers.blocking import BlockingScheduler
from seaserv import seafile_api

from dtable_events.app.event_redis import RedisClient

logger = logging.getLogger(__name__)

__all__ = [
    'PdfRelayCleaner',
]

PDF_RELAY_CLEANUP_PREFIX = 'pdf_relay_cleanup:'
PDF_RELAY_CLEANUP_DUE_KEY = 'pdf_relay_cleanup_due'
PDF_TASK_PREFIX = 'pdf_task:'
PDF_RESULT_PREFIX = 'pdf_task_result:'
PDF_RELAY_DIR = '/pdf-relay'


class PdfRelayCleaner(object):

    def __init__(self, redis_client=None, batch_size=100):
        self._batch_size = int(batch_size)
        self._redis_client = redis_client or RedisClient()

    def start(self):
        logging.info('Start pdf relay cleaner, cron = */15')
        PdfRelayCleanerTimer(self).start()

    def clean(self):
        now = int(time.time())
        try:
            due_task_ids = self._redis_client.zrangebyscore(
                PDF_RELAY_CLEANUP_DUE_KEY, '-inf', now,
                start=0, num=self._batch_size,
            )
        except Exception as e:
            logger.exception('get due pdf relay cleanup tasks error: %s', e)
            return
        for task_id in due_task_ids or []:
            try:
                self._clean_task(task_id)
            except Exception as e:
                logger.exception('clean pdf relay task %s error: %s', task_id, e)

    def _delete_task_records(self, task_id):
        for key in (f'{PDF_TASK_PREFIX}{task_id}', f'{PDF_RESULT_PREFIX}{task_id}'):
            try:
                self._redis_client.delete(key)
            except Exception as e:
                logger.exception('delete pdf task record %s error: %s', key, e)

    def _clear_cleanup(self, task_id):
        try:
            self._redis_client.delete(f'{PDF_RELAY_CLEANUP_PREFIX}{task_id}')
            self._redis_client.zrem(PDF_RELAY_CLEANUP_DUE_KEY, task_id)
        except Exception as e:
            logger.exception('clear pdf relay cleanup record %s error: %s', task_id, e)
        self._delete_task_records(task_id)

    def _clean_task(self, task_id):
        cleanup_key = f'{PDF_RELAY_CLEANUP_PREFIX}{task_id}'
        raw = self._redis_client.get(cleanup_key)
        if not raw:
            logger.info('pdf relay cleanup record %s missing, remove due marker', task_id)
            try:
                self._redis_client.zrem(PDF_RELAY_CLEANUP_DUE_KEY, task_id)
            except Exception as e:
                logger.exception('remove due marker %s error: %s', task_id, e)
            self._delete_task_records(task_id)
            return
        try:
            record = json.loads(raw)
        except Exception as e:
            logger.error('invalid pdf relay cleanup record %s: %s', task_id, e)
            self._clear_cleanup(task_id)
            return
        if not isinstance(record, dict):
            logger.error('invalid pdf relay cleanup record %s: %s', task_id, record)
            self._clear_cleanup(task_id)
            return
        repo_id = record.get('repo_id')
        expected_path = f'{PDF_RELAY_DIR}/{task_id}.pdf'
        path = record.get('path') or expected_path
        if path != expected_path:
            logger.warning('pdf relay cleanup record %s path invalid: %s, use expected path', task_id, path)
            path = expected_path
        if not repo_id:
            logger.error('pdf relay cleanup record %s missing repo_id', task_id)
            self._clear_cleanup(task_id)
            return

        parent_dir = os.path.dirname(path)
        filename = os.path.basename(path)
        deleted = False
        try:
            ret = seafile_api.del_file(repo_id, parent_dir, json.dumps([filename]), '')
            if ret == 0 or ret is True:
                deleted = True
            else:
                deleted = not seafile_api.get_file_id_by_path(repo_id, path)
                if not deleted:
                    logger.warning('delete relay pdf %s failed, result: %s', path, ret)
        except Exception as e:
            logger.exception('delete relay pdf %s error: %s', path, e)
            try:
                deleted = not seafile_api.get_file_id_by_path(repo_id, path)
            except Exception:
                deleted = False
        if not deleted:
            logger.warning('pdf relay cleanup %s not finished, retry later', task_id)
            return
        self._clear_cleanup(task_id)
        logger.info('cleaned pdf relay file %s', path)


class PdfRelayCleanerTimer(Thread):

    def __init__(self, cleaner):
        super(PdfRelayCleanerTimer, self).__init__()
        self.cleaner = cleaner

    def run(self):
        sched = BlockingScheduler()

        @sched.scheduled_job('cron', day_of_week='*', hour='*', minute='*/15', max_instances=1, coalesce=True)
        def timed_job():
            try:
                self.cleaner.clean()
            except Exception as e:
                logger.exception('pdf relay cleaner timed job error: %s', e)

        sched.start()
