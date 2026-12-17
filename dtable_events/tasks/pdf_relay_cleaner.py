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
PDF_RELAY_CLEANUP_RETRY_BACKOFF = 300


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
            retry = False
            try:
                retry = self._clean_task(task_id)
            except Exception as e:
                logger.exception('clean pdf relay task %s error: %s', task_id, e)
                retry = True
            if retry:
                self._defer_task(task_id, now)

    def _defer_task(self, task_id, now):
        try:
            self._redis_client.zadd(
                PDF_RELAY_CLEANUP_DUE_KEY,
                {task_id: int(now) + PDF_RELAY_CLEANUP_RETRY_BACKOFF},
            )
        except Exception as e:
            logger.exception('defer pdf relay cleanup task %s error: %s', task_id, e)

    def _delete_task_records(self, task_id):
        deleted = True
        for key in (f'{PDF_TASK_PREFIX}{task_id}', f'{PDF_RESULT_PREFIX}{task_id}'):
            try:
                self._redis_client.delete(key)
            except Exception as e:
                deleted = False
                logger.exception('delete pdf task record %s error: %s', key, e)
        return deleted

    def _clear_cleanup(self, task_id):
        cleanup_deleted = False
        try:
            self._redis_client.delete(f'{PDF_RELAY_CLEANUP_PREFIX}{task_id}')
            cleanup_deleted = True
        except Exception as e:
            logger.exception('clear pdf relay cleanup record %s error: %s', task_id, e)
        due_cleared = False
        if cleanup_deleted:
            try:
                self._redis_client.zrem(PDF_RELAY_CLEANUP_DUE_KEY, task_id)
                due_cleared = True
            except Exception as e:
                logger.exception('clear pdf relay cleanup due marker %s error: %s', task_id, e)
        records_deleted = self._delete_task_records(task_id)
        return cleanup_deleted and due_cleared and records_deleted

    def _clean_task(self, task_id):
        cleanup_key = f'{PDF_RELAY_CLEANUP_PREFIX}{task_id}'
        raw = self._redis_client.get(cleanup_key)
        if not raw:
            logger.info('pdf relay cleanup record %s missing, remove due marker', task_id)
            due_cleared = False
            try:
                self._redis_client.zrem(PDF_RELAY_CLEANUP_DUE_KEY, task_id)
                due_cleared = True
            except Exception as e:
                logger.exception('remove due marker %s error: %s', task_id, e)
            records_deleted = self._delete_task_records(task_id)
            return not (due_cleared and records_deleted)
        try:
            record = json.loads(raw)
        except Exception as e:
            logger.error('invalid pdf relay cleanup record %s: %s', task_id, e)
            return not self._clear_cleanup(task_id)
        if not isinstance(record, dict):
            logger.error('invalid pdf relay cleanup record %s: %s', task_id, record)
            return not self._clear_cleanup(task_id)
        repo_id = record.get('repo_id')
        expected_path = f'{PDF_RELAY_DIR}/{task_id}.pdf'
        path = record.get('path') or expected_path
        if path != expected_path:
            logger.warning('pdf relay cleanup record %s path invalid: %s, use expected path', task_id, path)
            path = expected_path
        if not repo_id:
            logger.error('pdf relay cleanup record %s missing repo_id', task_id)
            return not self._clear_cleanup(task_id)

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
            return True
        cleared = self._clear_cleanup(task_id)
        logger.info('cleaned pdf relay file %s', path)
        return not cleared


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
