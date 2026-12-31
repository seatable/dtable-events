# -*- coding: utf-8 -*-
import json
import logging
from datetime import datetime, timedelta, timezone
from threading import Thread

from apscheduler.schedulers.blocking import BlockingScheduler
from sqlalchemy import text

from dtable_events.app.config import ENABLE_SEADB_DATABASE, INNER_DTABLE_WEB_SERVICE_URL
from dtable_events.db import init_db_session_class
from dtable_events.utils.dtable_web_api import DTableWebAPI

__all__ = [
    'SeaDBAutomationRulesScanner',
]

logger = logging.getLogger(__name__)

DUE_RULES_SQL = '''
    SELECT r.id, r.run_condition, r.`trigger`
    FROM seadb_automation_rules r
    JOIN seadb_databases d ON r.database_uuid = d.uuid
    JOIN workspaces w ON d.workspace_id = w.id
    WHERE r.is_valid = 1
      AND r.is_pause = 0
      AND d.deleted = 0
      AND w.deleted = 0
      AND (
        (r.run_condition = 'per_day' AND (r.last_trigger_time IS NULL OR r.last_trigger_time < :per_day_check_time))
        OR (r.run_condition = 'per_week' AND (r.last_trigger_time IS NULL OR r.last_trigger_time < :per_week_check_time))
        OR (r.run_condition = 'per_month' AND (r.last_trigger_time IS NULL OR r.last_trigger_time < :per_month_check_time))
      )
'''


def _is_rule_due(run_condition, trigger, now_local):
    if not isinstance(trigger, dict) or now_local.hour != trigger.get('hour'):
        return False
    if run_condition == 'per_week':
        return now_local.isoweekday() == trigger.get('week_day')
    if run_condition == 'per_month':
        return now_local.day == trigger.get('month_day')
    return run_condition == 'per_day'


def scan_due_seadb_automation_rules(db_session_class, dtable_web_api, now_local=None, now_utc=None):
    """Scan scheduled ScaleDB automation rules hourly (mirrors Base) and trigger matching rules."""
    now_local = now_local or datetime.now()
    now_utc = now_utc or datetime.now(timezone.utc).replace(tzinfo=None)

    db_session = db_session_class()
    try:
        rows = db_session.execute(
            text(DUE_RULES_SQL),
            {
                'per_day_check_time': now_utc - timedelta(hours=23),
                'per_week_check_time': now_utc - timedelta(days=6),
                'per_month_check_time': now_utc - timedelta(days=27),
            },
        ).fetchall()
    except Exception as e:
        logger.exception('Failed to query scheduled ScaleDB automation rules: %s', e)
        return []
    finally:
        db_session.close()

    results = []
    for row in rows:
        try:
            trigger = json.loads(row.trigger) if isinstance(row.trigger, str) else row.trigger
        except (TypeError, ValueError):
            continue
        if not _is_rule_due(row.run_condition, trigger, now_local):
            continue

        rule_id = row.id
        try:
            res = dtable_web_api.internal_trigger_seadb_automation_rule(rule_id)
            results.append((rule_id, res))
            logger.info('Triggered ScaleDB automation rule %s: %s', rule_id, res)
        except Exception as e:
            logger.error('Failed to trigger ScaleDB automation rule %s: %s', rule_id, e)
            results.append((rule_id, None))
    return results


class SeaDBAutomationRulesScanner(object):

    def __init__(self):
        self._enabled = ENABLE_SEADB_DATABASE
        self._db_session_class = init_db_session_class()

    def is_enabled(self):
        return self._enabled

    def start(self):
        if not self.is_enabled():
            logger.info('Can not start seadb automation rules scanner: it is not enabled.')
            return

        logger.info('Start seadb automation rules scanner')
        SeaDBAutomationRulesScannerTimer(self._db_session_class).start()


class SeaDBAutomationRulesScannerTimer(Thread):

    def __init__(self, db_session_class):
        super(SeaDBAutomationRulesScannerTimer, self).__init__(daemon=True)
        self._db_session_class = db_session_class
        self._dtable_web_api = DTableWebAPI(INNER_DTABLE_WEB_SERVICE_URL)

    def run(self):
        sched = BlockingScheduler()

        @sched.scheduled_job('cron', day_of_week='*', hour='*', misfire_grace_time=600)
        def timed_job():
            try:
                scan_due_seadb_automation_rules(self._db_session_class, self._dtable_web_api)
            except Exception as e:
                logger.exception('Error scanning ScaleDB automation rules: %s', e)

        sched.start()
