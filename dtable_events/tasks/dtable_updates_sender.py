# -*- coding: utf-8 -*-
import os
import logging
from threading import Thread, Event

from dtable_events.utils.command_logging import run_logged_command
from dtable_events.utils import get_opt_from_conf_or_env, parse_bool, get_python_executable
from dtable_events.app.config import dtable_web_dir, UPDATES_SENDER_ENABLED


__all__ = [
    'DTableUpdatesSender',
]


class DTableUpdatesSender(object):

    def __init__(self):
        self._enabled = True
        self._logfile = None
        self._interval = 60 * 60
        self._prepare_logfile()
        self._parse_config()

    def _prepare_logfile(self):
        log_dir = os.environ.get('LOG_DIR', '')
        self._logfile = os.path.join(log_dir, 'dtable_updates_sender.log')

    def _parse_config(self):
        self._enabled = UPDATES_SENDER_ENABLED

    def start(self):
        if not self.is_enabled():
            logging.warning('Can not start dtable updates sender: it is not enabled!')
            return

        logging.info('Start dtable updates sender, interval = %s sec', self._interval)

        DTableUpdatesSenderTimer(self._interval, self._logfile).start()

    def is_enabled(self):
        return self._enabled


class DTableUpdatesSenderTimer(Thread):

    def __init__(self, interval, logfile):
        Thread.__init__(self)
        self._interval = interval
        self._logfile = logfile
        self.finished = Event()

    def run(self):
        while not self.finished.is_set():
            self.finished.wait(self._interval)
            if not self.finished.is_set():
                try:
                    python_exec = get_python_executable()
                    manage_py = os.path.join(dtable_web_dir, 'manage.py')
                    cmd = [
                        python_exec,
                        manage_py,
                        'send_dtable_updates',
                    ]
                    run_logged_command(cmd, self._logfile, cwd=dtable_web_dir, wait=True)
                except Exception as e:
                    logging.exception('send dtable updates email error: %s', e)

    def cancel(self):
        self.finished.set()
