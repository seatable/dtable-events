"""Capture Django task command output in daily rotating logs."""

import logging
import os
import subprocess
from logging.handlers import TimedRotatingFileHandler
from threading import Lock, Thread


_handlers = {}
_handlers_lock = Lock()


def _get_handler(logfile):
    path = os.path.abspath(logfile)
    with _handlers_lock:
        handler = _handlers.get(path)
        if handler is None:
            handler = TimedRotatingFileHandler(
                path, when='midnight', backupCount=7, encoding='utf-8', errors='surrogateescape',
            )
            # The subprocess supplies its own line endings and formatting.
            handler.terminator = ''
            _handlers[path] = handler
        return handler


def _forward_output(proc, handler):
    with proc, proc.stdout as output:
        for line in output:
            record = logging.LogRecord(
                __name__, logging.INFO, __file__, 0, line.decode('utf-8', 'surrogateescape'), (), None,
            )
            handler.handle(record)
    return proc.returncode


def run_logged_command(argv, logfile, *, cwd, wait=False):
    """Start a Django command, optionally waiting for it and returning its exit status."""
    handler = _get_handler(logfile)
    proc = subprocess.Popen(
        argv, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        env=dict(os.environ, PYTHONUNBUFFERED='1'),
    )
    if wait:
        return _forward_output(proc, handler)

    Thread(target=_forward_output, args=(proc, handler), daemon=True).start()
