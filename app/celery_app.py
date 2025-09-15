"""
Celery application configuration and initialization.
"""
import structlog
from celery import Celery, Task
from celery.signals import (
    setup_logging,
    task_prerun,
    task_postrun,
    task_failure,
    task_retry,
    worker_ready,
    worker_shutdown
)
from typing import Any, Dict, Optional
import time
from contextlib import contextmanager

from app.config import settings
from app.utils.logging import setup_structured_logging


# Initialize structured logger
logger = structlog.get_logger(__name__)


class QueueTask(Task):
    """Base task with additional functionality."""

    autoretry_for = (Exception,)
    max_retries = 3
    default_retry_delay = 60

    def __init__(self):
        super().__init__()
        self._metrics = {}

    @contextmanager
    def time_execution(self):
        """Context manager to time task execution."""
        start_time = time.time()
        try:
            yield
        finally:
            execution_time = time.time() - start_time
            self._metrics["execution_time"] = execution_time

    def before_start(self, task_id, args, kwargs):
        """Called before task execution starts."""
        logger.info(
            "task_starting",
            task_id=task_id,
            task_name=self.name,
            args=args,
            kwargs=kwargs
        )

    def on_success(self, retval, task_id, args, kwargs):
        """Called on successful task completion."""
        logger.info(
            "task_succeeded",
            task_id=task_id,
            task_name=self.name,
            result=retval,
            metrics=self._metrics
        )

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        """Called on task failure."""
        logger.error(
            "task_failed",
            task_id=task_id,
            task_name=self.name,
            exception=str(exc),
            traceback=str(einfo),
            args=args,
            kwargs=kwargs
        )

    def on_retry(self, exc, task_id, args, kwargs, einfo):
        """Called when task is retried."""
        logger.warning(
            "task_retrying",
            task_id=task_id,
            task_name=self.name,
            exception=str(exc),
            retry_count=self.request.retries
        )


# Create Celery application
app = Celery("queue_service")
app.config_from_object(settings.celery_config)
app.Task = QueueTask


# Signal handlers
@setup_logging.connect
def configure_logging(**kwargs):
    """Configure structured logging for Celery."""
    setup_structured_logging(settings.log_level, settings.log_format)


@task_prerun.connect
def task_prerun_handler(sender=None, task_id=None, task=None, args=None, kwargs=None, **kw):
    """Log task start."""
    logger.info(
        "task_prerun",
        task_id=task_id,
        task_name=task.name if task else None,
        args=args,
        kwargs=kwargs
    )


@task_postrun.connect
def task_postrun_handler(sender=None, task_id=None, task=None, args=None, kwargs=None, retval=None, state=None, **kw):
    """Log task completion."""
    logger.info(
        "task_postrun",
        task_id=task_id,
        task_name=task.name if task else None,
        state=state,
        result=retval
    )


@task_failure.connect
def task_failure_handler(sender=None, task_id=None, exception=None, args=None, kwargs=None, traceback=None, einfo=None, **kw):
    """Log task failure."""
    logger.error(
        "task_failure",
        task_id=task_id,
        task_name=sender.name if sender else None,
        exception=str(exception),
        traceback=str(traceback) if traceback else None
    )


@task_retry.connect
def task_retry_handler(sender=None, task_id=None, reason=None, einfo=None, **kw):
    """Log task retry."""
    logger.warning(
        "task_retry",
        task_id=task_id,
        task_name=sender.name if sender else None,
        reason=str(reason),
        traceback=str(einfo) if einfo else None
    )


@worker_ready.connect
def worker_ready_handler(sender=None, **kw):
    """Log worker ready."""
    logger.info("worker_ready", hostname=sender.hostname if sender else None)


@worker_shutdown.connect
def worker_shutdown_handler(sender=None, **kw):
    """Log worker shutdown."""
    logger.info("worker_shutdown", hostname=sender.hostname if sender else None)


# Import tasks to register them
from app.tasks import facebook, webhooks, maintenance  # noqa


if __name__ == "__main__":
    app.start()