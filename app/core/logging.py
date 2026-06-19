from __future__ import annotations

import logging
import os
from logging.config import dictConfig


def configure_logging(log_level: str = "INFO") -> None:
    level = log_level.upper()

    dictConfig(
        {
            "version": 1,
            "disable_existing_loggers": False,
            "formatters": {
                "default": {
                    "format": "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
                },
            },
            "handlers": {
                "console": {
                    "class": "logging.StreamHandler",
                    "formatter": "default",
                },
            },
            "root": {
                "level": level,
                "handlers": ["console"],
            },
            "loggers": {
                # httpx/httpcore душим, иначе они забивают всё
                "httpx": {
                    "level": os.getenv("HTTPX_LOG_LEVEL", "WARNING"),
                    "handlers": ["console"],
                    "propagate": False,
                },
                "httpcore": {
                    "level": os.getenv("HTTPCORE_LOG_LEVEL", "WARNING"),
                    "handlers": ["console"],
                    "propagate": False,
                },
                "asyncpg": {
                    "level": os.getenv("ASYNCPG_LOG_LEVEL", "WARNING"),
                    "handlers": ["console"],
                    "propagate": False,
                },
                "sqlalchemy.engine": {
                    "level": os.getenv("SQLALCHEMY_LOG_LEVEL", "WARNING"),
                    "handlers": ["console"],
                    "propagate": False,
                },
                # твои доменные логгеры
                "app": {
                    "level": level,
                    "handlers": ["console"],
                    "propagate": False,
                },
                "goszakup": {
                    "level": level,
                    "handlers": ["console"],
                    "propagate": False,
                },
            },
        }
    )