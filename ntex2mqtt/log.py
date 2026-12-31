"""Logging with the original's custom ``panel`` level.

The original texecom2mqtt added a ``panel`` log level (between ``debug`` and
``info``) used for panel event-log messages. We keep that behaviour.
"""

from __future__ import annotations

import logging
import sys

# Numeric levels: PANEL sits between DEBUG and INFO, matching the original enum.
PANEL = 15
logging.addLevelName(PANEL, "PANEL")

_LEVEL_ORDER = {
    "trace": 5,
    "debug": 10,
    "panel": PANEL,
    "info": 20,
    "warning": 30,
    "error": 40,
}


class _PanelLogger(logging.Logger):
    def panel(self, message: str, *args, **kwargs) -> None:
        if self.isEnabledFor(PANEL):
            self._log(PANEL, message, args, **kwargs)


logging.setLoggerClass(_PanelLogger)


def create_logger(level_name: str = "info") -> logging.Logger:
    level = _LEVEL_ORDER.get(level_name.lower(), logging.INFO)
    logger = logging.getLogger("ntex2mqtt")
    logger.setLevel(level)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
        )
        logger.addHandler(handler)
    logger.propagate = False
    return logger