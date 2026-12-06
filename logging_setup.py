"""Consistent service logging for Railway and local runs."""
import logging
import sys


def configure(level=logging.INFO):
    """Send application logs to stdout so Railway preserves severity."""
    logging.basicConfig(level=level, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        force=True)

