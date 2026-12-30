"""Restore inherited read-only flag at the end of each serial PB1 tick."""
from functools import wraps
import os


def scoped_nontrading_eval_mode(run_once):
    """Never latch a transient derived flag across returns or exceptions."""
    @wraps(run_once)
    def tick(*args, **kwargs):
        original = os.environ.get("NONTRADING_EVAL_MODE")
        try:
            return run_once(*args, **kwargs)
        finally:
            if original is None:
                os.environ.pop("NONTRADING_EVAL_MODE", None)
            else:
                os.environ["NONTRADING_EVAL_MODE"] = original
    return tick

