"""Unbound-by-default validation-only private selected physical invocation."""
from contextvars import ContextVar
ACTIVE=ContextVar("validation_da_second_physical",default=None)
