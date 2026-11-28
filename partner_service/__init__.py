"""Standalone partner publication inbox service.

Receives finalized articles and withdrawal instructions from an authoring
platform, persists everything in SQLite + local files, and serves readers the
currently published revision.  The package is deliberately self-contained:
it does not import the authoring platform's code.
"""

__all__ = ["__version__"]

__version__ = "1.0.0"
