"""Outbound publication workflow for the authoring platform.

This package adds an externalization (外发) workflow on top of the existing
attachment service without changing its semantics.  An accepted operation
freezes the accepted revision's real bytes into this package's own storage,
so later edits or deletion of the source article - and the normal cleanup of
its attachments - can never affect what the partner may confirm.

Components::

    storage.py  frozen deliverables (copies of accepted attachments) on disk
    service.py  accept/reject of editor operations, outbox state machine
    syncer.py   background HTTP delivery, per-operation independent retries
    api.py      FastAPI router mounted by the attachment service application
"""
