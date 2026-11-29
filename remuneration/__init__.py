"""Royalty settlement (稿酬结算) for the authoring platform.

The partner pays the platform per finalized article it carries.  Finance
records each remittance, any refunds, and bank outcomes of payment lines here;
the platform then settles writers by their registered split.

Components::

    db.py         settlement schema (all money as integer cents)
    db_access.py  durable SQLite transaction helper
    service.py    split / remittance / refund / payout state machine
    api.py        FastAPI router mounted by the attachment service application
"""

from .api import build_remuneration_service, install_remuneration, router

__all__ = ["build_remuneration_service", "install_remuneration", "router"]
