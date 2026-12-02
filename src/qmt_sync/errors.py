"""Unified exception hierarchy for QMT data synchronisation."""

from __future__ import annotations


class QmtSyncError(RuntimeError):
    """Base error for QMT synchronisation and bridge access."""


class BridgeUnavailableError(QmtSyncError):
    """Big QMT bridge or xtdata SDK is unavailable or failed."""


class BridgeCapacityError(BridgeUnavailableError):
    """QMT cannot allocate enough memory/resources for the requested batch."""


class BridgePermissionError(QmtSyncError):
    """Connected QMT account lacks permission for the requested market data."""


class BridgeTimeoutError(QmtSyncError, TimeoutError):
    """QMT bridge request timed out."""


class DataValidationError(QmtSyncError, ValueError):
    """Returned market data failed consistency or schema validation."""


class TickerMappingError(QmtSyncError, ValueError):
    """Security code cannot be normalised to canonical 6-digit code.EXCHANGE."""
