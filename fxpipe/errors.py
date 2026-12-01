"""Exception hierarchy. The CLI maps these to exit codes: DataRejected -> 2, any other FxpipeError -> 1."""

from __future__ import annotations


class FxpipeError(Exception):
    """Base class for expected, user-facing failures (no traceback is printed for these)."""


class ConfigError(FxpipeError):
    """The configuration file is missing a value or contains an invalid one."""


class ExtractError(FxpipeError):
    """The source could not be read."""


class SchemaDriftError(FxpipeError):
    """A source file no longer has the columns the pipeline depends on."""


class DatabaseError(FxpipeError):
    """The database could not be opened or has an unexpected schema."""


class DatabaseLockedError(DatabaseError):
    """Another program holds the database file open for writing."""


class PublishError(FxpipeError):
    """Publishing to the lakehouse failed. The warehouse load is not affected."""


class DataRejected(FxpipeError):
    """Data was refused by a rule. Nothing was written to the warehouse."""


class DataQualityError(DataRejected):
    """One or more blocking data-quality checks failed."""


class RestatementBlocked(DataRejected):
    """The source changed rates that were already loaded and the policy is to block."""


class ReconciliationError(DataRejected):
    """Warehouse aggregates do not match the source's own published aggregates."""
