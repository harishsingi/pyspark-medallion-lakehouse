"""Custom exceptions for the medallion pipeline."""


class MedallionError(Exception):
    """Base error for the medallion lakehouse package."""


class ConfigError(MedallionError):
    """Raised when the pipeline configuration is missing or invalid."""


class IngestionError(MedallionError):
    """Raised when a landing file cannot be read or checkpointed."""


class TransformError(MedallionError):
    """Raised when a layer transform cannot run (for example, no Spark)."""
