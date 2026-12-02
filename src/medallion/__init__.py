"""Medallion lakehouse: Bronze -> Silver -> Gold on synthetic orders/returns data.

The package has two execution paths that share config, schemas and validation:

- ``transforms_local`` — a standard-library implementation that runs anywhere,
  used by the local runner and the tests.
- ``spark_transforms`` — the PySpark / Databricks implementation of the same
  layer logic, written against Unity Catalog three-level names.
"""

__all__ = ["__version__"]
__version__ = "0.1.0"
