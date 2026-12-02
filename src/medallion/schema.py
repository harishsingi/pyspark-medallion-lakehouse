"""Record schemas for the three landing feeds.

One generic orders / returns domain, fully synthetic:

- ``orders``   — one row per order line placed by a customer.
- ``returns``  — one row per return event against an order line.
- ``products`` — a small product catalogue the orders reference.

Schemas are plain data (field name -> kind) so the local validator and the
PySpark code paths describe exactly the same records.
"""

from __future__ import annotations

ORDER_STATUSES = ("placed", "shipped", "delivered", "cancelled")
RETURN_REASONS = ("damaged", "wrong_item", "changed_mind", "late_delivery", "other")
PRODUCT_CATEGORIES = ("audio", "wearables", "home", "fitness", "accessories")

SCHEMAS: dict[str, dict[str, str]] = {
    "orders": {
        "order_id": "str",
        "customer_id": "str",
        "product_id": "str",
        "quantity": "int",
        "unit_price": "number",
        "order_date": "date",
        "status": "status",
        "updated_at": "datetime",
    },
    "returns": {
        "return_id": "str",
        "order_id": "str",
        "product_id": "str",
        "quantity": "int",
        "reason": "reason",
        "return_date": "date",
        "updated_at": "datetime",
    },
    "products": {
        "product_id": "str",
        "product_name": "str",
        "category": "category",
        "updated_at": "datetime",
    },
}

ENUM_FIELDS: dict[str, tuple[str, ...]] = {
    "status": ORDER_STATUSES,
    "reason": RETURN_REASONS,
    "category": PRODUCT_CATEGORIES,
}
