"""Kafe kasasından gelen ödemeleri simüle eder."""

import random
from datetime import datetime, timezone
from uuid import uuid4


# Fiyatlar kuruş cinsindedir; örnek menü gerçek bir işletmeye ait değildir.
MENU = (
    ("Americano", "Kahve", 9000),
    ("Latte", "Kahve", 11000),
    ("Türk Kahvesi", "Kahve", 7500),
    ("Çay", "Çay", 3500),
    ("Cheesecake", "Tatlı", 14500),
    ("Brownie", "Tatlı", 12500),
    ("Limonata", "Soğuk İçecek", 8990),
)


def generate_payment(*, timestamp=None, product=None, rng=None) -> dict[str, str | int | float]:
    """Tek ürün çeşidi içeren, tutarları tutarlı bir ödeme olayı üretir."""
    rng = rng if rng is not None else random
    product_name, category, unit_price_kurus = product if product is not None else rng.choice(MENU)
    quantity = rng.randint(1, 4)
    discount_percent = rng.choice((0, 0, 0, 5, 10))
    subtotal_kurus = unit_price_kurus * quantity
    # Yarım kuruşu yukarı yuvarla; hesap sırasında float kullanma.
    discount_kurus = (subtotal_kurus * discount_percent + 50) // 100

    return {
        "payment_id": str(uuid4()),
        "timestamp": (timestamp if timestamp is not None else datetime.now(timezone.utc)).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"),
        "register_id": f"KASA-{rng.randint(1, 3):02d}",
        "product_name": product_name,
        "category": category,
        "quantity": quantity,
        "unit_price": unit_price_kurus / 100,
        "discount_amount": discount_kurus / 100,
        "total_amount": (subtotal_kurus - discount_kurus) / 100,
        "currency": "TRY",
        "payment_method": rng.choice(("cash", "card")),
        "status": rng.choices(
            ("successful", "failed", "cancelled"), weights=(92, 5, 3), k=1
        )[0],
    }
