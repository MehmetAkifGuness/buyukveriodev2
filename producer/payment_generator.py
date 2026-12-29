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


def generate_payment() -> dict[str, str | int | float]:
    """Tek ürün çeşidi içeren, tutarları tutarlı bir ödeme olayı üretir."""
    product_name, category, unit_price_kurus = random.choice(MENU)
    quantity = random.randint(1, 4)
    discount_percent = random.choice((0, 0, 0, 5, 10))
    subtotal_kurus = unit_price_kurus * quantity
    # Yarım kuruşu yukarı yuvarla; hesap sırasında float kullanma.
    discount_kurus = (subtotal_kurus * discount_percent + 50) // 100

    return {
        "payment_id": str(uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"),
        "register_id": f"KASA-{random.randint(1, 3):02d}",
        "product_name": product_name,
        "category": category,
        "quantity": quantity,
        "unit_price": unit_price_kurus / 100,
        "discount_amount": discount_kurus / 100,
        "total_amount": (subtotal_kurus - discount_kurus) / 100,
        "currency": "TRY",
        "payment_method": random.choice(("cash", "card")),
        "status": random.choices(
            ("successful", "failed", "cancelled"), weights=(92, 5, 3), k=1
        )[0],
    }
