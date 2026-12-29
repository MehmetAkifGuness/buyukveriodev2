"""Son tamamlanmış günler için saat ve ürüne göre ağırlıklı kafe simülasyonu."""

import random
from datetime import datetime, timedelta, timezone

from .payment_generator import MENU, generate_payment


TURKEY = timezone(timedelta(hours=3))
HOURS = tuple(range(7, 23))
HOUR_WEIGHTS = (1, 3, 5, 4, 3, 5, 4, 3, 4, 5, 4, 3, 3, 2, 1, 0.5)


def generate_history(count, *, days=30, end=None, seed=42):
    if count < 1 or days < 1:
        raise ValueError("Kayıt sayısı ve gün sayısı pozitif olmalı")
    end = end if end is not None else datetime.now(TURKEY)
    if end.tzinfo is None:
        raise ValueError("Bitiş zamanı saat dilimi içermeli")
    stop = end.astimezone(TURKEY).replace(hour=0, minute=0, second=0, microsecond=0)
    dates = [stop - timedelta(days=day) for day in range(1, days + 1)]
    weights = [1.3 if date.weekday() >= 5 else 1 for date in dates]
    rng = random.Random(seed)
    for _ in range(count):
        day = rng.choices(dates, weights=weights, k=1)[0]
        hour = rng.choices(HOURS, weights=HOUR_WEIGHTS, k=1)[0]
        when = day.replace(hour=hour, minute=rng.randrange(60), second=rng.randrange(60),
                           microsecond=rng.randrange(1000) * 1000)
        # Kahve sabah, tatlı öğleden sonra daha sık seçilir.
        product_weights = [
            4 if (hour < 11 and item[1] == "Kahve") or (14 <= hour <= 18 and item[1] == "Tatlı") else 1
            for item in MENU
        ]
        product = rng.choices(MENU, weights=product_weights, k=1)[0]
        yield generate_payment(timestamp=when.astimezone(timezone.utc), product=product, rng=rng)
