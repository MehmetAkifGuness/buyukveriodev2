"""Consumer'ın düzeltme ve reddetme davranışını göstermek için örnek hatalar."""

import random


FAULTS = (
    "missing_total", "wrong_total", "numeric_strings", "payment_method",
    "negative_quantity", "missing_timestamp",
)


def inject_fault(payment: dict, mode: str | None = None) -> dict:
    result = payment.copy()
    mode = mode or random.choice(FAULTS)
    if mode == "missing_total":
        result.pop("total_amount", None)
    elif mode == "wrong_total":
        result["total_amount"] = 0
    elif mode == "numeric_strings":
        for field in ("quantity", "unit_price", "discount_amount"):
            result[field] = str(result[field]).replace(".", ",")
    elif mode == "payment_method":
        result["payment_method"] = " KART " if result["payment_method"] == "card" else " NAKİT "
    elif mode == "negative_quantity":
        result["quantity"] = -1
    elif mode == "missing_timestamp":
        result.pop("timestamp", None)
    else:
        raise ValueError(f"Bilinmeyen hata türü: {mode}")
    return result
