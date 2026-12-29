"""Kafka ve Elasticsearch'ten bağımsız ödeme doğrulama kuralları."""

import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from uuid import UUID


class PaymentValidationError(ValueError):
    pass


def number(value, field: str, maximum: int) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise PaymentValidationError(f"{field}: sayı gerekli")
    try:
        result = Decimal(str(value).strip().replace(",", "."))
    except InvalidOperation as exc:
        raise PaymentValidationError(f"{field}: geçersiz sayı") from exc
    if not result.is_finite() or result < 0 or result > maximum:
        raise PaymentValidationError(f"{field}: geçersiz sayı aralığı")
    return result


def money(value, field: str, maximum: int = 1_000_000_000) -> int:
    amount = number(value, field, maximum)
    if amount != amount.quantize(Decimal("0.01")):
        raise PaymentValidationError(f"{field}: en fazla iki ondalık basamak gerekli")
    return int(amount * 100)


def normalize_payment(raw) -> dict:
    if not isinstance(raw, dict):
        raise PaymentValidationError("Ödeme bir JSON nesnesi olmalı")
    result = {}
    repairs = []

    def put(field, value):
        result[field] = value
        if raw.get(field) != value or isinstance(raw.get(field), bool):
            repairs.append(field)

    def text(field, maximum=120):
        value = raw.get(field)
        if not isinstance(value, str) or not value.strip() or len(value) > maximum:
            raise PaymentValidationError(f"{field}: geçerli metin gerekli")
        return value.strip()

    try:
        put("payment_id", str(UUID(text("payment_id", 36))))
    except ValueError as exc:
        raise PaymentValidationError("payment_id: geçerli UUID gerekli") from exc
    try:
        timestamp = datetime.fromisoformat(text("timestamp", 64))
        if timestamp.tzinfo is None:
            raise ValueError("Saat dilimi eksik")
        put("timestamp", timestamp.astimezone(timezone.utc).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"))
    except (ValueError, OverflowError) as exc:
        raise PaymentValidationError("timestamp: saat dilimli ISO tarih gerekli") from exc

    register = text("register_id", 20).upper()
    if not re.fullmatch(r"KASA-[0-9]{2}", register):
        raise PaymentValidationError("register_id: KASA-01 biçiminde olmalı")
    put("register_id", register)
    put("product_name", text("product_name"))
    put("category", text("category", 50))
    quantity = number(raw.get("quantity"), "quantity", 1000)
    if quantity < 1 or quantity != quantity.to_integral_value():
        raise PaymentValidationError("quantity: 1–1000 arasında tam sayı gerekli")
    put("quantity", int(quantity))
    price = money(raw.get("unit_price"), "unit_price", 1_000_000)
    if price == 0:
        raise PaymentValidationError("unit_price: sıfırdan büyük olmalı")
    discount = money(raw.get("discount_amount"), "discount_amount")
    subtotal = price * int(quantity)
    if discount > subtotal:
        raise PaymentValidationError("discount_amount: ara toplamı aşamaz")
    put("unit_price", price / 100)
    put("discount_amount", discount / 100)
    # Türetilmiş toplamı güvenilir adet, fiyat ve indirimden yeniden hesapla.
    put("total_amount", (subtotal - discount) / 100)
    currency = text("currency", 3).upper()
    if currency != "TRY":
        raise PaymentValidationError("currency: yalnızca TRY desteklenir")
    put("currency", currency)
    method = text("payment_method", 30).lower().replace("i̇", "i")
    aliases = {"nakit": "cash", "kart": "card", "cash": "cash", "card": "card"}
    if method not in aliases:
        raise PaymentValidationError("payment_method: bilinmeyen ödeme yöntemi")
    put("payment_method", aliases[method])
    status = text("status", 30).lower()
    if status not in ("successful", "failed", "cancelled"):
        raise PaymentValidationError("status: bilinmeyen işlem durumu")
    put("status", status)
    result["quality_status"] = "REPAIRED" if repairs else "CLEAN"
    result["repairs"] = repairs
    return result
