"""Data transformation, protocol mediation (JSON <-> XML), schema validation, and PII masking."""
from __future__ import annotations

import copy
import re
import xml.etree.ElementTree as ET
from typing import Any, Dict, List, Tuple


PII_KEYS = {"ssn", "credit_card", "card_number", "tax_id", "password", "secret", "api_secret"}


def mask_pii(data: Any) -> Any:
    """Recursively redact sensitive fields before logging or forwarding to analytics."""
    if isinstance(data, dict):
        out = {}
        for k, v in data.items():
            key_lower = k.lower()
            if key_lower in PII_KEYS or "card" in key_lower and "number" in key_lower:
                s = str(v)
                out[k] = f"****-****-{s[-4:]}" if len(s) >= 4 else "****"
            elif key_lower == "email" and isinstance(v, str) and "@" in v:
                local, domain = v.split("@", 1)
                prefix = local[:2] if len(local) > 2 else local[:1]
                out[k] = f"{prefix}***@{domain}"
            else:
                out[k] = mask_pii(v)
        return out
    if isinstance(data, list):
        return [mask_pii(item) for item in data]
    return data


def validate_order_payload(payload: Dict[str, Any]) -> Tuple[bool, List[str]]:
    """Validate incoming canonical order payload against enterprise contract."""
    errors: List[str] = []
    if not isinstance(payload, dict):
        return False, ["Payload must be a JSON object."]
    for req in ("order_id", "customer_id", "amount", "currency"):
        if req not in payload or payload[req] in (None, ""):
            errors.append(f"Missing required field: '{req}'")
    if "amount" in payload:
        try:
            amt = float(payload["amount"])
            if amt < 0:
                errors.append("Field 'amount' must be non-negative.")
        except (ValueError, TypeError):
            errors.append("Field 'amount' must be numeric.")
    if "currency" in payload and not re.match(r"^[A-Z]{3}$", str(payload["currency"]).upper()):
        errors.append("Field 'currency' must be a 3-letter ISO code (e.g., USD, EUR).")
    return len(errors) == 0, errors


def json_to_erp_xml(order: Dict[str, Any], correlation_id: str) -> str:
    """Transform modern REST JSON Order into Legacy ERP SOAP-like XML envelope."""
    envelope = ET.Element("soap:Envelope", {"xmlns:soap": "http://schemas.xmlsoap.org/soap/envelope/"})
    header = ET.SubElement(envelope, "soap:Header")
    ET.SubElement(header, "CorrelationId").text = correlation_id
    ET.SubElement(header, "SourceSystem").text = str(order.get("source", "API_GATEWAY"))

    body = ET.SubElement(envelope, "soap:Body")
    req = ET.SubElement(body, "CreateSalesOrderRequest")
    ET.SubElement(req, "ExternalOrderRef").text = str(order.get("order_id", ""))
    ET.SubElement(req, "CustomerAccount").text = str(order.get("customer_id", ""))
    ET.SubElement(req, "OrderAmount", {"currency": str(order.get("currency", "USD")).upper()}).text = (
        f"{float(order.get('amount', 0.0)):.2f}"
    )
    ET.SubElement(req, "PriorityTier").text = (
        "ENTERPRISE_PRIORITY" if float(order.get("amount", 0.0)) >= 10000 else "STANDARD"
    )
    ET.SubElement(req, "Region").text = str(order.get("region", "US-EAST"))

    items_el = ET.SubElement(req, "LineItems")
    for idx, item in enumerate(order.get("items", []), start=1):
        line = ET.SubElement(items_el, "Line", {"index": str(idx)})
        ET.SubElement(line, "SKU").text = str(item.get("sku", f"SKU-{idx:03d}"))
        ET.SubElement(line, "Quantity").text = str(item.get("qty", 1))
        ET.SubElement(line, "UnitPrice").text = f"{float(item.get('price', 0.0)):.2f}"

    return ET.tostring(envelope, encoding="unicode")


def erp_xml_to_json(xml_str: str) -> Dict[str, Any]:
    """Parse Legacy ERP XML response back into clean REST JSON."""
    root = ET.fromstring(xml_str)
    result: Dict[str, Any] = {}
    for elem in root.iter():
        tag = elem.tag.split("}")[-1]
        if tag in ("ErpOrderNumber", "Status", "WarehouseCode", "EstimatedShipDays", "PriorityTier", "CorrelationId"):
            result[tag] = elem.text
    return {
        "erp_order_number": result.get("ErpOrderNumber"),
        "fulfillment_status": result.get("Status", "ACCEPTED"),
        "warehouse": result.get("WarehouseCode", "WH-CENTRAL"),
        "estimated_ship_days": int(result.get("EstimatedShipDays", "2")),
        "priority_tier": result.get("PriorityTier", "STANDARD"),
        "correlation_id": result.get("CorrelationId"),
    }


def enrich_canonical_order(order: Dict[str, Any], correlation_id: str) -> Dict[str, Any]:
    """Enrich and normalize order into enterprise canonical model."""
    enriched = copy.deepcopy(order)
    amount = float(enriched.get("amount", 0.0))
    enriched["currency"] = str(enriched.get("currency", "USD")).upper()
    enriched["tier"] = "VIP_HIGH_VALUE" if amount >= 10000 else ("MID_MARKET" if amount >= 2500 else "STANDARD")
    enriched["requires_fraud_check"] = amount >= 10000
    enriched["correlation_id"] = correlation_id
    enriched["normalized_items_count"] = len(enriched.get("items", []))
    return enriched
