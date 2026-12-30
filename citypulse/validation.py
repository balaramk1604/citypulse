"""Data-contract validation. Returns (clean_record, None) or (None, REASON_CODE).

Pure Python with no dependencies, so the Dataflow job reuses the exact same rules.
"""
import json
import re
from datetime import datetime, timedelta

STATUSES = ["BOOKED", "DRIVER_ASSIGNED", "ARRIVED", "STARTED", "COMPLETED", "CANCELLED"]
EVENT_TYPES = {"TRIP_STATUS", "PAYMENT"}
SCHEMA_VERSIONS = {"1.0"}
BBOX = {"lat_min": 12.80, "lat_max": 13.20, "lon_min": 77.45, "lon_max": 77.80}
MAX_SPEED = 150

_ID_RULES = {"trip": ("T", 6, r"(?:T|trp-)(\d+)"),
             "vehicle": ("V", 4, r"(?:V|veh-)(\d+)"),
             "driver": ("D", 4, r"(?:D|drv-)(\d+)")}


def normalise_id(kind, value):
    """Map every source system's identifier format to one canonical form."""
    prefix, width, pattern = _ID_RULES[kind]
    m = re.fullmatch(pattern, str(value or "").strip(), re.IGNORECASE)
    return f"{prefix}{int(m.group(1)):0{width}d}" if m else None


def parse_time(value):
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None


def _times_ok(rec):
    et, pt = parse_time(rec.get("event_time")), parse_time(rec.get("publish_time"))
    if not et or not pt:
        return "BAD_TIMESTAMP"
    if et > pt + timedelta(minutes=5):
        return "EVENT_TIME_IN_FUTURE"
    return None


def parse_json(text):
    try:
        obj = json.loads(text)
    except (json.JSONDecodeError, TypeError):
        return None
    return obj if isinstance(obj, dict) else None


def validate_gps(rec):
    required = ["event_id", "trip_id", "vehicle_id", "event_time", "publish_time", "latitude",
                "longitude", "speed_kmph", "heading", "device_id", "schema_version"]
    if any(rec.get(k) in (None, "") for k in required):
        return None, "MISSING_FIELD"
    if rec["schema_version"] not in SCHEMA_VERSIONS:
        return None, "UNSUPPORTED_SCHEMA_VERSION"
    trip, veh = normalise_id("trip", rec["trip_id"]), normalise_id("vehicle", rec["vehicle_id"])
    if not trip or not veh:
        return None, "BAD_IDENTIFIER"
    reason = _times_ok(rec)
    if reason:
        return None, reason
    try:
        lat, lon = float(rec["latitude"]), float(rec["longitude"])
        speed, heading = float(rec["speed_kmph"]), float(rec["heading"])
    except (TypeError, ValueError):
        return None, "BAD_TYPE"
    if not (BBOX["lat_min"] <= lat <= BBOX["lat_max"] and BBOX["lon_min"] <= lon <= BBOX["lon_max"]):
        return None, "COORDINATES_OUT_OF_RANGE"
    if not 0 <= speed <= MAX_SPEED:
        return None, "SPEED_OUT_OF_RANGE"
    if not 0 <= heading < 360:
        return None, "HEADING_OUT_OF_RANGE"
    return {**rec, "trip_id": trip, "vehicle_id": veh, "latitude": lat, "longitude": lon,
            "speed_kmph": speed, "heading": heading}, None


def validate_payment(rec):
    required = ["payment_id", "trip_id", "payment_time", "amount", "payment_status",
                "transaction_reference"]
    if any(rec.get(k) in (None, "") for k in required):
        return None, "MISSING_FIELD"
    if not parse_time(rec["payment_time"]):
        return None, "BAD_TIMESTAMP"
    try:
        amount = round(float(rec["amount"]), 2)
    except (TypeError, ValueError):
        return None, "BAD_TYPE"
    if not 0 < amount <= 100000:
        return None, "AMOUNT_OUT_OF_RANGE"
    if rec["payment_status"] not in {"CAPTURED", "FAILED", "PENDING", "REFUNDED"}:
        return None, "UNSUPPORTED_STATUS"
    trip = normalise_id("trip", rec["trip_id"])
    if not trip:
        return None, "BAD_IDENTIFIER"
    return {**rec, "trip_id": trip, "source_trip_id": rec["trip_id"], "amount": amount}, None


def validate_stream(rec):
    """Validate the envelope and then the payload of a trip-status or payment event."""
    required = ["event_id", "event_type", "event_time", "publish_time", "schema_version", "payload"]
    if any(rec.get(k) in (None, "") for k in required) or not isinstance(rec["payload"], dict):
        return None, "MISSING_FIELD"
    if rec["schema_version"] not in SCHEMA_VERSIONS:
        return None, "UNSUPPORTED_SCHEMA_VERSION"
    if rec["event_type"] not in EVENT_TYPES:
        return None, "UNSUPPORTED_EVENT_TYPE"
    reason = _times_ok(rec)
    if reason:
        return None, reason
    p = rec["payload"]
    if rec["event_type"] == "PAYMENT":
        clean, reason = validate_payment(p)
        return (None, reason) if reason else ({**rec, "payload": clean}, None)
    trip = normalise_id("trip", p.get("trip_id"))
    if not trip:
        return None, "BAD_IDENTIFIER"
    if p.get("status") not in STATUSES:
        return None, "UNSUPPORTED_STATUS"
    if not isinstance(p.get("source_sequence"), int):
        return None, "BAD_TYPE"
    return {**rec, "payload": {**p, "trip_id": trip}}, None
