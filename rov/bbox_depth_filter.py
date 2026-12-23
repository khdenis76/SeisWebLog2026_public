"""Validation of BlackBox INS/USBL QC scope. All filters are read-only."""
import math

def options_from_payload(payload, epsg):
    """Return plotting kwargs. A disabled depth filter retains all valid coordinates."""
    enabled = payload.get("depth_filter_enabled", False)
    utm_requested = payload.get("reject_invalid_utm", False)
    if not isinstance(enabled, bool) or not isinstance(utm_requested, bool):
        raise ValueError("Invalid QC filter switches.")
    convention = payload.get("depth_convention", "elevation")
    if convention not in {"elevation", "positive_depth"}:
        raise ValueError("Invalid depth convention.")
    minimum = None
    if enabled:
        try:
            minimum = float(payload.get("min_depth_m", 20))
        except (TypeError, ValueError):
            raise ValueError("Enter a valid minimum depth in metres.") from None
        if not math.isfinite(minimum) or minimum <= 0 or minimum > 12000:
            raise ValueError("Minimum depth must be greater than 0 and at most 12000 m.")
    try:
        code = int(str(epsg).strip().upper().removeprefix("EPSG:"))
        wgs84_utm = 32601 <= code <= 32660 or 32701 <= code <= 32760
    except (ValueError, TypeError):
        wgs84_utm = False
    return {
        "min_depth_m": minimum,
        "depth_convention": convention,
        "reject_invalid_utm": utm_requested and wgs84_utm,
        "utm_filter_requested": utm_requested,
    }
