"""SPS Rev 2.1 receiver point-record formatter (SEG, January 2006).

The point-depth and water-depth fields are independent. Their numeric
values use the chosen export Z units, as defined in the user's header.
Only field formatting is performed here; coordinate/datum conversion
and timestamp selection are the caller's responsibility.
"""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import re


def _decimal(value, label):
    try:
        d = Decimal(str(value).strip())
    except (ValueError, TypeError, InvalidOperation):
        raise ValueError(f"{label}: missing or invalid numeric value.") from None
    if not d.is_finite():
        raise ValueError(f"{label}: missing or non-finite numeric value.")
    return d


def fixed_decimal(value, width, places, label, low=None, high=None):
    d = _decimal(value, label)
    if (low is not None and d < Decimal(str(low))) or (high is not None and d > Decimal(str(high))):
        raise ValueError(f"{label}: {d} outside allowed range ({low} to {high}).")
    # Reject excessive magnitude before quantize (not just after formatting).
    if d.copy_abs() >= Decimal(10) ** width:
        raise ValueError(f"{label}: value exceeds {width}-character field.")
    q = d.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
    if q == 0:
        q = q.copy_abs()
    s = f"{q:.{places}f}"
    if len(s) > width or (low is not None and q < Decimal(str(low))) or (high is not None and q > Decimal(str(high))):
        raise ValueError(f"{label}: rounded value does not fit the SPS 2.1 field.")
    return s.rjust(width)


def fixed_integer(value, width, label, low, high, zero_pad=False):
    d = _decimal(value, label)
    if d != d.to_integral_value() or not low <= d <= high:
        raise ValueError(f"{label}: expected integer in range {low} to {high}.")
    s = str(int(d))
    if len(s) > width:
        raise ValueError(f"{label}: integer does not fit {width}-character field.")
    return s.zfill(width) if zero_pad else s.rjust(width)


def point_depth_field(value):
    return fixed_decimal(value, 4, 1, "Point depth (F4.1)", 0, 99.9)


def adaptive_total_depth_field(value):
    """Project convention: decimal <=99, whole units >99 (not strict F4.1)."""
    d = _decimal(value, "Integer point depth")
    if not 0 <= d <= Decimal("9999.9"):
        raise ValueError("Integer point depth: outside allowed water depth range (0 to 9999.9).")
    if d <= Decimal("99"):
        return point_depth_field(d)
    rounded = d.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return fixed_integer(rounded, 4, "Integer point depth", 0, 9999)


def receiver_record(*, line, station, index, point_code, point_depth, water_depth,
                    easting, northing, elevation, jday, hour, minute, second,
                    datum=0, static=None, uphole=None, point_depth_mode="standard"):
    """Return exactly 80 ASCII characters (no newline); fail on field overflow."""
    code = str(point_code).strip().upper()
    if not re.fullmatch(r"[A-Z][A-Z0-9]", code):
        raise ValueError("Point code must be two ASCII characters, e.g. R1 or KL.")
    if point_depth_mode == "standard":
        depth = point_depth_field(point_depth)
    elif point_depth_mode == "integer_total":
        # Same per-node depth as the decimal water field, with independent
        # adaptive rounding after optional tide correction and unit conversion.
        depth = adaptive_total_depth_field(water_depth)
    else:
        raise ValueError("Unsupported point depth mode.")
    # Static and uphole are absent in this receiver export unless genuinely known.
    record = (
        "R"
        + fixed_decimal(line, 10, 2, "Line name", -999999.99, 9999999.99)
        + fixed_decimal(station, 10, 2, "Point number", -999999.99, 9999999.99)
        + "  "
        + fixed_integer(index, 1, "Point index", 1, 9)
        + code
        + (" " * 4 if static is None else fixed_integer(static, 4, "Static correction", -999, 999))
        + depth
        + fixed_integer(datum, 4, "Seismic datum", -999, 9999)
        + (" " * 2 if uphole is None else fixed_integer(uphole, 2, "Uphole time", 0, 99))
        + fixed_decimal(water_depth, 6, 1, "Water depth (F6.1)", 0, 9999.9)
        + fixed_decimal(easting, 9, 1, "Easting")
        + fixed_decimal(northing, 10, 1, "Northing")
        + fixed_decimal(elevation, 6, 1, "Surface elevation", -999.9, 9999.9)
        + fixed_integer(jday, 3, "Day of year", 1, 999, True)
        + fixed_integer(hour, 2, "Hour", 0, 23, True)
        + fixed_integer(minute, 2, "Minute", 0, 59, True)
        + fixed_integer(second, 2, "Second", 0, 59, True)
    )
    if len(record) != 80 or not record.isascii():
        raise ValueError("SPS 2.1 receiver record must contain exactly 80 ASCII columns.")
    return record
