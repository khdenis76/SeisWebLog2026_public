"""Qt-independent receiver production-chart calculations.

Missing observations remain missing, not zero. Running totals are independent
for the two series, and restart at the first date in the selected history view.
"""
from datetime import date

DAY_SECONDS = 86400
EPOCH = date(1970, 1, 1)


def utc_day_seconds(day):
    return (date.fromisoformat(day) - EPOCH).days * DAY_SECONDS


def cumulative_rows(rows):
    """Convert (UTC day, forecast, observed) to running totals in date order.

    A missing sample remains None on that date; later observed values include
    all preceding observed samples. A known zero preserves the running total.
    """
    plan = actual = 0
    output = []
    for day, p, a in sorted(rows, key=lambda row: row[0]):
        if p is not None:
            plan += p
        if a is not None:
            actual += a
        output.append((day, plan if p is not None else None,
                       actual if a is not None else None))
    return output


def chart_series(rows):
    """Return only known samples; x is Unix seconds at UTC midnight."""
    return tuple([(utc_day_seconds(r[0]), r[i]) for r in rows if r[i] is not None]
                 for i in (1, 2))


def daily_hover_text(row, mode, cumulative=False):
    day, planned, actual = row
    fmt = lambda value: f'{value:,}' if value is not None else '—'
    plan_label = 'Cumulative theoretical' if cumulative else 'Theoretical'
    actual_label = 'Cumulative actual DSR' if cumulative else 'Actual DSR'
    text = (f'{day} UTC\n{plan_label} {mode.lower()}: {fmt(planned)}'
            f'\n{actual_label}: {fmt(actual)}')
    # A difference between independent cumulative totals can be misleading
    # when the current plan excludes stations already completed.
    if not cumulative and planned is not None and actual is not None:
        text += f'\nActual − theoretical: {actual-planned:+,}'
    return text
