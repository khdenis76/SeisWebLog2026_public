"""Presentation-only formatting for SeisWebLog Source tables."""
import re
from django import template

register = template.Library()
# Preserve the original date and time notation; drop only the fractional seconds.
_FRACTIONAL_SECONDS = re.compile(r"((?<!\d)\d{1,2}:\d{2}:\d{2})[.,]\d+")


@register.filter
def source_whole_seconds(value):
    if value is None:
        return ""
    return _FRACTIONAL_SECONDS.sub(r"\1", str(value))
