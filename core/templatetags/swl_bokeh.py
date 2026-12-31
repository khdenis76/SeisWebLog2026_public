"""Django template tag for matching, versioned, local BokehJS resources."""
from django import template
from django.templatetags.static import static
from django.utils.html import format_html_join

from core.bokeh_assets import BOKEH_JS_FILES, BOKEH_STATIC_PREFIX

register = template.Library()


@register.simple_tag
def swl_bokeh_scripts():
    """Render the local BokehJS scripts once in the page's base template."""
    return format_html_join(
        "\n",
        '<script src="{}"></script>',
        ((static(f"{BOKEH_STATIC_PREFIX}/{name}"),) for name in BOKEH_JS_FILES),
    )
