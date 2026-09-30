"""Folium interaction helpers for selecting a trip origin."""

from branca.element import MacroElement, Template


class DoubleClickStartSelector(MacroElement):
    """Send only map double-click coordinates back through streamlit-folium."""

    _template = Template(
        """
        {% macro script(this, kwargs) %}
        window.setTimeout(function () {
            const map = {{ this._parent.get_name() }};
            map.off("click");
            map.doubleClickZoom.disable();
            map.on("dblclick", function (event) {
                const selected = {
                    last_clicked: {
                        lat: event.latlng.lat,
                        lng: event.latlng.lng
                    }
                };
                if (window.__GLOBAL_DATA__) {
                    window.__GLOBAL_DATA__.lat_lng_clicked = event.latlng;
                    window.__GLOBAL_DATA__.previous_data = selected;
                }
                if (window.Streamlit) {
                    window.Streamlit.setComponentValue(selected);
                }
            });
        }, 0);
        {% endmacro %}
        """
    )

    def __init__(self) -> None:
        super().__init__()
        self._name = "DoubleClickStartSelector"
