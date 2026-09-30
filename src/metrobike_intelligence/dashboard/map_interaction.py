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
            let zoomBeforeDoubleClick = map.getZoom();
            document.addEventListener("click", function (event) {
                if (map.getContainer().contains(event.target)) {
                    zoomBeforeDoubleClick = map.getZoom();
                }
            }, true);
            let lastSelectionAt = 0;
            const selectStart = function (event) {
                const selectedAt = Date.now();
                if (selectedAt - lastSelectionAt < 100) {
                    return;
                }
                lastSelectionAt = selectedAt;
                map.setZoom(zoomBeforeDoubleClick, {animate: false});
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
            };
            map.on("dblclick", selectStart);
            const mapContainer = map.getContainer();
            let firstClick = null;
            mapContainer.addEventListener("click", function (event) {
                const clickedAt = Date.now();
                const point = map.mouseEventToContainerPoint(event);
                if (
                    firstClick &&
                    clickedAt - firstClick.clickedAt <= 800 &&
                    point.distanceTo(firstClick.point) <= 24
                ) {
                    firstClick = null;
                    selectStart({latlng: map.mouseEventToLatLng(event)});
                    return;
                }
                firstClick = {clickedAt: clickedAt, point: point};
            }, true);
            mapContainer.addEventListener("dblclick", function (event) {
                selectStart({latlng: map.mouseEventToLatLng(event)});
            }, true);
        }, 0);
        {% endmacro %}
        """
    )

    def __init__(self) -> None:
        super().__init__()
        self._name = "DoubleClickStartSelector"
