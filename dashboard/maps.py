"""Peta Folium: titik api, heatmap FRP, zona kerawanan, dan grid prioritas."""
import html

import folium
from folium.plugins import HeatMap, MarkerCluster

INDONESIA = (-2.0, 118.0)
ZOOM = 4

CRITICAL_COLOR = "#d03b3b"
NORMAL_COLOR = "#2a78d6"
# Satu hue dari terang ke gelap, karena tingkat kerawanan berurutan.
RISK_COLORS = {
    "RENDAH": "#ee9a6c",
    "SEDANG": "#d96526",
    "TINGGI": "#a8460f",
    "SANGAT_TINGGI": "#6f2c07",
}
HEAT_GRADIENT = {0.3: "#ee9a6c", 0.6: "#d96526", 0.85: "#a8460f", 1.0: "#6f2c07"}
# Nilai kolom FIRMS ``type``.
SOURCE_TYPES = {
    0: "kebakaran vegetasi",
    1: "gunung api aktif",
    2: "sumber panas darat statis lain",
    3: "lepas pantai",
}
# FRP (MW) yang dianggap bobot penuh pada heatmap.
HEAT_FULL_FRP = 50.0


def base_map() -> folium.Map:
    # OpenStreetMap tidak memerlukan kunci API.
    return folium.Map(
        location=INDONESIA, zoom_start=ZOOM, tiles="OpenStreetMap", control_scale=True
    )


def _bounds(cell: dict) -> list:
    return [[cell["lat_min"], cell["lon_min"]], [cell["lat_max"], cell["lon_max"]]]


def _popup(point: dict) -> folium.Popup:
    frp = point["frp"]
    title = "Titik api darurat" if point["is_critical"] else "Titik api"
    lines = [
        f"<b>{title}</b>",
        f"Provinsi: {html.escape(point.get('provinsi') or '-')}",
        f"FRP: {frp:.2f} MW",
        f"Jenis sumber: {SOURCE_TYPES.get(point.get('source_type'), 'tidak diketahui')}",
        f"Confidence: {html.escape(point['confidence'])}",
        f"Waktu: {point['acq_date']} {point['acq_time']} UTC",
        f"Satelit: {html.escape(point.get('satellite') or '-')}",
        f"Grid: {point['grid_id']}",
        f"Koordinat: {point['latitude']:.4f}, {point['longitude']:.4f}",
    ]
    return folium.Popup("<br>".join(lines), max_width=260)


def hotspot_layers(
    points: list[dict], risk: list[dict], *, show_heatmap: bool, show_markers: bool
) -> list[folium.FeatureGroup]:
    """Lapisan yang berubah tiap pembaruan; peta dasarnya tetap, jadi zoom tidak ter-reset.

    ``points`` harus punya koordinat; ``risk`` kosong berarti zona tidak digambar.
    """
    zones = folium.FeatureGroup(name="Zona kerawanan")
    for cell in risk:
        color = RISK_COLORS[cell["tingkat_rawan"]]
        folium.Rectangle(
            _bounds(cell), color=color, weight=1, fill=True, fill_opacity=0.18,
            tooltip=(
                f"Grid {cell['grid_id']}: kerawanan {cell['tingkat_rawan'].replace('_', ' ')}"
                f" ({cell['hotspot_count']:,} deteksi, {cell['active_years']} tahun)"
            ),
        ).add_to(zones)
    fires = folium.FeatureGroup(name="Titik api")
    if show_heatmap and points:
        HeatMap(
            [[p["latitude"], p["longitude"], min(p["frp"] / HEAT_FULL_FRP, 1.0)] for p in points],
            radius=14, blur=12, min_opacity=0.35, gradient=HEAT_GRADIENT,
        ).add_to(fires)
    if show_markers and points:
        cluster = MarkerCluster().add_to(fires)
        for point in points:
            critical = point["is_critical"]
            color = CRITICAL_COLOR if critical else NORMAL_COLOR
            # Titik darurat tidak digabung ke cluster supaya selalu terlihat.
            folium.CircleMarker(
                [point["latitude"], point["longitude"]],
                radius=7 if critical else 4, color="#ffffff" if critical else color,
                weight=2 if critical else 1, fill=True, fill_color=color, fill_opacity=0.9,
                popup=_popup(point),
            ).add_to(fires if critical else cluster)
    return [zones, fires]


def priority_layer(items: list[dict]) -> folium.FeatureGroup:
    layer = folium.FeatureGroup(name="Grid prioritas")
    for item in items:
        emergency = item["alert_level"] != "SIAGA"
        color = CRITICAL_COLOR if emergency else NORMAL_COLOR
        label = (
            f"#{item['priority_rank']} {item['provinsi']} (grid {item['grid_id']}): "
            f"{item['alert_level']}, skor {item['score']:.3f}"
        )
        folium.Rectangle(
            _bounds(item), color=color, weight=2, fill=True, fill_opacity=0.25, tooltip=label,
        ).add_to(layer)
        folium.Marker(
            [item["lat_min"] + 0.5, item["lon_min"] + 0.5], tooltip=label,
            # Peringkat lebih tinggi digambar di atas saat penanda bertumpuk.
            z_index_offset=-1000 * item["priority_rank"],
            icon=folium.DivIcon(
                icon_size=(24, 24), icon_anchor=(12, 12),
                html=(
                    f'<div style="width:24px;height:24px;border-radius:12px;background:{color};'
                    'color:#fff;font:600 12px/24px system-ui;text-align:center">'
                    f"{item['priority_rank']}</div>"
                ),
            ),
        ).add_to(layer)
    return layer
