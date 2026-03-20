"""
Plotly Dash live dashboard.

Shows:
  - Real-time price feed per symbol (line chart)
  - Trade volume heatmap
  - Anomaly overlay (red markers on price chart)
  - Alert log table

Run:
    python dashboard/app.py
"""

import pandas as pd
import psycopg2
from dash import Dash, Input, Output, dash_table, dcc, html

import config


app = Dash(__name__, title="Trade Anomaly Monitor")


# ── Layout ─────────────────────────────────────────────────────────────────
app.layout = html.Div(
    style={"fontFamily": "Inter, sans-serif", "backgroundColor": "#0f0f0f", "color": "#eee", "padding": "20px"},
    children=[
        html.H2("📈 Real-Time Trade Anomaly Monitor", style={"color": "#00e5ff"}),

        html.Div([
            html.Label("Symbol", style={"marginRight": "10px"}),
            dcc.Dropdown(
                id="symbol-picker",
                options=[{"label": s, "value": s} for s in config.SYMBOLS],
                value=config.SYMBOLS[0],
                clearable=False,
                style={"width": "200px", "color": "#000"},
            ),
        ], style={"display": "flex", "alignItems": "center", "marginBottom": "20px"}),

        dcc.Graph(id="price-chart"),
        dcc.Graph(id="volume-chart"),

        html.H3("🚨 Recent Alerts", style={"color": "#ff5252", "marginTop": "30px"}),
        dash_table.DataTable(
            id="alert-table",
            style_table={"overflowX": "auto"},
            style_header={"backgroundColor": "#1e1e1e", "color": "#00e5ff", "fontWeight": "bold"},
            style_cell={"backgroundColor": "#121212", "color": "#eee", "border": "1px solid #333"},
            style_data_conditional=[
                {"if": {"filter_query": '{alert_reason} = "PRICE_SPIKE"'}, "color": "#ff5252"},
                {"if": {"filter_query": '{alert_reason} = "VOLUME_ANOMALY"'}, "color": "#ffab40"},
            ],
            page_size=15,
        ),

        dcc.Interval(id="refresh", interval=config.DASH_REFRESH_MS, n_intervals=0),
    ],
)


# ── DB helpers ─────────────────────────────────────────────────────────────
def get_conn():
    return psycopg2.connect(
        host=config.DB_HOST, port=config.DB_PORT,
        dbname=config.DB_NAME, user=config.DB_USER, password=config.DB_PASSWORD,
    )


def fetch_trades(symbol: str, limit: int = 300) -> pd.DataFrame:
    sql = """
        SELECT event_time, price, volume
        FROM trades
        WHERE symbol = %s
        ORDER BY event_time DESC
        LIMIT %s
    """
    with get_conn() as conn:
        return pd.read_sql(sql, conn, params=(symbol, limit))


def fetch_alerts(symbol: str, limit: int = 50) -> pd.DataFrame:
    sql = """
        SELECT alert_time, symbol, price, volume, alert_reason,
               ROUND(z_score_price::numeric, 2)  AS z_price,
               ROUND(z_score_volume::numeric, 2) AS z_volume
        FROM anomaly_alerts
        WHERE symbol = %s
        ORDER BY alert_time DESC
        LIMIT %s
    """
    with get_conn() as conn:
        return pd.read_sql(sql, conn, params=(symbol, limit))


# ── Callbacks ──────────────────────────────────────────────────────────────
@app.callback(
    Output("price-chart", "figure"),
    Output("volume-chart", "figure"),
    Output("alert-table", "data"),
    Output("alert-table", "columns"),
    Input("refresh", "n_intervals"),
    Input("symbol-picker", "value"),
)
def update_dashboard(_, symbol):
    trades = fetch_trades(symbol)
    alerts = fetch_alerts(symbol)

    trades = trades.sort_values("event_time")
    alerts_for_overlay = alerts[["alert_time", "price"]].rename(columns={"alert_time": "event_time"})

    # Price chart
    price_fig = {
        "data": [
            {"x": trades["event_time"], "y": trades["price"],
             "type": "scatter", "mode": "lines", "name": "Price",
             "line": {"color": "#00e5ff", "width": 1.5}},
            {"x": alerts_for_overlay["event_time"], "y": alerts_for_overlay["price"],
             "type": "scatter", "mode": "markers", "name": "Anomaly",
             "marker": {"color": "#ff5252", "size": 10, "symbol": "x"}},
        ],
        "layout": {
            "title": f"{symbol} Price Feed",
            "paper_bgcolor": "#121212", "plot_bgcolor": "#121212",
            "font": {"color": "#eee"}, "xaxis": {"gridcolor": "#333"},
            "yaxis": {"gridcolor": "#333"},
        },
    }

    # Volume bar chart
    vol_fig = {
        "data": [{
            "x": trades["event_time"], "y": trades["volume"],
            "type": "bar", "name": "Volume",
            "marker": {"color": "#7c4dff"},
        }],
        "layout": {
            "title": f"{symbol} Trade Volume",
            "paper_bgcolor": "#121212", "plot_bgcolor": "#121212",
            "font": {"color": "#eee"}, "xaxis": {"gridcolor": "#333"},
            "yaxis": {"gridcolor": "#333"},
        },
    }

    columns = [{"name": c, "id": c} for c in alerts.columns]
    return price_fig, vol_fig, alerts.to_dict("records"), columns


if __name__ == "__main__":
    app.run(host=config.DASH_HOST, port=config.DASH_PORT, debug=False)
