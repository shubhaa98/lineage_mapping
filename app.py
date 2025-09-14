#!/usr/bin/env python3
import json
import dash
import dash_cytoscape as cyto
import dash_bootstrap_components as dbc
from dash import html, Input, Output

cyto.load_extra_layouts()

# ---------- Load lineage JSON ----------
with open("lineage.json") as f:
    lineage = json.load(f)

tables = lineage["tables"]
edges = lineage["lineage"]

# ---------- Helpers ----------
def get_table_name(col_id: str) -> str:
    if "." not in col_id:
        return "__virtual__"
    return ".".join(col_id.split(".")[:-1])

def build_table_edges():
    t_edges = set()
    for link in edges:
        tgt_tbl = get_table_name(link["target"])
        for src in link["sources"]:
            src_tbl = get_table_name(src)
            if src_tbl and tgt_tbl and src_tbl != tgt_tbl:
                t_edges.add((src_tbl, tgt_tbl))
    return t_edges

def assign_layers_reverse():
    t_edges = build_table_edges()
    consumers = {d for (_, d) in t_edges}
    producers = {s for (s, _) in t_edges}
    finals = consumers - producers
    if not finals:
        finals = consumers

    layer_map = {}
    frontier = [(t, 0) for t in finals]
    visited = set()

    while frontier:
        t, lvl = frontier.pop(0)
        if t in visited:
            continue
        visited.add(t)
        layer_map[t] = max(layer_map.get(t, lvl), lvl)
        for s, d in t_edges:
            if d == t:
                frontier.append((s, lvl + 1))

    maxL = max(layer_map.values()) if layer_map else 0
    layer_map = {t: maxL - l for t, l in layer_map.items()}
    return layer_map, t_edges

# ---------- Column builders ----------
def get_columns_for_table(table_name):
    """Get columns for real or synthetic tables."""
    # Real table
    for t in tables:
        if t["name"] == table_name:
            return [c["name"] for c in t["columns"]]

    # Synthetic table: infer from lineage targets
    colnames = []
    for link in edges:
        tgt_tbl = get_table_name(link["target"])
        if tgt_tbl == table_name:
            colnames.append(link["target"].split(".")[-1])
    return sorted(set(colnames))

def build_columns_for_table(table_name):
    colnames = get_columns_for_table(table_name)
    return [{
        "data": {
            "id": f"{table_name}.{c}",
            "label": c,
            "parent": table_name
        },
        "classes": "column"
    } for c in colnames]

def build_lineage_for_column(col_id):
    sub_nodes, sub_edges = {}, []
    tgt = col_id
    for link in edges:
        if link["target"] == tgt:
            for src in link["sources"]:
                sub_edges.append({"data": {"source": src, "target": tgt}})
                sub_nodes[src] = src
    return sub_nodes, sub_edges

# ---------- Build base elements ----------
def build_table_only_elements():
    layer_map, t_edges = assign_layers_reverse()
    layers = sorted(set(layer_map.values())) if layer_map else [0]

    elements = []
    known_tables = {t["name"] for t in tables}

    # lanes
    for L in layers:
        title_id = f"LANE_TITLE_{L}"
        anchor_id = f"LANE_{L}"
        elements.append({"data": {"id": title_id, "label": f"Layer {L}"}, "classes": "lane-title"})
        elements.append({"data": {"id": anchor_id, "label": ""}, "classes": "invisible"})
        if L < max(layers):
            elements.append({"data": {"source": anchor_id, "target": f"LANE_{L+1}"}, "classes": "invisible"})

    # real tables
    for t in tables:
        tname = t["name"]
        L = layer_map.get(tname, max(layers))
        elements.append({"data": {"id": tname, "label": tname}, "classes": "table"})
        lane_id = f"LANE_{L}"
        elements.append({"data": {"source": lane_id, "target": tname}, "classes": "invisible"})

    # referenced tables
    referenced = {get_table_name(link["target"]) for link in edges}
    for link in edges:
        for src in link["sources"]:
            referenced.add(get_table_name(src))

    for t in referenced:
        if t not in known_tables:
            elements.append({"data": {"id": t, "label": t}, "classes": "table"})
            elements.append({"data": {"source": "LANE_0", "target": t}, "classes": "invisible"})

    # edges
    for s, d in t_edges:
        elements.append({"data": {"source": s, "target": d}})
    return elements

BASE_ELEMENTS = build_table_only_elements()

# ---------- Dash app ----------
app = dash.Dash(__name__, external_stylesheets=[dbc.themes.BOOTSTRAP])

stylesheet = [
    {"selector": ".table", "style": {
        "shape": "round-rectangle", "background-color": "#f5f5f5",
        "border-color": "#999", "border-width": 2,
        "label": "data(label)", "text-valign": "top", "text-halign": "center",
        "padding": "20px", "font-size": "14px", "font-weight": "600", "width": "200px", "height": "100px"
    }},
    {"selector": ".column", "style": {
        "shape": "round-rectangle", "background-color": "#d9edf7",
        "border-color": "#31708f", "border-width": 1,
        "label": "data(label)", "font-size": "11px",
        "text-valign": "center", "text-halign": "center",
        "width": "120px", "height": "25px"
    }},
    {"selector": "edge", "style": {
        "line-color": "#666", "curve-style": "bezier",
        "target-arrow-shape": "triangle", "target-arrow-color": "#666"
    }},
    {"selector": ".lane-title", "style": {
        "shape": "round-rectangle", "background-opacity": 0, "border-opacity": 0,
        "label": "data(label)", "font-size": "16px", "font-weight": "700",
        "text-valign": "top", "text-halign": "center"
    }},
    {"selector": ".invisible", "style": {"visibility": "hidden", "width": 1, "height": 1}}
]

app.layout = dbc.Container([
    dbc.Row([
        dbc.Col(dbc.Button("Reset View", id="reset-btn", color="secondary", className="mb-2"), width="auto"),
        dbc.Col(html.Div("Reverse-layer lineage: finals right, dependencies cascade left.",
                         style={"padding":"6px","opacity":0.75}), align="center")
    ], className="mt-2"),
    dbc.Row([
        cyto.Cytoscape(
            id="cy",
            layout={"name": "dagre", "rankDir": "LR", "nodeSep": 100, "rankSep": 200, "padding": 50},
            style={"width": "100%", "height": "820px"},
            elements=BASE_ELEMENTS,
            stylesheet=stylesheet
        )
    ])
], fluid=True)

# ---------- Callbacks ----------
@app.callback(
    [Output("cy", "elements", allow_duplicate=True),
     Output("cy", "layout", allow_duplicate=True)],
    [Input("cy", "tapNodeData"), Input("reset-btn", "n_clicks")],
    prevent_initial_call=True
)
def on_click(node, reset_clicks):
    base_layout = {"name": "dagre", "rankDir": "LR", "nodeSep": 100, "rankSep": 200, "padding": 50}
    ctx = dash.callback_context
    if not ctx.triggered:
        return dash.no_update, dash.no_update
    trigger = ctx.triggered[0]["prop_id"].split(".")[0]

    if trigger == "reset-btn":
        return BASE_ELEMENTS, base_layout

    if not node:
        return dash.no_update, dash.no_update

    node_id = node["id"]

    # Table click -> expand columns in place
    if node_id in [t["name"] for t in tables] or node_id not in [c["id"] for c in BASE_ELEMENTS]:
        return BASE_ELEMENTS + build_columns_for_table(node_id), base_layout

    # Column click -> show lineage for that column only
    if "." in node_id:
        sub_nodes, sub_edges = build_lineage_for_column(node_id)
        elements = BASE_ELEMENTS + [{"data": {"id": node_id, "label": node_id.split('.')[-1], "parent": get_table_name(node_id)}, "classes":"column"}]
        for sn in sub_nodes.values():
            elements.append({"data": {"id": sn, "label": sn.split('.')[-1], "parent": get_table_name(sn)}, "classes":"column"})
        elements += sub_edges
        return elements, base_layout

    return dash.no_update, dash.no_update

# ---------- Run ----------
if __name__ == "__main__":
    app.run(debug=True, port=8050)
