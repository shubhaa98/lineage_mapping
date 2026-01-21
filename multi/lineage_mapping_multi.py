#!/usr/bin/env python3
"""
Lineage Mapping Script (Schema-Agnostic, Scalable)

- Reads ETL script (PySpark/SQL).
- Extracts STRICT JSON lineage via OpenAI.
- Ensures ALL physical tables + derived layers (base_layer, union_layer,
  nested_layer, df_final, CTEs, etc.) are included in "tables" so UI can
  render them as nodes.
"""

import os
import json
import argparse
import re
from collections import defaultdict
from pathlib import Path
from openai import OpenAI

MODEL = os.getenv("MODEL", "gpt-4o-mini")
API_KEY = os.getenv("OPENAI_API_KEY")

assert API_KEY, " Please set OPENAI_API_KEY in your environment"
client = OpenAI(api_key=API_KEY)


def clean_json_output(text: str) -> str:
    """Remove Markdown fences (```json ... ```) if present."""
    cleaned = re.sub(r"^```(?:json)?", "", text.strip(), flags=re.IGNORECASE | re.MULTILINE)
    cleaned = re.sub(r"```$", "", cleaned.strip(), flags=re.MULTILINE)
    return cleaned.strip()


def validate_schema(obj: dict):
    """Validate against the JSON contract (including column descriptions)."""

    # Top-level keys
    if not isinstance(obj, dict):
        raise ValueError("Top-level JSON must be an object/dict")

    if "tables" not in obj or "lineage" not in obj:
        raise ValueError("Missing 'tables' or 'lineage'")

    if not isinstance(obj["tables"], list):
        raise ValueError("'tables' must be a list")

    if not isinstance(obj["lineage"], list):
        raise ValueError("'lineage' must be a list")

    # Validate tables + columns
    for t in obj["tables"]:
        if not isinstance(t, dict):
            raise ValueError(f"Each table entry must be an object: {t}")

        if "table" not in t or not isinstance(t["table"], str) or not t["table"].strip():
            raise ValueError(f"Invalid table name: {t}")

        if "columns" not in t or not isinstance(t["columns"], list):
            raise ValueError(f"Missing/invalid columns list in table: {t}")

        for c in t["columns"]:
            if not isinstance(c, dict):
                raise ValueError(f"Each column entry must be an object: {c}")

            # Required: name
            if "name" not in c or not isinstance(c["name"], str) or not c["name"].strip():
                raise ValueError(f"Invalid column name: {c}")

            # Required: description (new)
            if "description" not in c or not isinstance(c["description"], str):
                raise ValueError(f"Missing/invalid column description: {c}")

            # Optional: pk (if present, must be bool)
            if "pk" in c and not isinstance(c["pk"], bool):
                raise ValueError(f"Invalid pk (must be boolean) in column: {c}")

            # Optional: fk (if present, must be str or None)
            if "fk" in c and c["fk"] is not None and not isinstance(c["fk"], str):
                raise ValueError(f"Invalid fk (must be string or null) in column: {c}")

    # Validate lineage mappings
    for l in obj["lineage"]:
        if not isinstance(l, dict):
            raise ValueError(f"Each lineage entry must be an object: {l}")

        if "target" not in l or "sources" not in l:
            raise ValueError(f"Invalid lineage (missing target/sources): {l}")

        if not isinstance(l["target"], dict):
            raise ValueError(f"Invalid target (must be an object): {l}")

        if "table" not in l["target"] or "column" not in l["target"]:
            raise ValueError(f"Invalid target (missing table/column): {l}")

        if not isinstance(l["target"]["table"], str) or not isinstance(l["target"]["column"], str):
            raise ValueError(f"Invalid target types (table/column must be strings): {l}")

        if not isinstance(l["sources"], list) or len(l["sources"]) == 0:
            raise ValueError(f"Invalid sources (must be a non-empty list): {l}")

        for s in l["sources"]:
            if not isinstance(s, dict):
                raise ValueError(f"Each source must be an object: {s}")

            if "table" not in s or "column" not in s:
                raise ValueError(f"Invalid source (missing table/column): {s}")

            if not isinstance(s["table"], str) or not isinstance(s["column"], str):
                raise ValueError(f"Invalid source types (table/column must be strings): {s}")




def extract_lineage_from_script(script_path: str) -> dict:
    """Send ETL script to OpenAI and return validated lineage JSON."""
    with open(script_path, "r", encoding="utf-8") as f:
        src = f.read()

    prompt = """
You are a data lineage extractor.

Analyze the following ETL (PySpark/SQL). Output COMPLETE lineage in STRICT JSON.

 RULES:
1. JSON only. No explanations, no markdown fences.
2. Each table object:
   - "table": include ALL physical tables (from SQL) AND all derived/virtual layers
   - "columns": list of { "name": <col>, "description": "<desc>", "pk": true/false (if known), "fk": "<table.col>" or null }.
   - For derived layers, infer the column list from all lineage targets for that table.
3. Lineage list:
   - "target": { "table": "<table>", "column": "<col>" }
   - "sources": [ { "table": "<table>", "column": "<col>" }, … ]
   - Always include ALL columns used in an expression (e.g. if x and y columns are used to calculate z column then x and y will be sources for z).
   - Preserve EVERY hop (don’t skip intermediate layers).
4. Unions:
   - If a column in a target table comes from a UNION/UNION ALL, list ALL source tables and columns, not just one.
5. Joins:
   - If a target column is selected from one side of a JOIN, include the full source reference.
   - If computed from multiple join keys, include all join columns.
6. No placeholders like "None" or "unknown".
7. Do NOT compress or summarize. Output all tables 
8. Column descriptions:
   - Must be a short, single sentence (max 20 words).
   - Should explain business meaning, not SQL logic.
   - If the column is derived, describe what it represents (not how).


Return JSON in this exact format:
{
  "tables": [
    {
      "table": "<db.table or derived_layer>",
      "columns": [
        { "name": "<col>",
          "description": "<one-sentence business meaning of the column inferred from name + ETL usage>",
          "pk": true/false, 
          "fk": "<table.col>" (or null) }
      ]
    }
  ],
  "lineage": [
    {
      "target": { "table": "<table>", "column": "<col>" },
      "sources": [
        { "table": "<table>", "column": "<col>" }
      ]
    }
  ]
}
"""

    response = client.chat.completions.create(
        model=MODEL,
        messages=[
            {"role": "system", "content": "You are a JSON-only data lineage extractor."},
            {"role": "user", "content": prompt},
            {"role": "user", "content": src}
        ],
        temperature=0,
    )

    raw = response.choices[0].message.content.strip()
    raw_cleaned = clean_json_output(raw)

    try:
        lineage = json.loads(raw_cleaned)
        validate_schema(lineage)
    except Exception as e:
        raise ValueError(f" OpenAI returned invalid JSON:\n{raw}") from e

    return lineage




def merge_lineage_jsons(lineages: list[dict]) -> dict:
    """Merge multiple lineage JSON objects into a single lineage JSON object.

    Strategy:
    - tables: union by table name; columns union by name (pk True wins; keep first fk; prefer longer description)
    - lineage: union sources for same (target.table, target.column)
    """
    tables_map: dict[str, dict] = {}  # table -> {"table": str, "columns": {col: col_obj}}
    for lj in lineages:
        for t in lj.get("tables", []):
            tname = t["table"]
            if tname not in tables_map:
                tables_map[tname] = {"table": tname, "columns": {}}

            for c in t.get("columns", []):
                cname = c["name"]
                existing = tables_map[tname]["columns"].get(cname)
                if existing is None:
                    tables_map[tname]["columns"][cname] = dict(c)
                    continue

                # pk: True wins
                if c.get("pk") is True:
                    existing["pk"] = True

                # fk: keep first non-null if missing
                if (existing.get("fk") is None or existing.get("fk") == "") and c.get("fk"):
                    existing["fk"] = c["fk"]

                # description: keep first non-empty; prefer longer if both exist
                new_desc = (c.get("description") or "").strip()
                old_desc = (existing.get("description") or "").strip()
                if new_desc and (not old_desc or len(new_desc) > len(old_desc)):
                    existing["description"] = new_desc

    merged_tables = []
    for tname, tdata in tables_map.items():
        cols = list(tdata["columns"].values())
        cols.sort(key=lambda x: x.get("name", ""))
        merged_tables.append({"table": tname, "columns": cols})
    merged_tables.sort(key=lambda x: x["table"])

    edge_map = defaultdict(set)  # (t_table, t_col) -> set[(s_table, s_col)]
    for lj in lineages:
        for e in lj.get("lineage", []):
            tgt = e["target"]
            key = (tgt["table"], tgt["column"])
            for s in e.get("sources", []):
                edge_map[key].add((s["table"], s["column"]))

    merged_edges = []
    for (tt, tc), srcs in edge_map.items():
        merged_edges.append({
            "target": {"table": tt, "column": tc},
            "sources": [{"table": st, "column": sc} for (st, sc) in sorted(srcs)]
        })
    merged_edges.sort(key=lambda x: (x["target"]["table"], x["target"]["column"]))

    return {"tables": merged_tables, "lineage": merged_edges}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract lineage from one or more ETL scripts")
    parser.add_argument("--scripts", nargs="+", required=True, help="Paths to ETL scripts (SQL/PySpark)")
    parser.add_argument("--out", default="split_etl_lineage.json", help="Output JSON file (combined lineage)")
    parser.add_argument("--per-script-outdir", default=None, help="Optional directory to write per-script lineage JSONs")

    args = parser.parse_args()

    lineages = []
    for sp in args.scripts:
        lineage = extract_lineage_from_script(sp)
        lineages.append(lineage)

        if args.per_script_outdir:
            outdir = Path(args.per_script_outdir)
            outdir.mkdir(parents=True, exist_ok=True)
            out_path = outdir / (Path(sp).stem + ".json")
            out_path.write_text(json.dumps(lineage, indent=2), encoding="utf-8")

    combined = merge_lineage_jsons(lineages)
    validate_schema(combined)

    out_path = Path(args.out)
    if out_path.parent and str(out_path.parent) not in (".", ""):
        out_path.parent.mkdir(parents=True, exist_ok=True)

    out_path.write_text(json.dumps(combined, indent=2), encoding="utf-8")
    print(f"✅ Combined lineage JSON written to {out_path}")
