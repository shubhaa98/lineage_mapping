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
from openai import OpenAI

MODEL = os.getenv("MODEL", "gpt-4o-mini")
API_KEY = os.getenv("OPENAI_API_KEY")

assert API_KEY, "❌ Please set OPENAI_API_KEY in your environment"
client = OpenAI(api_key=API_KEY)


def clean_json_output(text: str) -> str:
    """Remove Markdown fences (```json ... ```) if present."""
    cleaned = re.sub(r"^```(?:json)?", "", text.strip(), flags=re.IGNORECASE | re.MULTILINE)
    cleaned = re.sub(r"```$", "", cleaned.strip(), flags=re.MULTILINE)
    return cleaned.strip()


def validate_schema(obj: dict):
    """Validate against the JSON contract."""
    if "tables" not in obj or "lineage" not in obj:
        raise ValueError("Missing 'tables' or 'lineage'")
    for t in obj["tables"]:
        if "table" not in t or not isinstance(t["table"], str):
            raise ValueError(f"Invalid table: {t}")
        if "columns" not in t:
            raise ValueError(f"Missing columns in table: {t}")
    for l in obj["lineage"]:
        if "target" not in l or "sources" not in l:
            raise ValueError(f"Invalid lineage: {l}")
        if "table" not in l["target"] or "column" not in l["target"]:
            raise ValueError(f"Invalid target: {l}")
        for s in l["sources"]:
            if "table" not in s or "column" not in s:
                raise ValueError(f"Invalid source: {s}")


def extract_lineage_from_script(script_path: str) -> dict:
    """Send ETL script to OpenAI and return validated lineage JSON."""
    with open(script_path, "r", encoding="utf-8") as f:
        src = f.read()

    prompt = """
You are a data lineage extractor.

Analyze the following ETL (PySpark/SQL). Output COMPLETE lineage in STRICT JSON.

⚠️ RULES:
1. JSON only. No explanations, no markdown fences.
2. Each table object:
   - "table": include ALL physical tables (from SQL) AND all derived/virtual layers
     (base_layer, union_layer, nested_layer, final tables, CTEs, etc.)
   - "columns": list of { "name": <col>, "pk": true/false (if known), "fk": "<table.col>" or null }.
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

Return JSON in this exact format:
{
  "tables": [
    {
      "table": "<db.table or derived_layer>",
      "columns": [
        { "name": "<col>", "pk": true/false, "fk": "<table.col>" (or null) }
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
        raise ValueError(f"❌ OpenAI returned invalid JSON:\n{raw}") from e

    return lineage


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract lineage from ETL script")
    parser.add_argument("--script", required=True, help="Path to ETL script (SQL/PySpark)")
    parser.add_argument("--out", default="lineage-ui/lineage-ui/public/lineage.json", help="Output JSON file")

    args = parser.parse_args()

    lineage = extract_lineage_from_script(args.script)

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(lineage, f, indent=2)

    print(f"✅ Lineage JSON written to {args.out}")
