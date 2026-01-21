#!/usr/bin/env python3
"""
Lineage Mapping Script (Schema-Agnostic, Scalable) - Chunked + Cached + SQL-only

What this improves vs your current version:
- Extract only spark.sql(...) blocks (reduces tokens dramatically)
- Chunk large SQL into smaller pieces
- Cache LLM outputs per-chunk to skip repeated calls
- Merge all chunk-level lineage JSON deterministically

Usage:
  python lineage_mapping_multi_chunked_cached.py --scripts a.py b.py --out combined.json
  python lineage_mapping_multi_chunked_cached.py --scripts a.py b.py --out combined.json --per-script-outdir per_script
  python lineage_mapping_multi_chunked_cached.py --scripts a.py b.py --out combined.json --cache-dir .lineage_cache
"""

import os
import json
import argparse
import re
import sys
import hashlib
from collections import defaultdict
from pathlib import Path
from typing import Optional
from openai import OpenAI


# -----------------------------
# Config
# -----------------------------
MODEL = os.getenv("MODEL", "gpt-4o-mini")
API_KEY = os.getenv("OPENAI_API_KEY")

assert API_KEY, "Please set OPENAI_API_KEY in your environment"
client = OpenAI(api_key=API_KEY)

# Bump this string when you change prompt/schema so cache invalidates automatically
PROMPT_VERSION = "v1_sql_only_chunked_cached"

# Default chunk size (characters). 10k-15k is a good starting point.
DEFAULT_MAX_CHARS = 12000


# -----------------------------
# Windows-safe output
# -----------------------------
def _configure_console_utf8():
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


def _safe_print(msg: str):
    try:
        print(msg)
    except UnicodeEncodeError:
        print(msg.encode("ascii", "replace").decode("ascii"))


_configure_console_utf8()


# -----------------------------
# Helpers: cleaning + validation
# -----------------------------
def clean_json_output(text: str) -> str:
    """Remove Markdown fences (```json ... ```) if present."""
    cleaned = re.sub(r"^```(?:json)?", "", text.strip(), flags=re.IGNORECASE | re.MULTILINE)
    cleaned = re.sub(r"```$", "", cleaned.strip(), flags=re.MULTILINE)
    return cleaned.strip()


def validate_schema(obj: dict):
    """Validate against the JSON contract (including column descriptions)."""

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

            # Required: description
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


# -----------------------------
# SQL-only extraction
# -----------------------------
def extract_sql_only(src: str) -> str:

    pieces = []

    # Temp views (helps preserve derived layer names)
    for m in re.finditer(r"\.\s*createOrReplaceTempView\s*\(\s*['\"]([^'\"]+)['\"]\s*\)", src):
        pieces.append(f"-- TEMP_VIEW: {m.group(1)}")

    for m in re.finditer(r"\.\s*createTempView\s*\(\s*['\"]([^'\"]+)['\"]\s*\)", src):
        pieces.append(f"-- TEMP_VIEW: {m.group(1)}")

    # spark.sql("""...""") blocks
    pattern = r"spark\.sql\s*\(\s*(?:f)?([\"']{3})([\s\S]*?)\1\s*\)"
    for m in re.finditer(pattern, src):
        sql_text = (m.group(2) or "").strip()
        if sql_text:
            pieces.append(sql_text)

    # If no spark.sql blocks found, fall back to original (better than empty)
    if not pieces:
        return src

    return "\n\n-- === SQL_BLOCK ===\n\n".join(pieces)


def chunk_sql(sql_text: str, max_chars: int) -> list[str]:
    """
    Chunk SQL into smaller sections:
    - split by SQL_BLOCK separators
    - further split large blocks by semicolon boundaries
    """
    blocks = [b.strip() for b in sql_text.split("-- === SQL_BLOCK ===") if b.strip()]
    chunks = []
    buf = ""

    def flush():
        nonlocal buf
        if buf.strip():
            chunks.append(buf.strip())
        buf = ""

    for block in blocks:
        # break a large block into statements
        parts = [p.strip() for p in re.split(r";\s*\n", block) if p.strip()]
        for part in parts:
            stmt = part if part.endswith(";") else part + ";"
            if len(buf) + len(stmt) + 2 > max_chars:
                flush()
            buf += stmt + "\n\n"

    flush()
    return chunks


# -----------------------------
# Cache
# -----------------------------
def cache_key(model: str, prompt_version: str, chunk_text: str) -> str:
    h = hashlib.sha256()
    h.update((model + "|" + prompt_version + "|").encode("utf-8"))
    h.update(chunk_text.encode("utf-8"))
    return h.hexdigest()


def cache_read(cache_dir: Path, key: str) -> Optional[dict]:
    p = cache_dir / f"{key}.json"
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return None


def cache_write(cache_dir: Path, key: str, obj: dict):
    cache_dir.mkdir(parents=True, exist_ok=True)
    p = cache_dir / f"{key}.json"
    p.write_text(json.dumps(obj, indent=2), encoding="utf-8")


def light_context(lineages: list[dict], max_tables: int = 40) -> str:
    """
    Keep context minimal (avoid feeding huge previous JSON).
    Helps consistency across chunks without ballooning tokens.
    """
    seen = set()
    ordered = []
    for lj in lineages:
        for t in lj.get("tables", []):
            name = t.get("table")
            if name and name not in seen:
                seen.add(name)
                ordered.append(name)
                if len(ordered) >= max_tables:
                    break
        if len(ordered) >= max_tables:
            break

    if not ordered:
        return "None yet."
    return "Tables/layers already seen: " + ", ".join(ordered)


# -----------------------------
# LLM extraction: chunk-level
# -----------------------------
def extract_lineage_from_chunk(chunk_text: str, context_hint: str = "") -> dict:
    """
    Ask LLM for lineage for THIS CHUNK ONLY.
    """
    prompt= r"""
    You are a data lineage extractor.

    Analyze the following ETL SQL chunk. Output COMPLETE lineage for THIS CHUNK ONLY in STRICT JSON.

    Context from earlier chunks (consistency only):
    {context_hint}

    RULES:
    1. JSON only. No explanations, no markdown fences.
    2. Each table object:
    include derived/virtual layers that are persisted or reused across blocks. Do NOT include CTEs or subquery aliases as tables.
    - Any identifier defined inside the same SQL block using:
    (a) WITH <name> AS (...)  [CTE], or
    (b) FROM (SELECT ...) <alias> / JOIN (SELECT ...) <alias>  [subquery alias] is NOT a table node.
    - "table": include 
    - "columns": list of {{ "name": <col>, "description": "<desc>", "pk": true/false (if known), "fk": "<table.col>" or null }}.
    - For derived layers, infer the column list from all lineage targets for that table.
    3. CTE HANDLING RULE (VERY IMPORTANT):
    - Any name defined in a WITH clause (CTE) is NOT a physical table.
    - Do NOT include CTEs as entries in the "tables" list.
    - Do NOT use CTE names as source or target table names in lineage.
    - Instead, inline the CTE logic and map lineage directly from the
    underlying physical tables referenced inside the CTE.
    - Only create a table node if it represents:
    (a) a physical table referenced with a database/schema prefix, or
    (b) a derived table that is explicitly persisted using saveAsTable,
        insertInto, or equivalent write operations.
    4. Lineage list:
    - "target": {{ "table": "<table>", "column": "<col>" }}
    - "sources": [ {{ "table": "<table>", "column": "<col>" }} ]
    - Always include ALL columns used in an expression.
    - Preserve EVERY hop (don’t skip intermediate layers).
    5. Unions:
    - If a column in a target table comes from a UNION/UNION ALL, list ALL source tables and columns.
    6. Joins:
    - If computed from multiple join keys, include all join columns.
    7. No placeholders like "None" or "unknown".
    8. Do NOT compress or summarize. Output all tables.
    9. Column descriptions:
    - Must be a short, single sentence (max 20 words).
    - Should explain business meaning, not SQL logic.
    - If the column is derived, describe what it represents (not how).

    Return JSON in this exact format:
    {{
    "tables": [
        {{
        "table": "<db.table or derived_layer>",
        "columns": [
            {{ "name": "<col>", "description": "<one-sentence business meaning>", "pk": false, "fk": null }}
        ]
        }}
    ],
    "lineage": [
        {{
        "target": {{ "table": "<table>", "column": "<col>" }},
        "sources": [
            {{ "table": "<table>", "column": "<col>" }}
        ]
        }}
    ]
    }}

    SQL CHUNK:
    {chunk_text}
    """

    prompt = prompt.format(
        context_hint=context_hint or "None",
        chunk_text=chunk_text
    ).strip()


    response = client.chat.completions.create(
        model=MODEL,
        messages=[
            {"role": "system", "content": "You are a JSON-only data lineage extractor."},
            {"role": "user", "content": prompt},
        ],
        temperature=0,
    )

    raw = (response.choices[0].message.content or "").strip()
    raw_cleaned = clean_json_output(raw)

    try:
        lineage = json.loads(raw_cleaned)
        validate_schema(lineage)
    except Exception as e:
        raise ValueError(f"OpenAI returned invalid JSON for chunk. Error: {e}\nRaw:\n{raw}") from e

    return lineage


def extract_lineage_from_script_chunked_cached(script_path: str, cache_dir: Path, max_chars: int) -> dict:
    """
    Read script, extract SQL-only view, chunk it, cache each chunk result, merge.
    """
    src = Path(script_path).read_text(encoding="utf-8")
    sql_only = extract_sql_only(src)
    chunks = chunk_sql(sql_only, max_chars=max_chars)

    partials: list[dict] = []
    for idx, ch in enumerate(chunks, start=1):
        key = cache_key(MODEL, PROMPT_VERSION, ch)
        cached = cache_read(cache_dir, key)

        if cached is not None:
            _safe_print(f"[CACHE HIT] {Path(script_path).name} chunk {idx}/{len(chunks)}")
            partial = cached
        else:
            _safe_print(f"[LLM CALL]  {Path(script_path).name} chunk {idx}/{len(chunks)}")
            ctx = light_context(partials)
            partial = extract_lineage_from_chunk(ch, context_hint=ctx)
            cache_write(cache_dir, key, partial)

        partials.append(partial)

    combined = merge_lineage_jsons(partials)
    validate_schema(combined)
    return combined


# -----------------------------
# Merge logic (same strategy you used)
# -----------------------------
def merge_lineage_jsons(lineages: list[dict]) -> dict:
    """
    Merge multiple lineage JSON objects into a single lineage JSON object.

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
        merged_edges.append(
            {
                "target": {"table": tt, "column": tc},
                "sources": [{"table": st, "column": sc} for (st, sc) in sorted(srcs)],
            }
        )
    merged_edges.sort(key=lambda x: (x["target"]["table"], x["target"]["column"]))

    return {"tables": merged_tables, "lineage": merged_edges}


# -----------------------------
# Main
# -----------------------------
def main():
    parser = argparse.ArgumentParser(description="Extract lineage from one or more ETL scripts (chunked + cached + SQL-only)")
    parser.add_argument("--scripts", nargs="+", required=True, help="Paths to ETL scripts (SQL/PySpark)")
    parser.add_argument("--out", default="split_etl_lineage.json", help="Output JSON file (combined lineage)")
    parser.add_argument("--per-script-outdir", default=None, help="Optional directory to write per-script lineage JSONs")
    parser.add_argument("--cache-dir", default=".lineage_cache", help="Cache directory for chunk outputs")
    parser.add_argument("--max-chars", type=int, default=DEFAULT_MAX_CHARS, help="Approx max characters per chunk")

    args = parser.parse_args()

    cache_dir = Path(args.cache_dir)

    all_script_lineages = []
    for sp in args.scripts:
        spath = Path(sp)
        if not spath.exists():
            raise FileNotFoundError(f"Script not found: {sp}")

        # Separate cache per script name (keeps cache tidy)
        per_script_cache = cache_dir / spath.stem

        _safe_print(f"\n[RUN] Extracting lineage for: {spath.name}")
        lineage = extract_lineage_from_script_chunked_cached(
            script_path=str(spath),
            cache_dir=per_script_cache,
            max_chars=args.max_chars,
        )

        all_script_lineages.append(lineage)

        if args.per_script_outdir:
            outdir = Path(args.per_script_outdir)
            outdir.mkdir(parents=True, exist_ok=True)
            out_path = outdir / (spath.stem + ".json")
            out_path.write_text(json.dumps(lineage, indent=2), encoding="utf-8")
            _safe_print(f"[OK] Wrote per-script lineage: {out_path}")

    combined = merge_lineage_jsons(all_script_lineages)
    validate_schema(combined)

    out_path = Path(args.out)
    if out_path.parent and str(out_path.parent) not in (".", ""):
        out_path.parent.mkdir(parents=True, exist_ok=True)

    out_path.write_text(json.dumps(combined, indent=2), encoding="utf-8")
    _safe_print(f"[OK] Combined lineage JSON written to {out_path}")


if __name__ == "__main__":
    main()
