#!/usr/bin/env python3
"""
Lineage Mapping Multi-Script (Chunked + Cached) with:
1) SQL-only extraction from spark.sql
2) Captures the next write statement after each SQL block:
   - .saveAsTable("db.table") or .insertInto("db.table")
3) Method 1 Guardrail (WORKS):
   - Auto-detect CTE names + subquery aliases (e.g., txn_90d, baseline)
   - Tell the LLM they are NOT tables
   - Validate output and REJECT if any ephemeral name appears as a table node
   - Retry once with a stronger instruction if violated
4) Deterministic merge of partial lineage outputs

Run:
  python lineage_mapping_multi_chunked_cached.py --scripts a.py b.py --out combined.json
Optional:
  --per-script-outdir per_script
  --cache-dir .lineage_cache
  --max-chars 12000

If you updated the script and still see old behavior:
  - delete cache: rmdir /s /q .lineage_cache
  OR
  - change --cache-dir to a new folder name (quick test)
"""

import os
import json
import argparse
import re
import sys
import hashlib
from pathlib import Path
from typing import Optional, List, Dict, Any, Tuple, Set
from collections import defaultdict

from openai import OpenAI


# -----------------------------
# Config
# -----------------------------
MODEL = os.getenv("MODEL", "gpt-4o-mini")
API_KEY = os.getenv("OPENAI_API_KEY")

assert API_KEY, "Please set OPENAI_API_KEY in your environment"
client = OpenAI(api_key=API_KEY)

# Bump this to invalidate cache automatically when logic changes
PROMPT_VERSION = "v3_sql_only_write_line_cte_guard"

DEFAULT_MAX_CHARS = 12000


# -----------------------------
# Console safety (Windows)
# -----------------------------
def _configure_console_utf8():
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

_configure_console_utf8()

def _safe_print(s: str):
    try:
        print(s)
    except UnicodeEncodeError:
        print(s.encode("ascii", "replace").decode("ascii"))


# -----------------------------
# JSON cleaning + schema validation
# -----------------------------
def clean_json_output(text: str) -> str:
    cleaned = re.sub(r"^```(?:json)?", "", text.strip(), flags=re.IGNORECASE | re.MULTILINE)
    cleaned = re.sub(r"```$", "", cleaned.strip(), flags=re.MULTILINE)
    return cleaned.strip()


def validate_schema(obj: dict):
    """Validate JSON contract (includes column descriptions)."""
    if not isinstance(obj, dict):
        raise ValueError("Top-level JSON must be an object/dict")

    if "tables" not in obj or "lineage" not in obj:
        raise ValueError("Missing 'tables' or 'lineage'")

    if not isinstance(obj["tables"], list):
        raise ValueError("'tables' must be a list")
    if not isinstance(obj["lineage"], list):
        raise ValueError("'lineage' must be a list")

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

            if "name" not in c or not isinstance(c["name"], str) or not c["name"].strip():
                raise ValueError(f"Invalid column name: {c}")

            if "description" not in c or not isinstance(c["description"], str):
                raise ValueError(f"Missing/invalid column description: {c}")

            if "pk" in c and not isinstance(c["pk"], bool):
                raise ValueError(f"Invalid pk (must be boolean) in column: {c}")

            if "fk" in c and c["fk"] is not None and not isinstance(c["fk"], str):
                raise ValueError(f"Invalid fk (must be string or null) in column: {c}")

    for l in obj["lineage"]:
        if not isinstance(l, dict):
            raise ValueError(f"Each lineage entry must be an object: {l}")

        if "target" not in l or "sources" not in l:
            raise ValueError(f"Invalid lineage (missing target/sources): {l}")

        if not isinstance(l["target"], dict):
            raise ValueError(f"Invalid target (must be an object): {l}")

        if "table" not in l["target"] or "column" not in l["target"]:
            raise ValueError(f"Invalid target (missing table/column): {l}")

        if not isinstance(l["sources"], list) or len(l["sources"]) == 0:
            raise ValueError(f"Invalid sources (must be a non-empty list): {l}")

        for s in l["sources"]:
            if not isinstance(s, dict):
                raise ValueError(f"Each source must be an object: {s}")
            if "table" not in s or "column" not in s:
                raise ValueError(f"Invalid source (missing table/column): {s}")


# -----------------------------
# Method 1 Guardrail: extract ephemeral names + enforce NOT in output
# -----------------------------
# CTE names: WITH a AS (...), b AS (...) SELECT ...
CTE_BLOCK_RE = re.compile(r"(?is)\bwith\s+(?P<body>.+?)\bselect\b")
CTE_DEF_RE   = re.compile(r"(?is)(?:^|,)\s*([A-Za-z_][A-Za-z0-9_]*)\s+as\s*\(")

# Subquery aliases: FROM (SELECT ...) baseline / JOIN (SELECT ...) x
SUBQUERY_ALIAS_FROM_RE = re.compile(r"(?is)\bfrom\s*\(\s*select\b.*?\)\s*([A-Za-z_][A-Za-z0-9_]*)\b")
SUBQUERY_ALIAS_JOIN_RE = re.compile(r"(?is)\bjoin\s*\(\s*select\b.*?\)\s*([A-Za-z_][A-Za-z0-9_]*)\b")


def extract_ephemeral_names(sql: str) -> Set[str]:
    """CTEs + subquery aliases defined inside the same SQL block (NOT physical tables)."""
    names: Set[str] = set()

    m = CTE_BLOCK_RE.search(sql)
    if m:
        body = m.group("body")
        for n in CTE_DEF_RE.findall(body):
            if n and n.strip():
                names.add(n.strip())

    for n in SUBQUERY_ALIAS_FROM_RE.findall(sql):
        if n and n.strip():
            names.add(n.strip())

    for n in SUBQUERY_ALIAS_JOIN_RE.findall(sql):
        if n and n.strip():
            names.add(n.strip())

    return names


def validate_no_ephemeral_nodes(obj: dict, ephemeral: Set[str]):
    """Fail if any ephemeral name appears as a table node or as lineage table names."""
    if not ephemeral:
        return

    bad = set()

    for t in obj.get("tables", []):
        if t.get("table") in ephemeral:
            bad.add(t.get("table"))

    for e in obj.get("lineage", []):
        tgt_tbl = (e.get("target") or {}).get("table")
        if tgt_tbl in ephemeral:
            bad.add(tgt_tbl)
        for s in e.get("sources", []):
            st = s.get("table")
            if st in ephemeral:
                bad.add(st)

    if bad:
        raise ValueError(f"Invalid output: ephemeral identifiers used as tables: {sorted(bad)}")


# -----------------------------
# Extract spark.sql blocks + pair write line after each block
# -----------------------------
SQL_BLOCK_RE = re.compile(
    r"""spark\.sql\s*\(\s*(?:f)?(?P<q>["']{3})(?P<sql>.*?)(?P=q)\s*\)""",
    re.DOTALL
)

SAVE_AS_RE = re.compile(
    r"""(?is)\.\s*write(?:\s*\.\s*[A-Za-z_][A-Za-z0-9_]*\s*\([^)]*\))*\s*\.\s*saveAsTable\s*\(\s*["'](?P<table>[^"']+)["']\s*\)"""
)

INSERT_INTO_RE = re.compile(
    r"""(?is)\.\s*write(?:\s*\.\s*[A-Za-z_][A-Za-z0-9_]*\s*\([^)]*\))*\s*\.\s*insertInto\s*\(\s*["'](?P<table>[^"']+)["']\s*\)"""
)

TEMP_VIEW_RE = re.compile(r"""(?is)\.\s*createOrReplaceTempView\s*\(\s*["']([^"']+)["']\s*\)""")


def _compress_ws(s: str) -> str:
    return " ".join(s.split())


def extract_sql_blocks_with_write(src: str) -> List[Dict[str, Optional[str]]]:
    """
    Returns list of blocks in order:
      { sql: "...", write_line: "...", write_table: "db.table" or None }
    """
    blocks: List[Dict[str, Optional[str]]] = []

    # capture temp views as tiny hints for LLM consistency (not treated as physical tables)
    temp_views = TEMP_VIEW_RE.findall(src)
    temp_hint = ""
    if temp_views:
        temp_hint = "-- TEMP_VIEWS: " + ", ".join(sorted(set(temp_views))) + "\n\n"

    matches = list(SQL_BLOCK_RE.finditer(src))
    for m in matches:
        sql_text = (m.group("sql") or "").strip()
        if not sql_text:
            continue

        after = src[m.end():]
        sm = SAVE_AS_RE.search(after)
        im = INSERT_INTO_RE.search(after)

        chosen = None
        if sm and im:
            chosen = sm if sm.start() < im.start() else im
        elif sm:
            chosen = sm
        elif im:
            chosen = im

        write_line = None
        write_table = None
        if chosen:
            write_table = chosen.group("table")
            write_line = _compress_ws(chosen.group(0))

        blocks.append({
            "sql": (temp_hint + sql_text).strip(),
            "write_line": write_line,
            "write_table": write_table
        })

    return blocks


# -----------------------------
# Chunking (safe-ish)
# -----------------------------
def chunk_sql(sql_text: str, max_chars: int) -> List[str]:
    """
    Chunk by semicolon statement boundaries first.
    If no semicolons, chunk by size.
    """
    s = sql_text.strip()
    if not s:
        return []

    if len(s) <= max_chars:
        return [s]

    parts = [p.strip() for p in re.split(r";\s*\n", s) if p.strip()]
    if len(parts) <= 1:
        # size-based fallback
        return [s[i:i+max_chars] for i in range(0, len(s), max_chars)]

    chunks: List[str] = []
    buf = ""
    for part in parts:
        stmt = part if part.endswith(";") else part + ";"
        if len(buf) + len(stmt) + 2 > max_chars and buf.strip():
            chunks.append(buf.strip())
            buf = ""
        buf += stmt + "\n\n"
    if buf.strip():
        chunks.append(buf.strip())

    return chunks


# -----------------------------
# Cache
# -----------------------------
def cache_key(model: str, version: str, chunk_text: str, write_line: str, ep_list: str) -> str:
    h = hashlib.sha256()
    h.update((model + "|" + version + "|").encode("utf-8"))
    h.update(chunk_text.encode("utf-8"))
    h.update(b"\nWRITE:\n")
    h.update((write_line or "").encode("utf-8"))
    h.update(b"\nEPHEMERAL:\n")
    h.update((ep_list or "").encode("utf-8"))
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


def light_context(lineages: List[dict], max_tables: int = 30) -> str:
    """Short context to help consistency without huge token cost."""
    seen = set()
    out = []
    for lj in lineages:
        for t in lj.get("tables", []):
            name = t.get("table")
            if name and name not in seen:
                seen.add(name)
                out.append(name)
                if len(out) >= max_tables:
                    break
        if len(out) >= max_tables:
            break
    return "Tables already seen: " + (", ".join(out) if out else "(none)")


# -----------------------------
# EXACT RULES (your original rules block)
# -----------------------------
EXACT_RULES_PROMPT = """You are a data lineage extractor.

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


PROMPT_TEMPLATE = """{rules}

Context from earlier chunks (consistency only):
{context_hint}

EPHEMERAL NAMES (CTEs / subquery aliases) FOR THIS SQL BLOCK (NOT TABLES):
{ephemeral_list}
These names MUST NOT appear in:
- tables[].table
- lineage[].target.table
- lineage[].sources[].table
Inline them and map lineage directly to underlying physical tables.

WRITE STATEMENT (output table hint; use it if present):
{write_line}

SQL CHUNK:
{chunk_text}
"""


def llm_extract_chunk(chunk_text: str, context_hint: str, write_line: str, ephemeral_names: Set[str]) -> dict:
    ep_list = ", ".join(sorted(ephemeral_names)) if ephemeral_names else "(none)"

    prompt = PROMPT_TEMPLATE.format(
        rules=EXACT_RULES_PROMPT.strip(),
        context_hint=context_hint or "None",
        ephemeral_list=ep_list,
        write_line=(write_line or "(none)").strip(),
        chunk_text=chunk_text.strip(),
    ).strip()

    def run_once(extra_msg: str = "") -> dict:
        messages = [{"role": "system", "content": "You are a JSON-only data lineage extractor."}]
        if extra_msg:
            messages.append({"role": "user", "content": extra_msg})
        messages.append({"role": "user", "content": prompt})

        resp = client.chat.completions.create(
            model=MODEL,
            messages=messages,
            temperature=0,
        )
        raw = (resp.choices[0].message.content or "").strip()
        obj = json.loads(clean_json_output(raw))

        validate_schema(obj)
        validate_no_ephemeral_nodes(obj, ephemeral_names)
        return obj

    try:
        return run_once()
    except Exception:
        return run_once(
            "Your previous output was INVALID because it treated CTE/subquery-alias names as tables. "
            "Remove ALL ephemeral names from tables and lineage table fields and inline them to real tables."
        )


# -----------------------------
# Merge logic
# -----------------------------
def merge_lineage_jsons(lineages: List[dict]) -> dict:
    """
    Merge multiple lineage JSON objects into a single lineage JSON object.

    Strategy:
    - tables: union by table name; columns union by name (pk True wins; keep first fk; prefer longer description)
    - lineage: union sources for same (target.table, target.column)
    """
    tables_map: Dict[str, Dict[str, Any]] = {}  # table -> {"table": str, "columns": {col: col_obj}}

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

                # description: prefer longer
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


# -----------------------------
# Script-level processing
# -----------------------------
def extract_lineage_from_script(script_path: str, cache_dir: Path, max_chars: int) -> dict:
    src = Path(script_path).read_text(encoding="utf-8")

    blocks = extract_sql_blocks_with_write(src)
    if not blocks:
        raise ValueError(f"No spark.sql(...) blocks found in script: {script_path}")

    partials: List[dict] = []

    for bidx, b in enumerate(blocks, start=1):
        sql_block = (b.get("sql") or "").strip()
        write_line = (b.get("write_line") or "").strip()

        # IMPORTANT: compute ephemerals from the FULL SQL BLOCK, then reuse across chunks
        ephemeral_names = extract_ephemeral_names(sql_block)
        ep_list = ", ".join(sorted(ephemeral_names)) if ephemeral_names else "(none)"

        chunks = chunk_sql(sql_block, max_chars=max_chars)
        if not chunks:
            continue

        for cidx, chunk in enumerate(chunks, start=1):
            # Cache key includes ephemerals + write_line so changes re-run cleanly
            key = cache_key(MODEL, PROMPT_VERSION, chunk, write_line, ep_list)
            cached = cache_read(cache_dir, key)

            if cached is not None:
                _safe_print(f"[CACHE HIT] {Path(script_path).name} block {bidx}/{len(blocks)} chunk {cidx}/{len(chunks)}")
                partial = cached
            else:
                _safe_print(f"[LLM CALL]  {Path(script_path).name} block {bidx}/{len(blocks)} chunk {cidx}/{len(chunks)}")
                ctx = light_context(partials)
                partial = llm_extract_chunk(chunk, ctx, write_line, ephemeral_names)
                cache_write(cache_dir, key, partial)

            partials.append(partial)

    combined = merge_lineage_jsons(partials)
    validate_schema(combined)
    return combined


# -----------------------------
# Main
# -----------------------------
def main():
    parser = argparse.ArgumentParser(description="Extract lineage from ETL scripts (chunked + cached + CTE/subquery guard)")
    parser.add_argument("--scripts", nargs="+", required=True, help="Paths to ETL scripts (SQL/PySpark)")
    parser.add_argument("--out", default="combined_lineage.json", help="Output JSON file (combined lineage)")
    parser.add_argument("--per-script-outdir", default=None, help="Optional directory to write per-script lineage JSONs")
    parser.add_argument("--cache-dir", default=".lineage_cache", help="Cache directory for chunk outputs")
    parser.add_argument("--max-chars", type=int, default=DEFAULT_MAX_CHARS, help="Approx max characters per chunk")

    args = parser.parse_args()

    cache_root = Path(args.cache_dir)

    all_script_lineages: List[dict] = []

    for sp in args.scripts:
        spath = Path(sp)
        if not spath.exists():
            raise FileNotFoundError(f"Script not found: {sp}")

        per_script_cache = cache_root / spath.stem

        _safe_print(f"\n[RUN] Extracting lineage for: {spath.name}")
        lineage = extract_lineage_from_script(str(spath), per_script_cache, args.max_chars)
        all_script_lineages.append(lineage)

        if args.per_script_outdir:
            outdir = Path(args.per_script_outdir)
            outdir.mkdir(parents=True, exist_ok=True)
            out_path = outdir / f"{spath.stem}.json"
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
