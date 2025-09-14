// ---------- helpers ----------

// Turn {table, column} or "table.column" into a string
export function makeColId(obj) {
    if (!obj) return "";
    if (typeof obj === "string") return obj;
    if (obj.table && obj.column) return `${obj.table}.${obj.column}`;
    if (obj.table) return obj.table;
    return "";
  }
  
  export const tableFromCol = (id) =>
    id.includes('.') ? id.split('.').slice(0, -1).join('.') : '__virtual__';
  
  export const colName = (id) => id.split('.').slice(-1)[0];
  
  // build reverse layers (finals on the right)
  export function buildReverseLayers(data) {
    const edgeSet = new Set();
    const consumers = new Set(), producers = new Set();
  
    data.lineage.forEach(l => {
      const tgt = makeColId(l.target);
      const tgtT = tableFromCol(tgt);
      if (tgtT !== '__virtual__') consumers.add(tgtT);
      l.sources.forEach(s => {
        const src = makeColId(s);
        const sT = tableFromCol(src);
        if (sT === '__virtual__' || sT === tgtT) return;
        edgeSet.add(JSON.stringify([sT, tgtT]));
        producers.add(sT);
      });
    });
  
    const tEdges = [...edgeSet].map(s => JSON.parse(s)).filter(([s,d]) => s && d);
  
    // multi-final support
    let finals = [...consumers].filter(d => !producers.has(d));
    if (!finals.length) finals = [...consumers];
  
    const layer = new Map();
    const q = finals.map(f => [f, 0]);
    const seen = new Set();
    while (q.length) {
      const [t, L] = q.shift();
      if (!t || seen.has(t)) continue;
      seen.add(t);
      layer.set(t, Math.max(layer.get(t) ?? L, L));
      tEdges.forEach(([s,d]) => { if (d === t) q.push([s, L+1]); });
    }
  
    const maxL = Math.max(0, ...layer.values());
    [...layer.keys()].forEach(k => layer.set(k, maxL - layer.get(k)));
    return { layer, tEdges };
  }
  
  // create table-card nodes for all referenced/known tables (skip __virtual__)
  export function computeTableNodes(data, layer) {
    const known = new Set(data.tables.map(t => t.table));
    const referenced = new Set();
    data.lineage.forEach(l => {
      const t1 = tableFromCol(makeColId(l.target));
      if (t1 !== '__virtual__') referenced.add(t1);
      l.sources.forEach(s => {
        const t2 = tableFromCol(makeColId(s));
        if (t2 !== '__virtual__') referenced.add(t2);
      });
    });
    const all = [...new Set([...known, ...referenced])];
  
    // group by layer
    const lanes = {};
    all.forEach(t => {
      const L = layer.get(t) ?? 0;
      (lanes[L] ||= []).push(t);
    });
  
    const nodes = [];
    const laneYstart = 80, laneXstep = 420, vGap = 200;
    Object.entries(lanes).sort((a,b) => +a[0]-+b[0]).forEach(([L, list], i) => {
      list.sort().forEach((t, idx) => {
        nodes.push({
          id: t, type: 'table',
          position: { x: 40 + i * laneXstep, y: laneYstart + idx * vGap },
          data: {
            title: t,
            expanded: false,
            cols: [],
            isPlaceholder: !known.has(t)
          }
        });
      });
    });
    return nodes;
  }
  
  export function computeTableEdges(tEdges) {
    return tEdges.map(([s, d]) => ({
      id: `e-${s}->${d}`,
      source: s,
      target: d,
      data: { s, d }
    }));
  }
  
  // real or synthetic columns
  export function getColumnsForTable(data, table) {
    const t = data.tables.find(tt => tt.table === table || tt.name === table);
    if (t) return t.columns.map(c => ({ name: c.name, pk: !!c.pk, fk: c.fk || null }));
    // synthetic: infer from targets
    const names = new Set();
    data.lineage.forEach(l => { if (tableFromCol(makeColId(l.target)) === table) names.add(colName(makeColId(l.target))); });
    return [...names].map(n => ({ name: n, pk: false, fk: null }));
  }
  
  // build upstream lineage (recursive)
  export function upstreamColumns(data, startColId) {
    const rev = new Map(); // target -> sources[]
    data.lineage.forEach(l => {
      const tgt = makeColId(l.target);
      if (!rev.has(tgt)) {
        rev.set(tgt, []);
      }
      rev.get(tgt).push(...l.sources.map(makeColId));
    });
  
    const cols = new Set([startColId]);
    const edges = new Set();
  
    const q = [startColId];
    const seen = new Set();
    while (q.length) {
      const cur = q.shift();
      if (seen.has(cur)) continue;
      seen.add(cur);
      const srcs = rev.get(cur) || [];
      srcs.forEach(s => {
        cols.add(s);
        edges.add(JSON.stringify([s, cur]));
        q.push(s);
      });
    }
    return {
      colSet: cols,
      edgePairs: [...edges].map(s => JSON.parse(s)),
      tableSet: new Set([...cols].map(tableFromCol))
    };
  }
  