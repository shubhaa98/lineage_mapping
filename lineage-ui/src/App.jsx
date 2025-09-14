import React, { useEffect, useState } from 'react';
import ReactFlow, {
  MiniMap,
  Controls,
  Background,
  useNodesState,
  useEdgesState,
} from 'reactflow';
import 'reactflow/dist/style.css';

import TableNode from './TableNode.jsx';
import {
  buildReverseLayers,
  computeTableNodes,
  computeTableEdges,
  getColumnsForTable,
  upstreamColumns,
} from './graph.js';

const nodeTypes = { table: TableNode };

export default function App() {
  const [data, setData] = useState(null);
  const [nodes, setNodes, onNodesChange] = useNodesState([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState([]);
  const [expanded, setExpanded] = useState(new Set());
  const [highlightedCols, setHighlightedCols] = useState(new Set());

  // Load lineage.json
  useEffect(() => {
    fetch('/lineage.json')
      .then(r => r.json())
      .then(j => {
        console.log("✅ Loaded lineage.json:", j);
        setData(j);
      })
      .catch(e => console.error("❌ Failed to load lineage.json", e));
  }, []);

  // Build nodes + edges after data loads
  useEffect(() => {
    if (!data) return;
    const { layer, tEdges } = buildReverseLayers(data);
    const baseNodes = computeTableNodes(data, layer);
    const baseEdges = computeTableEdges(tEdges);

    setNodes(baseNodes.map(n => ({
      ...n,
      data: {
        ...n.data,
        onToggle: handleToggle,
        onColumnClick: handleColumnClick,
        highlightedCols
      }
    })));
    setEdges(baseEdges);
    setExpanded(new Set());
    setHighlightedCols(new Set());
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data]);

  // Keep highlight state synced with nodes
  useEffect(() => {
    setNodes(nds => nds.map(n => ({
      ...n,
      data: { ...n.data, onToggle: handleToggle, onColumnClick: handleColumnClick, highlightedCols }
    })));
  }, [highlightedCols]);

  const handleToggle = (tableId) => {
    if (!data) return;
    const exp = new Set(expanded);
    if (exp.has(tableId)) {
      exp.delete(tableId);
      setExpanded(exp);
      setNodes(nds => nds.map(n => n.id === tableId
        ? { ...n, data: { ...n.data, expanded: false, cols: [] } }
        : n
      ));
    } else {
      const cols = getColumnsForTable(data, tableId);
      exp.add(tableId);
      setExpanded(exp);
      setNodes(nds => nds.map(n => n.id === tableId
        ? { ...n, data: { ...n.data, expanded: true, cols } }
        : n
      ));
    }
  };

  const handleColumnClick = (colId) => {
    if (!data) return;
    const { colSet, tableSet } = upstreamColumns(data, colId);

    const newExpanded = new Set([...expanded, ...tableSet]);
    setExpanded(newExpanded);
    setNodes(nds => nds.map(n => {
      if (tableSet.has(n.id)) {
        const cols = getColumnsForTable(data, n.id);
        return { ...n, data: { ...n.data, expanded: true, cols, onToggle: handleToggle, onColumnClick: handleColumnClick, highlightedCols: colSet } };
      }
      return n;
    }));

    setHighlightedCols(new Set(colSet));
  };

  const expandAll = () => {
    if (!data) return;
    const all = new Set(nodes.filter(n => n.type === 'table').map(n => n.id));
    setExpanded(all);
    setNodes(nds => nds.map(n => {
      if (n.type !== 'table') return n;
      const cols = getColumnsForTable(data, n.id);
      return { ...n, data: { ...n.data, expanded: true, cols } };
    }));
  };

  const collapseAll = () => {
    setExpanded(new Set());
    setHighlightedCols(new Set());
    setNodes(nds => nds.map(n => n.type === 'table'
      ? { ...n, data: { ...n.data, expanded: false, cols: [] } }
      : n
    ));
  };

  if (!data) {
    return <div style={{ padding: 20 }}>Loading lineage data...</div>;
  }

  return (
    <div className="app">
      <div className="toolbar">
        <button onClick={expandAll}>Expand all tables</button>
        <button onClick={collapseAll}>Collapse all</button>
        <span className="hint">Click a column to highlight its lineage</span>
      </div>

      {/* Scrollable viewport with arrow key navigation */}
      <div
        className="flow-wrapper"
        tabIndex={0}
        onKeyDown={(e) => {
          const container = e.currentTarget;
          const step = 50;
          if (e.key === "ArrowDown") container.scrollTop += step;
          if (e.key === "ArrowUp") container.scrollTop -= step;
          if (e.key === "ArrowRight") container.scrollLeft += step;
          if (e.key === "ArrowLeft") container.scrollLeft -= step;
        }}
      >
        <ReactFlow
          nodes={nodes}
          edges={edges}
          onNodesChange={onNodesChange}
          onEdgesChange={onEdgesChange}
          nodeTypes={nodeTypes}
          fitView={false}              // disable auto-fit
          panOnDrag={false}            // disable drag-pan
          zoomOnScroll={false}         // disable wheel zoom
          zoomOnPinch={false}
          zoomOnDoubleClick={false}
        >
          <MiniMap />
          <Controls />
          <Background gap={20} color="#f5f5f5" />
        </ReactFlow>
      </div>
    </div>
  );
}
