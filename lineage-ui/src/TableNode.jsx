import React from 'react';
import { Handle, Position } from 'reactflow';

export default function TableNode({ id, data }) {
  const { title, expanded, cols, onToggle, onColumnClick, highlightedCols } = data;

  return (
    <div
      className="table"
      style={{
        border: '1px solid #d3d6db',
        borderRadius: '12px',
        background: '#fff',
        fontFamily: 'Inter, sans-serif',
        width: 260,
        boxShadow: '0 2px 10px rgba(0,0,0,0.08)',
        display: 'flex',
        flexDirection: 'column',
        maxHeight: 300   // ✅ ensures scroll region works
      }}
    >
      {/* Header */}
      <div
        style={{
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          background: '#f9f9f9',
          borderBottom: '1px solid #eee',
          padding: '6px 10px',
          fontWeight: 600,
          flexShrink: 0
        }}
      >
        <span>{title}</span>
        <button
          onClick={(e) => {
            e.stopPropagation();
            onToggle?.(id);
          }}
          style={{ cursor: 'pointer' }}
        >
          {expanded ? '−' : '+'}
        </button>
      </div>

      {/* Scrollable column list */}
      {expanded && (
        <div
          style={{
            flex: 1,
            overflowY: 'auto',   // ✅ this is the scrollable region
            padding: '4px 0'
          }}
          tabIndex={0} // ✅ lets arrow keys work when focused
          onKeyDown={(e) => {
            const step = 40;
            if (e.key === 'ArrowDown') e.currentTarget.scrollTop += step;
            if (e.key === 'ArrowUp') e.currentTarget.scrollTop -= step;
          }}
        >
          {cols.map((c) => {
            const colId = `${id}.${c.name}`;
            const hi = highlightedCols?.has(colId);
            return (
              <div
                key={c.name}
                onClick={(e) => {
                  e.stopPropagation();
                  onColumnClick?.(colId);
                }}
                style={{
                  display: 'flex',
                  justifyContent: 'space-between',
                  padding: '4px 8px',
                  background: hi ? '#e8f1ff' : '#fff',
                  cursor: 'pointer',
                  borderBottom: '1px solid #eee'
                }}
              >
                <span>{c.name}</span>
                <span>
                  {c.pk && (
                    <span
                      style={{
                        background: '#1b7e1b',
                        color: '#fff',
                        padding: '2px 6px',
                        borderRadius: '6px',
                        fontSize: '10px'
                      }}
                    >
                      PK
                    </span>
                  )}
                  {c.fk && (
                    <span
                      style={{
                        background: '#ffa940',
                        color: '#000',
                        padding: '2px 6px',
                        borderRadius: '6px',
                        fontSize: '10px',
                        marginLeft: '4px'
                      }}
                    >
                      FK
                    </span>
                  )}
                </span>
              </div>
            );
          })}
        </div>
      )}

      {/* Connection handles */}
      <Handle type="target" position={Position.Left} />
      <Handle type="source" position={Position.Right} />
    </div>
  );
}
