import { useContext, useMemo, useState } from 'react';
import { createPortal } from 'react-dom';
import { FolderOpen, Loader2, RefreshCw, X } from 'lucide-react';
import type { Field } from './types';
import { FieldContext } from './FieldContext';
import { getManifest } from './component-manifests';
import { sourceTables, type SourceTable, type SourceTablesResult } from '../../tauri-bridge';

/**
 * #413: the sources whose table name Browse can fill: the ones the engine can
 * list (`listing` in crates/duckdb-engine/src/connection_test.rs). Keep the two
 * in step: a source listed here and not there answers "not supported".
 */
export const BROWSE_TABLES = new Set([
    'src.postgres',
    'src.cockroach',
    'src.redshift',
    'src.pgvector',
    'src.mysql',
    'src.mariadb',
    'src.motherduck',
    'src.bigquery',
    'src.quack',
    'src.ducklake',
    'src.duckdb',
    'src.sqlite',
    'src.sqlserver',
    'src.synapse',
]);

type Props = {
    field: Field;
    onChange: (v: unknown) => void;
    /** The plain text input, shown as it always was, with Browse beside it. */
    input: React.ReactNode;
};

/**
 * #413: a database source's table name with a Browse button: lists the tables
 * and views the node's connection can see, grouped by schema, and a click fills
 * the table name and the source's schema field. Anything else is the plain input.
 */
export function TablePickerField({ field, onChange, input }: Props) {
    const ctx = useContext(FieldContext);
    const component = ctx.componentId;
    // The source's own schema field, if it has one: `schemaName` on most, `schema`
    // on DuckDB files and SQL Server. SQLite has neither, and only `main`.
    const schemaKey = useMemo(() => {
        const keys = new Set((getManifest(component)?.sections ?? []).flatMap(s => s.fields.map(f => f.key)));
        return keys.has('schemaName') ? 'schemaName' : keys.has('schema') ? 'schema' : null;
    }, [component]);
    const [open, setOpen] = useState(false);
    const [loading, setLoading] = useState(false);
    const [result, setResult] = useState<SourceTablesResult | null>(null);
    const [filter, setFilter] = useState('');

    if (field.key !== 'tableName' || !component || !BROWSE_TABLES.has(component)) {
        return <>{input}</>;
    }

    const load = async () => {
        setLoading(true);
        setResult(null);
        try {
            setResult(await sourceTables(component, ctx.nodeProps ?? {}));
        } finally {
            setLoading(false);
        }
    };
    const browse = () => {
        setOpen(true);
        setFilter('');
        void load();
    };
    const pick = (t: SourceTable) => {
        const patch: Record<string, unknown> =
            schemaKey !== null
                ? { tableName: t.name, [schemaKey]: t.schema }
                : { tableName: !t.schema || t.schema === 'main' ? t.name : `${t.schema}.${t.name}` };
        if (ctx.setNodeProps) ctx.setNodeProps(patch);
        else onChange(patch.tableName);
        setOpen(false);
    };

    const needle = filter.trim().toLowerCase();
    const shown = (result?.tables ?? []).filter(
        t => !needle || `${t.schema}.${t.name}`.toLowerCase().includes(needle),
    );
    const schemas = [...new Set(shown.map(t => t.schema))];

    const rowBtn: React.CSSProperties = {
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        width: '100%',
        gap: 12,
        padding: '6px 10px',
        borderRadius: 6,
        border: '1px solid transparent',
        background: 'transparent',
        color: 'inherit',
        cursor: 'pointer',
        textAlign: 'left',
    };
    const smallBtn: React.CSSProperties = {
        display: 'inline-flex',
        alignItems: 'center',
        gap: 5,
        padding: '0 10px',
        borderRadius: 8,
        border: '1px solid var(--border-2, #2a2a2a)',
        background: 'transparent',
        color: 'inherit',
        cursor: 'pointer',
        whiteSpace: 'nowrap',
    };

    return (
        <>
            <div style={{ display: 'flex', gap: 6 }}>
                <div style={{ flex: 1, minWidth: 0 }}>{input}</div>
                <button type="button" onClick={browse} title="Browse the tables and views this source can read" style={smallBtn}>
                    <FolderOpen size={13} /> Browse
                </button>
            </div>
            {open
                ? createPortal(
                      <div
                          className="modal-backdrop"
                          onClick={e => {
                              if (e.target === e.currentTarget) setOpen(false);
                          }}
                      >
                          <div className="modal" role="dialog" aria-modal="true" aria-label="Tables" style={{ maxWidth: 520 }}>
                              <div className="modal-header">
                                  <div className="modal-title">Tables and views</div>
                                  <button
                                      type="button"
                                      onClick={() => void load()}
                                      disabled={loading}
                                      title="List again (after a schema change)"
                                      style={{ ...smallBtn, padding: '4px 8px', marginLeft: 'auto', marginRight: 6 }}
                                  >
                                      <RefreshCw size={13} />
                                  </button>
                                  <button type="button" className="modal-close" onClick={() => setOpen(false)} aria-label="Close">
                                      <X size={16} />
                                  </button>
                              </div>
                              <div className="modal-body" style={{ maxHeight: 420, overflowY: 'auto' }}>
                                  <input
                                      className="field-input"
                                      type="text"
                                      value={filter}
                                      onChange={e => setFilter(e.target.value)}
                                      placeholder="Filter by schema or name"
                                      spellCheck={false}
                                      autoFocus
                                      style={{ width: '100%', marginBottom: 10 }}
                                  />
                                  {loading ? (
                                      <div style={{ display: 'flex', alignItems: 'center', gap: 8, opacity: 0.7 }}>
                                          <Loader2 size={14} className="spin" /> Listing tables...
                                      </div>
                                  ) : null}
                                  {result && !result.ok ? (
                                      <div style={{ color: 'var(--danger, #ff4d6d)', fontSize: '0.9231rem' }}>{result.message}</div>
                                  ) : null}
                                  {result?.ok ? (
                                      <div style={{ opacity: 0.7, fontSize: '0.9231rem', marginBottom: 8 }}>{result.message}</div>
                                  ) : null}
                                  {result?.ok && result.tables.length > 0 && shown.length === 0 ? (
                                      <div style={{ opacity: 0.7, fontSize: '0.9231rem' }}>Nothing matches the filter.</div>
                                  ) : null}
                                  {schemas.map(schema => (
                                      <div key={schema} style={{ marginBottom: 8 }}>
                                          <div style={{ fontSize: '0.8462rem', fontWeight: 600, opacity: 0.7, margin: '6px 4px' }}>
                                              {schema || '(no schema)'}
                                          </div>
                                          {shown
                                              .filter(t => t.schema === schema)
                                              .map(t => (
                                                  <button
                                                      key={`${t.schema}.${t.name}`}
                                                      type="button"
                                                      style={rowBtn}
                                                      onClick={() => pick(t)}
                                                      onMouseEnter={e => (e.currentTarget.style.borderColor = 'var(--border-2, #2a2a2a)')}
                                                      onMouseLeave={e => (e.currentTarget.style.borderColor = 'transparent')}
                                                  >
                                                      <span style={{ overflow: 'hidden', textOverflow: 'ellipsis' }}>{t.name}</span>
                                                      {t.view ? <span style={{ opacity: 0.6, fontSize: '0.8462rem' }}>view</span> : null}
                                                  </button>
                                              ))}
                                      </div>
                                  ))}
                              </div>
                          </div>
                      </div>,
                      document.body,
                  )
                : null}
        </>
    );
}
