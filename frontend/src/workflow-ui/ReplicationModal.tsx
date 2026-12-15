import { useCallback, useEffect, useState } from 'react';
import { createPortal } from 'react-dom';
import { ArrowLeftRight, ChevronDown, ChevronRight, Pencil, Play, Plus, Square, X } from 'lucide-react';
import {
    replicationControl,
    replicationDestroy,
    replicationGet,
    replicationList,
    replicationSave,
    type ReplicationCheck,
    type ReplicationComparison,
    type ReplicationIssue,
    type ReplicationStatus,
    type ReplicationVerification,
    type ReplicationView,
} from '../tauri-bridge';

/**
 * Duckle Replication: keep tables in other databases - another region, another
 * engine - in step with a source, change by change, from its log.
 *
 * Every number here is read from the task's own files, the same ones the
 * management console, the CLI and the MCP tools read, so all of them agree.
 * Anything that reaches a database (a check, a comparison, a reset) goes
 * through the runner that runs the task.
 */

type Props = {
    /** The workspace whose `replications/` folder holds the tasks. */
    workspacePath: string | null;
    /** A definition Duckie drafted: opened in the editor, unsaved. */
    draft?: unknown;
    /** A task to show opened, such as one the swarm worked on. */
    focus?: string | null;
    onClose: () => void;
};

/** What "New task" starts from: one source table, one target, by saved connection. */
const NEW_TASK = {
    name: 'orders-copy',
    description: '',
    source: {
        componentId: 'src.postgres',
        properties: { connectionRef: 'my-postgres' },
        tables: ['public.orders'],
    },
    targets: [{ name: 'eu', componentId: 'snk.postgres', properties: { connectionRef: 'my-postgres-eu' } }],
};

type Outcome =
    | { kind: 'check'; data: ReplicationCheck }
    | { kind: 'compare'; data: ReplicationComparison[] }
    | { kind: 'verify'; data: ReplicationVerification[] }
    | { kind: 'note'; text: string }
    | { kind: 'error'; text: string };

function readable(err: unknown): string {
    const text = String(err).replace(/^Error:\s*/, '');
    const brace = text.indexOf('{');
    if (brace >= 0) {
        try {
            const parsed = JSON.parse(text.slice(brace));
            if (parsed && typeof parsed.error === 'string') return parsed.error;
        } catch {
            // Not JSON after all: the text is the message.
        }
    }
    return text;
}

function megabytes(bytes: number): string {
    return bytes >= 1024 * 1024 ? `${(bytes / (1024 * 1024)).toFixed(1)} MB` : `${Math.round(bytes / 1024)} KB`;
}

function duration(seconds: number): string {
    if (seconds < 60) return `${seconds.toFixed(seconds < 10 ? 1 : 0)} s`;
    if (seconds < 3600) return `${Math.round(seconds / 60)} min`;
    return `${(seconds / 3600).toFixed(1)} h`;
}

function ago(ts?: string): string {
    if (!ts) return '';
    // PostgreSQL writes commit times as `2026-12-12 12:22:41.314677+00`; a
    // browser reads only `2026-12-12T12:22:41.314+00:00`.
    const iso = ts
        .replace(' ', 'T')
        .replace(/(\.\d{3})\d+/, '$1')
        .replace(/([+-]\d\d)$/, '$1:00');
    const ms = Date.now() - Date.parse(iso);
    return Number.isFinite(ms) ? `${duration(Math.max(0, ms / 1000))} ago` : ts;
}

/** One word for where a task stands, and how worried to be about it. */
function standing(s: ReplicationStatus): { label: string; tone: 'ok' | 'warn' | 'err' | 'idle' } {
    if (s.definitionError) return { label: 'Definition unreadable', tone: 'err' };
    const failing = s.error || s.targets.some(t => t.error);
    if (s.running) {
        if (failing) return { label: 'Running, retrying', tone: 'warn' };
        if (s.lagging) return { label: 'Running, behind', tone: 'warn' };
        if (s.phase === 'loading') return { label: 'Running: copying tables', tone: 'ok' };
        // Between batches the process is mostly reading the log, which is not
        // news. What is news is anything still waiting to be applied.
        const waiting = s.targets.some(t => t.backlog > 0);
        return { label: waiting ? 'Running: applying' : 'Running, up to date', tone: 'ok' };
    }
    if (s.desired === 'running') return { label: 'Stopped unexpectedly', tone: 'err' };
    return { label: 'Stopped', tone: 'idle' };
}

export default function ReplicationModal({ workspacePath, draft, focus, onClose }: Props) {
    const [tasks, setTasks] = useState<ReplicationStatus[]>([]);
    const [loading, setLoading] = useState(true);
    const [loadError, setLoadError] = useState<string | null>(null);
    const [open, setOpen] = useState<string | null>(focus ?? null);
    const [view, setView] = useState<ReplicationView | null>(null);
    const [busy, setBusy] = useState<string | null>(null);
    const [outcome, setOutcome] = useState<{ task: string; result: Outcome } | null>(null);
    const [armed, setArmed] = useState<string | null>(null);
    const [keepDefinition, setKeepDefinition] = useState(false);
    const [editing, setEditing] = useState<{ title: string; text: string } | null>(() =>
        draft ? { title: 'Draft from Duckie', text: JSON.stringify(draft, null, 2) } : null,
    );
    const [editMessage, setEditMessage] = useState<{ tone: 'ok' | 'err'; text: string } | null>(() =>
        draft
            ? {
                  tone: 'ok',
                  text: 'Duckie drafted this task. Point each connectionRef at a saved connection and check the tables, then save. Nothing runs until you start it.',
              }
            : null,
    );

    const refresh = useCallback(async () => {
        if (!workspacePath) {
            setLoading(false);
            return;
        }
        try {
            setTasks(await replicationList(workspacePath));
            setLoadError(null);
            if (open) setView(await replicationGet(workspacePath, open));
        } catch (err) {
            setLoadError(readable(err));
        } finally {
            setLoading(false);
        }
    }, [workspacePath, open]);

    // A task moves on its own, so the page follows it while it is open.
    useEffect(() => {
        void refresh();
        if (editing) return;
        const timer = window.setInterval(() => void refresh(), 5000);
        return () => window.clearInterval(timer);
    }, [refresh, editing]);

    const act = async (task: string, label: string, run: () => Promise<Outcome | null>) => {
        setBusy(`${task}:${label}`);
        setArmed(null);
        try {
            const result = await run();
            setOutcome(result ? { task, result } : null);
        } catch (err) {
            setOutcome({ task, result: { kind: 'error', text: readable(err) } });
        } finally {
            setBusy(null);
            void refresh();
        }
    };

    const ws = workspacePath ?? '';
    const start = (task: string) =>
        act(task, 'start', async () => {
            await replicationControl(ws, task, 'start');
            return { kind: 'note', text: 'Started. It keeps running in the background until it is stopped.' };
        });
    const stop = (task: string) =>
        act(task, 'stop', async () => {
            await replicationControl(ws, task, 'stop');
            return { kind: 'note', text: 'Stop requested. It stops after the batch in flight.' };
        });
    const check = (task: string) =>
        act(task, 'check', async () => ({
            kind: 'check',
            data: (await replicationControl(ws, task, 'validate')) as unknown as ReplicationCheck,
        }));
    const compare = (task: string) =>
        act(task, 'compare', async () => {
            const r = (await replicationControl(ws, task, 'compare')) as { comparison?: ReplicationComparison[] };
            return { kind: 'compare', data: r.comparison ?? [] };
        });
    const verify = (task: string) =>
        act(task, 'verify', async () => {
            const r = (await replicationControl(ws, task, 'verify')) as { verification?: ReplicationVerification[] };
            return { kind: 'verify', data: r.verification ?? [] };
        });
    const repair = (task: string, table: string, target: string) => {
        // Twice, as it deletes the rows the source no longer has.
        if (armed !== `${task}:repair:${target}:${table}`) {
            setArmed(`${task}:repair:${target}:${table}`);
            return;
        }
        void act(task, `repair:${target}:${table}`, async () => {
            await replicationControl(ws, task, 'repair', { table, target });
            return {
                kind: 'note',
                text: `The rows that differ in ${table} on ${target} will be put right on the next pass. Verify again to see them match.`,
            };
        });
    };
    const reload = (task: string, table: string, target: string) =>
        act(task, `reload:${target}:${table}`, async () => {
            await replicationControl(ws, task, 'reload', { table, target });
            return { kind: 'note', text: `${table} on ${target} will be copied again before its next change.` };
        });
    const destroy = (task: string, action: 'reset' | 'remove') => {
        // Twice, on purpose: both throw away what the task captured. No browser
        // confirm() - it blocks the page and is easy to click through.
        if (armed !== `${task}:${action}`) {
            setArmed(`${task}:${action}`);
            return;
        }
        void act(task, action, async () => {
            const r = await replicationDestroy(ws, task, action, keepDefinition);
            if (action === 'remove' && !keepDefinition) setOpen(null);
            return { kind: 'note', text: r.done.length ? r.done.join('; ') : 'Done.' };
        });
    };

    const toggle = async (task: string) => {
        setArmed(null);
        if (open === task) {
            setOpen(null);
            setView(null);
            return;
        }
        setOpen(task);
        setView(null);
        try {
            setView(await replicationGet(ws, task));
        } catch (err) {
            setOutcome({ task, result: { kind: 'error', text: readable(err) } });
        }
    };

    const edit = async (task: string | null) => {
        setEditMessage(null);
        if (!task) {
            setEditing({ title: 'New task', text: JSON.stringify(NEW_TASK, null, 2) });
            return;
        }
        try {
            const v = await replicationGet(ws, task);
            if (!v.definition) throw new Error(v.status.definitionError ?? 'The definition could not be read');
            setEditing({ title: `Edit ${task}`, text: JSON.stringify(v.definition, null, 2) });
        } catch (err) {
            setOutcome({ task, result: { kind: 'error', text: readable(err) } });
        }
    };

    const save = async () => {
        if (!editing) return;
        let definition: unknown;
        try {
            definition = JSON.parse(editing.text);
        } catch (err) {
            setEditMessage({ tone: 'err', text: `Not valid JSON: ${readable(err)}` });
            return;
        }
        setBusy('save');
        try {
            const r = await replicationSave(ws, definition);
            const warnings = (r.warnings ?? []).map((i: ReplicationIssue) => i.message);
            setEditMessage({ tone: 'ok', text: [`Saved ${r.task}.`, ...warnings].join(' ') });
            if (!warnings.length) setEditing(null);
            void refresh();
        } catch (err) {
            setEditMessage({ tone: 'err', text: readable(err) });
        } finally {
            setBusy(null);
        }
    };

    const handleBackdrop = (e: React.MouseEvent) => {
        if (e.target === e.currentTarget && !editing) onClose();
    };

    return createPortal(
        <div className="modal-backdrop" onClick={handleBackdrop} role="dialog" aria-modal="true" aria-label="Replication">
            <div className="modal modal-plans modal-replication">
                <div className="modal-header">
                    <div className="modal-title-row">
                        <ArrowLeftRight size={16} className="modal-title-icon" />
                        <div>
                            <div className="modal-title">Replication</div>
                            <div className="modal-subtitle">Tables kept in step with a source, change by change</div>
                        </div>
                    </div>
                    <button type="button" className="modal-close" onClick={onClose} aria-label="Close">
                        <X size={16} />
                    </button>
                </div>

                <div className="modal-body modal-plans-body">
                    {editing ? (
                        <>
                            <div className="repl-edit-title">{editing.title}</div>
                            <p className="plans-intro">
                                The source is <code>src.postgres</code>, <code>src.sqlserver</code> or <code>src.oracle</code> (tables as{' '}
                                <code>schema.table</code>), or <code>src.mysql</code> (tables as{' '}
                                <code>database.table</code>). Put credentials in a
                                saved connection (<code>connectionRef</code>) or <code>{'${ENV:NAME}'}</code>. A secret
                                shown as <code>***</code> keeps its saved value. A running task picks the change up
                                between batches.
                            </p>
                            <textarea
                                className="repl-json"
                                spellCheck={false}
                                value={editing.text}
                                onChange={e => setEditing({ ...editing, text: e.target.value })}
                            />
                            {editMessage ? (
                                <div className={editMessage.tone === 'err' ? 'modal-error' : 'repl-note'}>
                                    {editMessage.text}
                                </div>
                            ) : null}
                            <div className="modal-footer">
                                <button type="button" className="btn" onClick={() => setEditing(null)}>
                                    Close
                                </button>
                                <button
                                    type="button"
                                    className="btn btn-primary"
                                    onClick={() => void save()}
                                    disabled={busy === 'save'}
                                >
                                    Save
                                </button>
                            </div>
                        </>
                    ) : (
                        <>
                            <p className="plans-intro">
                                A task reads its source's change log once and applies every insert, update and
                                delete, in commit order, to each of its targets: another region, another database.
                                A started task runs in the background until it is stopped, including after this
                                window closes; under <code>duckle-runner serve</code> it is started again if its
                                process dies.
                            </p>

                            {loading ? (
                                <div className="schedule-empty">Loading…</div>
                            ) : !workspacePath ? (
                                <div className="schedule-empty">
                                    <b>No workspace is open.</b>
                                    <div>A replication task belongs to a workspace.</div>
                                </div>
                            ) : loadError ? (
                                <div className="schedule-load-error">
                                    <b>The tasks could not be read.</b>
                                    <div className="schedule-load-error-detail">{loadError}</div>
                                </div>
                            ) : tasks.length === 0 ? (
                                <div className="schedule-empty">
                                    <b>No replication tasks yet.</b>
                                    <div>
                                        A task names a PostgreSQL, MySQL, SQL Server or Oracle source, its tables, and the
                                        databases to keep in step with them.
                                    </div>
                                </div>
                            ) : (
                                <div className="plans-list">
                                    {tasks.map(s => (
                                        <TaskCard
                                            key={s.name}
                                            s={s}
                                            open={open === s.name}
                                            view={open === s.name ? view : null}
                                            busy={busy}
                                            armed={armed}
                                            keepDefinition={keepDefinition}
                                            outcome={outcome && outcome.task === s.name ? outcome.result : null}
                                            onToggle={() => void toggle(s.name)}
                                            onStart={() => void start(s.name)}
                                            onStop={() => void stop(s.name)}
                                            onCheck={() => void check(s.name)}
                                            onCompare={() => void compare(s.name)}
                                            onVerify={() => void verify(s.name)}
                                            onRepair={(table, target) => repair(s.name, table, target)}
                                            onEdit={() => void edit(s.name)}
                                            onReload={(table, target) => void reload(s.name, table, target)}
                                            onDestroy={action => destroy(s.name, action)}
                                            onKeepDefinition={setKeepDefinition}
                                        />
                                    ))}
                                </div>
                            )}

                            <div className="modal-footer">
                                <button
                                    type="button"
                                    className="btn btn-primary"
                                    onClick={() => void edit(null)}
                                    disabled={!workspacePath || !!loadError}
                                >
                                    <Plus size={13} /> New task
                                </button>
                            </div>
                        </>
                    )}
                </div>
            </div>
        </div>,
        document.body,
    );
}

function TaskCard(p: {
    s: ReplicationStatus;
    open: boolean;
    view: ReplicationView | null;
    busy: string | null;
    armed: string | null;
    keepDefinition: boolean;
    outcome: Outcome | null;
    onToggle: () => void;
    onStart: () => void;
    onStop: () => void;
    onCheck: () => void;
    onCompare: () => void;
    onVerify: () => void;
    onRepair: (table: string, target: string) => void;
    onEdit: () => void;
    onReload: (table: string, target: string) => void;
    onDestroy: (action: 'reset' | 'remove') => void;
    onKeepDefinition: (keep: boolean) => void;
}) {
    const { s } = p;
    const st = standing(s);
    const mine = (label: string) => p.busy === `${s.name}:${label}`;
    const anyBusy = p.busy !== null && p.busy.startsWith(`${s.name}:`);
    return (
        <div className="plans-card">
            <div className="plans-card-head">
                <div className="plans-card-title">
                    <button type="button" className="repl-toggle" onClick={p.onToggle} aria-expanded={p.open}>
                        {p.open ? <ChevronDown size={14} /> : <ChevronRight size={14} />}
                        <span className="plans-card-name">{s.name}</span>
                    </button>
                    <span className={`repl-badge repl-${st.tone}`}>{st.label}</span>
                    <div className="plans-card-meta">
                        {s.description ? `${s.description} · ` : ''}
                        {s.tables.length} table{s.tables.length === 1 ? '' : 's'} from {s.source || 'a source'}
                        {s.lastCommitTs ? ` · last change committed ${ago(s.lastCommitTs)}` : ''}
                        {s.lagBytes
                            ? s.slot
                                ? ` · source keeps ${megabytes(s.lagBytes)} of log for it`
                                : ` · ${megabytes(s.lagBytes)} of log not read yet`
                            : ''}
                    </div>
                </div>
                <div className="plans-card-actions">
                    {s.running ? (
                        <button type="button" className="btn btn-small" onClick={p.onStop} disabled={anyBusy}>
                            <Square size={12} /> Stop
                        </button>
                    ) : (
                        <button
                            type="button"
                            className="btn btn-small btn-primary"
                            onClick={p.onStart}
                            disabled={anyBusy || !!s.definitionError}
                        >
                            <Play size={12} /> {mine('start') ? 'Starting…' : 'Start'}
                        </button>
                    )}
                    <button type="button" className="btn btn-small" onClick={p.onCheck} disabled={anyBusy}>
                        {mine('check') ? 'Checking…' : 'Check'}
                    </button>
                    <button type="button" className="btn btn-small" onClick={p.onCompare} disabled={anyBusy}>
                        {mine('compare') ? 'Counting…' : 'Compare'}
                    </button>
                    <button
                        type="button"
                        className="btn btn-small"
                        onClick={p.onVerify}
                        disabled={anyBusy}
                        title="Compare every row by its key"
                    >
                        {mine('verify') ? 'Verifying…' : 'Verify'}
                    </button>
                    <button type="button" className="btn btn-small" onClick={p.onEdit} disabled={anyBusy}>
                        <Pencil size={12} /> Edit
                    </button>
                </div>
            </div>

            {s.definitionError ? <div className="modal-error">{s.definitionError}</div> : null}
            {s.error ? <div className="modal-error">{s.error}</div> : null}
            {s.message && s.running ? <div className="repl-note">{s.message}</div> : null}

            <div className="repl-targets">
                {s.targets.map(t => (
                    <div key={t.name} className="repl-target">
                        <span className="repl-target-name">{t.name}</span>
                        <span className="repl-dim">
                            {t.component}
                            {t.mode === 'history' ? ', history' : ''}
                            {t.softDelete ? ', keeps deleted rows' : ''}
                            {t.site ? `, site ${t.site}` : ''}
                        </span>
                        <span>
                            {t.backlog > 0
                                ? `${t.backlog} batch${t.backlog === 1 ? '' : 'es'} to apply`
                                : 'nothing waiting'}
                            {t.latencySeconds != null ? ` · ${duration(t.latencySeconds)} behind` : ''}
                            {t.appliedAt ? ` · applied ${ago(t.appliedAt)}` : ''}
                        </span>
                        {t.error ? (
                            <div className="repl-target-error">
                                {t.error}
                                {t.failures > 1 ? ` (${t.failures} tries)` : ''}
                            </div>
                        ) : null}
                    </div>
                ))}
            </div>

            {p.outcome ? (
                <OutcomeView
                    outcome={p.outcome}
                    onRepair={p.onRepair}
                    armed={(table, target) => p.armed === `${s.name}:repair:${target}:${table}`}
                    busy={anyBusy}
                />
            ) : null}

            {p.open ? (
                <div className="repl-detail">
                    {!p.view ? (
                        <div className="schedule-empty">Loading…</div>
                    ) : (
                        <>
                            {p.view.status.targets.map(t => (
                                <table key={t.name} className="repl-table">
                                    <thead>
                                        <tr>
                                            <th>{t.name}</th>
                                            <th>State</th>
                                            <th>Copied</th>
                                            <th>Inserts</th>
                                            <th>Updates</th>
                                            <th>Deletes</th>
                                            <th />
                                        </tr>
                                    </thead>
                                    <tbody>
                                        {t.tables.map(row => (
                                            <tr key={row.table}>
                                                <td>{row.table}</td>
                                                <td>{row.phase === 'ready' ? 'in step' : row.phase}</td>
                                                <td>{row.loadedAt ? `${row.loadedRows === null ? 'copied' : `${row.loadedRows} rows`}, ${ago(row.loadedAt)}` : '-'}</td>
                                                <td>{row.inserts}</td>
                                                <td>{row.updates}</td>
                                                <td>{row.deletes + (row.truncates ? ` (+${row.truncates} truncate)` : '')}</td>
                                                <td>
                                                    <button
                                                        type="button"
                                                        className="btn btn-small"
                                                        onClick={() => p.onReload(row.table, t.name)}
                                                        disabled={anyBusy}
                                                        title="Copy this table to this target again"
                                                    >
                                                        Copy again
                                                    </button>
                                                </td>
                                            </tr>
                                        ))}
                                    </tbody>
                                </table>
                            ))}

                            <div className="repl-events">
                                {p.view.events.slice(-15).reverse().map((e, i) => (
                                    <div key={i} className="repl-event">
                                        <span className="repl-dim">{ago(e.at)}</span>
                                        <span className="repl-event-kind">{e.kind}</span>
                                        <span className="repl-dim">{e.by}</span>
                                        <span>{e.message}</span>
                                    </div>
                                ))}
                            </div>

                            <div className="repl-danger">
                                <button
                                    type="button"
                                    className="btn btn-small"
                                    onClick={() => p.onDestroy('reset')}
                                    disabled={anyBusy || s.running}
                                    title={s.running ? 'Stop it first' : 'Forget what was captured and copy every table again'}
                                >
                                    {p.armed === `${s.name}:reset` ? 'Click again to reset' : 'Reset'}
                                </button>
                                <button
                                    type="button"
                                    className="btn btn-small btn-icon-danger"
                                    onClick={() => p.onDestroy('remove')}
                                    disabled={anyBusy || s.running}
                                    title={s.running ? 'Stop it first' : 'Drop what it made at the source (a PostgreSQL slot and publication) and what it kept here'}
                                >
                                    {p.armed === `${s.name}:remove` ? 'Click again to remove' : 'Remove'}
                                </button>
                                <label className="repl-dim">
                                    <input
                                        type="checkbox"
                                        checked={p.keepDefinition}
                                        onChange={e => p.onKeepDefinition(e.target.checked)}
                                    />{' '}
                                    keep the definition
                                </label>
                            </div>
                        </>
                    )}
                </div>
            ) : null}
        </div>
    );
}

function OutcomeView({
    outcome,
    onRepair,
    armed,
    busy,
}: {
    outcome: Outcome;
    onRepair: (table: string, target: string) => void;
    armed: (table: string, target: string) => boolean;
    busy: boolean;
}) {
    if (outcome.kind === 'error') return <div className="modal-error">{outcome.text}</div>;
    if (outcome.kind === 'note') return <div className="repl-note">{outcome.text}</div>;
    if (outcome.kind === 'verify') {
        return (
            <table className="repl-table">
                <thead>
                    <tr>
                        <th>Target</th>
                        <th>Table</th>
                        <th>Source rows</th>
                        <th>Target rows</th>
                        <th />
                        <th />
                    </tr>
                </thead>
                <tbody>
                    {outcome.data.map(v => {
                        const differ = v.missing + v.extra + v.different;
                        return (
                            <tr key={`${v.target}:${v.table}`}>
                                <td>{v.target}</td>
                                <td>{v.table}</td>
                                <td>{v.sourceRows ?? '?'}</td>
                                <td>{v.targetRows ?? '?'}</td>
                                <td>
                                    <span className={v.matches ? 'repl-ok-text' : 'repl-err-text'}>
                                        {v.matches
                                            ? 'same'
                                            : differ > 0
                                              ? `${v.missing} missing, ${v.extra} extra, ${v.different} different${v.confirmed ? '' : ' (unconfirmed)'}`
                                              : 'not checked'}
                                    </span>
                                    {v.sample.length ? <div className="repl-dim">e.g. {v.sample.join('; ')}</div> : null}
                                    {v.note ? <div className="repl-dim">{v.note}</div> : null}
                                </td>
                                <td>
                                    {differ > 0 ? (
                                        <button
                                            type="button"
                                            className="btn btn-small"
                                            onClick={() => onRepair(v.table, v.target)}
                                            disabled={busy}
                                            title="Rewrite these rows from the source between batches, and delete the ones it no longer has"
                                        >
                                            {armed(v.table, v.target) ? 'Click again to repair' : 'Repair'}
                                        </button>
                                    ) : null}
                                </td>
                            </tr>
                        );
                    })}
                </tbody>
            </table>
        );
    }
    if (outcome.kind === 'compare') {
        return (
            <table className="repl-table">
                <thead>
                    <tr>
                        <th>Target</th>
                        <th>Table</th>
                        <th>Source rows</th>
                        <th>Target rows</th>
                        <th />
                    </tr>
                </thead>
                <tbody>
                    {outcome.data.map(c => (
                        <tr key={`${c.target}:${c.table}`}>
                            <td>{c.target}</td>
                            <td>{c.table}</td>
                            <td>{c.sourceRows ?? '?'}</td>
                            <td>{c.targetRows ?? '?'}</td>
                            <td>
                                <span className={c.matches ? 'repl-ok-text' : 'repl-err-text'}>
                                    {c.matches ? 'same' : 'different'}
                                </span>
                                {c.note ? ` (${c.note})` : c.backlog ? ` (${c.backlog} batches still to apply)` : ''}
                            </td>
                        </tr>
                    ))}
                </tbody>
            </table>
        );
    }
    const { definition, source } = outcome.data;
    const problems = [
        ...definition.filter(i => i.severity === 'error').map(i => `${i.field}: ${i.message}`),
        ...(source?.error ? [source.error] : []),
        ...(source?.problems ?? []),
    ];
    const warnings = [
        ...definition.filter(i => i.severity === 'warning').map(i => `${i.field}: ${i.message}`),
        ...(source?.warnings ?? []),
    ];
    return (
        <div className="repl-check">
            {problems.map((m, i) => (
                <div key={`p${i}`} className="repl-err-text">
                    {m}
                </div>
            ))}
            {warnings.map((m, i) => (
                <div key={`w${i}`} className="repl-warn-text">
                    {m}
                </div>
            ))}
            {source?.summary ? <div className="repl-dim">{source.summary}</div> : null}
            {(source?.tables ?? []).map(([table, key]) => (
                <div key={table} className="repl-dim">
                    {table}: rows matched on {key.join(', ')}
                </div>
            ))}
            {problems.length === 0 && source ? <div className="repl-ok-text">Ready to start.</div> : null}
        </div>
    );
}
