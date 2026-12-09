import { useContext, useEffect, useState } from 'react';
import type { Field } from './types';
import { FieldContext } from './FieldContext';

/** Column names typed as `a, b, c`: trimmed, blanks dropped. */
export function typedColumns(text: string): string[] {
    return text
        .split(',')
        .map(s => s.trim())
        .filter(s => s.length > 0);
}

/**
 * Column names typed by hand, for a field that allows it where there is no
 * upstream to pick from (a source that reads its own files). The text is kept
 * as typed: rebuilding it from the parsed list would eat a comma the moment it
 * was typed, before the next name.
 */
function TypedColumns({ value, onChange }: { value: string[]; onChange: (v: string[]) => void }) {
    const joined = value.join(', ');
    const [text, setText] = useState(joined);
    useEffect(() => {
        // Another node, or a value set elsewhere: show it. Not on our own edits.
        if (typedColumns(text).join(', ') !== joined) setText(joined);
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [joined]);
    return (
        <input
            type="text"
            className="field-input"
            value={text}
            placeholder="column_a, column_b"
            spellCheck={false}
            onChange={e => {
                setText(e.target.value);
                onChange(typedColumns(e.target.value));
            }}
        />
    );
}

type Props = {
    field: Field;
    value: string | undefined;
    onChange: (v: string) => void;
};

export function ColumnField({ field: _field, value, onChange }: Props) {
    const { upstreamSchema } = useContext(FieldContext);
    const names = upstreamSchema.map(c => c.name);
    // A previously-picked column that is no longer in the upstream (the
    // source changed, an upstream rename, etc.). We must still render it
    // as a selectable option, otherwise the stale value is invisible in
    // the dropdown but still saved in the config - the user can't see or
    // change it, and the pipeline keeps failing on a column they can't
    // find in the UI.
    const staleValue = value && !names.includes(value) ? value : null;

    if (upstreamSchema.length === 0 && !staleValue) {
        return (
            <div className="field-input field-warning">
                No upstream schema. Connect an input to populate this list.
            </div>
        );
    }

    return (
        <select
            className="field-input field-select"
            value={value ?? ''}
            onChange={e => onChange(e.target.value)}
        >
            <option value="">- select column -</option>
            {upstreamSchema.map(c => (
                <option key={c.name} value={c.name}>
                    {c.name}  ({c.type})
                </option>
            ))}
            {staleValue ? (
                // with no input columns known yet, the pick cannot be judged missing
                <option value={staleValue}>{staleValue}{names.length ? '  (not in input)' : ''}</option>
            ) : null}
        </select>
    );
}

type MultiProps = {
    field: Field;
    value: string[] | undefined;
    onChange: (v: string[]) => void;
};

export function ColumnsField({ field, value, onChange }: MultiProps) {
    const { upstreamSchema } = useContext(FieldContext);
    if (field.allowCustom && upstreamSchema.length === 0) {
        return <TypedColumns value={value ?? []} onChange={onChange} />;
    }
    const selected = new Set(value ?? []);
    const upstreamNames = new Set(upstreamSchema.map(c => c.name));
    // Selected columns that are no longer in the upstream. Render them too
    // (flagged "not in input") so the user can SEE and uncheck them. Without
    // this, a stale selection - e.g. an "order_id" left over after the
    // source was swapped to a file that doesn't have it - has no checkbox,
    // so it stays in the config invisibly and keeps failing the run with no
    // way to remove it from the UI.
    const stale = (value ?? []).filter(n => !upstreamNames.has(n));

    if (upstreamSchema.length === 0 && stale.length === 0) {
        return (
            <div className="field-input field-warning">
                No upstream schema. Connect an input to populate this list.
            </div>
        );
    }

    const toggle = (name: string) => {
        const next = new Set(selected);
        if (next.has(name)) next.delete(name);
        else next.add(name);
        onChange(Array.from(next));
    };

    return (
        <div className="field-columns">
            {upstreamSchema.map(c => (
                <label key={c.name} className="field-columns-row">
                    <input
                        type="checkbox"
                        checked={selected.has(c.name)}
                        onChange={() => toggle(c.name)}
                    />
                    <span className="field-columns-name">{c.name}</span>
                    <span className="field-columns-type">{c.type}</span>
                </label>
            ))}
            {/* An input nobody has inspected yet (a source never autodetected) has no columns to judge a
                pick against: the selection is shown as chosen, not struck out as missing. */}
            {stale.map(name => (
                <label key={name} className={upstreamSchema.length ? 'field-columns-row field-columns-stale' : 'field-columns-row'}>
                    <input type="checkbox" checked onChange={() => toggle(name)} />
                    <span className="field-columns-name">{name}</span>
                    <span className="field-columns-type">{upstreamSchema.length ? 'not in input' : ''}</span>
                </label>
            ))}
        </div>
    );
}
