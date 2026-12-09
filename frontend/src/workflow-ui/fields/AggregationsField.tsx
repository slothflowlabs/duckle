import { useContext } from 'react';
import { X } from 'lucide-react';
import { FieldContext } from './FieldContext';
import { AGG_FUNCTIONS, readAggregation, type Aggregation, type AggregationFunction, type Field } from './types';


type Props = {
    field?: Field;
    value: Aggregation[] | undefined;
    onChange: (v: Aggregation[]) => void;
};

export function AggregationsField({ field, value, onChange }: Props) {
    const { upstreamSchema } = useContext(FieldContext);
    // Rows an agent or a hand-written file spelled { function, alias } show what the engine will run,
    // and any edit writes them back in the form's own keys.
    const aggs = (value ?? []).map(readAggregation);
    // A field may offer fewer functions (a scale-out scan splits only those
    // that combine from partials), and may take a typed column where there is
    // no upstream to pick from (a source reads its own files).
    const functions: string[] = field?.options?.map(o => o.value) ?? AGG_FUNCTIONS;
    const typeColumn = !!field?.allowCustom && upstreamSchema.length === 0;

    const add = () => {
        const first = upstreamSchema[0];
        if (!first) {
            onChange([...aggs, { column: '', func: 'count', output: 'count' }]);
            return;
        }
        onChange([
            ...aggs,
            {
                column: first.name,
                func: 'sum',
                output: 'sum_' + first.name,
            },
        ]);
    };

    const update = (i: number, patch: Partial<Aggregation>) => {
        onChange(aggs.map((a, idx) => (idx === i ? { ...a, ...patch } : a)));
    };

    const remove = (i: number) => {
        onChange(aggs.filter((_, idx) => idx !== i));
    };

    return (
        <div className="field-aggregations">
            <div className="field-agg-toolbar">
                <span className="field-agg-count">
                    {aggs.length} aggregation{aggs.length === 1 ? '' : 's'}
                </span>
                <button type="button" className="schema-add" onClick={add}>
                    + Add aggregation
                </button>
            </div>
            {aggs.length === 0 ? (
                <div className="field-agg-empty">
                    No aggregations defined. Click <b>+ Add aggregation</b> to compute SUM, COUNT,
                    AVG, MIN, MAX, etc.
                </div>
            ) : (
                <div className="field-agg-table">
                    <div className="field-agg-row field-agg-header">
                        <div>Column</div>
                        <div>Function</div>
                        <div>Output</div>
                        <div />
                    </div>
                    {aggs.map((a, i) => (
                        <div className="field-agg-row" key={i}>
                            {typeColumn ? (
                                <input
                                    type="text"
                                    className="schema-input"
                                    value={a.column}
                                    placeholder="column (empty: rows)"
                                    spellCheck={false}
                                    onChange={e => {
                                        const col = e.target.value;
                                        update(i, {
                                            column: col,
                                            output:
                                                a.output && a.output !== a.func + '_' + a.column
                                                    ? a.output
                                                    : a.func + '_' + col,
                                        });
                                    }}
                                />
                            ) : (
                            <select
                                className="schema-input"
                                value={a.column}
                                onChange={e => {
                                    const col = e.target.value;
                                    update(i, {
                                        column: col,
                                        output:
                                            a.output && a.output !== a.func + '_' + a.column
                                                ? a.output
                                                : a.func + '_' + col,
                                    });
                                }}
                            >
                                <option value="">- column -</option>
                                {upstreamSchema.map(c => (
                                    <option key={c.name} value={c.name}>
                                        {c.name}
                                    </option>
                                ))}
                                {a.column &&
                                !upstreamSchema.some(c => c.name === a.column) ? (
                                    <option value={a.column}>
                                        {a.column}{upstreamSchema.length ? '  (not in input)' : ''}
                                    </option>
                                ) : null}
                            </select>
                            )}
                            <select
                                className="schema-input"
                                value={a.func}
                                onChange={e =>
                                    update(i, {
                                        func: e.target.value as AggregationFunction,
                                        output:
                                            a.output && a.output !== a.func + '_' + a.column
                                                ? a.output
                                                : (e.target.value as string) + '_' + a.column,
                                    })
                                }
                            >
                                {functions.map(f => (
                                    <option key={f} value={f}>
                                        {f}
                                    </option>
                                ))}
                            </select>
                            <input
                                type="text"
                                className="schema-input"
                                value={a.output}
                                onChange={e => update(i, { output: e.target.value })}
                                spellCheck={false}
                            />
                            <button
                                type="button"
                                className="schema-remove"
                                onClick={() => remove(i)}
                                aria-label="Remove"
                            >
                                <X size={12} />
                            </button>
                        </div>
                    ))}
                </div>
            )}
        </div>
    );
}
