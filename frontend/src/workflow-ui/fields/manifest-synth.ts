import { PALETTE, type ComponentDef } from '../palette-data';
import type {
    ComponentManifest,
    Field,
    FieldCondition,
    FormSection,
    NodePorts,
    SchemaSource,
    SelectOption,
    AutodetectResult,
} from './types';

type PaletteEntry = { categoryId: string; groupId: string; comp: ComponentDef };

function findPaletteEntry(componentId: string): PaletteEntry | null {
    for (const cat of PALETTE) {
        for (const grp of cat.groups) {
            for (const comp of grp.components) {
                if (comp.id === componentId) {
                    return { categoryId: cat.id, groupId: grp.id, comp };
                }
            }
        }
    }
    // Back-compat: the four basic join types were consolidated into a single
    // 'xf.join' palette node (#153). Pipelines saved with the old per-type ids
    // still resolve here - keeping their properties panel, ports and subtitle
    // working - and the id suffix seeds the joinType dropdown, while the engine
    // still routes the old componentId. Cross/spatial/lookup/semi/anti stay as
    // real palette entries and are matched by the loop above.
    const legacyJoin = /^xf\.join\.(inner|left|right|full)$/.exec(componentId);
    if (legacyJoin) {
        const label: Record<string, string> = {
            inner: 'Inner Join',
            left: 'Left Join',
            right: 'Right Join',
            full: 'Full Outer Join',
        };
        return {
            categoryId: 'transforms',
            groupId: 'xf.join',
            comp: {
                id: componentId,
                label: label[legacyJoin[1]] ?? 'Join',
                kind: 'transform',
                availability: 'available',
            },
        };
    }
    return null;
}

import { tauriAutodetect } from '../../tauri-bridge';

function placeholderAutodetect(format?: string): (
    props: Record<string, unknown>,
) => Promise<AutodetectResult> {
    return async (props: Record<string, unknown>) => {
        // Always ask the real Rust engine when we know the format. The engine
        // decides what "where to look" means per connector (path, database,
        // catalog, host, account, endpoint, ...); gating on a fixed set of
        // location prop names here silently excluded connectors whose key was
        // not in the list (oracle `connect`, clickhouse `endpoint`, bigquery
        // `project`, ...) and dropped them to a fake schema (issue #148).
        // tauriAutodetect throws on a desktop engine failure so the caller can
        // surface the real reason; it returns null only in the web editor.
        if (format) {
            const real = await tauriAutodetect(format, props);
            if (real) return { columns: real.columns, sampleRows: real.sampleRows };
        }
        // No desktop engine (web editor) or unknown format: return an empty
        // schema so the user declares columns manually. Never fabricate
        // col_1/col_2/col_3 - that fake schema is what issue #148 reported.
        return { columns: [], sampleRows: [] };
    };
}

// Field helpers ---------------------------------------------------------

// DuckDB's CSV reader accepts over a thousand encoding names, under ICU
// spellings that are easy to get wrong - `KOI8_R` not `KOI8-R`, `EUC_KR` not
// `EUC-KR`, `iso-8859_2-1999` not `ISO-8859-2`, and a wrong spelling is a hard
// "does not support the encoding" error rather than a fallback. So the list
// carries the names people actually need, spelled the way DuckDB accepts them,
// and the field stays typable for the rest. Every value below was checked
// against DuckDB 1.5.4 - not only accepted, but read back correctly.
//
// BIG5 is NOT offered, and the engine refuses it: 1.5.4 accepts the name and
// then maps the newline byte to a character, so the whole file arrives as one
// line - zero rows, with the file's contents as column names, on a green run.
// Accepted-but-wrong is the dangerous shape here; a wrong spelling is a hard
// error and therefore safe.
export const encodingField = (): Field => ({
    key: 'encoding',
    label: 'Encoding',
    kind: 'select',
    allowCustom: true,
    placeholder: 'utf-8',
    defaultValue: 'utf-8',
    description:
        'DuckDB accepts any ICU encoding name; the list is the common ones. A name it does not know is an error, not a fallback.',
    options: [
        { label: 'UTF-8', value: 'utf-8' },
        { label: 'UTF-16', value: 'utf-16' },
        { label: 'Latin-1  (ISO-8859-1)', value: 'latin-1' },
        { label: 'Windows-1252  Western', value: 'windows-1252' },
        { label: 'Windows-1250  Central European', value: 'CP1250' },
        { label: 'Windows-1251  Cyrillic', value: 'CP1251' },
        { label: 'Windows-1253  Greek', value: 'CP1253' },
        { label: 'Windows-1254  Turkish', value: 'CP1254' },
        { label: 'Windows-1255  Hebrew', value: 'CP1255' },
        { label: 'Windows-1256  Arabic', value: 'CP1256' },
        { label: 'Windows-1257  Baltic', value: 'CP1257' },
        { label: 'Windows-1258  Vietnamese', value: 'CP1258' },
        { label: 'ISO-8859-2  Central European', value: 'iso-8859_2-1999' },
        { label: 'ISO-8859-5  Cyrillic', value: 'iso-8859_5-1999' },
        { label: 'ISO-8859-7  Greek', value: 'iso-8859_7-1987' },
        { label: 'ISO-8859-15  Western with euro', value: 'iso-8859_15-1999' },
        { label: 'Shift-JIS  Japanese', value: 'SHIFT_JIS' },
        { label: 'EUC-JP  Japanese', value: 'EUC_JP' },
        { label: 'EUC-KR  Korean', value: 'EUC_KR' },
        { label: 'GB18030  Simplified Chinese', value: 'GB18030' },
        { label: 'KOI8-R  Cyrillic', value: 'KOI8_R' },
        { label: 'CP852  DOS Central European', value: 'CP852' },
        { label: 'CP866  DOS Cyrillic', value: 'CP866' },
        { label: 'CP437  DOS US', value: 'CP437' },
    ],
});

/// The delimiter a delimited-text reader splits on.
///
/// Typable as well as pickable: a delimiter is whatever the system that wrote
/// the file chose, and no list of options closes that set. DuckDB's `delim`
/// takes a string rather than a character, so `||` and `<=>` are as valid as
/// `,` - both measured against DuckDB 1.5.4.
export const delimiterField = (defaultValue: string): Field => ({
    key: 'delimiter',
    label: 'Delimiter',
    kind: 'select',
    allowCustom: true,
    placeholder: 'pick one, or type it - any length',
    defaultValue,
    options: [
        { label: 'Comma  ,', value: ',' },
        { label: 'Tab  \\t', value: '\t' },
        { label: 'Semicolon  ;', value: ';' },
        { label: 'Pipe  |', value: '|' },
        { label: 'Space', value: ' ' },
        { label: 'Colon  :', value: ':' },
        { label: 'Caret  ^', value: '^' },
        { label: 'Tilde  ~', value: '~' },
        { label: 'Hash  #', value: '#' },
        { label: 'Unit separator  0x1F', value: '' },
    ],
    description:
        'Leave blank to let DuckDB sniff it. Anything not listed can be typed in, including a multi-character delimiter such as || or <=>.',
});

// #367: a line-oriented file appends by adding the staged rows to its end
// (builders.rs append_refusal says where it cannot).
const APPENDING_FILE_SINKS = new Set(['snk.tsv', 'snk.json', 'snk.jsonl']);

const writeModeField = (componentId?: string): Field => ({
    key: 'mode',
    label: 'Write mode',
    kind: 'select',
    defaultValue: 'overwrite',
    // "Error if exists" was here and no file-sink builder reads `mode`: a COPY
    // always replaces, so the option that promised to refuse a write silently
    // performed one. build_sink_sql now refuses it rather than replacing.
    options: [
        { label: 'Overwrite', value: 'overwrite' },
        ...(componentId && APPENDING_FILE_SINKS.has(componentId)
            ? [{ label: 'Append (add rows to the end)', value: 'append' }]
            : []),
    ],
    ...(componentId && APPENDING_FILE_SINKS.has(componentId)
        ? { description: 'Append adds this run\'s rows to the end of the file, and writes the header only when it makes the file; rows whose columns are not the file\'s are refused. A compressed, partitioned or remote path cannot be appended to.' }
        : {}),
});

// How a cloud storage node signs in: the keys typed here, or, for S3, the
// S3-compatible stores and Azure, whatever identity the run has where it runs,
// with no key in the pipeline. GCS stays keys only: DuckDB 2.0.0 reads it with
// HMAC keys and has no Google credential chain (its "chain" for GCS is AWS's).
// Azure's secret is made from an account name and key (lib.rs secret_statement),
// which is what this offers it; the access/secret pair it used to get was never read.
export const storageAuthFields = (componentId: string, withSessionToken: boolean): Field[] => {
    const family = componentId.split('.')[1];
    const azure = family === 'azureblob';
    if (family === 'gcs') {
        return [
            { key: 'accessKey', label: 'Access key', kind: 'text' },
            { key: 'secretKey', label: 'Secret key', kind: 'text', placeholder: '••••••••' },
            ...(withSessionToken ? [{ key: 'sessionToken', label: 'Session token', kind: 'text' } as Field] : []),
        ];
    }
    const keysOnly = { visibleWhen: { key: 'cloudAuth', equals: 'keys' } };
    const signIn: Field = {
        key: 'cloudAuth',
        label: 'Sign in with',
        kind: 'select',
        defaultValue: 'keys',
        options: [
            { label: azure ? 'Account key' : 'Access keys', value: 'keys' },
            { label: azure ? 'Managed identity / Azure CLI' : 'IAM role / environment', value: 'environment' },
        ],
        description: azure
            ? 'The environment signs in as the identity the run has where it runs - a managed or workload identity, an Azure CLI login, or AZURE_* variables - with no key in the pipeline.'
            : 'The environment uses the AWS identity the run has where it runs - an instance or container role, IRSA, SSO, a profile or AWS_* variables - with no key in the pipeline. A run with none stops before it reads anything.',
    };
    if (azure) {
        return [
            { key: 'accountName', label: 'Storage account', kind: 'text', placeholder: 'mystorageaccount' },
            signIn,
            { key: 'accountKey', label: 'Account key', kind: 'text', placeholder: '••••••••', ...keysOnly },
        ];
    }
    return [
        signIn,
        { key: 'accessKey', label: 'Access key', kind: 'text', ...keysOnly },
        { key: 'secretKey', label: 'Secret key', kind: 'text', placeholder: '••••••••', ...keysOnly },
        ...(withSessionToken ? [{ key: 'sessionToken', label: 'Session token', kind: 'text', ...keysOnly } as Field] : []),
    ];
};

// Where an Athena node runs and how it signs in: the source and the Run in
// Athena step share them (engine: plan/builders.rs athena_attach).
export const athenaFields = (componentId: string): Field[] => [
    { key: 'region', label: 'Region', kind: 'text', required: true, placeholder: 'us-east-1' },
    {
        key: 'workgroup', label: 'Workgroup', kind: 'text', defaultValue: 'primary',
        description: 'Athena\'s DuckDB engine is a preview: the AWS account must be enabled for it, and the workgroup must keep query results (Athena-managed storage or an S3 location).',
    },
    { key: 'catalog', label: 'Data catalog', kind: 'text', defaultValue: 'AwsDataCatalog' },
    { key: 'database', label: 'Database', kind: 'text', placeholder: 'analytics', description: 'Where table names without a database resolve.' },
    ...storageAuthFields(componentId, true),
];

// Validate-before-insert / dead-letter for DB sinks (#101): split rows that
// cannot be cast to the declared column types off to a file instead of failing
// the whole load. Needs a declared schema on the node.
export const deadLetterFields = (): Field[] => [
    {
        key: 'validateBeforeInsert',
        label: 'Validate before insert (dead-letter bad rows)',
        kind: 'bool',
        defaultValue: false,
        description:
            'Before writing, split off rows whose values do not match the declared column types. Valid rows are inserted; rejected rows are written to the dead-letter file with a __rejected_at stamp. Requires a declared schema on this node.',
    },
    {
        key: 'deadLetterPath',
        label: 'Dead-letter file',
        kind: 'text',
        placeholder: 'rejected.parquet',
        description: 'Where rejected rows go when Validate before insert is on. Required when it is enabled.',
    },
    {
        key: 'deadLetterFormat',
        label: 'Dead-letter format',
        kind: 'select',
        defaultValue: 'parquet',
        options: [
            { label: 'Parquet', value: 'parquet' },
            { label: 'CSV', value: 'csv' },
            { label: 'JSON', value: 'json' },
        ],
    },
];

// Write-mode + conflict-columns for driver DB sinks that support MERGE upsert
// (SQL Server, Oracle, Snowflake). Upsert MERGEs on the conflict columns.
const upsertModeFields = (supportsMerge = false): Field[] => [
    {
        key: 'mode',
        label: 'Write mode',
        kind: 'select',
        defaultValue: 'overwrite',
        options: [
            { label: 'Overwrite (create / append)', value: 'overwrite' },
            { label: 'Append (insert)', value: 'append' },
            { label: 'Truncate + insert', value: 'truncate' },
            { label: 'Upsert (MERGE on key)', value: 'upsert' },
            // Merge is only offered for DuckDB-native targets (issue #39).
            ...(supportsMerge
                ? [{ label: 'Merge (update only provided columns)', value: 'merge' }]
                : []),
        ],
        description: supportsMerge
            ? 'Upsert replaces whole rows (delete-by-key + re-insert). Merge updates only the columns the source provides and inserts new rows, leaving other target columns untouched (issue #39).'
            : 'Upsert runs a MERGE: update rows that match the conflict columns, insert the rest.',
    },
    {
        key: 'conflictColumns',
        label: 'Conflict columns (upsert key)',
        kind: 'columns',
        description: 'Key columns to match on for Upsert / MERGE. Required when Write mode is Upsert.',
    },
    {
        key: 'deleteColumn',
        label: 'Delete flag column (optional)',
        kind: 'text',
        placeholder: '_change_type',
        description:
            'Upsert only: rows whose value in this column equals the Delete value are removed from the target by key instead of upserted. Wire a CDC Diff / DuckLake CDC change-type column here to propagate deletes.',
    },
    {
        key: 'deleteValue',
        label: 'Delete flag value',
        kind: 'text',
        defaultValue: 'delete',
        description: 'The value in the delete flag column that marks a row for deletion. The default, "delete", also takes "deleted", so a change feed from DuckLake CDC or from xf.cdc.diff deletes as it is; a value set here matches only itself.',
    },
];

// snk.parquet only. When the upstream is a source that can produce Parquet
// itself (today: Oracle), letting it write this file skips a decode and
// re-encode of every cell. Off by default because the source's writer does not
// compress as well as DuckDB's - measured on a 232-column extract, the run went
// 74s to 57s but the file went 275 MB to 945 MB.
const directWriteField = (): Field => ({
    key: 'directWrite',
    label: 'Write directly from the source',
    kind: 'bool',
    defaultValue: false,
    description:
        'Skip the intermediate pass and let a capable upstream source write this file itself. Faster, but the file is usually larger than DuckDB would write for the same compression. Ignored when the upstream cannot do it, in which case the normal path runs.',
});

// A cloud sink reads Compression for Parquet only (build_cloud_sink strips it
// before a CSV or JSON write), so it is shown only while the format is Parquet.
const compressionField = (): Field => ({
    key: 'compression',
    label: 'Compression (Parquet)',
    kind: 'select',
    defaultValue: 'none',
    options: [
        { label: 'None', value: 'none' },
        { label: 'Gzip', value: 'gzip' },
        { label: 'Zstd', value: 'zstd' },
        { label: 'Snappy', value: 'snappy' },
    ],
    visibleWhen: { key: 'format', equals: 'parquet' },
});

// The codecs a CSV or JSON COPY can write, read by build_csv_sink and
// build_json_sink. This dropdown used to be offered on every file sink with
// Snappy among the choices, and no builder read it, so every pick wrote a plain
// file. Excel, QVD, YAML and TOML have no compression to set, so they no longer
// show one.
const TEXT_COMPRESSING_SINKS = new Set(['snk.tsv', 'snk.json', 'snk.jsonl']);

const textCompressionField = (): Field => ({
    key: 'compression',
    label: 'Compression',
    kind: 'select',
    defaultValue: 'none',
    options: [
        { label: 'None', value: 'none' },
        { label: 'Gzip', value: 'gzip' },
        { label: 'Zstd', value: 'zstd' },
    ],
    description:
        'Gzip or Zstd compresses the file whatever it is called. None leaves it to the name: a path ending .gz or .zst is still compressed. A compressed file cannot be appended to.',
});

// The quote and escape a CSV or TSV sink writes with, read by build_csv_sink.
// None writes every value exactly as it is: no quoting, so nothing to escape.
export const sinkQuoteFields = (): Field[] => [
    {
        key: 'quoteChar',
        label: 'Quote character',
        kind: 'select',
        defaultValue: '"',
        options: [
            { label: 'Double quote  "', value: '"' },
            { label: "Single quote  '", value: "'" },
            { label: 'None (each value as it is)', value: '' },
        ],
        description:
            'Wraps a value that holds the delimiter, the quote or a line break. None writes every value exactly as it is, with no quoting and so no escaping: a tab or a line break in a value goes out as it is.',
    },
    {
        key: 'escapeChar',
        label: 'Escape character',
        kind: 'select',
        defaultValue: '',
        options: [
            { label: 'Repeat the quote', value: '' },
            { label: 'Backslash  \\', value: '\\' },
        ],
        description: 'Written before a quote inside a quoted value. Not used when the quote is None.',
    },
];

// Inline SQL, the SQL source and the SQL sink all read this (attach_prelude).
const loadExtensionsField = (): Field => ({
    key: 'loadExtensions',
    label: 'Load extensions',
    kind: 'text',
    placeholder: 'h3, a5, opendal',
    description:
        'Comma-separated DuckDB extensions to INSTALL + LOAD before the SQL runs, so it can use the wider DuckDB ecosystem. One the core repository does not serve (h3, a5, opendal ...) installs from the community repository. Names are sanitized to letters / digits / underscore.',
});

// Map a database component to the saved-connection kind its picker should
// offer. Wire-compatible engines reuse a base kind (Cockroach speaks the
// Postgres protocol; OpenSearch speaks the Elasticsearch API).
//
// A component NOT listed here falls back to its own family (see
// connectionKindFor), not to an unfiltered picker. Falling back to "anything"
// meant src.db2, src.jdbc, src.pgvector, src.pinecone, src.qdrant,
// src.weaviate, src.chroma, src.milvus, snk.jdbc, snk.pgvector and snk.chroma
// all offered every saved connection in the workspace - so a REST connection
// could be picked on a JDBC node, which copies its `url` onto the node and
// produces a failure with no obvious cause.
const CONNECTION_KIND_FOR: Record<string, string> = {
    'src.postgres': 'postgres', 'snk.postgres': 'postgres',
    'src.cockroach': 'postgres', 'snk.cockroach': 'postgres',
    'src.redshift': 'redshift', 'snk.redshift': 'redshift',
    'src.mysql': 'mysql', 'snk.mysql': 'mysql',
    'src.mariadb': 'mariadb', 'snk.mariadb': 'mariadb',
    'src.sqlserver': 'sqlserver', 'snk.sqlserver': 'sqlserver',
    // Synapse is the same TDS connection under another name.
    'src.synapse': 'sqlserver', 'snk.synapse': 'sqlserver',
    'src.oracle': 'oracle', 'snk.oracle': 'oracle',
    'src.clickhouse': 'clickhouse', 'snk.clickhouse': 'clickhouse',
    'src.mongodb': 'mongodb', 'snk.mongodb': 'mongodb',
    'src.redis': 'redis', 'snk.redis': 'redis',
    'src.elastic': 'elastic', 'snk.elastic': 'elastic',
    'src.opensearch': 'elastic', 'snk.opensearch': 'elastic',
    'src.kafka': 'kafka', 'snk.kafka': 'kafka',
    'src.salesforce': 'salesforce', 'snk.salesforce': 'salesforce',
    'snk.salesforce.bulk': 'salesforce', 'src.salesforce.bulk': 'salesforce',
};

// #166 stage 2: unlike every other kind, a Salesforce saved connection is
// NOT copied into the node - the node keeps only this ref and the host
// resolves + decrypts it at run time, so the secret never lands in the
// pipeline JSON. Hence the different description.
const salesforceConnectionRefField = (): Field => ({
    key: 'connectionRef',
    label: 'Saved connection',
    kind: 'connection-ref',
    accepts: ['salesforce'],
    description:
        'Pick a saved Salesforce connection (Connections folder). Resolved and decrypted at run time; inline auth fields hide while one is set.',
});

// visibleWhen building block: show an inline auth field only while NO saved
// connection is picked (a cleared picker stores '', which counts as empty).
// Salesforce-only for now; the mechanism is generic (fields/visibility.ts).
const whenNoConnection = (): FieldCondition => ({ key: 'connectionRef', empty: true });

// "Pick a saved connection" dropdown. Placed at the TOP of a credential block
// so it reads as the primary way to fill the fields below (issue #30).
// `acceptKind` filters the list to compatible saved connections.
const connectionRefField = (acceptKind?: string): Field => ({
    key: 'connectionRef',
    label: 'Saved connection',
    kind: 'connection-ref',
    accepts: acceptKind ? [acceptKind] : undefined,
    description: 'Pick a connection from the Connections folder to auto-fill the fields below.',
});

// #256: transport is a SEPARATE picker from the auth connection. It has to use
// its own key: on src.rest and its aliases `connectionRef` is already spent on
// the kind:'rest' auth connection.
const transportRefField = (): Field => ({
    key: 'transportRef',
    label: 'HTTP transport',
    kind: 'connection-ref',
    accepts: ['http'],
    description: 'Pick a saved HTTP transport to apply a proxy, timeouts, a User-Agent, a request pace and cookie keeping without setting them on every node. Anything you set here on the node wins over the connection.',
});

const credentialFields = (acceptKind?: string): Field[] => [
    connectionRefField(acceptKind),
    { key: 'username', label: 'Username', kind: 'text' },
    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
];

const DB_PORTS: Record<string, number> = {
    'src.postgres': 5432,
    'snk.postgres': 5432,
    'src.mysql': 3306,
    'snk.mysql': 3306,
    'src.mariadb': 3306,
    'snk.mariadb': 3306,
    'src.sqlserver': 1433,
    'snk.sqlserver': 1433,
    'src.oracle': 1521,
    'snk.oracle': 1521,
    'src.db2': 50000,
    'src.clickhouse': 8123,
    'snk.clickhouse': 8123,
    'src.cockroach': 26257,
    'src.mongodb': 27017,
    'snk.mongodb': 27017,
    'src.cassandra': 9042,
    'src.scylla': 9042,
    'src.redis': 6379,
    'snk.redis': 6379,
    'src.elastic': 9200,
    'snk.elastic': 9200,
    'src.opensearch': 9200,
    'snk.opensearch': 9200,
    'src.couchdb': 5984,
    'src.kafka': 9092,
    'snk.kafka': 9092,
    'src.pulsar': 6650,
    'snk.pulsar': 6650,
    'src.nats': 4222,
    'snk.nats': 4222,
    'src.rabbit': 5672,
};

// The saved-connection kind a component's picker should offer: the explicit
// mapping when there is one, otherwise the component's own family. `src.db2`
// offers db2 connections, not every connection in the workspace.
export const connectionKindFor = (componentId: string): string | undefined =>
    CONNECTION_KIND_FOR[componentId] ?? componentId.split('.')[1] ?? undefined;

const dbConnectionFields = (componentId: string): Field[] => [
    connectionRefField(connectionKindFor(componentId)),
    { key: 'host', label: 'Host', kind: 'text', required: true, placeholder: 'localhost' },
    {
        key: 'port',
        label: 'Port',
        kind: 'integer',
        defaultValue: DB_PORTS[componentId] ?? 0,
    },
    { key: 'database', label: 'Database', kind: 'text', required: true, placeholder: 'mydb' },
    { key: 'username', label: 'Username', kind: 'text' },
    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
];

// Postgres wire-family ids that accept libpq TLS / advanced options (issue
// #161). All of these ATTACH through the DuckDB postgres extension, so the same
// sslmode / cert / connect_timeout / options params flow through to libpq.
const PG_ADVANCED_IDS = new Set([
    'src.postgres', 'snk.postgres', 'src.postgres.cdc',
    'src.cockroach', 'snk.cockroach',
    'src.redshift', 'snk.redshift',
    'src.pgvector', 'snk.pgvector',
]);

// libpq advanced / TLS connection fields (issue #161). Grouped into their own
// collapsible section (default collapsed) so the common case stays clean, but
// TLS-enforced servers (sslmode=require / verify-full) and client-cert auth are
// reachable without hand-writing a raw connection string. The keys match the
// props the engine's db_attach reads.
const pgAdvancedFields = (): Field[] => [
    {
        key: 'sslmode',
        label: 'SSL mode',
        kind: 'select',
        defaultValue: '',
        options: [
            { label: 'Default (driver negotiates)', value: '' },
            { label: 'disable', value: 'disable' },
            { label: 'allow', value: 'allow' },
            { label: 'prefer', value: 'prefer' },
            { label: 'require', value: 'require' },
            { label: 'verify-ca', value: 'verify-ca' },
            { label: 'verify-full', value: 'verify-full' },
        ],
        description: 'libpq sslmode. Use require (or verify-ca / verify-full) for servers that enforce TLS.',
    },
    {
        key: 'sslrootcert',
        label: 'SSL root cert',
        kind: 'file-path',
        description: 'CA certificate file (libpq sslrootcert). Required for verify-ca / verify-full.',
    },
    {
        key: 'sslcert',
        label: 'SSL client cert',
        kind: 'file-path',
        description: 'Client certificate file for certificate-based auth (libpq sslcert).',
    },
    {
        key: 'sslkey',
        label: 'SSL client key',
        kind: 'file-path',
        description: 'Client private-key file (libpq sslkey).',
    },
    {
        key: 'connectTimeout',
        label: 'Connect timeout (s)',
        kind: 'integer',
        description: 'Maximum seconds to wait for a connection (libpq connect_timeout).',
    },
    {
        key: 'options',
        label: 'Session options',
        kind: 'text',
        placeholder: '-c search_path=myschema',
        description: 'Command-line options sent to the server on connect (libpq options), e.g. set the search_path.',
    },
    {
        key: 'connParams',
        label: 'Extra parameters',
        kind: 'text',
        placeholder: 'key=value key2=value2',
        description: 'Any additional libpq parameters, appended verbatim to the connection string.',
    },
];

// Splice the advanced-connection section in right after the connection section
// (the one carrying the host field) so it reads as part of connection setup.
// Applied uniformly from synthesizeManifest regardless of which synth path
// (databases / warehouses / vector) built the base manifest.
function injectPgAdvancedSection(manifest: ComponentManifest): void {
    const section: FormSection = {
        label: 'Advanced connection (SSL)',
        fields: pgAdvancedFields(),
        collapsible: true,
        defaultCollapsed: true,
    };
    const connIdx = manifest.sections.findIndex(s => s.fields.some(f => f.key === 'host'));
    if (connIdx >= 0) manifest.sections.splice(connIdx + 1, 0, section);
    else manifest.sections.push(section);
}

// #256: the HTTP transport every HTTP-backed source honours.
//
// The engine already reads these four keys - `http_transport_from_props` in
// plan/builders.rs, applied by run_rest_source and run_html_source - but no
// component DECLARED them, so the only way to set a corporate proxy was to
// hand-edit the pipeline JSON. That is the mirror of the usual bug: not a form
// field nothing reads, but a setting the engine reads that no form offers.
//
// Injected from one place rather than added to thirty-four manifests, because
// the whole point of #256 is that transport is configured once rather than
// re-implemented per connector. The ids are exactly the branch in
// plan/mod.rs that builds a spec carrying `transport`; a Rust test keeps the
// two lists from drifting.
const HTTP_TRANSPORT_IDS = new Set([
    'src.rest', 'src.github', 'src.gitlab', 'src.airtable', 'src.notion',
    'src.hubspot', 'src.jira', 'src.stripe', 'src.sendgrid', 'src.mailchimp',
    'src.pipedrive', 'src.segment', 'src.salesforce', 'src.xero',
    'src.quickbooks', 'src.zendesk', 'src.shopify', 'src.intercom',
    'src.couchdb', 'src.odata', 'src.sap', 'src.soap', 'src.asana',
    'src.trello', 'src.clickup', 'src.slack', 'src.discord', 'src.twilio',
    'src.telegram', 'src.dhis2', 'src.graphql', 'src.linear', 'src.monday',
    'src.html',
]);

// The GraphQL family is a different request shape wearing the same
// synthesizer. Its arm in plan/mod.rs BUILDS the request body from `query` and
// `variables`, and neither was declared - so every src.graphql, src.linear and
// src.monday node the editor could produce failed at plan time on "query
// required", and the hand-written pipeline that did work was failed by
// `validate` for setting a property the checker believed was dead.
const graphqlRequestFields = (): Field[] => [
    {
        key: 'query',
        label: 'Query',
        kind: 'expression',
        required: true,
        rows: 8,
        monospace: true,
        placeholder: 'query Issues($first: Int) { issues(first: $first) { nodes { id title updatedAt } } }',
        description:
            'The GraphQL document to POST. Put {incremental} anywhere in it, or in a variable, to have the saved mark substituted before the request goes out.',
    },
    {
        key: 'variables',
        label: 'Variables (JSON)',
        kind: 'textarea',
        rows: 4,
        monospace: true,
        placeholder: '{ "first": 50 }',
        description:
            'Sent as the request variables. Must be a JSON object; anything that does not parse is sent as an empty one.',
    },
];

// What the REST arm reads and the GraphQL arm does not: it hardcodes the method
// to POST and builds the body itself, so both controls would change nothing.
const restMethodAndBodyFields = (): Field[] => [
    {
        key: 'method',
        label: 'Method',
        kind: 'select',
        defaultValue: 'GET',
        options: [
            { label: 'GET', value: 'GET' },
            { label: 'POST', value: 'POST' },
            { label: 'PUT', value: 'PUT' },
            { label: 'DELETE', value: 'DELETE' },
        ],
    },
    {
        key: 'body',
        label: 'Request body',
        kind: 'textarea',
        rows: 4,
        // #398: the method starts on GET, and a body sent with GET reached the
        // server as an empty request.
        description:
            'Sent with the method above, as application/json unless a Content-Type header says otherwise. Most servers ignore a body on GET, so choose POST (or PUT) when the API expects one. For an API that takes the page in the body, write {offset}, {page} or {page_size} where the value goes, for example {"page": {page}, "pageSize": {page_size}}: Offset and Page number paging then fill them in for each request instead of adding a query parameter.',
    },
];

const httpTransportFields = (): Field[] => [
    {
        key: 'httpProxy',
        label: 'Proxy URL',
        kind: 'text',
        placeholder: 'http://proxy.example.com:8080',
        description:
            'Overrides the workspace proxy for this node only. Credentials may be embedded as http://user:pass@host:port - use ${ENV:NAME} rather than typing them in.',
    },
    {
        key: 'httpUserAgent',
        label: 'User-Agent',
        kind: 'text',
        placeholder: 'duckle/1.0 (+https://duckle.org)',
        description: 'Some sites answer 403 to the default one.',
    },
    {
        key: 'httpConnectTimeoutSecs',
        label: 'Connect timeout (s)',
        kind: 'integer',
        placeholder: '30',
        description: 'How long to wait for the connection itself.',
    },
    {
        key: 'httpReadTimeoutSecs',
        label: 'Read timeout (s)',
        kind: 'integer',
        placeholder: '300',
        description:
            'How long a single read may stall before the request fails. A per-read deadline, not a deadline on the whole transfer, so a large download is unaffected while bytes keep arriving.',
    },
    {
        key: 'httpRequestsPerSecond',
        label: 'Max requests per second',
        kind: 'number',
        placeholder: '5',
        description:
            "Spaces this node's requests, across pages and parallel requests, to at most this many a second. Blank sends as fast as answers come. Either way, a 429 or 503 is waited out as the server asks and the request sent again, up to five times.",
    },
    {
        key: 'httpKeepCookies',
        label: 'Keep cookies between requests',
        kind: 'bool',
        description:
            "Sends back the cookies the server sets, such as a session the next page needs. Only on this node's requests in this run, never shared with another node or run.",
    },
];

// Appended rather than spliced next to a named field: these sources have no one
// field in common to anchor to, and transport is the last thing anyone sets.
function injectHttpTransportSection(manifest: ComponentManifest): void {
    manifest.sections.push({
        label: 'HTTP transport',
        fields: httpTransportFields(),
        collapsible: true,
        defaultCollapsed: true,
    });
}

const dbReadFields = (): Field[] => [
    {
        // #330: there was a third option here, "Incremental (by column)", and
        // choosing it made the run fail before it started -
        // build_relational_source refuses mode == "incremental" outright. The
        // Err stays as the guard for pipelines saved while it was offered; what
        // is removed is the offer. The `incrementalColumn` box that went with
        // it is gone for the same reason, and with it the capability matrix's
        // claim that these four sources do incremental reads.
        key: 'mode',
        label: 'Read mode',
        kind: 'select',
        defaultValue: 'table',
        options: [
            { label: 'Whole table', value: 'table' },
            { label: 'Custom SQL', value: 'sql' },
        ],
    },
    { key: 'schemaName', label: 'Schema', kind: 'text', placeholder: 'public' },
    { key: 'tableName', label: 'Table', kind: 'text', placeholder: 'orders' },
    {
        key: 'sql',
        label: 'SQL query',
        kind: 'expression',
        rows: 5,
        placeholder: 'SELECT * FROM orders WHERE status = $1',
    },
    // A `fetchSize` box was here. build_relational_source never reads it -
    // the round-trip size is DuckDB's, not ours to set.
];

// Read-mode fields shared by the ATTACH-backed duck sources (ducklake,
// motherduck, quack): read a whole table OR run a custom SQL query against the
// attached catalog. The engine's build_relational_source already honors
// mode=sql; this exposes the choice in the UI so all duck sources match
// src.duckdb's flexibility (issue #77).
const duckReadFields = (): Field[] => [
    {
        key: 'mode',
        label: 'Read mode',
        kind: 'select',
        defaultValue: 'table',
        options: [
            { label: 'Whole table', value: 'table' },
            { label: 'Custom SQL', value: 'sql' },
        ],
    },
    { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'main' },
    {
        key: 'tableName',
        label: 'Table',
        kind: 'text',
        placeholder: 'orders',
        description: 'Used when Read mode is Whole table.',
    },
    {
        key: 'sql',
        label: 'SQL query',
        kind: 'expression',
        rows: 5,
        placeholder: 'SELECT * FROM duckle_src.main.orders WHERE status = $1',
        description: 'Used when Read mode is Custom SQL. Reference the attached source as duckle_src. Note: a custom query is materialized through a parquet file, so predicate / projection pushdown into the source does not apply - put any filtering in this SQL rather than relying on a downstream Filter to limit the scan.',
    },
];

const dbWriteFields = (): Field[] => [
    { key: 'schemaName', label: 'Schema', kind: 'text', placeholder: 'public' },
    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
    {
        key: 'mode',
        label: 'Write mode',
        kind: 'select',
        defaultValue: 'overwrite',
        options: [
            { label: 'Create or replace', value: 'overwrite' },
            { label: 'Append (insert)', value: 'append' },
            { label: 'Upsert (insert on conflict / on duplicate key)', value: 'upsert' },
            { label: 'Truncate + insert', value: 'truncate' },
        ],
    },
    {
        key: 'conflictColumns',
        label: 'Conflict columns',
        kind: 'columns',
        description: 'Used in upsert mode: Postgres / Cockroach use these as ON CONFLICT keys; MySQL / MariaDB rely on the target table\'s existing UNIQUE / PRIMARY KEY index; DuckDB / SQLite match on these for a set-based delete + re-insert.',
    },
    {
        key: 'deleteColumn',
        label: 'Delete flag column (optional)',
        kind: 'text',
        placeholder: '_change_type',
        description:
            'Upsert only: rows whose value in this column equals the Delete value are removed from the target by key instead of upserted. Wire a CDC Diff / DuckLake CDC change-type column here to propagate deletes.',
    },
    {
        key: 'deleteValue',
        label: 'Delete flag value',
        kind: 'text',
        defaultValue: 'delete',
        description: 'The value in the delete flag column that marks a row for deletion. The default, "delete", also takes "deleted", so a change feed from DuckLake CDC or from xf.cdc.diff deletes as it is; a value set here matches only itself.',
    },
    ...deadLetterFields(),
];

// Synthesizers ---------------------------------------------------------

function base(
    comp: ComponentDef,
    sections: FormSection[],
    schemaSource: SchemaSource = 'autodetect',
): ComponentManifest {
    const kind: ComponentManifest['kind'] =
        comp.kind === 'source' || comp.kind === 'sink' ? comp.kind : 'transform';
    return {
        id: comp.id,
        kind,
        label: comp.label,
        description: comp.summary ?? defaultDescription(comp),
        schemaSource,
        autodetect:
            schemaSource === 'autodetect'
                ? placeholderAutodetect(formatFromComponent(comp.id))
                : undefined,
        sections,
        ports: portsForComponent(comp),
    };
}

/// Map a component id to the autodetect format the runtime understands.
function formatFromComponent(componentId: string): string | undefined {
    // Everything after the kind, not just the next segment: taking
    // `split('.')[1]` turned src.ducklake.changes into `ducklake`, so
    // Autodetect on DuckLake CDC probed a plain DuckLake source with CDC
    // properties and reported "autodetect failed for src.ducklake" - naming a
    // component the author had not chosen. The same applied to DuckLake Data
    // Diff and Maintenance, Salesforce Bulk and SAP RFC.
    const parts = componentId.split('.');
    if (parts.length < 2) return undefined;
    // src.csv -> csv, snk.parquet -> parquet, src.ducklake.changes ->
    // ducklake.changes.
    return parts.slice(1).join('.');
}

// Port topology per component ----------------------------------------------

const MAIN_IN: NodePorts['inputs'][number] = { id: 'main', label: 'main', type: 'main' };
const MAIN_OUT: NodePorts['outputs'][number] = { id: 'main', label: 'main', type: 'main' };
const REJECT_OUT: NodePorts['outputs'][number] = {
    id: 'reject',
    label: 'reject',
    type: 'reject',
    optional: true,
};

// Components that can actually FILL a reject port.
//
// The default below is `[MAIN_OUT, REJECT_OUT]`, so nearly every transform,
// control and quality component advertised one - and only these can produce the
// `<node>__reject` relation a wired edge reads. Wiring any of the others failed
// the whole run:
//
//     Catalog Error: Table with name t__reject does not exist!
//
// measured on a plain xf.distinct. Three producers exist and all three are here:
// build_reject_sql's own match arms; the REST family, which writes a reject
// relation when onParentError is "reject" (connectors.rs, the run_rest_source
// reject_policy branch); and external ext.* components, which get one on the
// same contract whether or not they wrote to it (#307).
//
// The GraphQL trio is deliberately absent even though it rides RestSourceSpec:
// its arm hardcodes on_parent_error to "fail", so it can never take that path.
const FILLS_REJECT = new Set([
    // build_reject_sql
    'src.csv', 'src.tsv', 'xf.filter',
    'qa.notnull', 'qa.outlier', 'qa.range', 'qa.refintegrity', 'qa.regex',
    'qa.schemavalidate', 'qa.unique',
    'xf.join', 'xf.join.inner', 'xf.join.spatial', 'xf.lookup', 'xf.lookup.outer',
    'xf.semi', 'xf.semi.join',
    // REST family: onParentError = reject
    'src.rest', 'src.github', 'src.gitlab', 'src.airtable', 'src.notion',
    'src.hubspot', 'src.jira', 'src.stripe', 'src.sendgrid', 'src.mailchimp',
    'src.pipedrive', 'src.segment', 'src.salesforce', 'src.xero', 'src.quickbooks',
    'src.zendesk', 'src.shopify', 'src.intercom', 'src.couchdb', 'src.odata',
    'src.sap', 'src.sap.rfc', 'src.soap', 'src.asana', 'src.trello', 'src.clickup',
    'src.slack', 'src.discord', 'src.twilio', 'src.telegram', 'src.dhis2',
]);

export function portsForComponent(comp: ComponentDef): NodePorts {
    const ports = portsForComponentRaw(comp);
    if (FILLS_REJECT.has(comp.id) || comp.id.startsWith('ext.')) return ports;
    const outputs = ports.outputs.filter(o => o.id !== 'reject');
    return outputs.length === ports.outputs.length ? ports : { ...ports, outputs };
}

function portsForComponentRaw(comp: ComponentDef): NodePorts {
    const id = comp.id;

    // Sub-flow boundaries. A Sub-flow node's own ports come from the pipeline
    // it runs (DuckleNode reads them through SubflowPortsContext).
    if (id === 'ctl.subflow.in') return { inputs: [], outputs: [MAIN_OUT] };
    if (id === 'ctl.subflow.out') return { inputs: [MAIN_IN], outputs: [] };
    // Before its pipeline is picked: a sub-flow may read its own rows and take
    // none in, and the engine names an input left unwired, so none is required.
    if (id === 'ctl.subflow') return { inputs: [{ ...MAIN_IN, optional: true }], outputs: [MAIN_OUT] };

    // Mapper - 1 main input, up to 3 lookup inputs, main + reject outputs
    if (id === 'xf.map') {
        return {
            inputs: [
                MAIN_IN,
                { id: 'lookup_1', label: 'lookup_1', type: 'lookup', optional: true },
                { id: 'lookup_2', label: 'lookup_2', type: 'lookup', optional: true },
                { id: 'lookup_3', label: 'lookup_3', type: 'lookup', optional: true },
            ],
            outputs: [MAIN_OUT, REJECT_OUT],
        };
    }

    // Filter rows: main input, pass output, single reject output.
    // Previously declared two outputs ('filter'/label "reject" and
    // 'reject'/label "errors") that both resolve to the same <node>__reject
    // relation in the engine (plan/graph.rs output_table_ref), so they were
    // duplicates with swapped labels - the orange non-italic one being the
    // giveaway (issue #120). Collapsed to the single canonical REJECT_OUT
    // (id 'reject', red, italic). The engine still maps the old 'filter'
    // handle to __reject, so already-saved pipelines keep running headlessly.
    if (id === 'xf.filter') {
        return {
            inputs: [MAIN_IN],
            outputs: [{ id: 'main', label: 'pass', type: 'main' }, REJECT_OUT],
        };
    }

    // Joins: driving + lookup inputs, matched + unmatched outputs
    if (
        id === 'xf.join' ||
        id.startsWith('xf.join.') ||
        id === 'xf.lookup' ||
        id === 'xf.semi' ||
        id === 'xf.anti'
    ) {
        // An anti join's MATCHED output already IS the unmatched rows, so a
        // second port labelled "unmatched" would mean the opposite thing on the
        // same node. A cross join has no predicate, so nothing is ever
        // unmatched. Both advertised the port and nothing could fill it: wiring
        // it failed the run with `Table with name <node>__reject does not
        // exist`. Every other member of the family now fills it.
        const hasUnmatched = id !== 'xf.anti' && id !== 'xf.join.cross';
        return {
            inputs: [
                { id: 'main', label: 'driving', type: 'main' },
                { id: 'lookup', label: 'lookup', type: 'lookup' },
            ],
            outputs: [
                { id: 'main', label: id === 'xf.anti' ? 'unmatched' : 'matched', type: 'main' },
                ...(hasUnmatched
                    ? [{ id: 'reject', label: 'unmatched', type: 'reject' as const, optional: true }]
                    : []),
            ],
        };
    }

    // Two-layer geometry overlays (#217 Clip, #218 Erase). The engine requires
    // the second layer - build_geo_clip / build_geo_erase fail with "needs a
    // clip/erase layer on the second input" - so without this the node cannot
    // be wired up at all and the transform is unusable from the canvas.
    //
    // No reject output: features that do not intersect (Clip), or that are
    // fully erased (Erase), are dropped rather than emitted on a second port.
    if (id === 'xf.geo.clip' || id === 'xf.geo.erase') {
        return {
            inputs: [
                { id: 'main', label: 'input layer', type: 'main' },
                {
                    id: 'lookup',
                    label: id === 'xf.geo.clip' ? 'clip layer' : 'erase layer',
                    type: 'lookup',
                },
            ],
            outputs: [MAIN_OUT],
        };
    }

    // Replicate - one in, multiple outs
    if (id === 'ctl.replicate') {
        return {
            inputs: [MAIN_IN],
            outputs: [
                { id: 'main_1', label: 'main 1', type: 'main' },
                { id: 'main_2', label: 'main 2', type: 'main' },
                { id: 'main_3', label: 'main 3', type: 'main', optional: true },
            ],
        };
    }

    // Merge streams - multiple inputs concatenated into one output
    if (id === 'ctl.merge') {
        return {
            inputs: [
                { id: 'main_1', label: 'left', type: 'main' },
                { id: 'main_2', label: 'right', type: 'main' },
                { id: 'main_3', label: 'extra', type: 'main', optional: true },
            ],
            outputs: [MAIN_OUT],
        };
    }

    // Switch - one in, conditional outs + else
    if (id === 'ctl.switch') {
        return {
            inputs: [MAIN_IN],
            outputs: [
                { id: 'case_1', label: 'case 1', type: 'main' },
                { id: 'case_2', label: 'case 2', type: 'main' },
                { id: 'case_3', label: 'case 3', type: 'main', optional: true },
                { id: 'default', label: 'else', type: 'main' },
            ],
        };
    }

    // Set operations - multiple inputs, one output
    if (id === 'xf.union' || id === 'xf.unionall' || id === 'xf.intersect' || id === 'xf.except') {
        return {
            inputs: [
                { id: 'main_1', label: 'left', type: 'main' },
                { id: 'main_2', label: 'right', type: 'main' },
                { id: 'main_3', label: 'extra', type: 'main', optional: true },
            ],
            outputs: [MAIN_OUT],
        };
    }

    // Iterate / foreach - emits per-row iteration
    if (id === 'ctl.iterate' || id === 'ctl.foreach') {
        return {
            inputs: [MAIN_IN],
            outputs: [{ id: 'iterate', label: 'iterate', type: 'iterate' }],
        };
    }

    // Run Job - optional upstream, pass-through out so several Run Job nodes
    // can be chained into a Master Job.
    if (id === 'ctl.runjob') {
        return {
            inputs: [{ id: 'main', label: 'main', type: 'main', optional: true }],
            outputs: [MAIN_OUT],
        };
    }

    // Parallelize - one input, multiple branch outputs that run concurrently;
    // each branch is an independent downstream subgraph.
    if (id === 'ctl.parallelize') {
        return {
            inputs: [MAIN_IN],
            outputs: [
                { id: 'main_1', label: 'branch 1', type: 'main' },
                { id: 'main_2', label: 'branch 2', type: 'main' },
                { id: 'main_3', label: 'branch 3', type: 'main', optional: true },
                { id: 'main_4', label: 'branch 4', type: 'main', optional: true },
            ],
        };
    }

    // Log / Warn - pass-through diagnostic: one input, one output.
    if (id === 'ctl.log' || id === 'ctl.warn') {
        return { inputs: [MAIN_IN], outputs: [MAIN_OUT] };
    }

    // Set Run Variable - pass-through: rows go through unchanged, and it can also
    // stand on its own with nothing wired in (a fixed value, or one from the clock).
    if (id === 'ctl.setvar') {
        return {
            inputs: [{ id: 'main', label: 'main', type: 'main', optional: true }],
            outputs: [{ id: 'main', label: 'main', type: 'main', optional: true }],
        };
    }

    // Die - one input; an optional output so a non-firing Die can still
    // chain downstream (it passes rows through when its condition is false).
    if (id === 'ctl.die') {
        return {
            inputs: [MAIN_IN],
            outputs: [{ id: 'main', label: 'main', type: 'main', optional: true }],
        };
    }

    // Record linkage + reconcile - main input + a reference (lookup) input,
    // single output (matched pairs / a report).
    if (id === 'qa.link' || id === 'qa.reconcile' || id === 'qa.block') {
        return {
            inputs: [MAIN_IN, { id: 'lookup', label: 'reference', type: 'lookup' }],
            outputs: [MAIN_OUT],
        };
    }
    // Profile / classify - single input, a report output (no reject port).
    if (id === 'qa.profile.adv' || id === 'qa.classify') {
        return { inputs: [MAIN_IN], outputs: [MAIN_OUT] };
    }

    // Referential integrity - main input + a reference (lookup) input; valid
    // rows pass, orphans (key absent from the reference) route to reject.
    if (id === 'qa.refintegrity') {
        return {
            inputs: [
                MAIN_IN,
                { id: 'lookup', label: 'reference', type: 'lookup' },
            ],
            outputs: [
                { id: 'main', label: 'valid', type: 'main' },
                { id: 'reject', label: 'orphans', type: 'reject' },
            ],
        };
    }

    // Quality validators - pass + reject
    if (comp.kind === 'quality') {
        return {
            inputs: [MAIN_IN],
            outputs: [
                { id: 'main', label: 'pass', type: 'main' },
                { id: 'reject', label: 'reject', type: 'reject' },
            ],
        };
    }

    // Incremental load - simple pass-through filter: one input, one output.
    if (id === 'xf.incremental') {
        return { inputs: [MAIN_IN], outputs: [MAIN_OUT] };
    }

    // CDC components - changed rows out + reject + optional unchanged
    if (id.startsWith('xf.cdc.')) {
        return {
            inputs: [
                { id: 'main', label: 'new', type: 'main' },
                { id: 'lookup', label: 'previous', type: 'lookup' },
            ],
            outputs: [
                { id: 'main', label: 'changed', type: 'main' },
                { id: 'filter', label: 'unchanged', type: 'filter', optional: true },
                REJECT_OUT,
            ],
        };
    }

    // #257: src.rest can take an OPTIONAL main input. Wire a parent endpoint's
    // rows into it and the node makes one request per row from its URL
    // template; leave it unconnected and it is the ordinary source it has
    // always been. Only the generic component gets the port - the vendor
    // aliases keep their plain source shape.
    if (id === 'src.rest') {
        // `optional` is load-bearing, and its absence is what made a plain REST
        // source unrunnable from the canvas: validatePipeline treats any input
        // without it as required, so an unconnected node was reported as "REST
        // has no upstream connection." and blocked the run. The engine never
        // required one - the same pipeline ran through MCP and the headless
        // runner - so the port declaration was the only thing saying otherwise.
        return { inputs: [{ ...MAIN_IN, optional: true }], outputs: [MAIN_OUT, REJECT_OUT] };
    }

    // Sources: outputs only
    if (comp.kind === 'source') {
        return {
            inputs: [],
            outputs: [MAIN_OUT, REJECT_OUT],
        };
    }

    // Sinks: inputs only. A single `main` input - the reject INPUT was
    // vestigial (nothing in the engine reads a node's reject input; a sink
    // always reads its main upstream), so it is not exposed (issue #119).
    // To persist rejected rows, wire a filter/validator's reject OUTPUT
    // into a sink's main input.
    if (comp.kind === 'sink') {
        return {
            inputs: [MAIN_IN],
            outputs: [],
        };
    }

    // An inline SQL node does not need an upstream: SQL that reads its own data
    // (read_json_auto, read_csv, an ATTACHed database) is self-contained, and the
    // engine already runs it - build_view_sql simply omits the `WITH input AS`
    // prefix when there is no main input. Marking the port required flagged
    // every such node as broken with no way to clear it, since the only other
    // toggle that silenced it, Pure SQL, stops the node producing a relation at
    // all. The genuine mistake - SQL that says `FROM input` with nothing wired -
    // is caught precisely in validation.ts instead.
    if (id === 'code.sql' || id === 'code.sqltemplate') {
        return {
            inputs: [{ ...MAIN_IN, optional: true }],
            outputs: [MAIN_OUT, REJECT_OUT],
        };
    }

    // Default transform / control / quality / custom: main in, main out, optional reject
    return {
        inputs: [MAIN_IN],
        outputs: [MAIN_OUT, REJECT_OUT],
    };
}

function defaultDescription(comp: ComponentDef): string {
    const kindLabel =
        comp.kind === 'source'
            ? 'Reads data from'
            : comp.kind === 'sink'
              ? 'Writes data to'
              : comp.kind === 'control'
                ? 'Controls flow with'
                : comp.kind === 'quality'
                  ? 'Validates / profiles data with'
                  : comp.kind === 'custom'
                    ? 'Runs custom code via'
                    : 'Transforms data with';
    return `${kindLabel} ${comp.label}.`;
}

function synthFileSource(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'src.gdb') {
        // Esri File Geodatabase (#205): a .gdb is a folder holding several
        // feature classes, read via the spatial extension's ST_Read with a
        // layer= argument.
        return base(comp, [
            {
                label: 'File Geodatabase',
                fields: [
                    {
                        key: 'path',
                        label: '.gdb path',
                        kind: 'file-path',
                        required: true,
                        filters: [
                            { name: 'File Geodatabase', extensions: ['gdb'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                        description: 'Path to the .gdb folder (an Esri File Geodatabase).',
                    },
                    {
                        key: 'layer',
                        label: 'Feature class (layer)',
                        kind: 'text',
                        description: 'The feature class to read. Leave blank to read the first layer.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.huggingface') {
        // Native Hugging Face dataset read via DuckDB's hf:// (httpfs). The
        // engine builds hf://datasets/<repo>[@<revision>]/<path>.
        return base(comp, [
            {
                label: 'Hugging Face dataset',
                fields: [
                    {
                        key: 'repo',
                        label: 'Dataset repo',
                        kind: 'text',
                        required: true,
                        placeholder: 'stanfordnlp/imdb',
                        description:
                            'The dataset id, e.g. stanfordnlp/imdb. The datasets/ prefix is added automatically.',
                    },
                    {
                        key: 'path',
                        label: 'File or glob',
                        kind: 'text',
                        required: true,
                        placeholder: '**/*.parquet',
                        description:
                            'Path within the repo: a single file (data/train-00000-of-00001.parquet) or a glob (*.parquet, **/*.parquet). CSV / JSON / Parquet are auto-detected.',
                    },
                    {
                        key: 'revision',
                        label: 'Revision / branch',
                        kind: 'text',
                        placeholder: 'main',
                        description:
                            "Optional branch, tag, or commit. Use ~parquet for the dataset viewer's auto-converted Parquet.",
                    },
                    {
                        key: 'token',
                        label: 'Access token',
                        kind: 'text',
                        secret: true,
                        placeholder: '${ENV:HF_TOKEN}',
                        description:
                            'Optional. A Hugging Face token for private or gated datasets. Use ${ENV:...} so no secret lands in the pipeline JSON.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.vortex') {
        // Vortex is a binary columnar file read via the duckle-lance sidecar;
        // just a path (no encoding/glob/format options).
        return base(comp, [
            {
                label: 'Vortex file',
                fields: [
                    {
                        key: 'path',
                        label: 'Path',
                        kind: 'file-path',
                        required: true,
                        filters: [
                            { name: 'Vortex', extensions: ['vortex'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                    },
                ],
            },
        ]);
    }
    const ext = comp.id.split('.').pop() ?? 'txt';
    // The component id rarely matches the on-disk extension (src.excel ->
    // .xlsx, not ".excel"; issue #18). Map the known mismatches; everything
    // else uses the id suffix as before.
    const EXT_OVERRIDES: Record<string, string[]> = {
        'src.excel': ['xlsx', 'xls'],
    };
    // src.spatial reads many geo formats via GDAL; surface the common
    // ones in the file picker rather than a useless ".spatial" filter.
    // #241: geoparquet/parquet included - the engine reads those with
    // read_parquet rather than ST_Read, which cannot open them at all, and a
    // format the picker does not offer is one nobody discovers.
    const filters = comp.id === 'src.spatial'
        ? [
            { name: 'Geospatial', extensions: ['geoparquet', 'parquet', 'geojson', 'json', 'shp', 'gpkg', 'kml', 'gpx', 'gml'] },
            { name: 'All files', extensions: ['*'] },
        ]
        : [
            { name: comp.label, extensions: EXT_OVERRIDES[comp.id] ?? [ext] },
            { name: 'All files', extensions: ['*'] },
        ];
    // src.xml streams its input, so the path may be a local file, an http(s)://
    // URL, or an sftp://user@host/path URL - all decompress .gz transparently.
    const pathDescription = comp.id === 'src.xml'
        ? 'A local file, an http(s):// URL, or an sftp://user@host/path URL. Remote paths are streamed (never fully buffered) and .gz files decompress transparently. For SFTP auth, set the fields below.'
        : comp.id === 'src.html'
        ? 'A local file, or an http(s):// URL fetched with the request settings below.'
        : comp.id === 'src.pdf'
        ? 'A .pdf file, or a folder of them.'
        : undefined;
    // #255: src.html reads one document, and its parser decides the encoding
    // from the markup. Offering Encoding and Glob here would be two more fields
    // the engine never reads.
    const isSingleDocument = comp.id === 'src.html' || comp.id === 'src.pdf';
    return base(comp, [
        {
            label: 'Source file',
            fields: [
                {
                    key: 'path',
                    label: 'Path',
                    kind: 'file-path',
                    // #282: src.pdf can take its documents from an upstream
                    // artifact relation instead, so a path is not always needed.
                    required: comp.id !== 'src.pdf',
                    filters,
                    ...(pathDescription ? { description: pathDescription } : {}),
                },
                ...(isSingleDocument
                    ? []
                    : [
                          encodingField(),
                          {
                              key: 'glob' as const,
                              label: 'Glob pattern',
                              kind: 'bool' as const,
                              defaultValue: false,
                              description: 'Treat the path as a glob (e.g. data/*.csv) to read many files.',
                          },
                      ]),
            ],
        },
        ...fileFormatSection(comp),
        ...(comp.id === 'src.pdf' || comp.id === 'src.xml' || comp.id === 'src.html'
            ? [artifactInputSection(), artifactAuthSection()]
            : []),
        // Each arm reads its own throughput knob and neither had a field.
        ...(comp.id === 'src.pdf'
            ? [{
                  label: 'Throughput',
                  fields: [{
                      key: 'concurrency',
                      label: 'Documents at once',
                      kind: 'integer' as const,
                      defaultValue: 1,
                      description: 'How many documents are extracted in parallel. One at a time by default, which is the behaviour this source has always had.',
                  }],
              }]
            : []),
        ...(comp.id === 'src.xml'
            ? [{
                  label: 'Throughput',
                  fields: [{
                      key: 'batchRows',
                      label: 'Rows per batch',
                      kind: 'integer' as const,
                      description: 'How many rows the streaming parser buffers before writing them out. Larger is faster and holds more in memory. Blank uses the engine default.',
                  }],
              }]
            : []),
        ...(comp.id === 'src.html'
            ? [{
                  label: 'Follow pagination',
                  fields: [
                      {
                          key: 'nextPageSelector',
                          label: 'Next-page link',
                          kind: 'text' as const,
                          placeholder: 'a.next',
                          description: 'A CSS selector for the link to the next page. Duckle follows it, then the one that page names, until a page names none - so server-rendered pagination needs no loop. Relative links are resolved the way a browser does, against the page URL or a <base href> if the document sets one. Leave blank to read one page. Ignored when documents are wired in from upstream, since that list already names every page it wants.',
                      },
                      {
                          key: 'nextPageAttribute',
                          label: 'Link attribute',
                          kind: 'text' as const,
                          defaultValue: 'href',
                          description: 'Which attribute of that element holds the URL.',
                      },
                      {
                          key: 'maxPages',
                          label: 'Max pages',
                          kind: 'integer' as const,
                          defaultValue: 100,
                          description: 'A safety cap. A next link written by someone else can point back at page 1, which is a cycle rather than a long list; Duckle also stops on its own if a URL repeats.',
                      },
                  ],
              }, {
                  label: 'Keep the original page',
                  fields: [{
                      key: 'rawResponseDestination',
                      label: 'Archive each page at',
                      kind: 'text' as const,
                      description: 'Where to write each page BEFORE it is parsed, so a later question about the source can be answered from the bytes rather than argued about. Put {sha256} in the path and the file is named after its own content, so a changed page becomes a new file and an unchanged one rewrites the same one. {date} is also substituted. An s3:// destination uses the object-storage connection above. Rows carry _response_uri and _response_sha256 naming what they were parsed from. Leave blank to archive nothing.',
                  }],
              }]
            : []),
        ...outputCacheSection(comp),
    ]);
}

// #252: reuse a stage's completed output when nothing that produced it has
// changed. Only offered on components whose work is a pure function of their
// inputs - anything that writes somewhere or reads a clock gives a different
// answer the second time, and reusing the first one would be wrong, not fast.
// The engine keeps its own allowlist; this only decides where the box appears.
const CACHEABLE_COMPONENTS = ['src.pdf', 'src.xml', 'src.html', 'code.python', 'code.javascript', 'code.wasm'];

function outputCacheSection(comp: ComponentDef): FormSection[] {
    if (!CACHEABLE_COMPONENTS.includes(comp.id)) return [];
    return [{
        label: 'Reuse completed output',
        fields: [
            {
                key: 'cacheOutput',
                label: 'Skip this step when its inputs have not changed',
                kind: 'bool',
                defaultValue: false,
                description: 'Keeps what this step produced and serves it again on the next run, as long as the settings above and the rows arriving from upstream are both identical. Change either and the step runs for real. Needs an upstream connection: without one there is nothing to compare, so the setting is ignored rather than guessed at. Cached output lives under the workspace cache folder and is safe to delete.',
            },
        ],
    }];
}

// #282: read the documents an upstream artifact relation names, instead of a
// configured path. Wiring something in is what turns it on - with nothing wired
// in the node reads its path exactly as it always has.
function artifactInputSection(): FormSection {
    return {
        label: 'Read from upstream artifacts',
        fields: [
            {
                key: 'uriColumn',
                label: 'URI column',
                kind: 'column',
                defaultValue: 'uri',
                description:
                    'Wire an artifact relation in and each row names a document to read. Changed?, Artifact and Copy Artifact all emit a uri column, so the default already lines up with them. With nothing wired in, the Path above is used and nothing changes.',
            },
            {
                key: 'carryColumns',
                label: 'Carry these columns onto every row',
                kind: 'columns',
                description: 'Upstream columns copied onto every row the parser emits. The business keys that say what a document IS - company_id, filing_id - live on the artifact row and are lost the moment pages come out instead, so carrying them is what lets a page be joined back to the thing it came from without a second lookup.',
            },
            {
                key: 'shaColumn',
                label: 'Hash column',
                kind: 'column',
                defaultValue: 'sha256',
                description:
                    'Carried onto every page as source_sha256, so the parsed rows point back at the exact bytes. Not recomputed: re-hashing would cost a second full read and would describe whatever is at that URI now rather than what was parsed.',
            },
            {
                key: 'onError',
                label: 'When a document cannot be read',
                kind: 'select',
                defaultValue: 'fail',
                options: [
                    { label: 'Fail the run', value: 'fail' },
                    { label: 'Skip it and carry on', value: 'skip' },
                ],
                description:
                    'Fail is the default, because silently dropping a document is how a load goes short without anyone noticing. Skip reports how many were skipped.',
            },
        ],
    };
}

// Credentials for reaching a remote artifact. The same property names every
// other artifact-aware node takes, so one saved connection drives all of them.
function artifactAuthSection(): FormSection {
    return {
        label: 'Remote access (for s3://, https:// and sftp:// documents)',
        fields: [
            {
                key: 'accessKey',
                label: 'S3 access key',
                kind: 'text',
                description:
                    'For s3:// documents. Pick a saved S3 connection instead and these fill from it at run time. A PDF has to be read as a FILE - its cross-reference table is at the end - so a remote document is fetched to a temporary file, one at a time, and removed as soon as it has been parsed.',
            },
            { key: 'secretKey', label: 'S3 secret key', kind: 'text', placeholder: 'secret' },
            { key: 'sessionToken', label: 'S3 session token', kind: 'text', placeholder: 'token' },
            { key: 'region', label: 'S3 region', kind: 'text', placeholder: 'us-east-1' },
            {
                key: 'endpoint',
                label: 'S3 endpoint',
                kind: 'text',
                placeholder: 'https://s3.eu-central-003.backblazeb2.com',
                description: 'For MinIO, Backblaze B2, Cloudflare R2 and other S3-compatible stores.',
            },
            {
                key: 'urlStyle',
                label: 'S3 URL style',
                kind: 'select',
                defaultValue: '',
                options: [
                    { label: 'Default', value: '' },
                    { label: 'Path (host/bucket/key)', value: 'path' },
                    { label: 'Virtual host (bucket.host/key)', value: 'vhost' },
                ],
            },
            {
                key: 'useSsl',
                label: 'S3 use TLS',
                kind: 'select',
                defaultValue: '',
                options: [
                    { label: 'Default (from the endpoint scheme)', value: '' },
                    { label: 'Yes', value: 'true' },
                    { label: 'No (local MinIO)', value: 'false' },
                ],
            },
            {
                key: 'headers',
                label: 'HTTP headers',
                kind: 'key-value',
                description: 'Sent when fetching an https:// document.',
            },
            { key: 'user', label: 'SFTP user', kind: 'text' },
            { key: 'password', label: 'SFTP password', kind: 'text', placeholder: 'password' },
            { key: 'privateKey', label: 'SFTP private key (PEM)', kind: 'expression', rows: 3 },
            { key: 'keyPassphrase', label: 'SFTP key passphrase', kind: 'text', placeholder: 'passphrase' },
            { key: 'hostFingerprint', label: 'SFTP host fingerprint', kind: 'text', placeholder: 'SHA256:...' },
        ],
    };
}

function partitionBySection(): FormSection {
    return {
        label: 'Partitioning (write side, applies to sinks only)',
        fields: [
            {
                key: 'partitionBy',
                label: 'Partition by columns',
                kind: 'columns',
                description: 'Write a Hive-style partitioned dataset under the output path. Each partition column becomes a directory level (col=value/). Reruns overwrite the slice we just emitted.',
            },
        ],
    };
}

function synthFileSink(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'snk.text') {
        // One column, one line a row, each value exactly as it is. build_text_sink
        // reads these three and nothing else.
        return base(comp, [
            {
                label: 'Destination file',
                fields: [
                    {
                        key: 'path',
                        label: 'Output path',
                        kind: 'save-path',
                        required: true,
                        filters: [
                            { name: 'Text', extensions: ['txt'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                    },
                    {
                        key: 'column',
                        label: 'Column',
                        kind: 'column',
                        required: true,
                        description:
                            'Each row writes this column as one line, exactly as it is: no header, no quotes, no escaping. A NULL writes an empty line, and a value holding a line break is written with it.',
                    },
                    textCompressionField(),
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.sql') {
        // build_sql_sink: the statements as written, the upstream as `input`.
        return base(comp, [
            {
                label: 'SQL',
                fields: [
                    {
                        key: 'sql',
                        label: 'SQL statements',
                        kind: 'expression',
                        rows: 10,
                        required: true,
                        placeholder: "COPY (SELECT line FROM input) TO 'out.txt' (FORMAT CSV, HEADER false, QUOTE '')",
                        description:
                            'Run as written, one statement after another, with the upstream rows available as `input`: COPY ... TO writes any format DuckDB can, INSERT writes into a database you ATTACH.',
                    },
                    loadExtensionsField(),
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.huggingface') {
        // Native Hugging Face dataset push. DuckDB's hf:// is read-only, so the
        // engine materializes the upstream to a Parquet and commits it over the
        // Hub API (create-repo -> preupload -> git-LFS -> commit). A write-scoped
        // token is mandatory - there is no anonymous write path.
        return base(comp, [
            {
                label: 'Hugging Face dataset',
                fields: [
                    {
                        key: 'repo',
                        label: 'Dataset repo',
                        kind: 'text',
                        required: true,
                        placeholder: 'your-user/your-dataset',
                        description:
                            'The target dataset id, e.g. your-user/my-dataset. It is created if it does not exist. The datasets/ prefix is added automatically.',
                    },
                    {
                        key: 'path',
                        label: 'File path in repo',
                        kind: 'text',
                        defaultValue: 'data/train.parquet',
                        placeholder: 'data/train.parquet',
                        description:
                            'Where the Parquet lands inside the repo. Committing the same path again overwrites it.',
                    },
                    {
                        key: 'token',
                        label: 'Write token',
                        kind: 'text',
                        secret: true,
                        required: true,
                        placeholder: '${ENV:HF_TOKEN}',
                        description:
                            'A write-scoped Hugging Face token. Use ${ENV:...} so no secret lands in the pipeline JSON.',
                    },
                    {
                        key: 'private',
                        label: 'Private dataset',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Only applies when the repo is created on this run.',
                    },
                    {
                        key: 'revision',
                        label: 'Branch',
                        kind: 'text',
                        defaultValue: 'main',
                        placeholder: 'main',
                        description: 'The branch to commit to.',
                    },
                    {
                        key: 'commitMessage',
                        label: 'Commit message',
                        kind: 'text',
                        placeholder: 'Add data/train.parquet',
                        description: 'Optional. Defaults to "Add <path>".',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.vortex') {
        // Vortex output file written via the duckle-lance sidecar; just a path.
        return base(comp, [
            {
                label: 'Vortex file',
                fields: [
                    {
                        key: 'path',
                        label: 'Output path',
                        kind: 'file-path',
                        required: true,
                        filters: [
                            { name: 'Vortex', extensions: ['vortex'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.ftp') {
        // File-transfer sink (write-side mirror of src.ftp). The view is
        // written to a local temp file in `format`, then uploaded to
        // `remotePath` over FTP / FTPS / SFTP.
        return base(comp, [
            {
                label: 'Connection',
                fields: [
                    { key: 'protocol', label: 'Protocol', kind: 'select', defaultValue: 'sftp',
                      options: [{label:'SFTP',value:'sftp'},{label:'FTP',value:'ftp'},{label:'FTPS',value:'ftps'}] },
                    { key: 'host', label: 'Host', kind: 'text', required: true },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 22,
                      description: 'SFTP: 22. FTP / FTPS: usually 21.' },
                    { key: 'user', label: 'Username', kind: 'text' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'SFTP key auth (optional)',
                fields: [
                    { key: 'privateKey', label: 'Private key (PEM)', kind: 'text',
                      placeholder: '-----BEGIN OPENSSH PRIVATE KEY-----',
                      description: 'OpenSSH private key for SFTP key-based auth (instead of a password).' },
                    { key: 'privateKeyPath', label: 'Private key file', kind: 'file-path',
                      description: 'Name a key file instead of pasting it. Read when the paste above is empty.' },
                    { key: 'keyPassphrase', label: 'Key passphrase', kind: 'text', placeholder: '••••••••' },
                    { key: 'hostFingerprint', label: 'Host fingerprint', kind: 'text',
                      placeholder: 'SHA256:...',
                      description: 'Optional SFTP host-key pin. If set, the connection is refused unless the server key matches this SHA256 fingerprint. Leave empty and the first key seen for the host is recorded in <workspace>/.duckle/known_hosts, and a later connection offering a DIFFERENT key is refused - so a key change is noticed rather than accepted silently.' },
                ],
            },
            {
                label: 'Upload',
                fields: [
                    { key: 'remotePath', label: 'Remote path', kind: 'text', required: true,
                      placeholder: '/out/orders.csv',
                      description: 'Full remote path including the filename.' },
                    { key: 'format', label: 'Format', kind: 'select', defaultValue: 'csv',
                      options: [
                          { label: 'CSV', value: 'csv' },
                          { label: 'Parquet', value: 'parquet' },
                          { label: 'JSON', value: 'json' },
                          { label: 'JSONL / NDJSON', value: 'jsonl' },
                      ] },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.spatial') {
        // Geospatial sink writes via GDAL; the driver picks the actual
        // file format (GeoJSON / GeoPackage / Shapefile / KML / GPX).
        return base(comp, [
            {
                label: 'Destination file',
                fields: [
                    {
                        key: 'path',
                        label: 'Output path',
                        kind: 'save-path',
                        required: true,
                        filters: [
                            // #241: GeoParquet is a driver here, so the save
                            // dialog has to offer the extension - a format the
                            // picker does not list is one nobody finds, which is
                            // most of why the read side went unnoticed.
                            { name: 'Geospatial', extensions: ['geoparquet', 'parquet', 'geojson', 'gpkg', 'shp', 'kml', 'gpx'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                    },
                    {
                        key: 'driver',
                        label: 'OGR driver',
                        kind: 'select',
                        defaultValue: 'GeoJSON',
                        options: [
                            { label: 'GeoJSON', value: 'GeoJSON' },
                            { label: 'GeoPackage (.gpkg)', value: 'GPKG' },
                            { label: 'ESRI Shapefile', value: 'ESRI Shapefile' },
                            { label: 'KML', value: 'KML' },
                            { label: 'GPX', value: 'GPX' },
                            { label: 'GeoParquet', value: 'GeoParquet' },
                        ],
                    },
                    {
                        // #328. A Shapefile's .dbf carries no encoding of its
                        // own, so non-Latin attributes came back as `?????` -
                        // GDAL wrote the platform default and the reader had
                        // nothing to go on. Setting this also makes GDAL write
                        // the `.cpg` sidecar, which is what makes the file
                        // self-describing in QGIS and ArcGIS rather than merely
                        // correct on the machine that wrote it.
                        //
                        // Only for Shapefile: GeoJSON, GeoPackage and KML are
                        // UTF-8 by definition, and offering a choice there
                        // would imply one exists.
                        key: 'encoding',
                        label: 'Attribute encoding',
                        kind: 'select',
                        allowCustom: true,
                        defaultValue: 'UTF-8',
                        visibleWhen: { key: 'driver', equals: 'ESRI Shapefile' },
                        description:
                            'How attribute text is written to the .dbf, and what the .cpg sidecar will say. UTF-8 unless a consumer needs the legacy code page.',
                        options: [
                            { label: 'UTF-8', value: 'UTF-8' },
                            { label: 'ISO-8859-1 (Latin-1)', value: 'ISO-8859-1' },
                            { label: 'Windows-1252  Western', value: 'CP1252' },
                            { label: 'Windows-1256  Arabic', value: 'CP1256' },
                            { label: 'Windows-1251  Cyrillic', value: 'CP1251' },
                            { label: 'Windows-1254  Turkish', value: 'CP1254' },
                            { label: 'Shift-JIS  Japanese', value: 'SHIFT_JIS' },
                            { label: 'GBK  Simplified Chinese', value: 'GBK' },
                        ],
                    },
                    {
                        // #241 follow-up. #319 put this on the Parquet sink only,
                        // so the sink someone reaches for when the work IS
                        // geospatial was the one without the spatial optimisation.
                        //
                        // Only for GeoParquet: the option buys row-group pruning,
                        // and the GDAL drivers have no row groups. Same single
                        // field as the Parquet sink rather than a checkbox plus a
                        // column, because a checkbox ticked with no column chosen
                        // leaves the engine guessing which column holds the
                        // geometry.
                        key: 'hilbertColumn',
                        label: 'Spatial sort (Hilbert)',
                        kind: 'text',
                        placeholder: 'geometry column, e.g. geom',
                        visibleWhen: { key: 'driver', equals: 'GeoParquet' },
                        description:
                            'Name a GEOMETRY column to sort rows along a Hilbert curve before writing, so geometries that are close on the ground land in the same row group and a spatial filter can skip more of the file. The curve is scaled to this dataset’s own extent, which costs one extra pass over the data. Leave empty to write rows in the order they arrive.',
                    },
                    {
                        // #418. The Parquet sink's file options, for the same file
                        // format: GeoParquet took none, so its codec, row groups and
                        // GeoParquet version were whatever DuckDB defaulted to. Same
                        // values as the Parquet sink, read by the same engine code.
                        key: 'compression',
                        label: 'Compression',
                        kind: 'select',
                        defaultValue: 'snappy',
                        visibleWhen: { key: 'driver', equals: 'GeoParquet' },
                        options: [
                            { label: 'Snappy (fast)', value: 'snappy' },
                            { label: 'Zstd (smaller)', value: 'zstd' },
                            { label: 'Gzip', value: 'gzip' },
                            { label: 'LZ4', value: 'lz4' },
                            { label: 'None', value: 'none' },
                        ],
                    },
                    {
                        key: 'compressionLevel',
                        label: 'Compression level',
                        kind: 'integer',
                        visibleWhen: [
                            { key: 'driver', equals: 'GeoParquet' },
                            { key: 'compression', equals: 'zstd' },
                        ],
                        description: 'ZSTD only (1-22). Leave empty to let DuckDB pick its default. Higher = smaller files, slower writes.',
                    },
                    {
                        key: 'rowGroupSize',
                        label: 'Row group size',
                        kind: 'integer',
                        visibleWhen: { key: 'driver', equals: 'GeoParquet' },
                        description: 'Number of rows per row group. Leave empty for DuckDB’s default of 122,880.',
                    },
                    {
                        // GEOPARQUET_VERSION, not PARQUET_VERSION: that one is the
                        // Parquet format version and leaves the `geo` footer at 1.0.0.
                        key: 'geoparquetVersion',
                        label: 'GeoParquet version',
                        kind: 'select',
                        defaultValue: 'v1',
                        visibleWhen: { key: 'driver', equals: 'GeoParquet' },
                        options: [
                            { label: 'V1 (widest reader support)', value: 'v1' },
                            { label: 'V2 (native Parquet geometry type)', value: 'v2' },
                        ],
                        description: 'V1 writes the GeoParquet 1.0 footer most readers understand. V2 writes GeoParquet 2.0, with geometry stored as Parquet’s native GEOMETRY type, for readers that support it.',
                    },
                ],
            },
        ], 'upstream');
    }
    const ext = comp.id.split('.').pop() ?? 'txt';
    return base(
        comp,
        [
            {
                label: 'Destination file',
                fields: [
                    {
                        key: 'path',
                        label: 'Output path',
                        kind: 'save-path',
                        required: true,
                        filters: [
                            { name: comp.label, extensions: comp.id === 'snk.excel' ? ['xlsx'] : [ext] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                    },
                    writeModeField(comp.id),
                    // No encoding here. DuckDB refuses it on the way out -
                    // "Option ENCODING is not supported for writing - only for
                    // reading" - and no sink builder has ever read the property,
                    // so the dropdown silently wrote UTF-8 whatever was picked.
                    // A control that cannot do what it offers is worse than a
                    // missing one, and widening it to the full encoding list
                    // would only have made the promise bigger.
                    ...(TEXT_COMPRESSING_SINKS.has(comp.id) ? [textCompressionField()] : []),
                    ...(comp.id === 'snk.parquet' ? [directWriteField()] : []),
                ],
            },
            ...fileFormatSection(comp),
        ],
        'upstream',
    );
}

function fileFormatSection(comp: ComponentDef): FormSection[] {
    const id = comp.id;
    if (id === 'src.qvd') {
        return [{
            label: 'Format',
            fields: [{
                key: 'dualValueStrategy',
                label: 'Dual values',
                kind: 'select',
                defaultValue: 'text',
                options: [
                    { label: 'Prefer text (default)', value: 'text' },
                    { label: 'Prefer numeric', value: 'numeric' },
                ],
                description: 'Prefer numeric uses the stored numbers, including Qlik date serials. If any symbol in a column is plain text, the whole column uses text, even when that symbol is unused.',
            }],
        }];
    }
    if (id === 'snk.excel') {
        return [{
            label: 'Format',
            fields: [
                { key: 'hasHeader', label: 'Has header row', kind: 'bool', defaultValue: true },
            ],
        }];
    }
    if (id === 'snk.tsv') {
        // The sink's own: the delimiter is the tab whatever a field says
        // (build_sink_sql sets it), and skipping lines is a reader's business.
        return [
            {
                label: 'Format',
                fields: [
                    { key: 'hasHeader', label: 'Write header row', kind: 'bool', defaultValue: true },
                    ...sinkQuoteFields(),
                    {
                        key: 'nullValue',
                        label: 'Write NULL as',
                        kind: 'text',
                        placeholder: 'leave blank for an empty field',
                        description: 'The text written for a NULL. Blank (the default) writes nothing between the tabs.',
                    },
                ],
            },
        ];
    }
    if (id.endsWith('.csv') || id.endsWith('.tsv')) {
        return [
            {
                label: 'Format',
                fields: [
                    { key: 'hasHeader', label: 'Has header row', kind: 'bool', defaultValue: true },
                    delimiterField(id.endsWith('.tsv') ? '\t' : ','),
                    {
                        key: 'quoteChar',
                        label: 'Quote character',
                        kind: 'select',
                        defaultValue: '"',
                        options: [
                            { label: 'Double quote  "', value: '"' },
                            { label: "Single quote  '", value: "'" },
                            { label: 'None', value: '' },
                        ],
                    },
                    { key: 'skipLines', label: 'Skip lines', kind: 'integer', defaultValue: 0 },
                    // Explicit date / timestamp format passed through to
                    // DuckDB's read_csv_auto. Most useful for dd/mm/yyyy
                    // which DuckDB would otherwise misparse as mm/dd/yyyy.
                    // Only applies to source side; sinks don't read.
                    ...(id.startsWith('src.') ? [
                        {
                            key: 'dateFormat',
                            label: 'Date format (optional)',
                            kind: 'text' as const,
                            placeholder: '%d/%m/%Y',
                            description: 'strptime tokens. Common: %d/%m/%Y, %m/%d/%Y, %Y-%m-%d. Leave empty for auto-detect.',
                        },
                        {
                            key: 'timestampFormat',
                            label: 'Timestamp format (optional)',
                            kind: 'text' as const,
                            placeholder: '%d/%m/%Y %H:%M:%S',
                            description: 'strptime tokens, same as date format plus %H:%M:%S. Leave empty for auto-detect.',
                        },
                        {
                            key: 'filename',
                            label: 'Add filename column',
                            kind: 'bool' as const,
                            defaultValue: false,
                            description: 'When reading a folder glob (e.g. data/*.csv), add a `filename` column so you can extract data from the source path.',
                        },
                        {
                            key: 'ignoreErrors',
                            label: 'Ignore bad rows',
                            kind: 'bool' as const,
                            defaultValue: false,
                            description: 'Skip rows DuckDB cannot parse (bad encoding, wrong column count, a trailing blank line) instead of failing the whole read. Maps to read_csv ignore_errors=true.',
                        },
                        {
                            key: 'nullPadding',
                            label: 'Pad short rows with NULL',
                            kind: 'bool' as const,
                            defaultValue: false,
                            description: 'Rows with fewer columns than the header are padded with NULLs rather than erroring. Maps to read_csv null_padding=true.',
                        },
                        {
                            key: 'readOptions',
                            label: 'Extra read options',
                            kind: 'key-value' as const,
                            description: 'Any other DuckDB read_csv option, passed through verbatim as key=value (e.g. union_by_name=true, sample_size=-1, ignore_errors=true). For power users who need full control of the reader.',
                        },
                    ] : []),
                ],
            },
            partitionBySection(),
        ];
    }
    if (id.endsWith('.json') || id.endsWith('.jsonl')) {
        return [
            {
                label: 'Format',
                fields: [
                    {
                        key: 'format',
                        label: 'JSON format',
                        kind: 'select',
                        defaultValue: 'auto',
                        options: [
                            { label: 'Auto-detect', value: 'auto' },
                            { label: 'JSON array', value: 'array' },
                            { label: 'JSON Lines', value: 'jsonl' },
                            { label: 'Single object', value: 'object' },
                        ],
                    },
                    { key: 'flatten', label: 'Flatten nested objects', kind: 'bool', defaultValue: false, description: 'Expand nested objects into their own columns. With a records path set, the records are always expanded and this controls whether nesting inside them is expanded too (on unless you turn it off).' },
                    { key: 'keepParentNames', label: 'Keep parent names', kind: 'bool', defaultValue: false, description: 'Name a flattened column after the object it came from: owner.Id and account.Id rather than Id_1 and Id_2. Useful when the same key repeats at several levels.' },
                    {
                        key: 'sampleSize',
                        label: 'Rows to scan for the schema',
                        kind: 'integer',
                        defaultValue: -1,
                        description:
                            'How many records DuckDB reads before it decides what the columns ARE. -1 (the default here) scans everything. DuckDB own default is 20480, and on records that do not all carry the same keys that silently DROPS every column first appearing later: the read succeeds, the rows look right, and a field is simply missing with no error to notice. Scanning everything costs an extra pass over the file, which is the price of not losing columns. Set a number if you know your records are uniform and would rather have the speed.',
                    },
                    {
                        key: 'recordsPath',
                        label: 'Records path',
                        kind: 'text',
                        placeholder: 'data   or   response.records',
                        description:
                            "Dotted key path to the array of records inside the JSON, for API-style responses where the rows live under a key (e.g. {\"data\":[...]} -> 'data', or {\"response\":{\"records\":[...]}} -> 'response.records'). Each record is unnested and nested fields are flattened into columns. Leave blank for a plain top-level array or JSON Lines.",
                    },
                ],
            },
        ];
    }
    if (id.endsWith('.excel')) {
        return [
            {
                label: 'Format',
                fields: [
                    {
                        key: 'allSheets',
                        label: 'Read every sheet',
                        kind: 'bool',
                        defaultValue: false,
                        description:
                            'Reads all sheets in the workbook and stacks them, matching columns by name so the sheets need not be in the same order.',
                    },
                    {
                        key: 'sheet',
                        label: 'Sheet name(s)',
                        kind: 'text',
                        placeholder: 'Sheet1, or January, February',
                        description:
                            'One name, or several separated by commas. Leave blank for the first sheet.',
                        // The condition compares String(value), and allSheets
                        // defaults to false, so an untouched node evaluates
                        // this as 'false' and the field shows.
                        visibleWhen: [{ key: 'allSheets', equals: ['false'] }],
                    },
                    {
                        key: 'sheetColumn',
                        label: 'Add sheet name column',
                        kind: 'bool',
                        defaultValue: false,
                        description:
                            'Adds a `sheet_name` column so rows can be told apart after several sheets are stacked.',
                    },
                    {
                        key: 'range',
                        label: 'Cell range',
                        kind: 'text',
                        placeholder: 'A1:F1000',
                        description:
                            'Limits the read to a rectangle, for a sheet with a banner or notes around the table.',
                    },
                    // build_excel_source passes this straight to read_xlsx as
                    // `header =`. It had no field, so a sheet whose first row
                    // is data was read with that row consumed as the names.
                    { key: 'hasHeader', label: 'Has header row', kind: 'bool', defaultValue: true,
                      description: 'Off treats the first row as data and names the columns positionally.' },
                ],
            },
        ];
    }
    if (id.endsWith('.pdf')) {
        return [
            {
                label: 'Documents',
                fields: [
                    {
                        key: 'recursive',
                        label: 'Include sub-folders',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'When the path is a folder, also read PDFs in folders beneath it. Files are read in sorted order, so a run over a folder is reproducible.',
                    },
                ],
            },
        ];
    }
    if (id.endsWith('.html')) {
        return [
            {
                label: 'Format',
                fields: [
                    {
                        key: 'rowSelector',
                        label: 'Row selector',
                        kind: 'text',
                        required: true,
                        placeholder: 'table#results',
                        description: 'A CSS selector. Every element it matches becomes one row. A selector that does not parse fails the run naming it, rather than quietly producing empty columns.',
                    },
                    {
                        key: 'columns',
                        label: 'Columns',
                        kind: 'key-value',
                        description: 'One entry per column: the name, and a selector evaluated INSIDE the row. Add @attribute to read an attribute instead of the text, e.g. a@href for a link. An empty selector means the row element itself. Leave this whole list empty for table mode, where the row selector names a table, its th cells become the column names and each tr is a row.',
                    },
                ],
            },
            {
                label: 'Request',
                fields: [
                    transportRefField(),
                    {
                        key: 'authType',
                        label: 'Auth',
                        kind: 'select',
                        defaultValue: 'none',
                        options: [
                            { label: 'None', value: 'none' },
                            { label: 'Bearer token', value: 'bearer' },
                            { label: 'API key header', value: 'apikey' },
                            { label: 'Basic (user:password)', value: 'basic' },
                        ],
                    },
                    {
                        key: 'authToken',
                        label: 'Credential',
                        kind: 'text',
                        secret: true,
                        placeholder: '${ENV:SITE_TOKEN}',
                        description: 'Use ${ENV:...} so no secret lands in the pipeline JSON. For Basic this is user:password, encoded for you.',
                        visibleWhen: [{ key: 'authType', equals: ['bearer', 'apikey', 'basic'] }],
                    },
                    {
                        key: 'headers',
                        label: 'Headers',
                        kind: 'key-value',
                        description: 'Sent only when the path is an http(s) URL. A User-Agent is often what stands between you and a 403.',
                    },
                ],
            },
        ];
    }
    if (id.endsWith('.xml')) {
        const sections: FormSection[] = [
            {
                label: 'Format',
                fields: [
                    // Engine prop is `rowPath` (was mislabelled `rootPath` here,
                    // so the GUI value never reached the engine). Slash-separated
                    // walk to the repeating element that becomes one row.
                    {
                        key: 'rowPath',
                        label: 'Row path',
                        kind: 'text',
                        placeholder: 'catalog/book',
                        description:
                            'Slash-separated path to the repeating element that becomes one row (e.g. catalog/book). Element names match by local name so XML namespaces are ignored. Attributes become @name columns and text content becomes _text.',
                    },
                    { key: 'namespace', label: 'XML namespace', kind: 'text' },
                ],
            },
        ];
        if (id === 'src.xml') {
            // #286: government and registry feeds publish an XSD beside the
            // data. Retyping a deeply nested one into the Schema tab by hand is
            // repetitive, and a typo in it is a silently mistyped column.
            sections.push({
                label: 'Schema from XSD (optional)',
                fields: [
                    {
                        key: 'xsdPath',
                        label: 'XSD file',
                        kind: 'file-path',
                        filters: [{ name: 'XML Schema', extensions: ['xsd'] }],
                        description: 'A local path or an https:// URL to the published schema. The columns and their types are read from it, so the Schema tab does not have to be filled in by hand. Only used when the Schema tab is empty, so anything you declare there wins. Nothing is validated against the XSD at run time; it is read for types, not as a gate.',
                    },
                    {
                        // #315: the schema set IS the parser, so a publisher
                        // replacing the bytes behind an unchanged URL changes
                        // how this feed is read without changing the pipeline.
                        key: 'xsdChangePolicy',
                        label: 'If the schema changes',
                        kind: 'select',
                        defaultValue: 'warn',
                        options: [
                            { label: 'Warn and accept', value: 'warn' },
                            { label: 'Fail the run', value: 'fail' },
                            { label: 'Ignore', value: 'allow' },
                        ],
                        description: 'The whole resolved schema set, including anything it imports, is remembered the first time it is read. If it later changes, the columns this feed is parsed into may change with it. Warn accepts the new set and says so once. Fail refuses the run until you accept it with duckle-runner xsd accept. Ignore does not look.',
                    },
                ],
            });
        }
        if (id.startsWith('src.')) {
            // src.xml streams the file, so the path may be a local file, an
            // http(s):// URL, or an sftp://user@host/path URL (both decompress
            // .gz transparently). SFTP auth mirrors src.ftp's prop keys.
            sections.push({
                label: 'Remote / SFTP auth (optional)',
                fields: [
                    {
                        key: 'password',
                        label: 'SFTP password',
                        kind: 'text',
                        placeholder: '••••••••',
                        description: 'Only used when the path is an sftp:// URL. Leave blank for local files or http(s):// URLs.',
                    },
                    {
                        key: 'privateKey',
                        label: 'SFTP private key (PEM)',
                        kind: 'text',
                        placeholder: '-----BEGIN OPENSSH PRIVATE KEY-----',
                        description: 'OpenSSH private key for SFTP key-based auth (instead of a password). You can also set privateKeyPath to a key file.',
                    },
                    { key: 'keyPassphrase', label: 'SFTP key passphrase', kind: 'text', placeholder: '••••••••' },
                    {
                        key: 'hostFingerprint',
                        label: 'SFTP host fingerprint',
                        kind: 'text',
                        placeholder: 'SHA256:...',
                        description: 'Optional SFTP host-key pin. If set, the connection is refused unless the server key matches this SHA256 fingerprint. Leave empty and the first key seen for the host is recorded in <workspace>/.duckle/known_hosts, and a later connection offering a DIFFERENT key is refused - so a key change is noticed rather than accepted silently.',
                    },
                ],
            });
        }
        return sections;
    }
    if (id.endsWith('.parquet')) {
        return [
            {
                label: 'Format',
                fields: [
                    {
                        key: 'rowGroupSize',
                        label: 'Row group size',
                        kind: 'integer',
                        defaultValue: 100000,
                    },
                    {
                        key: 'columns',
                        label: 'Projection',
                        kind: 'text',
                        placeholder: 'leave blank for all',
                        description: 'Comma-separated column projection (read-side only).',
                    },
                ],
            },
            partitionBySection(),
        ];
    }
    if (id.endsWith('.fixedwidth')) {
        return [
            {
                label: 'Format',
                fields: [
                    {
                        key: 'columnWidths',
                        label: 'Column widths',
                        kind: 'text',
                        placeholder: '10,20,8,30',
                        description:
                            'Comma-separated character widths per column. Each column starts where the previous one ended. Names come from the Schema tab when it is filled in, otherwise col1, col2 and so on.',
                    },
                    {
                        // Read by the builder since it was written; never
                        // offered, so trimming could not be turned off.
                        key: 'trim',
                        label: 'Trim trailing spaces',
                        kind: 'bool',
                        defaultValue: true,
                        description: 'Fixed-width fields are space-padded. Turn this off to keep the padding.',
                    },
                ],
            },
        ];
    }
    return [];
}

/**
 * src.postgres.cdc: the PostgreSQL source's own connection section, taken from
 * it rather than copied, so a saved connection behaves exactly as it does
 * there. Its SSL section arrives the same way every Postgres node's does, from
 * PG_ADVANCED_IDS. Then what a change feed needs.
 */
function synthPostgresCdc(comp: ComponentDef): ComponentManifest {
    const pg = synthDbSource({ ...comp, id: 'src.postgres' });
    const connection = pg.sections.filter(s => s.label === 'Connection');
    return base(comp, [
        ...connection,
        {
            label: 'Change feed',
            fields: [
                { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'public.orders', description: 'The table to capture, as schema.table (public when no schema is given). Each change arrives as one row: _op (insert / update / delete), _lsn, _xid and _commit_ts, then the row itself, typed as the table declares it.' },
                { key: 'slotName', label: 'Replication slot', kind: 'text', required: true, placeholder: 'duckle_orders', description: "One slot per pipeline that reads this table. PostgreSQL keeps WAL until the slot is consumed, so a slot nothing reads any more should be dropped: SELECT pg_drop_replication_slot('name'). Lowercase letters, digits and underscores." },
                { key: 'publication', label: 'Publication', kind: 'text', placeholder: '<slot>_pub', description: 'Defaults to the slot name with _pub. The one Duckle creates publishes insert, update and delete for this table only.' },
                { key: 'createIfMissing', label: 'Create the publication and slot if missing', kind: 'bool', defaultValue: true, description: 'Needs a role allowed to create publications and replication slots, and wal_level = logical on the server. A new slot captures changes from the moment it is made: load the existing rows once with the PostgreSQL source.' },
                { key: 'connString', label: 'Connection string (optional)', kind: 'text', placeholder: 'host=... port=5432 dbname=... user=...', description: 'A libpq key-value string or postgresql:// URL. When set it replaces the host, port and credentials above.' },
            ],
        },
        {
            label: 'Limits',
            fields: [
                { key: 'batchSize', label: 'Changes per run', kind: 'integer', defaultValue: 100000, description: 'Reading stops at the first transaction boundary past this, so a transaction is never split across runs. The rest arrive on the next run.' },
                { key: 'maxLagMb', label: 'Warn when the slot holds more than (MB)', kind: 'integer', defaultValue: 1024, description: 'How much WAL the slot keeps on the server is reported on every run, with a warning past this. Consider max_slot_wal_keep_size on the server as a hard cap.' },
            ],
        },
    ]);
}

function synthMysqlCdc(comp: ComponentDef): ComponentManifest {
    const my = synthDbSource({ ...comp, id: 'src.mysql' });
    const connection = my.sections.filter(s => s.label === 'Connection');
    return base(comp, [
        ...connection,
        {
            label: 'Change feed',
            fields: [
                { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'orders', description: 'The table to read, in the database above. The server needs its binary log on in ROW format with FULL row images, as MySQL 8 has it by default, and the user REPLICATION SLAVE and REPLICATION CLIENT. Each change arrives as one row: _op (insert / update / delete), _file and _pos (where in the log), _ts, then the row, typed as the table declares it. A delete carries the values the row had. The first run starts at the end of the log: load the table once, then read its changes from there.' },
                { key: 'batchSize', label: 'Changes per run', kind: 'integer', defaultValue: 100000, description: 'Reading stops at the end of the transaction that reaches this, so a transaction is never split across runs. The rest arrive on the next run.' },
                {
                    key: 'sslMode',
                    label: 'TLS',
                    kind: 'select',
                    defaultValue: 'preferred',
                    options: [
                        { label: 'Preferred: TLS when the server offers it', value: 'preferred' },
                        { label: 'Required: TLS, certificate not checked', value: 'required' },
                        { label: 'Verify CA: TLS, certificate from a trusted CA', value: 'verify_ca' },
                        { label: 'Verify identity: TLS, certificate for this host', value: 'verify_identity' },
                        { label: 'Disabled', value: 'disabled' },
                    ],
                    description: 'As MySQL\'s --ssl-mode. The verify modes trust the built-in roots and DUCKLE_CA_CERT.',
                },
                { key: 'serverId', label: 'Replica id', kind: 'integer', description: 'The server_id this read registers with, as a replica does. It must differ from every other replica of this server, or one pushes the other off. Left empty, one is made from the pipeline and node, above a billion.' },
            ],
        },
    ]);
}

function synthSqlServerCdc(comp: ComponentDef): ComponentManifest {
    const ms = synthDbSource({ ...comp, id: 'src.sqlserver' });
    const connection = ms.sections.filter(s => s.label === 'SQL Server connection');
    return base(comp, [
        ...connection,
        {
            label: 'Change feed',
            fields: [
                { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'dbo.orders', description: 'The table to read, as schema.table (dbo when no schema is given), with change data capture on for it: EXEC sys.sp_cdc_enable_db, then EXEC sys.sp_cdc_enable_table. Each change arrives as one row: _op (insert / update / delete), _lsn, _seq and _commit_ts (in the time zone of the server), then the row, typed as the table declares it. A delete carries the values the row had.' },
                { key: 'batchSize', label: 'Changes per run', kind: 'integer', defaultValue: 100000, description: 'Reading stops at the end of the transaction that reaches this, so a transaction is never split across runs. The rest arrive on the next run.' },
            ],
        },
    ]);
}

/**
 * src.iceberg / snk.iceberg: a table directory, or a table in a REST catalog
 * (Polaris, Lakekeeper, Nessie, Gravitino and the Iceberg REST fixture). The
 * catalog's own credentials and the object store's are separate: `catalogUri`
 * is the catalog, `endpoint` belongs to the S3 keys every S3 node shares, so a
 * saved S3 connection fills them.
 */
function icebergSections(sink: boolean): FormSection[] {
    const rest: FieldCondition = { key: 'catalog', equals: 'rest' };
    const oauth: FieldCondition[] = [rest, { key: 'authType', equals: 'oauth2' }];
    const token: FieldCondition[] = [rest, { key: 'authType', equals: 'token' }];
    return [
        {
            label: 'Table',
            fields: [
                {
                    key: 'catalog', label: 'Where the table lives', kind: 'select', defaultValue: 'path',
                    options: [
                        { label: 'A table directory', value: 'path' },
                        { label: 'A REST catalog', value: 'rest' },
                    ],
                },
                { key: 'path', label: 'Table directory', kind: 'text', placeholder: '/data/lake/orders', visibleWhen: { key: 'catalog', equals: 'path' }, description: sink ? 'The directory the table is written to (data/ and metadata/).' : 'The table directory, holding metadata/.' },
                ...(sink
                    ? []
                    : [{
                        key: 'versionGuessing', label: 'Read the newest version when there is no version hint', kind: 'bool' as const, defaultValue: false, visibleWhen: { key: 'catalog', equals: 'path' },
                        description: 'For a table with no metadata/version-hint.text, read the newest metadata file there. DuckDB calls this unsafe: a write still being committed can leave that file. To read one version with nothing guessed, give its metadata file (a .metadata.json under metadata/) as the Table directory instead.',
                    }]),
                { key: 'catalogUri', label: 'Catalog URI', kind: 'text', placeholder: 'https://catalog.example.com/api/catalog', visibleWhen: rest, description: 'The REST catalog endpoint.' },
                { key: 'warehouse', label: 'Warehouse', kind: 'text', placeholder: 'warehouse', visibleWhen: rest, description: 'The warehouse the catalog serves, as it names it.' },
                { key: 'namespace', label: 'Namespace', kind: 'text', placeholder: 'sales', visibleWhen: rest, description: sink ? 'Created when it does not exist.' : undefined },
                { key: 'table', label: 'Table', kind: 'text', placeholder: 'orders', visibleWhen: rest },
                ...(sink
                    ? [{
                        key: 'mode', label: 'Write mode', kind: 'select' as const, defaultValue: 'append', visibleWhen: rest,
                        options: [
                            { label: 'Append (create the table if missing)', value: 'append' },
                            { label: 'Overwrite (drop and recreate)', value: 'overwrite' },
                        ],
                        description: "Append matches columns by name. Overwrite drops the table and creates it again from this run's rows, as two catalog commits: the catalog cannot replace a table in one.",
                    }]
                    : []),
            ],
        },
        {
            label: 'Catalog sign-in',
            fields: [
                {
                    key: 'authType', label: 'Authentication', kind: 'select', defaultValue: 'none', visibleWhen: rest,
                    options: [
                        { label: 'None', value: 'none' },
                        { label: 'OAuth2 client credentials', value: 'oauth2' },
                        { label: 'Bearer token', value: 'token' },
                    ],
                },
                { key: 'clientId', label: 'Client ID', kind: 'text', visibleWhen: oauth },
                { key: 'clientSecret', label: 'Client secret', kind: 'text', placeholder: 'secret', visibleWhen: oauth },
                { key: 'oauth2ServerUri', label: 'Token endpoint', kind: 'text', placeholder: '<catalog URI>/v1/oauth/tokens', visibleWhen: oauth, description: 'Leave blank for the catalog default.' },
                { key: 'oauth2Scope', label: 'Scope', kind: 'text', placeholder: 'PRINCIPAL_ROLE:ALL', visibleWhen: oauth },
                { key: 'token', label: 'Token', kind: 'text', placeholder: 'token', visibleWhen: token },
            ],
        },
        {
            label: 'Object storage (for the data files)',
            fields: [
                { ...connectionRefField('s3'), visibleWhen: rest },
                { key: 'accessKey', label: 'S3 access key', kind: 'text', visibleWhen: rest, description: 'Only when the catalog does not hand out storage credentials itself.' },
                { key: 'secretKey', label: 'S3 secret key', kind: 'text', placeholder: 'secret', visibleWhen: rest },
                { key: 'sessionToken', label: 'S3 session token', kind: 'text', placeholder: 'token', visibleWhen: rest },
                { key: 'region', label: 'S3 region', kind: 'text', placeholder: 'us-east-1', visibleWhen: rest },
                { key: 'endpoint', label: 'S3 endpoint', kind: 'text', placeholder: 'minio.internal:9000', visibleWhen: rest, description: 'For MinIO and other S3-compatible stores.' },
                {
                    key: 'urlStyle', label: 'S3 URL style', kind: 'select', defaultValue: '', visibleWhen: rest,
                    options: [
                        { label: 'Default', value: '' },
                        { label: 'Path (host/bucket/key)', value: 'path' },
                        { label: 'Virtual host (bucket.host/key)', value: 'vhost' },
                    ],
                },
                {
                    key: 'useSsl', label: 'S3 use TLS', kind: 'select', defaultValue: '', visibleWhen: rest,
                    options: [
                        { label: 'Default (from the endpoint scheme)', value: '' },
                        { label: 'Yes', value: 'true' },
                        { label: 'No (local MinIO)', value: 'false' },
                    ],
                },
            ],
        },
    ];
}

function synthLakehouseSource(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'src.iceberg') return base(comp, icebergSections(false));
    if (comp.id === 'src.ducklake.changes') {
        // DuckLake change-data-feed: reads table_changes() incrementally,
        // tracking the consumed snapshot in workspace state.
        return base(comp, [
            {
                label: 'Catalog',
                fields: [
                    { key: 'path', label: 'Catalog path', kind: 'text', required: true, placeholder: '/var/lakes/catalog.ducklake', description: 'Path to the DuckLake catalog (a .ducklake file or metadata DB DSN). A non-file catalog uses a DSN, e.g. postgres:dbname=lake host=localhost - set Data path alongside it.' },
                    { key: 'dataPath', label: 'Data path', kind: 'text', placeholder: 's3://bucket/lake/ or data_files/', description: 'Where the lake stores its Parquet files. DuckLake requires this when the catalog is a sqlite:/postgres:/mysql: DSN and the lake does not exist yet; an existing lake reads its own stored path, so leave blank for a local .ducklake file.' },
                    { key: 'metadataSchema', label: 'Catalog schema', kind: 'text', placeholder: 'ducklake_catalog', description: 'Schema the catalog tables live in (METADATA_SCHEMA). A Postgres or MySQL catalog usually shares its database with other things, so the lake keeps its tables in a schema of its own. Leave blank for the database default.' },
                    { key: 'attachOptions', label: 'Catalog parameters', kind: 'key-value', description: 'Anything else the catalog takes, passed to ATTACH as written: META_SECRET to point at a stored secret instead of spelling a password into the path, and the other META_* parameters.' },
                ],
            },
            {
                label: 'Change feed',
                fields: [
                    { key: 'schema', label: 'Schema', kind: 'text', defaultValue: 'main' },
                    { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    { key: 'insertsOnly', label: 'Inserts only', kind: 'bool', defaultValue: false, description: 'Keep only insert changes (drop updates/deletes).' },
                    { key: 'initialSnapshot', label: 'Initial snapshot (first run)', kind: 'integer', defaultValue: 0, description: 'Snapshot id to start from before any state is saved; 0 = from the beginning.' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.ducklake.diff') {
        // DuckLake Data Diff: the change feed between two explicit snapshots of
        // one table. Pick the From / To snapshots with the Browse picker.
        return base(comp, [
            {
                label: 'Catalog',
                fields: [
                    { key: 'path', label: 'Catalog path', kind: 'text', required: true, placeholder: '/var/lakes/catalog.ducklake', description: 'Path to the DuckLake catalog (a .ducklake file or metadata DB DSN). A non-file catalog uses a DSN, e.g. postgres:dbname=lake host=localhost - set Data path alongside it.' },
                    { key: 'dataPath', label: 'Data path', kind: 'text', placeholder: 's3://bucket/lake/ or data_files/', description: 'Where the lake stores its Parquet files. DuckLake requires this when the catalog is a sqlite:/postgres:/mysql: DSN and the lake does not exist yet; an existing lake reads its own stored path, so leave blank for a local .ducklake file.' },
                    { key: 'metadataSchema', label: 'Catalog schema', kind: 'text', placeholder: 'ducklake_catalog', description: 'Schema the catalog tables live in (METADATA_SCHEMA). A Postgres or MySQL catalog usually shares its database with other things, so the lake keeps its tables in a schema of its own. Leave blank for the database default.' },
                    { key: 'attachOptions', label: 'Catalog parameters', kind: 'key-value', description: 'Anything else the catalog takes, passed to ATTACH as written: META_SECRET to point at a stored secret instead of spelling a password into the path, and the other META_* parameters.' },
                ],
            },
            {
                label: 'Table',
                fields: [
                    { key: 'schema', label: 'Schema', kind: 'text', defaultValue: 'main' },
                    { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                ],
            },
            {
                label: 'Snapshots to compare',
                fields: [
                    { key: 'fromVersion', label: 'From snapshot', kind: 'ducklake-snapshot', required: true, placeholder: 'e.g. 2', description: 'The earlier snapshot id. Click Browse to pick from the catalog.' },
                    { key: 'toVersion', label: 'To snapshot', kind: 'ducklake-snapshot', required: true, placeholder: 'e.g. 5', description: 'The later snapshot id. Click Browse to pick from the catalog.' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.ducklake') {
        // DuckLake attaches a catalog (path) and then names a specific
        // table inside it.
        return base(comp, [
            {
                label: 'Catalog',
                fields: [
                    { key: 'path', label: 'Catalog path', kind: 'text', required: true, placeholder: '/var/lakes/catalog.duckdb', description: 'Path to the DuckLake catalog file (DuckDB-format).' },
                    { key: 'dataPath', label: 'Data path', kind: 'text', placeholder: 's3://bucket/lake/ or data_files/', description: 'Where the lake stores its Parquet files. DuckLake requires this when the catalog is a sqlite:/postgres:/mysql: DSN and the lake does not exist yet; an existing lake reads its own stored path, so leave blank for a local .ducklake file.' },
                    { key: 'metadataSchema', label: 'Catalog schema', kind: 'text', placeholder: 'ducklake_catalog', description: 'Schema the catalog tables live in (METADATA_SCHEMA). A Postgres or MySQL catalog usually shares its database with other things, so the lake keeps its tables in a schema of its own. Leave blank for the database default.' },
                    { key: 'attachOptions', label: 'Catalog parameters', kind: 'key-value', description: 'Anything else the catalog takes, passed to ATTACH as written: META_SECRET to point at a stored secret instead of spelling a password into the path, and the other META_* parameters.' },
                ],
            },
            {
                label: 'Read',
                fields: duckReadFields(),
            },
            {
                label: 'Time travel',
                fields: [
                    { key: 'asOfVersion', label: 'As of snapshot / version', kind: 'ducklake-snapshot', placeholder: 'e.g. 12', description: 'Read the table as of this DuckLake snapshot id (time travel). Click Browse to pick from the catalog. Leave empty for the latest.' },
                    { key: 'asOfTimestamp', label: 'As of timestamp', kind: 'text', placeholder: 'YYYY-MM-DD HH:MM:SS', description: 'Read the table as of this point in time. Used only when no version is set.' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.delta') {
        return base(comp, [
            {
                label: 'Table',
                fields: [
                    {
                        key: 'path',
                        label: 'Table path',
                        kind: 'text',
                        required: true,
                        placeholder: 's3://lake/orders/  or  /var/lakes/orders',
                        description: 'The Delta table root, the directory holding _delta_log: a local directory or an s3:// URL.',
                    },
                ],
            },
            {
                label: 'Time travel',
                fields: [
                    { key: 'asOfVersion', label: 'As of version', kind: 'integer', placeholder: 'e.g. 12', description: 'Read the table as of this Delta table version. Leave empty for the latest.' },
                    { key: 'asOfTimestamp', label: 'As of timestamp', kind: 'text', placeholder: 'YYYY-MM-DD HH:MM:SS', description: 'Read the table as it was at this point in time: the newest version committed at or before it. Read in the session time zone unless it carries an offset, e.g. +00. Used only when no version is set.' },
                ],
            },
        ]);
    }
    // Iceberg + Delta both take a path to the table location: a local
    // directory containing the metadata + data files, or an `s3://...`
    // URL backed by a cloud SECRET configured under Connections.
    return base(comp, [
        {
            label: 'Table',
            fields: [
                {
                    key: 'path',
                    label: 'Table path',
                    kind: 'text',
                    required: true,
                    placeholder: 's3://lake/orders/  or  /var/lakes/orders',
                    description: 'The Iceberg / Delta table root: a local directory or an s3:// URL.',
                },
            ],
        },
    ]);
}

function synthLakehouseSink(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'snk.iceberg') return base(comp, icebergSections(true));
    if (comp.id === 'snk.delta') {
        // A local append goes through DuckDB's delta extension. Upsert, update,
        // delete and any table on object storage go through the duckle-delta
        // sidecar (delta-rs): the extension can only INSERT, and only locally.
        // There is no overwrite mode: neither path replaces a table.
        return base(comp, [
            {
                label: 'Table',
                fields: [
                    { key: 'path', label: 'Table', kind: 'text', required: true, placeholder: '/data/lake/orders  or  abfss://workspace@onelake.dfs.fabric.microsoft.com/lakehouse.Lakehouse/Tables/orders', description: 'The Delta table: a local directory (the one holding _delta_log), or a URL on OneLake or ADLS (abfss://), Azure Blob (az://), S3 (s3://) or GCS (gs://).' },
                    { key: 'createIfMissing', label: 'Create the table if missing', kind: 'bool', defaultValue: true, description: 'Creates the table from the input columns and their types on the first run. Off, a missing table is an error, so a mistyped path cannot quietly start a new table.' },
                    { key: 'partitionBy', label: 'Partition by columns', kind: 'columns', description: 'For a table this node creates: one directory per value (region=eu/), recorded in the Delta log so readers prune by it. An existing table keeps the partitioning it was made with. At least one column must stay out of the partitioning.' },
                ],
            },
            {
                label: 'Write',
                fields: [
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'append',
                        options: [
                            { label: 'Append', value: 'append' },
                            { label: 'Upsert (update matches, insert the rest)', value: 'upsert' },
                            { label: 'Update matches only', value: 'update' },
                            { label: 'Delete matches', value: 'delete' },
                        ],
                        description: 'Upsert, update and delete match rows on the key columns and commit as one Delta MERGE. The input must name every table column for append and upsert; update may name only the columns it changes; delete reads only the keys.',
                    },
                    { key: 'conflictColumns', label: 'Key columns', kind: 'columns', visibleWhen: { key: 'mode', equals: ['upsert', 'update', 'delete'] }, description: 'The columns that identify a row. Required for upsert, update and delete.' },
                    { key: 'deleteColumn', label: 'Delete flag column (optional)', kind: 'text', placeholder: '_change_type', visibleWhen: { key: 'mode', equals: 'upsert' }, description: 'A row whose value here equals the delete value deletes its match instead of upserting it, so a change feed can be applied as it comes. The column itself is never written.' },
                    { key: 'deleteValue', label: 'Delete value', kind: 'text', placeholder: 'delete', visibleWhen: { key: 'mode', equals: 'upsert' }, description: 'Compared as text. Empty means "delete", which also takes "deleted", the tag xf.cdc.diff gives a removed row.' },
                ],
            },
            {
                label: 'Object storage',
                fields: [
                    { key: 'storageOptions', label: 'Storage options', kind: 'key-value', description: 'For a table on object storage, delta-rs storage options: azure_tenant_id and azure_client_id for a OneLake or ADLS service principal, use_azure_cli = true after az login, aws_region for S3. Keep secrets out of the pipeline: the runner\'s own AZURE_*, AWS_* and GOOGLE_* environment variables (AZURE_CLIENT_SECRET, AWS_SECRET_ACCESS_KEY) are read as well. S3 has no atomic rename, so concurrent writers need aws_s3_locking_provider = dynamodb; a single writer can set aws_s3_allow_unsafe_rename = true.' },
                ],
            },
        ]);
    }
    if (comp.id === 'snk.ducklake') {
        return base(comp, [
            {
                label: 'Catalog',
                fields: [
                    { key: 'path', label: 'Catalog path', kind: 'text', required: true, placeholder: '/var/lakes/catalog.duckdb' },
                    { key: 'dataPath', label: 'Data path', kind: 'text', placeholder: 's3://bucket/lake/ or data_files/', description: 'Where the lake stores its Parquet files. DuckLake requires this when the catalog is a sqlite:/postgres:/mysql: DSN and the lake does not exist yet; an existing lake reads its own stored path, so leave blank for a local .ducklake file.' },
                    { key: 'metadataSchema', label: 'Catalog schema', kind: 'text', placeholder: 'ducklake_catalog', description: 'Schema the catalog tables live in (METADATA_SCHEMA). A Postgres or MySQL catalog usually shares its database with other things, so the lake keeps its tables in a schema of its own. Leave blank for the database default.' },
                    { key: 'attachOptions', label: 'Catalog parameters', kind: 'key-value', description: 'Anything else the catalog takes, passed to ATTACH as written: META_SECRET to point at a stored secret instead of spelling a password into the path, and the other META_* parameters.' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'main' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    { key: 'publishGroup', label: 'Publish group', kind: 'text', placeholder: 'nightly', description: 'Give several DuckLake sinks the same group name and they commit together, as one snapshot: readers see all of their tables update at once, or none of them. Every member must write to the same catalog and run in the same run - the run is refused, naming the member, if one is disabled, sits inside a Parallelize branch, or is left out by a Run-from-here. Leave blank for the normal behaviour, where each sink commits on its own.' },
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'overwrite',
                        options: [
                            { label: 'Create or replace', value: 'overwrite' },
                            { label: 'Append (insert)', value: 'append' },
                            { label: 'Truncate + insert', value: 'truncate' },
                            { label: 'Upsert (delete-by-key + re-insert)', value: 'upsert' },
                            { label: 'Merge (update only provided columns)', value: 'merge' },
                        ],
                        description: 'Upsert deletes rows matching the conflict columns, then re-inserts (issue #19). Merge updates only the columns the source provides, leaving other target columns untouched (issue #39).',
                    },
                    {
                        key: 'conflictColumns',
                        label: 'Conflict columns (upsert key)',
                        kind: 'columns',
                        description: 'Key columns to match on for Upsert. Required when Write mode is Upsert.',
                    },
                ],
            },
        ], 'upstream');
    }
    // Same shape as the source: a table-root path. The driver lives in
    // the component id (iceberg / delta).
    return base(comp, [
        {
            label: 'Table',
            fields: [
                {
                    key: 'path',
                    label: 'Table path',
                    kind: 'text',
                    required: true,
                    placeholder: 's3://lake/orders/  or  /var/lakes/orders',
                    description: 'The Iceberg table root: a local directory or an s3:// URL backed by a Connection.',
                },
            ],
        },
    ], 'upstream');
}

/// Neo4j, Turso/libSQL and IBM DB2 forms.
///
/// Routed by id from dispatchManifest, ahead of the palette-group checks: the
/// sinks live in the snk.databases / snk.nosql groups whose generic synths
/// would otherwise win, and hand the user a form full of fields the engine
/// never reads.
// Components whose form belonged to another family entirely.
//
// Each of these ships in the palette, draws a plausible form, and could not
// produce a node that plans: the engine's arm refuses on a required prop that
// no field declared. The whole `*.streaming` group is the clearest case - the
// declared key list was byte-identical across Kafka, Redpanda, RabbitMQ, NATS,
// Pub/Sub and Kinesis, and only Kafka and Redpanda actually read `brokers` and
// `topic`. Routed by id ahead of the group checks, the way src.couchdb and
// src.synapse are, but with purpose-built field sets because no existing
// synthesizer matches these contracts.
//
// Every field below is read by the component's arm in plan/mod.rs, and every
// required prop that arm demands is present. `prop_contract`'s
// `every_required_property_a_source_arm_reads_is_one_its_component_declares`
// is what holds that true.
function synthWrongFamilyForm(comp: ComponentDef): ComponentManifest | null {
    const id = comp.id;

    // snk.avro was drawn by the generic file-sink synth, so it offered mode
    // and compression. AvroSinkSpec has neither - it is path, schema_json and
    // record_name - so both controls were inert, and the two that work had no
    // field. The schema one is named in the arm's own comment as the way to
    // supply a schema, and there was no way to supply it.
    if (comp.id === 'snk.avro') {
        return base(comp, [
            {
                label: 'Avro',
                fields: [
                    { key: 'path', label: 'File path', kind: 'save-path', required: true, placeholder: 'out/rows.avro' },
                    {
                        key: 'schemaJson',
                        label: 'Avro schema (JSON)',
                        kind: 'textarea',
                        rows: 6,
                        monospace: true,
                        placeholder: '{"type": "record", "name": "Row", "fields": [...]}',
                        description: 'Written verbatim into the container file. Blank infers the schema from the first row: long for integers, double for floats, string for text, boolean for bool, and a [null, string] union where the first non-null example is text but other rows are null.',
                    },
                    {
                        key: 'recordName',
                        label: 'Record name',
                        kind: 'text',
                        defaultValue: 'Row',
                        description: 'The record name in the inferred schema. Ignored when a schema is given above, which carries its own.',
                    },
                ],
            },
        ], 'upstream');
    }
    // snk.xml was drawn with the XML SOURCE's shape: rowPath, namespace, plus
    // the generic file-sink mode and compression. XmlSinkSpec carries none of
    // those - it has root_element and row_element and nothing else - so every
    // control on the form was inert and the two that work had no field.
    if (comp.id === 'snk.xml') {
        return base(comp, [
            {
                label: 'XML',
                fields: [
                    { key: 'path', label: 'File path', kind: 'save-path', required: true, placeholder: 'out/rows.xml' },
                    { key: 'rootElement', label: 'Root element', kind: 'text', defaultValue: 'root', description: 'The single element wrapping the whole document.' },
                    { key: 'rowElement', label: 'Row element', kind: 'text', defaultValue: 'row', description: 'The element wrapping each row. Columns become child elements inside it.' },
                ],
            },
        ], 'upstream');
    }
    // src.orc and snk.orc were drawn by the generic file synths while planned:
    // an Encoding (ORC text is UTF-8 by the format's own rule), a Glob checkbox
    // (a pattern in the path is what reads many files) and a one-choice Write
    // mode. OrcSourceSpec and OrcSinkSpec have none of them.
    if (id === 'src.arrow') {
        return base(comp, [
            {
                label: 'Source file',
                fields: [
                    {
                        key: 'path',
                        label: 'Path',
                        kind: 'file-path',
                        required: true,
                        filters: [
                            { name: 'Arrow IPC / Feather', extensions: ['arrow', 'feather', 'arrows', 'ipc'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                        description: 'An Arrow IPC file (Feather version 2: .arrow, .feather) or stream (.arrows), compressed or not, or a pattern such as exports/*.feather to read every file it matches as one table. Files read together must have the same columns.',
                    },
                ],
            },
        ]);
    }
    if (id === 'src.edi') {
        return base(comp, [
            {
                label: 'Source file',
                fields: [
                    {
                        key: 'path',
                        label: 'Path',
                        kind: 'file-path',
                        required: true,
                        filters: [
                            { name: 'EDI', extensions: ['edi', 'x12', 'edifact', 'txt'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                        description: 'An X12 or EDIFACT file, or a pattern such as inbound/*.edi to read every file it matches. Each segment arrives as a row: the envelope it sits in (interchange, group and message control numbers, sender, receiver, message type), its tag, and its elements as lists of components, so elements[3][1] is BEG03. The delimiters are read from the ISA or UNA of each interchange.',
                    },
                ],
            },
        ]);
    }
    if (id === 'src.orc') {
        return base(comp, [
            {
                label: 'Source file',
                fields: [
                    {
                        key: 'path',
                        label: 'Path',
                        kind: 'file-path',
                        required: true,
                        filters: [
                            { name: 'ORC', extensions: ['orc'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                        description: 'An ORC file, or a pattern such as warehouse/sales/*.orc to read every file it matches as one table. Files read together must have the same columns.',
                    },
                ],
            },
        ]);
    }
    if (id === 'snk.arrow') {
        return base(comp, [
            {
                label: 'Destination file',
                fields: [
                    {
                        key: 'path',
                        label: 'Output path',
                        kind: 'save-path',
                        required: true,
                        placeholder: 'out/rows.arrow',
                        filters: [
                            { name: 'Arrow IPC / Feather', extensions: ['arrow', 'feather', 'arrows'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                    },
                    {
                        key: 'format',
                        label: 'Format',
                        kind: 'select',
                        defaultValue: 'file',
                        options: [
                            { label: 'File (Feather version 2)', value: 'file' },
                            { label: 'Stream', value: 'stream' },
                        ],
                        description: 'The file format is what pandas, Polars and R read as Feather. The stream format is read front to back, as a pipe or a socket hands it over.',
                    },
                    {
                        key: 'compression',
                        label: 'Compression',
                        kind: 'select',
                        defaultValue: 'none',
                        options: [
                            { label: 'None', value: 'none' },
                            { label: 'LZ4', value: 'lz4' },
                            { label: 'ZSTD', value: 'zstd' },
                        ],
                        description: 'pyarrow writes Feather with LZ4 by default. Every current Arrow reader opens all three.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'snk.orc') {
        return base(comp, [
            {
                label: 'Destination file',
                fields: [
                    {
                        key: 'path',
                        label: 'Output path',
                        kind: 'save-path',
                        required: true,
                        placeholder: 'out/rows.orc',
                        filters: [
                            { name: 'ORC', extensions: ['orc'] },
                            { name: 'All files', extensions: ['*'] },
                        ],
                    },
                    {
                        key: 'compression',
                        label: 'Compression',
                        kind: 'select',
                        defaultValue: 'snappy',
                        options: [
                            { label: 'Snappy', value: 'snappy' },
                            { label: 'ZSTD', value: 'zstd' },
                            { label: 'ZLIB', value: 'zlib' },
                            { label: 'LZ4', value: 'lz4' },
                            { label: 'None', value: 'none' },
                        ],
                        description: 'Snappy is what Spark writes by default. ZSTD and ZLIB make smaller files.',
                    },
                ],
            },
        ], 'upstream');
    }
    // --- Messaging, source side -----------------------------------------
    if (id === 'src.rabbit') {
        return base(comp, [
            {
                label: 'RabbitMQ',
                fields: [
                    { key: 'url', label: 'Connection URL', kind: 'text', required: true, placeholder: 'amqp://user:pass@host:5672/%2f' },
                    { key: 'queue', label: 'Queue', kind: 'text', required: true },
                    { key: 'maxMessages', label: 'Max messages', kind: 'integer', defaultValue: 1000, description: 'How many messages to take in one run.' },
                    { key: 'timeoutMs', label: 'Idle timeout (ms)', kind: 'integer', defaultValue: 5000, description: 'Stop waiting once the queue has been quiet this long.' },
                ],
            },
        ]);
    }
    if (id === 'src.nats') {
        return base(comp, [
            {
                label: 'NATS',
                fields: [
                    { key: 'urls', label: 'Servers', kind: 'text', required: true, placeholder: 'nats://localhost:4222,nats://host2:4222', description: 'Comma-separated. Also accepted as `servers` in a hand-written pipeline.' },
                    { key: 'subject', label: 'Subject', kind: 'text', required: true, placeholder: 'orders.*' },
                    { key: 'maxRecords', label: 'Max messages', kind: 'integer', defaultValue: 1000 },
                    { key: 'timeoutMs', label: 'Idle timeout (ms)', kind: 'integer', defaultValue: 5000 },
                ],
            },
        ]);
    }
    if (id === 'src.pubsub') {
        return base(comp, [
            {
                label: 'Google Pub/Sub',
                fields: [
                    { key: 'project', label: 'Project ID', kind: 'text', required: true },
                    { key: 'subscription', label: 'Subscription', kind: 'text', required: true },
                    { key: 'accessToken', label: 'Access token', kind: 'text', required: true, secret: true, placeholder: '${ENV:GCP_TOKEN}', description: 'OAuth2 Bearer token. `gcloud auth print-access-token` mints one.' },
                    { key: 'maxMessages', label: 'Max messages', kind: 'integer', defaultValue: 100 },
                ],
            },
        ]);
    }
    if (id === 'src.kinesis') {
        return base(comp, [
            {
                label: 'Kinesis stream',
                fields: [
                    { key: 'region', label: 'Region', kind: 'text', required: true, placeholder: 'us-east-1' },
                    { key: 'streamName', label: 'Stream', kind: 'text', required: true },
                    { key: 'accessKeyId', label: 'Access key ID', kind: 'text', required: true },
                    { key: 'secretAccessKey', label: 'Secret access key', kind: 'text', required: true, secret: true, placeholder: '••••••••' },
                    { key: 'sessionToken', label: 'Session token', kind: 'text', secret: true, description: 'Only for temporary STS credentials.' },
                ],
            },
            {
                label: 'Read',
                fields: [
                    {
                        key: 'allShards',
                        label: 'Read every shard',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Read all the shards the stream has, in turn. Max records covers them together.',
                    },
                    {
                        key: 'shardIndex',
                        label: 'Shard index',
                        kind: 'integer',
                        defaultValue: 0,
                        visibleWhen: [{ key: 'allShards', equals: 'false' }],
                        description: 'Which shard to read, counting from 0, when not reading every one.',
                    },
                    {
                        key: 'iteratorType',
                        label: 'Start at',
                        kind: 'select',
                        defaultValue: 'TRIM_HORIZON',
                        options: [
                            { label: 'Oldest available (TRIM_HORIZON)', value: 'TRIM_HORIZON' },
                            { label: 'Newest only (LATEST)', value: 'LATEST' },
                        ],
                    },
                    { key: 'maxRecords', label: 'Max records', kind: 'integer', defaultValue: 1000 },
                    {
                        key: 'endpoint',
                        label: 'Endpoint',
                        kind: 'text',
                        placeholder: 'https://kinesis.us-east-1.amazonaws.com',
                        description: "Leave empty for the region's own endpoint. Set it for a VPC endpoint or LocalStack.",
                    },
                ],
            },
        ]);
    }
    if (id === 'src.sqs') {
        return base(comp, [
            {
                label: 'SQS queue',
                fields: [
                    { key: 'queueUrl', label: 'Queue URL', kind: 'text', required: true, placeholder: 'https://sqs.us-east-1.amazonaws.com/123456789012/orders', description: 'As the SQS console shows it. Calls go to the URL host, so a local SQS such as ElasticMQ or LocalStack works too.' },
                    { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1', description: 'Read from the queue URL when it is an AWS one. Set it for any other host.' },
                    { key: 'accessKeyId', label: 'Access key ID', kind: 'text', required: true },
                    { key: 'secretAccessKey', label: 'Secret access key', kind: 'text', required: true, secret: true, placeholder: '••••••••' },
                    { key: 'sessionToken', label: 'Session token', kind: 'text', secret: true, description: 'Only for temporary STS credentials.' },
                ],
            },
            {
                label: 'Receive',
                fields: [
                    { key: 'maxMessages', label: 'Max messages', kind: 'integer', defaultValue: 1000, description: 'The most one run takes. It stops sooner when the queue has none to give.' },
                    { key: 'waitSeconds', label: 'Wait for messages (seconds)', kind: 'integer', defaultValue: 1, description: 'How long each receive waits for a message to arrive, 0 to 20. The run ends after one wait that brings nothing.' },
                    { key: 'visibilityTimeout', label: 'Hide while the run works (seconds)', kind: 'integer', defaultValue: 600, description: 'Received messages stay hidden from other readers this long, and are deleted once the whole run succeeds. A run that fails deletes nothing, so they come back after this time. Keep it longer than a run takes.' },
                ],
            },
        ]);
    }
    if (id === 'src.influxdb') {
        return base(comp, [
            {
                label: 'InfluxDB',
                fields: [
                    { key: 'url', label: 'URL', kind: 'text', required: true, placeholder: 'http://localhost:8181', description: 'InfluxDB 3 listens on 8181, InfluxDB 1.x and 2.x on 8086.' },
                    { key: 'token', label: 'Token', kind: 'text', secret: true, description: 'Its API token. Left empty for a server that asks for none.' },
                    { key: 'database', label: 'Database', kind: 'text', required: true, placeholder: 'telemetry', description: 'The database, or on InfluxDB 2 the bucket, with a DBRP mapping for InfluxQL.' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    {
                        key: 'language',
                        label: 'Language',
                        kind: 'select',
                        defaultValue: 'sql',
                        options: [
                            { label: 'SQL (InfluxDB 3)', value: 'sql' },
                            { label: 'InfluxQL (InfluxDB 1.x, 2.x and 3)', value: 'influxql' },
                        ],
                        description: 'SQL answers with every column typed as InfluxDB keeps it. InfluxQL answers in JSON, so its numbers arrive as DOUBLE, with a measurement column and one for each tag a GROUP BY names.',
                    },
                    { key: 'query', label: 'Query', kind: 'textarea', required: true, placeholder: "SELECT * FROM cpu WHERE time > now() - INTERVAL '1 hour'" },
                ],
            },
        ]);
    }
    if (id === 'src.mqtt') {
        return base(comp, [
            {
                label: 'Broker',
                fields: [
                    { key: 'url', label: 'Broker URL', kind: 'text', required: true, placeholder: 'mqtt://broker.example.com:1883', description: 'mqtt:// in the clear, on port 1883 unless the URL names one; mqtts:// over TLS, on 8883.' },
                    { key: 'user', label: 'User name', kind: 'text' },
                    { key: 'password', label: 'Password', kind: 'text', secret: true },
                    { key: 'clientId', label: 'Client id', kind: 'text', placeholder: 'plant-7-reader', description: 'Needed to keep a session between runs. Left empty, each run connects as a new client.' },
                ],
            },
            {
                label: 'Subscribe',
                fields: [
                    { key: 'topics', label: 'Topics', kind: 'textarea', required: true, placeholder: 'sensors/+/temperature', description: 'Topic filters, one per line or separated by commas. + stands for one level of a topic, # for every level after it.' },
                    {
                        key: 'qos',
                        label: 'QoS',
                        kind: 'select',
                        defaultValue: '1',
                        options: [
                            { label: 'At least once (1)', value: '1' },
                            { label: 'At most once (0)', value: '0' },
                        ],
                        description: 'The most a message is delivered at: the lower of this and the QoS it was published with. A QoS 1 message is acknowledged as it is read.',
                    },
                    { key: 'persistentSession', label: 'Keep the session between runs', kind: 'bool', defaultValue: false, description: 'The broker holds QoS 1 messages for this client id while no run is connected, and the next run reads them. Each is acknowledged as it is read, so a run that fails after reading does not get it again.' },
                    { key: 'maxMessages', label: 'Max messages', kind: 'integer', defaultValue: 10000, description: 'The most one run takes.' },
                    { key: 'waitMs', label: 'Wait for a message (ms)', kind: 'integer', defaultValue: 2000, description: 'The read ends once this long passes with no message.' },
                ],
            },
        ]);
    }
    if (id === 'src.servicebus') {
        return base(comp, [
            {
                label: 'Service Bus',
                fields: [
                    { key: 'connectionString', label: 'Connection string', kind: 'text', required: true, secret: true, placeholder: 'Endpoint=sb://acme.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...', description: 'From Shared access policies in the Azure portal, for the namespace or for this queue or topic.' },
                    { key: 'entity', label: 'Queue or topic', kind: 'text', placeholder: 'orders', description: 'Taken from the connection string when it ends in EntityPath=...' },
                    { key: 'subscription', label: 'Subscription', kind: 'text', placeholder: 'audit', description: 'For a topic: the subscription to read.' },
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', placeholder: 'https://acme.servicebus.windows.net', description: 'Leave empty for the namespace in the connection string. Set it for a proxy in between.' },
                ],
            },
            {
                label: 'Receive',
                fields: [
                    {
                        key: 'receiveMode',
                        label: 'Receive mode',
                        kind: 'select',
                        defaultValue: 'peekLock',
                        options: [
                            { label: 'Peek-lock, complete when the run succeeds', value: 'peekLock' },
                            { label: 'Receive and delete', value: 'receiveAndDelete' },
                        ],
                        description: 'Peek-lock completes each message only once the whole run succeeds, so a failed run leaves them to be delivered again; the run must finish within the lock duration of the queue (one minute unless set, five at most). Receive and delete takes them off as they are read: a failed run loses them.',
                    },
                    { key: 'maxMessages', label: 'Max messages', kind: 'integer', defaultValue: 1000, description: 'The most one run takes. It stops sooner when there are none to give.' },
                    { key: 'waitSeconds', label: 'Wait for a message (seconds)', kind: 'integer', defaultValue: 1, description: 'How long each receive waits for a message, up to 60. The run ends after one that brings nothing.' },
                ],
            },
        ]);
    }
    if (id === 'src.dynamodb') {
        return base(comp, [
            {
                label: 'DynamoDB table',
                fields: [
                    { key: 'region', label: 'Region', kind: 'text', required: true, placeholder: 'us-east-1' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true },
                    { key: 'accessKeyId', label: 'Access key ID', kind: 'text', required: true },
                    { key: 'secretAccessKey', label: 'Secret access key', kind: 'text', required: true, secret: true, placeholder: '••••••••' },
                    { key: 'sessionToken', label: 'Session token', kind: 'text', secret: true, description: 'Only for temporary STS credentials.' },
                ],
            },
            {
                label: 'Scan',
                fields: [
                    { key: 'limitPerPage', label: 'Items per page', kind: 'integer', defaultValue: 1000 },
                    { key: 'maxPages', label: 'Max pages', kind: 'integer', defaultValue: 100 },
                ],
            },
        ]);
    }

    // --- Messaging, sink side -------------------------------------------
    if (id === 'snk.rabbit') {
        return base(comp, [
            {
                label: 'RabbitMQ',
                fields: [
                    { key: 'url', label: 'Connection URL', kind: 'text', required: true, placeholder: 'amqp://user:pass@host:5672/%2f' },
                    { key: 'routingKey', label: 'Routing key', kind: 'text', required: true, description: 'With no exchange set this is the queue name, via the default direct exchange.' },
                    { key: 'exchange', label: 'Exchange', kind: 'text', placeholder: 'leave blank for the default exchange' },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 500 },
                ],
            },
        ], 'upstream');
    }
    if (id === 'snk.nats') {
        return base(comp, [
            {
                label: 'NATS',
                fields: [
                    { key: 'urls', label: 'Servers', kind: 'text', required: true, placeholder: 'nats://localhost:4222,nats://host2:4222', description: 'Comma-separated. Also accepted as `servers` in a hand-written pipeline.' },
                    { key: 'subject', label: 'Subject', kind: 'text', required: true, placeholder: 'orders.created' },
                    { key: 'subjectSuffixColumn', label: 'Subject suffix from column', kind: 'column', description: 'Appended to the subject per row, so one sink can fan out across subjects.' },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 500 },
                ],
            },
        ], 'upstream');
    }
    if (id === 'snk.pubsub') {
        return base(comp, [
            {
                label: 'Google Pub/Sub',
                fields: [
                    { key: 'project', label: 'Project ID', kind: 'text', required: true },
                    { key: 'topic', label: 'Topic', kind: 'text', required: true },
                    { key: 'accessToken', label: 'Access token', kind: 'text', required: true, secret: true, placeholder: '${ENV:GCP_TOKEN}', description: 'OAuth2 Bearer token. `gcloud auth print-access-token` mints one.' },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 100, description: 'Pub/Sub accepts at most 1000 messages per publish.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'snk.redis') {
        return base(comp, [
            {
                label: 'Redis',
                fields: [
                    { key: 'connectionString', label: 'Connection URL', kind: 'text', required: true, placeholder: 'redis://localhost:6379' },
                    { key: 'keyColumn', label: 'Key column', kind: 'column', required: true, description: 'The column whose value becomes each record key.' },
                    { key: 'valueColumn', label: 'Value column', kind: 'column', description: 'Leave blank to store the whole row as JSON.' },
                    { key: 'ttlSeconds', label: 'TTL (seconds)', kind: 'integer', defaultValue: 0, description: '0 sets no expiry.' },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 1000 },
                ],
            },
        ], 'upstream');
    }
    if (id === 'snk.email') {
        return base(comp, [
            {
                label: 'SMTP server',
                fields: [
                    { key: 'host', label: 'SMTP host', kind: 'text', required: true, placeholder: 'smtp.example.com' },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 587 },
                    { key: 'user', label: 'Username', kind: 'text' },
                    { key: 'password', label: 'Password', kind: 'text', secret: true, placeholder: '••••••••' },
                    { key: 'fromAddress', label: 'From', kind: 'text', required: true, placeholder: 'duckle@example.com' },
                ],
            },
            {
                // With an input wired, one mail per row and the addresses come
                // from columns. With nothing wired, the node is a notification
                // and `to` / `subject` / `body` are the message itself.
                label: 'One mail per row',
                fields: [
                    { key: 'toColumn', label: 'To column', kind: 'column', defaultValue: 'to' },
                    { key: 'subjectColumn', label: 'Subject column', kind: 'column', defaultValue: 'subject' },
                    { key: 'bodyColumn', label: 'Body column', kind: 'column', defaultValue: 'body' },
                ],
            },
            {
                label: 'Notification (no input wired)',
                fields: [
                    { key: 'to', label: 'To', kind: 'text', description: 'Required when nothing is connected to this sink: the node then sends one fixed message instead of one per row.' },
                    { key: 'subject', label: 'Subject', kind: 'text' },
                    { key: 'body', label: 'Body', kind: 'textarea', rows: 4 },
                ],
            },
        ], 'upstream');
    }

    // --- Vector stores ---------------------------------------------------
    if (id === 'src.qdrant') {
        return base(comp, [
            {
                label: 'Qdrant',
                fields: [
                    // Kept from the form this replaces: a saved connection is
                    // expanded into whatever fields the node's arm reads, so
                    // dropping the picker would take away a capability it had.
                    connectionRefField(connectionKindFor(comp.id)),
                    { key: 'clusterUrl', label: 'Cluster URL', kind: 'text', required: true, placeholder: 'https://xyz.eu-central.aws.cloud.qdrant.io:6333' },
                    { key: 'collection', label: 'Collection', kind: 'text', required: true },
                    { key: 'apiKey', label: 'API key', kind: 'text', secret: true, placeholder: '••••••••' },
                    { key: 'pageSize', label: 'Page size', kind: 'integer', defaultValue: 100 },
                    { key: 'maxPages', label: 'Max pages', kind: 'integer', defaultValue: 100 },
                    { key: 'withVector', label: 'Include the vector', kind: 'bool', defaultValue: false },
                ],
            },
        ]);
    }
    if (id === 'src.weaviate') {
        return base(comp, [
            {
                label: 'Weaviate',
                fields: [
                    // Kept from the form this replaces: a saved connection is
                    // expanded into whatever fields the node's arm reads, so
                    // dropping the picker would take away a capability it had.
                    connectionRefField(connectionKindFor(comp.id)),
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', required: true, placeholder: 'https://my-cluster.weaviate.network' },
                    { key: 'class', label: 'Class', kind: 'text', required: true, description: 'Weaviate calls a collection a class.' },
                    { key: 'apiKey', label: 'API key', kind: 'text', secret: true, placeholder: '••••••••' },
                    { key: 'pageSize', label: 'Page size', kind: 'integer', defaultValue: 100 },
                    { key: 'maxPages', label: 'Max pages', kind: 'integer', defaultValue: 100 },
                    { key: 'withVector', label: 'Include the vector', kind: 'bool', defaultValue: false },
                ],
            },
        ]);
    }

    // --- Control -----------------------------------------------------------
    if (id === 'ctl.file') {
        return base(comp, [
            {
                label: 'File operation',
                fields: [
                    {
                        key: 'op',
                        label: 'Operation',
                        kind: 'select',
                        defaultValue: 'copy',
                        options: [
                            { label: 'Copy', value: 'copy' },
                            { label: 'Move', value: 'move' },
                            { label: 'Delete', value: 'delete' },
                            { label: 'Archive', value: 'archive' },
                        ],
                    },
                    { key: 'source', label: 'Source', kind: 'file-path', required: true },
                    { key: 'destination', label: 'Destination', kind: 'text', description: 'Required for every operation except Delete.' },
                    { key: 'overwrite', label: 'Overwrite an existing destination', kind: 'bool', defaultValue: true },
                    { key: 'failOnError', label: 'Fail the run on error', kind: 'bool', defaultValue: false, description: 'Off by default: the operation is reported and the run continues.' },
                ],
            },
        ]);
    }
    if (id === 'ctl.try') {
        return base(comp, [
            {
                label: 'Fallback',
                fields: [
                    {
                        key: 'fallbackPipelineRef',
                        label: 'Run this if the try branch fails',
                        kind: 'pipeline-ref',
                        required: true,
                        description: 'Also accepted as `fallbackPath` in a hand-written pipeline.',
                    },
                ],
            },
        ]);
    }
    return null;
}

function synthNewConnector(comp: ComponentDef): ComponentManifest | null {
    // Manticore Search (#340). Routed by id so the search-engine group's
    // generic form cannot claim it: Manticore names the table `table` (it
    // was renamed from `index` in 6.0) and pages with limit/offset, so an
    // Elasticsearch-shaped form would set keys the arm never reads.
    if (comp.id === 'src.manticore' || comp.id === 'snk.manticore') {
        const isSource = comp.id === 'src.manticore';
        const connection: FormSection = {
            label: 'Manticore',
            fields: [
                {
                    key: 'endpoint',
                    label: 'HTTP endpoint',
                    kind: 'text',
                    required: true,
                    placeholder: 'http://localhost:9308',
                    description: 'The HTTP JSON API, port 9308 by default - not the MySQL port 9306.',
                },
                { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'products' },
                {
                    key: 'username',
                    label: 'Username',
                    kind: 'text',
                    description: 'Only for a server started with auth = 1, or one behind a proxy that asks for HTTP Basic. Leave blank otherwise.',
                },
                { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
            ],
        };
        if (isSource) {
            return base(comp, [
                connection,
                {
                    label: 'Query',
                    fields: [
                        {
                            key: 'query',
                            label: 'Query (raw JSON)',
                            kind: 'textarea',
                            rows: 4,
                            placeholder: '{"match": {"title": "bag"}}',
                            description: 'Body of the `query` field in the /search request. Empty = {"match_all": {}}.',
                        },
                        {
                            key: 'limit',
                            label: 'Page size',
                            kind: 'integer',
                            defaultValue: 1000,
                            description: 'Rows per request. A window reaching past 1000 raises max_matches to match, so paging deeper than the default result set works without changing the server.',
                        },
                        { key: 'maxPages', label: 'Max pages (safety cap)', kind: 'integer', defaultValue: 100 },
                    ],
                },
            ]);
        }
        return base(comp, [
            connection,
            {
                label: 'Write',
                fields: [
                    {
                        key: 'writeMode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'insert',
                        options: [
                            { label: 'Insert (fails on a duplicate id)', value: 'insert' },
                            { label: 'Replace (upsert by id)', value: 'replace' },
                        ],
                        description: 'Manticore rejects an insert whose id already exists. Replace overwrites that document instead.',
                    },
                    {
                        key: 'batchSize',
                        label: 'Rows per request',
                        kind: 'integer',
                        defaultValue: 1000,
                        description: 'Rows per /bulk call. Manticore reports a rejected batch as HTTP 200 with errors:true; the run fails on that, so a smaller batch narrows what a rejection covers.',
                    },
                ],
            },
        ], 'upstream');
    }
    // Apache Druid (#23). Routed by id so the databases group's generic
    // synth cannot claim it: Druid is reached over HTTP - SQL to read, the
    // task API to ingest - not with a connection string.
    if (comp.id === 'src.trino') {
        return base(comp, [
            {
                label: 'Coordinator',
                fields: [
                    { key: 'server', label: 'Server', kind: 'text', required: true, placeholder: 'https://trino.example.com:8443', description: 'The coordinator, as a client connects to it. Starburst Galaxy and Starburst Enterprise are Trino.' },
                    {
                        key: 'flavor',
                        label: 'Server kind',
                        kind: 'select',
                        defaultValue: 'trino',
                        options: [
                            { label: 'Trino or Starburst', value: 'trino' },
                            { label: 'Presto', value: 'presto' },
                        ],
                        description: 'Presto takes the same protocol under its own header names.',
                    },
                    { key: 'user', label: 'User', kind: 'text', required: true },
                    { key: 'password', label: 'Password', kind: 'text', secret: true, placeholder: '••••••••', description: 'For password sign-in, which Trino accepts over https only.' },
                    { key: 'accessToken', label: 'Access token', kind: 'text', secret: true, description: 'For OAuth2 or JWT sign-in, sent as a bearer token. Set this or a password, not both.' },
                    { key: 'catalog', label: 'Catalog', kind: 'text', placeholder: 'hive' },
                    { key: 'schema', label: 'Schema', kind: 'text', placeholder: 'sales' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    {
                        key: 'query',
                        label: 'SQL',
                        kind: 'textarea',
                        rows: 6,
                        required: true,
                        placeholder: 'SELECT order_id, total FROM orders LIMIT 100',
                        description: 'Each column is typed from the type Trino reports for it, so an empty result still has its columns. Arrays, maps and rows arrive as JSON.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.druid' || comp.id === 'snk.druid') {
        const isSource = comp.id === 'src.druid';
        const connection: FormSection = {
            label: 'Druid',
            fields: [
                {
                    key: 'endpoint',
                    label: 'Endpoint',
                    kind: 'text',
                    required: true,
                    placeholder: 'http://localhost:8888',
                    description: isSource
                        ? 'A Router (port 8888) or a Broker (8082).'
                        : 'The Overlord (8081 in the quickstart, 8090 on its own), or a Router (8888) with its management proxy on, as the quickstart has it.',
                },
                {
                    key: 'username',
                    label: 'Username',
                    kind: 'text',
                    description: 'Only for a cluster with basic security (druid-basic-security). Leave blank otherwise.',
                },
                { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
            ],
        };
        if (isSource) {
            return base(comp, [
                connection,
                {
                    label: 'Query',
                    fields: [
                        {
                            key: 'query',
                            label: 'Druid SQL',
                            kind: 'textarea',
                            rows: 6,
                            required: true,
                            placeholder: 'SELECT __time, channel, SUM(added) AS added\nFROM wikipedia\nGROUP BY 1, 2',
                            description: 'Each column is typed from the SQL type Druid reports for it, so an empty result still has its columns.',
                        },
                        {
                            key: 'context',
                            label: 'Query context (JSON)',
                            kind: 'textarea',
                            rows: 3,
                            placeholder: '{"sqlTimeZone": "UTC"}',
                            description: 'Optional. A JSON object of Druid query context parameters, such as sqlTimeZone or timeout.',
                        },
                    ],
                },
            ]);
        }
        return base(comp, [
            connection,
            {
                label: 'Write',
                fields: [
                    { key: 'dataSource', label: 'Datasource', kind: 'text', required: true, placeholder: 'events' },
                    {
                        key: 'timestampColumn',
                        label: 'Time column',
                        kind: 'column',
                        description: 'Druid partitions every row by a primary timestamp. A TIMESTAMP or DATE column is sent as epoch milliseconds; a text column must hold ISO 8601. Leave blank for data with no time: every row gets 1970-01-01T00:00:00Z, so Replace refreshes the whole datasource.',
                    },
                    {
                        key: 'writeMode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'append',
                        options: [
                            { label: 'Append', value: 'append' },
                            { label: 'Replace the time chunks the rows cover', value: 'replace' },
                        ],
                        description: 'Replace sends every row in one task and overwrites each time chunk it touches; chunks it does not touch keep their data.',
                    },
                    {
                        key: 'segmentGranularity',
                        label: 'Segment granularity',
                        kind: 'select',
                        defaultValue: 'day',
                        options: [
                            { label: 'Hour', value: 'hour' },
                            { label: 'Day', value: 'day' },
                            { label: 'Week', value: 'week' },
                            { label: 'Month', value: 'month' },
                            { label: 'Year', value: 'year' },
                            { label: 'All (one time chunk)', value: 'all' },
                        ],
                    },
                    {
                        key: 'rowsPerTask',
                        label: 'Rows per task',
                        kind: 'integer',
                        defaultValue: 50000,
                        description: 'Append only. Each task carries its rows inline in its spec, which Druid keeps in its metadata store, and starts its own worker: fewer, larger tasks load faster, within what the metadata store accepts.',
                    },
                ],
            },
        ], 'upstream');
    }
    // Sub-flows (a Talend joblet, a Hop mapping). Routed by id: the control
    // group's generic form knows nothing of a called pipeline or a port name.
    if (comp.id === 'ctl.subflow') {
        return base(comp, [
            {
                label: 'Sub-flow',
                fields: [
                    {
                        key: 'subflowRef',
                        label: 'Sub-flow',
                        kind: 'pipeline-ref',
                        required: true,
                        description:
                            'The pipeline this node runs in place, its rows passing through it. Its Sub-flow input and output nodes become this node\'s ports, by name.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'ctl.subflow.in' || comp.id === 'ctl.subflow.out') {
        const isIn = comp.id === 'ctl.subflow.in';
        const fields: FormSection['fields'] = [
            {
                key: 'port',
                label: 'Port name',
                kind: 'text',
                defaultValue: 'main',
                description: isIn
                    ? 'The port a calling pipeline wires its rows to.'
                    : 'The port a calling pipeline takes these rows from.',
            },
        ];
        if (isIn) {
            fields.push({
                key: 'samplePath',
                label: 'Sample file (running on its own)',
                kind: 'file-path',
                description:
                    'Rows to use when this sub-flow runs by itself, to preview and test it: a CSV, Parquet or JSON file. A calling pipeline never reads it.',
            });
        }
        return base(comp, [{ label: isIn ? 'Sub-flow input' : 'Sub-flow output', fields }]);
    }
    if (comp.id === 'xf.tumble') {
        return base(comp, [
            {
                label: 'Tumbling window',
                fields: [
                    {
                        key: 'timeColumn',
                        label: 'Event time column',
                        kind: 'column',
                        required: true,
                        description: 'Windows are cut on this column, never on arrival time. Replaying old data therefore produces the windows that data belongs to.',
                    },
                    {
                        key: 'size',
                        label: 'Window size',
                        kind: 'text',
                        required: true,
                        defaultValue: '1 hour',
                        placeholder: '1 hour',
                        description: 'A DuckDB interval: 5 minutes, 1 hour, 1 day.',
                    },
                    {
                        key: 'allowedLateness',
                        label: 'Allowed lateness',
                        kind: 'text',
                        defaultValue: '0 seconds',
                        placeholder: '0 seconds',
                        description: 'How far past the end of a window the watermark must reach before it closes. Buys time for out-of-order arrivals, at the cost of that much extra latency. Anything arriving after its window was delivered is dropped and counted - emitting it would give downstream a second, partial copy of a window it already has.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'qa.baseline') {
        return base(comp, [
            {
                label: 'Baseline',
                fields: [
                    { key: 'history', label: 'Profiles to keep', kind: 'integer', defaultValue: 7,
                      description: 'How many accepted profiles to keep and compare against. The comparison uses their MEDIAN, so one odd day does not drag the baseline towards itself. Only compact numbers are stored, never copies of the data.' },
                    { key: 'columns', label: 'Columns to profile', kind: 'columns',
                      description: 'Blank profiles every column. Naming a few keeps the stored profile small on a very wide table.' },
                    {
                        key: 'mode',
                        label: 'On a finding',
                        kind: 'select',
                        defaultValue: 'gate',
                        options: [
                            { label: 'Gate - fail the run', value: 'gate' },
                            { label: 'Report - emit the rows only', value: 'report' },
                        ],
                        description: 'Gate is the point of the component: an incomplete dataset that publishes successfully is worse than a crash. Report is for the first weeks, while the normal range is still being learned.',
                    },
                ],
            },
            {
                label: 'Rules',
                fields: [
                    { key: 'rules', label: 'Rules', kind: 'expression', rows: 8,
                      description: 'A JSON array. Each rule names a metric - row_count, null_pct, distinct_count, min, max or mean - optionally a column, and a limit: maxDecreasePct, maxIncreasePct, maxIncrease, maxDecrease or maxDifference. Absolute limits exist because a percentage says nothing about some metrics: a null rate going from 0 to 5 percent is an infinite percentage increase. Example: [{"metric":"row_count","maxDecreasePct":20},{"column":"postcode","metric":"null_pct","maxIncrease":0.10}]' },
                ],
            },
            {
                label: 'Groups',
                fields: [
                    { key: 'groupBy', label: 'Group by', kind: 'columns',
                      description: 'Profile a row count per group as well as overall.' },
                    { key: 'requireExistingGroups', label: 'Every known group must still be present', kind: 'bool', defaultValue: false,
                      description: 'Catches a partition disappearing - a country that stops arriving - even when the total row count stays inside its normal range, which a dataset-level rule cannot see.' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.archive.extract') {
        return base(comp, [
            {
                label: 'What to extract',
                fields: [
                    { key: 'uriColumn', label: 'URI column', kind: 'column', defaultValue: 'uri',
                      description: 'The upstream column naming each archive. Changed?, Artifact and Copy Artifact all emit a uri column.' },
                    { key: 'destination', label: 'Destination', kind: 'text', required: true,
                      placeholder: 's3://raw/unpacked/  or  /var/lake/unpacked',
                      description: 'Where members land. A member path can never escape this prefix, however the archive names it.' },
                    { key: 'include', label: 'Only these members', kind: 'text',
                      placeholder: '*.xml, documents/*.pdf',
                      description: 'Comma-separated globs. Blank takes every member.' },
                    { key: 'exclude', label: 'Never these members', kind: 'text',
                      placeholder: '__MACOSX/*, *.tmp',
                      description: 'Applied after the include filter.' },
                    {
                        key: 'naming',
                        label: 'Name each member',
                        kind: 'select',
                        defaultValue: 'preserve',
                        options: [
                            { label: 'Preserve its path inside the archive', value: 'preserve' },
                            { label: 'File name only (flat)', value: 'flat' },
                        ],
                    },
                    {
                        key: 'ifExists',
                        label: 'When a member is already there',
                        kind: 'select',
                        defaultValue: 'skip',
                        options: [
                            { label: 'Skip (leave the existing copy)', value: 'skip' },
                            { label: 'Replace', value: 'replace' },
                            { label: 'Fail the run', value: 'error' },
                        ],
                        description: 'Skip suits an immutable raw zone: re-running does not re-extract what already landed, and the row still comes out. It means "the destination already IS this member", so a member whose size differs from the file already there stops the run rather than leaving the older bytes in place under a name that now promises the newer ones - use Replace for a source that re-issues changed members under the same name.',
                    },
                    {
                        key: 'onError',
                        label: 'When an archive cannot be opened',
                        kind: 'select',
                        defaultValue: 'fail',
                        options: [
                            { label: 'Fail the run', value: 'fail' },
                            { label: 'Skip it and carry on', value: 'skip' },
                        ],
                    },
                ],
            },
            {
                label: 'Limits',
                fields: [
                    { key: 'maxMembers', label: 'Max members per archive', kind: 'integer', defaultValue: 10000,
                      description: 'Bounds one archive. Reaching it fails the run naming the member it stopped at, rather than extracting an arbitrary prefix of the archive.' },
                    { key: 'maxUncompressedGb', label: 'Max expanded size (GB)', kind: 'integer', defaultValue: 50,
                      description: 'An archive is a compression format, so a small one can expand to fill a volume - and an archive from an external publisher is untrusted input. The limit is applied WHILE reading, so it refuses rather than discovering it from a disk-full error.' },
                    { key: 'partSizeMb', label: 'Part size (MB)', kind: 'integer', defaultValue: 8,
                      description: 'Bytes held in memory per member while uploading to S3. Below 5 is raised to 5: S3 rejects a smaller non-final part.' },
                ],
            },
            {
                label: 'S3 / S3-compatible',
                fields: [
                    { key: 'accessKey', label: 'Access key', kind: 'text',
                      description: 'Used for whichever side is s3://, the archive or the destination. Pick a saved S3 connection instead and these fill from it at run time.' },
                    { key: 'secretKey', label: 'Secret key', kind: 'text', placeholder: 'secret' },
                    { key: 'sessionToken', label: 'Session token', kind: 'text', placeholder: 'token' },
                    { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1' },
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', placeholder: 'https://s3.eu-central-003.backblazeb2.com' },
                    { key: 'urlStyle', label: 'URL style', kind: 'select', defaultValue: '',
                      options: [
                          { label: 'Default', value: '' },
                          { label: 'Path (host/bucket/key)', value: 'path' },
                          { label: 'Virtual host (bucket.host/key)', value: 'vhost' },
                      ] },
                    { key: 'useSsl', label: 'Use TLS', kind: 'select', defaultValue: '',
                      options: [
                          { label: 'Default (from the endpoint scheme)', value: '' },
                          { label: 'Yes', value: 'true' },
                          { label: 'No (local MinIO)', value: 'false' },
                      ] },
                    { key: 'headers', label: 'HTTP headers', kind: 'key-value',
                      description: 'Sent when fetching an https:// archive.' },
                    { key: 'user', label: 'SFTP user', kind: 'text' },
                    { key: 'password', label: 'SFTP password', kind: 'text', placeholder: 'password' },
                    { key: 'privateKey', label: 'SFTP private key (PEM)', kind: 'expression', rows: 3 },
                    { key: 'keyPassphrase', label: 'SFTP key passphrase', kind: 'text', placeholder: 'passphrase' },
                    { key: 'hostFingerprint', label: 'SFTP host fingerprint', kind: 'text', placeholder: 'SHA256:...' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.artifact.copy') {
        return base(comp, [
            {
                label: 'What to copy',
                fields: [
                    { key: 'uriColumn', label: 'URI column', kind: 'column', defaultValue: 'uri',
                      description: 'The upstream column naming each artifact. src.changed and src.artifact both emit `uri`, so the default already lines up with them.' },
                    { key: 'destination', label: 'Destination', kind: 'text', required: true,
                      placeholder: 's3://raw/incoming/  or  /var/lake/raw',
                      description: 'An s3:// prefix or a local directory. Everything copied lands under it, and a source name can never escape it.' },
                    {
                        key: 'naming',
                        label: 'Name each copy',
                        kind: 'select',
                        defaultValue: 'keep',
                        options: [
                            { label: 'Keep the source file name', value: 'keep' },
                            { label: 'Preserve the source path under the prefix', value: 'path' },
                            { label: 'Content-addressed (sha256)', value: 'hash' },
                        ],
                        description: 'Content-addressed names make the store immutable and de-duplicating, at the cost of reading each source TWICE - the hash has to be known before the key is. Keep and path are one pass.',
                    },
                    {
                        key: 'ifExists',
                        label: 'When it is already there',
                        kind: 'select',
                        defaultValue: 'skip',
                        options: [
                            { label: 'Skip (leave the existing copy)', value: 'skip' },
                            { label: 'Replace', value: 'replace' },
                            { label: 'Fail the run', value: 'error' },
                        ],
                        description: 'Skip is what a raw zone wants: re-running a feed does not re-upload what already landed. The row still comes out, with copied = false.',
                        // Content-addressed naming answers this question by
                        // itself and the engine takes an earlier path for it:
                        // a key that already exists holds the same bytes by
                        // construction, so copy_one_artifact returns before it
                        // ever reads ifExists. Left visible, "Fail the run" did
                        // not fail and "Replace" did not replace - both quietly
                        // skipped. The control is shown only where it acts.
                        visibleWhen: [{ key: 'naming', equals: ['keep', 'path'] }],
                    },
                    { key: 'partSizeMb', label: 'Part size (MB)', kind: 'integer', defaultValue: 8,
                      description: 'Bytes held in memory per object while uploading to S3, and the size of each multipart part. Below 5 MB is raised to 5: S3 rejects a smaller non-final part.' },
                ],
            },
            {
                label: 'Source access',
                fields: [
                    { key: 'headers', label: 'HTTP headers', kind: 'key-value',
                      description: 'Sent when the source is https:// - an API key on a download endpoint, for example.' },
                    { key: 'user', label: 'SFTP user', kind: 'text' },
                    { key: 'password', label: 'SFTP password', kind: 'text', placeholder: '••••••••' },
                    { key: 'privateKey', label: 'SFTP private key (PEM)', kind: 'expression', rows: 3 },
                    { key: 'keyPassphrase', label: 'Key passphrase', kind: 'text', placeholder: '••••••••' },
                    { key: 'hostFingerprint', label: 'SFTP host fingerprint', kind: 'text', placeholder: 'SHA256:...' },
                ],
            },
            {
                label: 'S3 / S3-compatible',
                fields: [
                    { key: 'accessKey', label: 'Access key', kind: 'text',
                      description: 'Used for whichever side is s3://, source or destination. Pick a saved S3 connection instead and these fill from it at run time. One credential set: copying between two different S3 accounts is not supported here.' },
                    { key: 'secretKey', label: 'Secret key', kind: 'text', placeholder: '••••••••' },
                    { key: 'sessionToken', label: 'Session token', kind: 'text', placeholder: '••••••••' },
                    { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1' },
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', placeholder: 'https://s3.eu-central-003.backblazeb2.com',
                      description: 'For MinIO, Backblaze B2, Cloudflare R2 and other S3-compatible stores. Leave blank for AWS.' },
                    { key: 'urlStyle', label: 'URL style', kind: 'select', defaultValue: '',
                      options: [
                          { label: 'Default', value: '' },
                          { label: 'Path (host/bucket/key)', value: 'path' },
                          { label: 'Virtual host (bucket.host/key)', value: 'vhost' },
                      ] },
                    { key: 'useSsl', label: 'Use TLS', kind: 'select', defaultValue: '',
                      options: [
                          { label: 'Default (from the endpoint scheme)', value: '' },
                          { label: 'Yes', value: 'true' },
                          { label: 'No (local MinIO)', value: 'false' },
                      ] },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'src.ducklake.maintain') {
        return base(comp, [
            {
                label: 'Catalog',
                fields: [
                    { key: 'path', label: 'Catalog path', kind: 'text', required: true, placeholder: '/var/lakes/catalog.ducklake',
                      description: 'The DuckLake catalog to maintain. A .ducklake file, or a postgres: / mysql: / sqlite: DSN.' },
                    { key: 'dataPath', label: 'Data path', kind: 'text', placeholder: 's3://bucket/lake/ or data_files/',
                      description: 'Required when the catalog is a DSN and the lake does not exist yet; an existing lake reads its own stored path.' },
                    { key: 'metadataSchema', label: 'Catalog schema', kind: 'text', placeholder: 'ducklake_catalog' },
                    { key: 'attachOptions', label: 'Catalog parameters', kind: 'key-value',
                      description: 'Anything else the catalog takes, passed to ATTACH as written - META_SECRET and the other META_* options.' },
                ],
            },
            {
                label: 'Operation',
                fields: [
                    {
                        key: 'operation',
                        label: 'Operation',
                        kind: 'select',
                        defaultValue: 'stats',
                        options: [
                            { label: 'Statistics (read-only)', value: 'stats' },
                            { label: 'Compact small files', value: 'compact' },
                            { label: 'Rewrite files heavy with deletes', value: 'rewrite' },
                            { label: 'Expire snapshots', value: 'expireSnapshots' },
                            { label: 'Clean up released files', value: 'cleanupFiles' },
                            { label: 'Delete orphaned files', value: 'deleteOrphans' },
                            { label: 'Flush inlined data', value: 'flushInlined' },
                        ],
                        description: 'Each one is a single DuckLake function, so what it does follows the installed DuckLake rather than anything Duckle decides. Its result rows become the output of this node, which is what lets a quality check or an alert read a compaction like any other relation.',
                    },
                    { key: 'dryRun', label: 'Dry run', kind: 'bool', defaultValue: false,
                      description: 'Lists exactly what WOULD be removed and changes nothing. Available on expire snapshots, clean up released files and delete orphaned files - the three that delete. Ticking it on any other operation is refused rather than ignored, because an ignored dry run deletes while the operator believes nothing will happen.' },
                    { key: 'schemaName', label: 'Schema', kind: 'text', placeholder: 'main',
                      description: 'Scope compaction, rewrite or flush to one schema. Blank means the whole catalog.' },
                    { key: 'tableName', label: 'Table', kind: 'text', placeholder: 'orders',
                      description: 'Scope compaction, rewrite or flush to one table. Blank means every table.' },
                ],
            },
            {
                label: 'Retention',
                fields: [
                    { key: 'olderThan', label: 'Older than', kind: 'text', placeholder: '2026-01-01 or ${date-30d}',
                      description: 'The retention boundary, as a timestamp VALUE rather than an expression: whatever is typed here is passed to DuckLake quoted, so `now() - INTERVAL 30 DAY` arrives as that text and not as the date it describes. For a rolling boundary use ${date-30d}, which the run substitutes to a real date before the call (offsets take d, h, m, s). DuckLake expires NOTHING without a boundary, so a scheduled job that forgot one does nothing rather than deleting history - that default is surfaced here, not replaced.' },
                    { key: 'versions', label: 'Snapshot versions', kind: 'text', placeholder: '3, 4, 5',
                      description: 'Expire these snapshot ids specifically, instead of everything older than a date.' },
                    { key: 'cleanupAll', label: 'Include files still inside the retention window', kind: 'bool', defaultValue: false,
                      description: 'For the two cleanup operations. Off is the safe reading of what is no longer referenced.' },
                ],
            },
            {
                label: 'Compaction tuning',
                fields: [
                    { key: 'minFileSize', label: 'Min file size (bytes)', kind: 'integer',
                      description: 'Files smaller than this are candidates for merging.' },
                    { key: 'maxFileSize', label: 'Max file size (bytes)', kind: 'integer',
                      description: 'A merged file stops growing at this size.' },
                    { key: 'maxCompactedFiles', label: 'Max files per run', kind: 'integer',
                      description: 'Bounds how much work one scheduled compaction does.' },
                    { key: 'deleteThreshold', label: 'Delete threshold', kind: 'text', placeholder: '0.5',
                      description: 'For rewrite: the fraction of a file that must be deleted rows before it is worth rewriting.' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.changed') {
        return base(comp, [
            {
                label: 'What to watch',
                fields: [
                    { key: 'uri', label: 'URI', kind: 'text', required: true,
                      placeholder: 'https://host/feed.zip  or  s3://bucket/key  or  sftp://user@host/deltas',
                      description: 'One object to watch, or - with listing on - a directory or prefix to watch. https:// is probed with a HEAD, s3:// with a HEAD against the object, sftp:// with a stat. None of them download the object, which is the point.' },
                    { key: 'listing', label: 'Watch a directory of files', kind: 'bool', defaultValue: false,
                      description: 'Off: watch one object and emit a row when its fingerprint moves. On: list the directory or prefix and emit the files that are new or changed since the last successful run. s3:// and sftp://; HTTP has no standard listing and is refused rather than guessed at.' },
                    { key: 'suffix', label: 'Only names ending with', kind: 'text', placeholder: '.zip',
                      description: 'Listing mode. Skips anything else in the directory.' },
                    { key: 'include', label: 'Only paths matching', kind: 'text', placeholder: '*.zip, 2026/*/part-*.csv',
                      description: 'Listing mode. Comma-separated globs, matched against the path below the directory or prefix: * matches any run of characters, including /, and ? one character. Blank takes everything.' },
                    { key: 'exclude', label: 'Never paths matching', kind: 'text', placeholder: '*.tmp, archive/*',
                      description: 'Listing mode. Applied after the include filter, so a partial upload or an archive folder never comes out. A filtered file is not part of the collection at all.' },
                    { key: 'modifiedSince', label: 'Modified since', kind: 'text', placeholder: '2026-09-01  or  2026-09-01T06:00:00Z',
                      description: 'Listing mode. Only files modified at or after this time, in UTC: a bare date is midnight UTC. A file whose time the server does not report is kept, since nothing says it is outside the window.' },
                    { key: 'modifiedBefore', label: 'Modified before', kind: 'text', placeholder: '2026-10-01',
                      description: 'Listing mode. Only files modified before this time, in UTC. With "Modified since" it makes a window that includes its start and excludes its end.' },
                    { key: 'maxEntries', label: 'Max files per run', kind: 'number', defaultValue: 1000,
                      description: 'Bounds the first run against a directory holding years of drops. What is left over is taken by the next run, in the order below - only what was emitted is recorded as processed.' },
                    { key: 'orderBy', label: 'Take files in', kind: 'select', defaultValue: 'name',
                      options: [
                          { label: 'Name order', value: 'name' },
                          { label: 'Oldest first (modification time)', value: 'modified' },
                      ],
                      description: 'The order a capped run works through a backlog in. Name order is oldest first only when the names carry the date, like D20260901.zip. Oldest first goes by each file\'s modification time, the name breaking ties; on S3 it reads the whole prefix to find them, holding only "Max files per run" of them at a time.' },
                    { key: 'trackState', label: 'Remember what was processed', kind: 'bool', defaultValue: true,
                      description: 'Advances only when the whole run succeeds, so a failure downstream re-offers the same files rather than losing them. Off means every run treats everything as changed.' },
                    { key: 'firstRun', label: 'On the first run', kind: 'select', defaultValue: 'emit_existing',
                      options: [
                          { label: 'Emit what is already there (a backfill)', value: 'emit_existing' },
                          { label: 'Record what is already there, emit only what arrives later', value: 'baseline_existing' },
                      ],
                      description: 'What a first run - one with nothing remembered yet - does with what is already there. Emit treats all of it as new, which is a backfill. Record lists all of it, not just "Max files per run", remembers it as already there without claiming it was processed, and emits nothing; later runs emit what is added, and anything already there that is replaced. Needs "Remember what was processed" on.' },
                ],
            },
            {
                label: 'Access',
                fields: [
                    { key: 'user', label: 'User', kind: 'text', description: 'SFTP only; overrides a user in the URI.' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    { key: 'privateKey', label: 'Private key (PEM)', kind: 'expression', rows: 3 },
                    { key: 'keyPassphrase', label: 'Key passphrase', kind: 'text', placeholder: '••••••••' },
                    { key: 'hostFingerprint', label: 'Host fingerprint', kind: 'text', placeholder: 'SHA256:...',
                      description: 'Optional SFTP host-key pin. Leave empty and the first key seen for the host is recorded in <workspace>/.duckle/known_hosts, and a later connection offering a DIFFERENT key is refused.' },
                    { key: 'headers', label: 'HTTP headers', kind: 'key-value',
                      description: 'Sent with the HEAD request - an API key on a metadata endpoint, for example.' },
                ],
            },
            {
                label: 'S3 / S3-compatible',
                fields: [
                    { key: 'accessKey', label: 'Access key', kind: 'text',
                      description: 'For an s3:// URI. Pick a saved S3 connection instead and these are filled from it at run time, which keeps the credential out of the pipeline file.' },
                    { key: 'secretKey', label: 'Secret key', kind: 'text', placeholder: '••••••••' },
                    { key: 'sessionToken', label: 'Session token', kind: 'text', placeholder: '••••••••',
                      description: 'For temporary STS credentials.' },
                    { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1',
                      description: 'Signed into every request. A wrong region is a redirect, which is reported with the right one rather than followed.' },
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', placeholder: 'https://s3.eu-central-003.backblazeb2.com',
                      description: 'For MinIO, Backblaze B2, Cloudflare R2 and other S3-compatible stores. Leave blank for AWS. An http:// endpoint is dialled over plain HTTP unless the TLS setting below says otherwise.' },
                    { key: 'urlStyle', label: 'URL style', kind: 'select', defaultValue: '',
                      options: [
                          { label: 'Default', value: '' },
                          { label: 'Path (host/bucket/key)', value: 'path' },
                          { label: 'Virtual host (bucket.host/key)', value: 'vhost' },
                      ],
                      description: 'Most S3-compatible stores need path style, and Default picks it whenever an endpoint is set. A bucket whose name contains a dot always uses path style: a dotted name cannot go in a hostname without failing TLS.' },
                    { key: 'useSsl', label: 'Use TLS', kind: 'select', defaultValue: '',
                      options: [
                          { label: 'Default (from the endpoint scheme)', value: '' },
                          { label: 'Yes', value: 'true' },
                          { label: 'No (local MinIO)', value: 'false' },
                      ] },
                ],
            },
        ]);
    }
    if (comp.id === 'src.spool') {
        return base(comp, [
            {
                label: 'Spool',
                fields: [
                    {
                        key: 'path',
                        label: 'Spool file',
                        kind: 'text',
                        required: true,
                        placeholder: '${workspace}/spool/hooks.ndjson',
                        description: 'The append-only NDJSON file to tail. This is the file `duckle-runner listen --spool` writes to.',
                    },
                    {
                        key: 'trackOffset',
                        label: 'Resume where the last run stopped',
                        kind: 'bool',
                        defaultValue: true,
                        description: 'Remembers a byte offset per node. It advances only when the whole run succeeds, so a failed batch re-reads the same records instead of losing them. Uncheck to re-read the file from the start every run.',
                    },
                    {
                        key: 'maxBytes',
                        label: 'Max bytes per run',
                        kind: 'number',
                        defaultValue: 67108864,
                        description: 'Caps one batch, so the first run after a long backlog does not try to load the whole spool at once. The rest is taken by the next run.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.neo4j') {
        return base(comp, [
            {
                label: 'Neo4j',
                fields: [
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', required: true, placeholder: 'http://localhost:7474' },
                    { key: 'database', label: 'Database', kind: 'text', defaultValue: 'neo4j', placeholder: 'neo4j' },
                    { key: 'user', label: 'User', kind: 'text', placeholder: 'neo4j' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    {
                        key: 'cypher',
                        label: 'Cypher',
                        kind: 'expression',
                        rows: 5,
                        required: true,
                        placeholder: 'MATCH (p:Person) RETURN p.name AS name, p.age AS age',
                        description: 'RETURN a column per field you want. Returning a whole node gives one struct column with all its properties.',
                    },
                    {
                        key: 'parameters',
                        label: 'Parameters (JSON, optional)',
                        kind: 'expression',
                        rows: 3,
                        placeholder: '{ "minAge": 21 }',
                        description: 'Bound as $name in the Cypher above, so values never need string-concatenating into the query.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'snk.neo4j') {
        return base(comp, [
            {
                label: 'Neo4j',
                fields: [
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', required: true, placeholder: 'http://localhost:7474' },
                    { key: 'database', label: 'Database', kind: 'text', defaultValue: 'neo4j', placeholder: 'neo4j' },
                    { key: 'user', label: 'User', kind: 'text', placeholder: 'neo4j' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    { key: 'label', label: 'Node label', kind: 'text', required: true, placeholder: 'Person' },
                    {
                        key: 'mergeKeys',
                        label: 'Merge on columns (optional)',
                        kind: 'columns',
                        description: 'Leave empty to CREATE a node per row. Set columns to MERGE on those properties instead, so re-running the pipeline updates the matched nodes rather than duplicating them.',
                    },
                    { key: 'batchSize', label: 'Batch size', kind: 'number', defaultValue: 1000 },
                    {
                        key: 'cypher',
                        label: 'Custom Cypher (optional)',
                        kind: 'expression',
                        rows: 4,
                        placeholder: 'UNWIND $rows AS row MERGE (n:Person {id: row.id}) SET n += row',
                        description: 'Full override. Receives the batch as $rows; the node label and merge columns above are ignored.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.turso' || comp.id === 'snk.turso') {
        const isSource = comp.id === 'src.turso';
        return base(comp, [
            {
                label: 'Turso / libSQL',
                fields: [
                    {
                        key: 'url',
                        label: 'Database URL',
                        kind: 'text',
                        required: true,
                        placeholder: 'libsql://my-db-org.turso.io',
                        description: 'The URL from the Turso dashboard. libsql:// is accepted and used over https.',
                    },
                    { key: 'authToken', label: 'Auth token', kind: 'text', placeholder: '••••••••' },
                    ...(isSource
                        ? ([
                              { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'events' },
                              { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM events WHERE ...' },
                          ] as Field[])
                        : ([
                              { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'events' },
                              {
                                  key: 'mode',
                                  label: 'Write mode',
                                  kind: 'select',
                                  defaultValue: 'append',
                                  options: [
                                      { value: 'append', label: 'Append (create if missing)' },
                                      { value: 'overwrite', label: 'Overwrite (clear first)' },
                                  ],
                              },
                              { key: 'batchSize', label: 'Batch size', kind: 'number', defaultValue: 500 },
                          ] as Field[])),
                ],
            },
        ]);
    }
    if (comp.id === 'src.sharepoint' || comp.id === 'snk.sharepoint') {
        const isSource = comp.id === 'src.sharepoint';
        const list = { key: 'mode', equals: 'list' };
        const file = { key: 'mode', equals: 'file' };
        const format: Field = {
            key: 'format',
            label: 'Format',
            kind: 'select',
            defaultValue: '',
            options: [
                { label: 'From the file name', value: '' },
                { label: 'CSV', value: 'csv' },
                { label: 'TSV', value: 'tsv' },
                { label: 'Parquet', value: 'parquet' },
                { label: 'JSON', value: 'json' },
                { label: 'Excel (.xlsx)', value: 'xlsx' },
            ],
            visibleWhen: file,
        };
        return base(
            comp,
            [
                {
                    label: 'SharePoint site',
                    fields: [
                        {
                            key: 'siteUrl',
                            label: 'Site URL',
                            kind: 'text',
                            required: true,
                            placeholder: 'https://sharepoint.contoso.local/sites/team',
                            description: 'SharePoint Server on premises (2016, 2019, Subscription Edition), over its REST API.',
                        },
                        {
                            key: 'username',
                            label: 'User',
                            kind: 'text',
                            required: true,
                            placeholder: 'CONTOSO\\alice',
                            description: 'Windows authentication (NTLM): DOMAIN\\user or user@domain.',
                        },
                        { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    ],
                },
                {
                    label: isSource ? 'Read' : 'Write',
                    fields: [
                        {
                            key: 'mode',
                            label: isSource ? 'Read from' : 'Write to',
                            kind: 'select',
                            defaultValue: 'list',
                            options: [
                                { label: isSource ? 'A list (its items as rows)' : 'A list (each row a new item)', value: 'list' },
                                { label: isSource ? 'A file in a document library' : 'A file in a document library', value: 'file' },
                            ],
                        },
                        // Not `required`: the editor's check does not see visibleWhen, so the field
                        // the other mode hides would be demanded. The engine names a missing one.
                        { key: 'listName', label: 'List', kind: 'text', placeholder: 'Orders', visibleWhen: list },
                        ...(isSource
                            ? ([
                                  {
                                      key: 'select',
                                      label: 'Columns ($select)',
                                      kind: 'text',
                                      placeholder: 'ID,Title,Amount',
                                      description: 'Internal column names, comma separated. Empty reads every column.',
                                      visibleWhen: list,
                                  },
                                  {
                                      key: 'filter',
                                      label: 'Filter ($filter)',
                                      kind: 'text',
                                      placeholder: "Region eq 'North'",
                                      description: 'An OData filter, applied by SharePoint before anything is sent.',
                                      visibleWhen: list,
                                  },
                                  { key: 'pageSize', label: 'Items per page', kind: 'number', defaultValue: 1000, visibleWhen: list },
                                  {
                                      key: 'fileUrl',
                                      label: 'File',
                                      kind: 'text',
                                      placeholder: '/sites/team/Shared Documents/orders.csv',
                                      description: 'Server-relative path of the file.',
                                      visibleWhen: file,
                                  },
                                  format,
                              ] as Field[])
                            : ([
                                  {
                                      key: 'folderUrl',
                                      label: 'Folder',
                                      kind: 'text',
                                      placeholder: '/sites/team/Shared Documents',
                                      description: 'Server-relative path of the library folder.',
                                      visibleWhen: file,
                                  },
                                  { key: 'fileName', label: 'File name', kind: 'text', placeholder: 'orders.csv', visibleWhen: file },
                                  format,
                                  {
                                      key: 'overwrite',
                                      label: 'Replace a file that is already there',
                                      kind: 'bool',
                                      defaultValue: true,
                                      description: 'Off, the run fails rather than replace it. A run whose upstream produced no rows leaves the file as it was.',
                                      visibleWhen: file,
                                  },
                              ] as Field[])),
                    ],
                },
            ],
            isSource ? 'autodetect' : 'upstream',
        );
    }
    if (comp.id === 'src.access' || comp.id === 'snk.access') {
        const isSource = comp.id === 'src.access';
        const filters = [
            { name: 'Access database', extensions: ['accdb', 'mdb'] },
            { name: 'All files', extensions: ['*'] },
        ];
        return base(
            comp,
            [
                {
                    label: 'Access database',
                    fields: [
                        {
                            key: 'path',
                            label: 'Database file',
                            kind: isSource ? 'file-path' : 'save-path',
                            required: true,
                            filters,
                            description: isSource
                                ? 'An .accdb or .mdb file. On Windows it is read through the Microsoft Access ODBC driver (installed with Office, or the free Access Database Engine). On Linux and macOS it is read through mdbtools, one table at a time.'
                                : 'An .accdb or .mdb file; one that is not there is created. Writing needs Windows and the Microsoft Access ODBC driver (installed with Office, or the free Access Database Engine).',
                        },
                        { key: 'password', label: 'Database password', kind: 'text', placeholder: '••••••••' },
                    ],
                },
                {
                    label: isSource ? 'Read' : 'Write',
                    fields: isSource
                        ? ([
                              { key: 'tableName', label: 'Table', kind: 'text', placeholder: 'Customers' },
                              {
                                  key: 'query',
                                  label: 'Or a query in Access SQL',
                                  kind: 'expression',
                                  rows: 4,
                                  placeholder: 'SELECT * FROM [Customers] WHERE [Country] = \'UK\'',
                                  description: 'Windows only: a query needs the Access ODBC driver. Elsewhere name a table.',
                              },
                              { key: 'batchSize', label: 'Fetch batch rows', kind: 'number', defaultValue: 5000 },
                          ] as Field[])
                        : ([
                              { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'Customers' },
                              {
                                  key: 'mode',
                                  label: 'Write mode',
                                  kind: 'select',
                                  defaultValue: 'append',
                                  options: [
                                      { value: 'append', label: 'Append (create if missing)' },
                                      { value: 'overwrite', label: 'Overwrite (clear first)' },
                                  ],
                                  description: 'A run whose upstream produced no rows leaves the table as it was, in either mode.',
                              },
                          ] as Field[]),
                },
            ],
            isSource ? 'autodetect' : 'upstream',
        );
    }
    if (comp.id === 'src.db2' || comp.id === 'snk.db2') {
        const isSource = comp.id === 'src.db2';
        return base(comp, [
            {
                label: 'IBM DB2 connection',
                fields: [
                    { key: 'host', label: 'Host', kind: 'text', placeholder: 'db2.example.com' },
                    { key: 'port', label: 'Port', kind: 'number', defaultValue: 50000 },
                    {
                        key: 'database',
                        label: 'Database',
                        kind: 'text',
                        placeholder: 'SAMPLE',
                        description: 'Required with the friendly fields - DB2 selects the database when the connection is made.',
                    },
                    { key: 'user', label: 'User', kind: 'text' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    { key: 'useSsl', label: 'Use SSL', kind: 'bool', defaultValue: false },
                    {
                        key: 'driver',
                        label: 'ODBC driver name',
                        kind: 'text',
                        defaultValue: 'IBM DB2 ODBC DRIVER',
                        description: 'DB2 ships no DuckDB extension and no native Rust driver, so this connector goes through the IBM Data Server ODBC driver - install it first. This is the driver name as registered with your ODBC driver manager. Or skip these fields and use a DSN / full connection string below.',
                    },
                    { key: 'dsn', label: 'Or DSN', kind: 'text', placeholder: 'MYDB2' },
                    {
                        key: 'connectionString',
                        label: 'Or full ODBC connection string',
                        kind: 'expression',
                        rows: 2,
                        placeholder: 'DRIVER={IBM DB2 ODBC DRIVER};HOSTNAME=...;PORT=50000;DATABASE=SAMPLE;PROTOCOL=TCPIP;UID=...;PWD=...',
                        description: 'Wins over every field above.',
                    },
                ],
            },
            {
                label: isSource ? 'Read' : 'Write',
                fields: isSource
                    ? ([
                          { key: 'schema', label: 'Schema (optional)', kind: 'text', placeholder: 'MYSCHEMA' },
                          { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'EMPLOYEE' },
                          { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM EMPLOYEE WHERE ...' },
                          { key: 'batchSize', label: 'Fetch batch rows', kind: 'number', defaultValue: 5000 },
                      ] as Field[])
                    : ([
                          { key: 'schema', label: 'Schema (optional)', kind: 'text', placeholder: 'MYSCHEMA' },
                          { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'EMPLOYEE' },
                          {
                              key: 'mode',
                              label: 'Write mode',
                              kind: 'select',
                              defaultValue: 'append',
                              options: [
                                  { value: 'append', label: 'Append (create if missing)' },
                                  { value: 'overwrite', label: 'Overwrite (clear first)' },
                              ],
                          },
                      ] as Field[]),
            },
        ]);
    }
    return null;
}

function synthDbSource(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'src.oracle') {
        return base(comp, [
            {
                label: 'Oracle connection',
                fields: [
                    { key: 'connect', label: 'Easy Connect string', kind: 'text', required: true, placeholder: 'host:1521/SERVICE' },
                    { key: 'user', label: 'User', kind: 'text', required: true },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    { key: 'schema', label: 'Schema (optional)', kind: 'text' },
                    { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text' },
                    { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM ...' },
                ],
            },
            {
                label: 'Parallel read',
                fields: [
                    {
                        key: 'parallelColumn',
                        label: 'Split on column',
                        kind: 'text',
                        placeholder: 'DATE_KEY',
                        description:
                            'Read the extract with several sessions at once, each taking one range of this column. Use an indexed numeric or date column that spreads rows fairly evenly. Leave empty to read with a single session.',
                    },
                    {
                        key: 'parallelDegree',
                        label: 'Sessions',
                        kind: 'number',
                        placeholder: '4',
                        description:
                            'How many sessions read at once (1 = off). Every session is pinned to the same read SCN so they all see one consistent snapshot; if the account cannot pin an SCN (needs EXECUTE on DBMS_FLASHBACK or SELECT on V_$DATABASE) the read falls back to a single session and says so in the log.',
                    },
                ],
            },
            {
                label: 'Runtime requirement',
                fields: [
                    {
                        key: 'oracleRuntimeNote',
                        label: 'Heads-up',
                        kind: 'note',
                        description: 'Oracle support is built into Duckle. Users only need Oracle Instant Client (libclntsh.so / OCI.dll / libclntsh.dylib) on the library path at runtime. If it is missing the executor surfaces a clear loader error.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.sqlserver' || comp.id === 'src.synapse') {
        const vendor = comp.id === 'src.sqlserver' ? 'SQL Server' : 'Azure Synapse';
        return base(comp, [
            {
                label: `${vendor} connection`,
                fields: [
                    // resolve_connection_ref_props (duckle-secrets:313) expands a
                    // saved connection on ANY node, and both hand-rolled TDS
                    // blocks left the picker out that dbConnectionFields puts
                    // first, so these were the only databases you had to retype.
                    connectionRefField(connectionKindFor(comp.id)),
                    { key: 'host', label: 'Host', kind: 'text', required: true, placeholder: 'mssql.example.com' },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 1433 },
                    { key: 'user', label: 'User', kind: 'text', required: true },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'trustCert', label: 'Trust TLS cert (dev / self-signed)', kind: 'bool', defaultValue: false },
                    { key: 'encrypt', label: 'Encrypt connection', kind: 'bool', defaultValue: true,
                      description: 'On by default. Uncheck for legacy servers (SQL Server 2014 and older) that only speak old TLS and fail the handshake; the connection then runs unencrypted.' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    { key: 'schema', label: 'Schema', kind: 'text', defaultValue: 'dbo' },
                    { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'orders' },
                    { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM ...' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.clickhouse') {
        return base(comp, [
            {
                label: 'ClickHouse',
                fields: [
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', required: true, placeholder: 'http://localhost:8123' },
                    { key: 'user', label: 'User', kind: 'text', placeholder: 'default' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    { key: 'database', label: 'Database (optional)', kind: 'text' },
                    { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'events' },
                    { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM events WHERE ...' },
                ],
            },
        ]);
    }
    // The Postgres- and MySQL-family sources ATTACH via the DuckDB extension
    // with a READ_ONLY option. Expose a toggle so a server / extension version
    // that rejects READ_ONLY can still connect (issue #157).
    const attachBacked = [
        'src.postgres', 'src.cockroach', 'src.pgvector', 'src.redshift',
        'src.mysql', 'src.mariadb',
    ].includes(comp.id);
    const readOnlyField: Field = {
        key: 'readOnly',
        label: 'Attach read-only',
        kind: 'bool',
        defaultValue: true,
        description: 'Attach the database in READ_ONLY mode (recommended for sources). Uncheck if your server or the installed DuckDB extension version rejects the READ_ONLY attach option.',
    };
    // In-database processing (#115): when Read mode is Custom SQL, run the query
    // verbatim on the source server via postgres_query / mysql_query so
    // aggregations, joins and vendor SQL execute in the database and only the
    // result is returned - instead of the subquery wrap DuckDB may re-plan.
    const pushdownField: Field = {
        key: 'pushdown',
        label: 'Run query on server (pushdown)',
        kind: 'bool',
        defaultValue: false,
        description: 'Custom SQL only. Sends your query straight to the source server (postgres_query / mysql_query) so it runs in-database and only the result comes back. Use the source dialect and reference tables directly (e.g. SELECT ... FROM orders), not duckle_src. Leave off to wrap the query as a subquery DuckDB re-plans.',
    };
    // Advanced escape hatch: a raw connection string used verbatim inside the
    // ATTACH, overriding the fields above. Lets you encode special characters
    // yourself or pass a full mysql:// / postgresql:// URL (issue #157).
    const connStringField: Field = {
        key: 'connString',
        label: 'Connection string (advanced)',
        kind: 'text',
        placeholder: "mysql://user:p%40ss@host:3306/db  or  host=... dbname=... user=... password=...",
        description: 'Optional. When set, this exact string is used for the ATTACH and the host/port/user/password above are ignored. Use it to encode special characters yourself or supply a full connection URL.',
    };
    // Multi-server mode splits these reads into ranges of a key column, one
    // per Quack server (plan/multi.rs, RANGE_SOURCES).
    const splitField: Field = {
        key: 'splitColumn',
        label: 'Split column (multi-server)',
        kind: 'text',
        placeholder: 'id',
        description: 'Multi-server mode only. A whole-number column, ideally an indexed key, to split this read into ranges, one per Quack server. Each server opens the database with its own password (PGPASSWORD or MYSQL_PWD where quack-serve starts, ~/.pgpass, or a secret its --init creates); none is sent from here. Leave empty to read it on this machine.',
    };
    const splits = ['src.postgres', 'src.cockroach', 'src.mysql', 'src.mariadb'].includes(comp.id);
    return base(comp, [
        { label: 'Connection', fields: dbConnectionFields(comp.id) },
        { label: 'Query', fields: attachBacked ? [...dbReadFields(), pushdownField, readOnlyField, connStringField] : dbReadFields() },
        ...(splits ? [{ label: 'Multi-server', fields: [splitField] }] : []),
    ]);
}

// snk.execsource "Execute in Source" (#115 in-database processing v1b): a
// self-contained node that runs a CREATE TABLE AS query on the Postgres/MySQL
// server itself (postgres_execute / mysql_execute), no round-trip through
// DuckDB. Its own connection + SQL + destination; no upstream input required.
function synthExecSource(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Source server',
            fields: [
                {
                    key: 'engine', label: 'Engine', kind: 'select', defaultValue: 'postgres',
                    options: [
                        { label: 'PostgreSQL (postgres_execute)', value: 'postgres' },
                        { label: 'MySQL / MariaDB (mysql_execute)', value: 'mysql' },
                    ],
                },
                { key: 'host', label: 'Host', kind: 'text', required: true, placeholder: 'localhost' },
                { key: 'port', label: 'Port', kind: 'integer', description: 'Defaults to 5432 (Postgres) or 3306 (MySQL) when blank.' },
                { key: 'database', label: 'Database', kind: 'text', required: true, placeholder: 'mydb' },
                { key: 'username', label: 'Username', kind: 'text' },
                { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                { key: 'connString', label: 'Connection string (advanced)', kind: 'text', description: 'Optional. When set, this exact string is used for the ATTACH and the fields above are ignored.' },
            ],
        },
        {
            label: 'Run in database',
            fields: [
                { key: 'sql', label: 'SQL query (runs on the server)', kind: 'expression', rows: 6, required: true, placeholder: 'SELECT city, count(*) AS n FROM orders GROUP BY city', description: 'A SELECT executed on the source server in its own dialect. Reference tables directly (no duckle_src). The result lands in the destination table below - nothing is pulled into DuckDB.' },
                { key: 'destSchema', label: 'Destination schema', kind: 'text', placeholder: 'public' },
                { key: 'destTable', label: 'Destination table', kind: 'text', required: true, placeholder: 'orders_by_city' },
                {
                    key: 'mode', label: 'Mode', kind: 'select', defaultValue: 'overwrite',
                    options: [
                        { label: 'Overwrite (drop + create)', value: 'overwrite' },
                        { label: 'Create (fail if the table exists)', value: 'create' },
                    ],
                },
            ],
        },
    ]);
}

function synthDbSink(comp: ComponentDef): ComponentManifest {
    // Embedded file databases (SQLite / DuckDB). These attach a local file as
    // duckle_dst and write a table into it - they have no host/account, so the
    // generic network-DB fallback below would show the wrong fields. The engine
    // (build_db_sink) supports overwrite / append / upsert here, so surface the
    // full upsert mode picker, not just overwrite (issue #19).
    if (comp.id === 'snk.sqlite' || comp.id === 'snk.duckdb') {
        const isSqlite = comp.id === 'snk.sqlite';
        return base(comp, [
            {
                label: 'Database file',
                fields: [
                    {
                        key: 'database',
                        label: 'Database file',
                        kind: 'save-path',
                        required: true,
                        filters: isSqlite
                            ? [
                                { name: 'SQLite', extensions: ['sqlite', 'db', 'sqlite3'] },
                                { name: 'All files', extensions: ['*'] },
                            ]
                            : [
                                { name: 'DuckDB', extensions: ['duckdb', 'db'] },
                                { name: 'All files', extensions: ['*'] },
                            ],
                    },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    ...upsertModeFields(true),
                    ...deadLetterFields(),
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.oracle') {
        return base(comp, [
            {
                label: 'Oracle connection',
                fields: [
                    { key: 'connect', label: 'Easy Connect string', kind: 'text', required: true, placeholder: 'host:1521/SERVICE' },
                    { key: 'user', label: 'User', kind: 'text', required: true },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'schema', label: 'Schema', kind: 'text' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true },
                    { key: 'batchSize', label: 'Insert batch size', kind: 'integer', defaultValue: 1000 },
                    ...upsertModeFields(),
                ],
            },
            {
                label: 'Runtime requirement',
                fields: [
                    {
                        key: 'oracleRuntimeNote',
                        label: 'Heads-up',
                        kind: 'note',
                        description: 'Oracle support is built into Duckle. Users only need Oracle Instant Client (libclntsh.so / OCI.dll / libclntsh.dylib) on the library path at runtime. If it is missing the executor surfaces a clear loader error.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.sqlserver' || comp.id === 'snk.synapse') {
        const vendor = comp.id === 'snk.sqlserver' ? 'SQL Server' : 'Azure Synapse';
        return base(comp, [
            {
                label: `${vendor} connection`,
                fields: [
                    // resolve_connection_ref_props (duckle-secrets:313) expands a
                    // saved connection on ANY node, and both hand-rolled TDS
                    // blocks left the picker out that dbConnectionFields puts
                    // first, so these were the only databases you had to retype.
                    connectionRefField(connectionKindFor(comp.id)),
                    { key: 'host', label: 'Host', kind: 'text', required: true, placeholder: 'mssql.example.com' },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 1433 },
                    { key: 'user', label: 'User', kind: 'text', required: true },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'trustCert', label: 'Trust TLS cert (dev / self-signed)', kind: 'bool', defaultValue: false },
                    { key: 'encrypt', label: 'Encrypt connection', kind: 'bool', defaultValue: true,
                      description: 'On by default. Uncheck for legacy servers (SQL Server 2014 and older) that only speak old TLS and fail the handshake; the connection then runs unencrypted.' },
                    { key: 'bulk', label: 'Bulk write (fast)', kind: 'bool', defaultValue: true,
                      description: 'Fast bulk load via the DuckDB mssql extension (TDS COPY, ~1.2M rows/s) for append and overwrite. An upsert always goes through the driver as one MERGE, because the extension cannot update a table that has no primary key. Turn off to use the row-by-row driver for every write (works fully offline; no extension fetch).' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'schema', label: 'Schema', kind: 'text', defaultValue: 'dbo' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    { key: 'batchSize', label: 'Insert batch size', kind: 'integer', defaultValue: 1000 },
                    ...upsertModeFields(),
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.clickhouse') {
        return base(comp, [
            {
                label: 'ClickHouse',
                fields: [
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', required: true, placeholder: 'http://localhost:8123' },
                    { key: 'user', label: 'User', kind: 'text', placeholder: 'default' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                    { key: 'database', label: 'Database', kind: 'text' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'events' },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 10000 },
                ],
            },
        ], 'upstream');
    }
    // #332: this generic tail is shared by snk.postgres, snk.cockroach,
    // snk.mysql, snk.mariadb and snk.jdbc, so anything added here lands on all
    // five. `mysql_enable_transactions` is a MySQL-extension setting - Postgres
    // exposes no equivalent - so the control is offered only where the engine
    // can act on it.
    const isMysql = comp.id === 'snk.mysql' || comp.id === 'snk.mariadb';
    return base(
        comp,
        [
            { label: 'Connection', fields: dbConnectionFields(comp.id) },
            {
                label: 'Destination',
                fields: [
                    ...dbWriteFields(),
                    ...(isMysql
                        ? ([{
                              key: 'transactions',
                              label: 'Wrap the write in a transaction',
                              kind: 'bool',
                              defaultValue: true,
                              description:
                                  'On, the whole write commits or rolls back as one transaction. A load of many millions of rows is then a single very large commit, which an InnoDB Cluster pays for in replication lag. Turn it off to let MySQL commit as it goes: faster and gentler on a cluster, but a failed run leaves the rows it already wrote.',
                          }] as Field[])
                        : []),
                ],
            },
        ],
        'upstream',
    );
}

function synthWarehouseSource(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'src.snowflake') {
        return base(comp, [
            {
                label: 'Snowflake account',
                fields: [
                    { key: 'account', label: 'Account identifier', kind: 'text', required: true, placeholder: 'xy12345.us-east-1' },
                    {
                        key: 'authType',
                        label: 'Auth type',
                        kind: 'select',
                        defaultValue: 'pat',
                        options: [
                            { label: 'Personal Access Token (Bearer)', value: 'pat' },
                            { label: 'JWT (key-pair, RS256)', value: 'jwt' },
                        ],
                    },
                    { key: 'pat', label: 'Personal Access Token (PAT mode)', kind: 'text', placeholder: '••••••••' },
                    { key: 'user', label: 'User (JWT mode)', kind: 'text', placeholder: 'MY_USER' },
                    { key: 'privateKeyPath', label: 'PEM private key path (JWT mode)', kind: 'file-path' },
                    { key: 'warehouse', label: 'Warehouse', kind: 'text', placeholder: 'compute_wh' },
                    { key: 'role', label: 'Role', kind: 'text', placeholder: 'analyst' },
                    { key: 'endpoint', label: 'SQL API endpoint (override)', kind: 'text', placeholder: 'https://<account>.snowflakecomputing.com/api/v2/statements' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    { key: 'database', label: 'Database', kind: 'text', placeholder: 'MYDB' },
                    { key: 'schema', label: 'Schema', kind: 'text', placeholder: 'PUBLIC' },
                    { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'orders' },
                    { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM ...' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.databricks') {
        return base(comp, [
            {
                label: 'Databricks workspace',
                fields: [
                    { key: 'workspace', label: 'Workspace host', kind: 'text', required: true, placeholder: 'dbc-xxxxxxxx.cloud.databricks.com' },
                    { key: 'pat', label: 'Personal Access Token', kind: 'text', required: true, placeholder: '••••••••' },
                    { key: 'warehouseId', label: 'SQL warehouse ID', kind: 'text', required: true, placeholder: '0a1b2c3d4e5f6g7h' },
                    // The runner builds the statements URL from the workspace
                    // host unless this overrides it outright. Honoured all
                    // along with no field, so a proxied or non-standard host
                    // was not reachable from the editor.
                    { key: 'endpoint', label: 'Statements API URL (override)', kind: 'text',
                      placeholder: 'https://dbc-xxxxxxxx.cloud.databricks.com/api/2.0/sql/statements/',
                      description: 'Replaces the URL built from the workspace host above. Leave blank unless you go through a proxy or a non-standard host.' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    { key: 'catalog', label: 'Catalog', kind: 'text', placeholder: 'main' },
                    { key: 'schema', label: 'Schema', kind: 'text', placeholder: 'default' },
                    { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'orders' },
                    { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM ...' },
                    { key: 'waitTimeoutSeconds', label: 'Sync wait (seconds, max 50)', kind: 'integer', defaultValue: 30 },
                ],
            },
        ]);
    }
    if (comp.id === 'src.redshift') {
        // Redshift speaks the Postgres wire protocol; reuse the same
        // libpq-style connection form (host/port/db/user/password) as
        // src.postgres but with the Redshift default port (5439).
        return base(comp, [
            { label: 'Redshift connection', fields: dbConnectionFields(comp.id) },
            { label: 'Source table', fields: [
                { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'public' },
                { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'orders' },
                { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM public.orders WHERE ...' },
                // In-database processing (#115): run the custom SQL on Redshift
                // itself via postgres_query so aggregations/joins execute in the
                // warehouse and only the result is returned.
                { key: 'pushdown', label: 'Run query on server (pushdown)', kind: 'bool', defaultValue: false, description: 'Custom SQL only. Sends your query straight to Redshift (postgres_query) so it runs in-warehouse and only the result comes back, instead of a subquery DuckDB re-plans.' },
            ] },
        ]);
    }
    if (comp.id === 'src.bigquery') {
        return base(comp, [
            {
                label: 'BigQuery project',
                fields: [
                    { key: 'project', label: 'Project ID', kind: 'text', required: true, placeholder: 'my-gcp-project' },
                    { key: 'dataset', label: 'Default dataset', kind: 'text', placeholder: 'analytics' },
                ],
            },
            {
                label: 'Source table',
                fields: [
                    { key: 'schemaName', label: 'Dataset', kind: 'text', placeholder: 'analytics' },
                    { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'events' },
                    { key: 'query', label: 'Or custom SQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM analytics.events WHERE ...' },
                ],
            },
            {
                label: 'Auth',
                fields: [
                    {
                        key: 'credentialsPath',
                        label: 'Service account JSON path (optional)',
                        kind: 'file-path',
                        description: 'When empty the engine relies on the standard GCP credential discovery (GOOGLE_APPLICATION_CREDENTIALS / gcloud default).',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.motherduck') {
        // MotherDuck is DuckDB-native, no account/warehouse/role layer.
        // Just a database name plus an optional inline token (otherwise
        // the runtime falls back to the MOTHERDUCK_TOKEN env var).
        return base(comp, [
            {
                label: 'MotherDuck',
                fields: [
                    { key: 'database', label: 'Database', kind: 'text', required: true, placeholder: 'my_db' },
                    {
                        key: 'token',
                        label: 'MotherDuck token',
                        kind: 'text',
                        description: 'Optional. If empty, MOTHERDUCK_TOKEN from the environment is used.',
                    },
                    ...duckReadFields(),
                ],
            },
        ]);
    }
    if (comp.id === 'src.quack') {
        // Quack (DuckDB May 2026 remote protocol). The server runs
        // quack_serve(...) on port 9494 by default; the client ATTACHes
        // the quack: URL with a SECRET carrying the token. Requires a
        // Quack-enabled DuckDB build on both sides.
        return base(comp, [
            {
                label: 'Connection',
                fields: [
                    { key: 'host', label: 'Host', kind: 'text', required: true, placeholder: 'duck.example.com' },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 9494, description: 'Default Quack port is 9494.' },
                    { key: 'token', label: 'Token', kind: 'text', placeholder: 'super_secret', description: 'Auth token; matches the value passed to quack_serve(token=...). Leave empty for unauthenticated test servers.' },
                ],
            },
            {
                label: 'Query',
                fields: duckReadFields(),
            },
        ]);
    }
    if (comp.id === 'src.athena') {
        // Athena's DuckDB engine (an AWS preview) through AWS's `athena`
        // DuckDB extension: the query runs in Athena, which spreads a large one
        // over many workers (DuckDB Scales), and the result comes back once.
        return base(comp, [
            { label: 'Athena', fields: athenaFields(comp.id) },
            {
                label: 'Query',
                fields: [
                    {
                        key: 'query', label: 'Query (DuckDB SQL)', kind: 'textarea', required: true, monospace: true, rows: 8,
                        placeholder: 'SELECT region, sum(amount) AS revenue\nFROM sales\nGROUP BY region',
                        description: 'Runs in Athena on its DuckDB engine, in DuckDB\'s SQL dialect. Athena spreads a large query over many workers (DuckDB Scales) and only the result comes back, once per run. Tables resolve in the data catalog and database above.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.scaleout') {
        // One scan split across Quack servers: each filters and pre-aggregates
        // its share of the files, the run combines them. Only what combines
        // from partials is offered (engine: plan/scaleout.rs).
        return base(comp, [
            {
                label: 'Servers',
                fields: [
                    {
                        key: 'servers', label: 'Quack servers', kind: 'textarea', required: true, rows: 3,
                        monospace: true, placeholder: 'worker1.internal:9494\nworker2.internal:9494',
                        description: 'One per line, host:port (port 9494 when left out). Every server runs the same DuckDB release as Duckle: start one with `duckle-runner quack-serve`. The token gives full SQL access to a server, so keep servers on a private network.',
                    },
                    { key: 'token', label: 'Token', kind: 'text', secret: true, placeholder: '${ENV:QUACK_TOKEN}', description: 'The token the servers were started with.' },
                    { key: 'disableSsl', label: 'Plain HTTP (no TLS)', kind: 'bool', defaultValue: false, description: 'Only on a private network or behind a TLS proxy. Quack uses TLS for any server that is not on this machine.' },
                ],
            },
            {
                label: 'Files',
                fields: [
                    {
                        key: 'path', label: 'Files', kind: 'text', required: true, placeholder: 's3://bucket/events/*.parquet',
                        description: 'A file or pattern every server can read: object storage, or the same mounted path on each server. The first server lists it, and each server gets a share of the files.',
                    },
                    {
                        key: 'format', label: 'Format', kind: 'select', defaultValue: 'parquet',
                        options: [
                            { value: 'parquet', label: 'Parquet' },
                            { value: 'csv', label: 'CSV' },
                            { value: 'json', label: 'JSON' },
                        ],
                    },
                    { key: 'readOptions', label: 'Read options', kind: 'text', monospace: true, placeholder: "header = true, delim = ';'", description: 'Extra options for the reader, as in DuckDB. For CSV and JSON, every server reads with the column types the whole pattern gives, unless these set `columns`.' },
                ],
            },
            {
                label: 'On each server',
                fields: [
                    { key: 'filter', label: 'Filter (WHERE)', kind: 'text', monospace: true, placeholder: "event_date >= DATE '2026-01-01'", description: 'Rows each server keeps. Filtering here means fewer rows leave the servers.' },
                    { key: 'columns', label: 'Columns', kind: 'columns', allowCustom: true, description: 'Without aggregation: the columns sent back (empty: all). Leave empty when you group or aggregate.' },
                    { key: 'groupBy', label: 'Group by', kind: 'columns', allowCustom: true },
                    {
                        key: 'aggregations', label: 'Aggregations', kind: 'aggregations', allowCustom: true,
                        options: ['count', 'sum', 'avg', 'min', 'max'].map(f => ({ value: f, label: f })),
                        description: 'Each server aggregates its share and Duckle combines them, so only sum, count, min, max and avg are offered. Aggregating here is where scale-out pays: rows sent back cost more than rows read.',
                    },
                ],
            },
        ]);
    }
    return base(comp, [
        {
            label: 'Account',
            fields: [
                { key: 'account', label: 'Account identifier', kind: 'text', required: true, placeholder: 'xy12345.us-east-1' },
                { key: 'warehouse', label: 'Warehouse', kind: 'text' },
                { key: 'role', label: 'Role', kind: 'text' },
                { key: 'database', label: 'Database', kind: 'text', required: true },
                { key: 'schema', label: 'Schema', kind: 'text' },
                ...credentialFields('snowflake'),
            ],
        },
        { label: 'Query', fields: dbReadFields() },
    ]);
}

function synthWarehouseSink(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'snk.athena.execute') {
        // A statement run in Athena with athena_execute, the way Execute in
        // Source runs one on Postgres: no rows come back, so the data never
        // leaves AWS. Self-contained: no input needed.
        return base(comp, [
            { label: 'Athena', fields: athenaFields(comp.id) },
            {
                label: 'Statement',
                fields: [
                    {
                        key: 'sql', label: 'Statement (DuckDB SQL)', kind: 'textarea', required: true, monospace: true, rows: 8,
                        placeholder: 'INSERT INTO daily_revenue\nSELECT day, sum(amount) FROM sales GROUP BY day',
                        description: 'One statement, run in Athena on its DuckDB engine, which spreads a large one over many workers (DuckDB Scales). Nothing comes back to Duckle. In Athena, writes work on Iceberg tables in the Glue Data Catalog.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'snk.databricks') {
        return base(comp, [
            {
                label: 'Databricks workspace',
                fields: [
                    { key: 'workspace', label: 'Workspace host', kind: 'text', required: true, placeholder: 'dbc-xxxxxxxx.cloud.databricks.com' },
                    { key: 'pat', label: 'Personal Access Token', kind: 'text', required: true, placeholder: '••••••••' },
                    { key: 'warehouseId', label: 'SQL warehouse ID', kind: 'text', required: true, placeholder: '0a1b2c3d4e5f6g7h' },
                    // The runner builds the statements URL from the workspace
                    // host unless this overrides it outright. Honoured all
                    // along with no field, so a proxied or non-standard host
                    // was not reachable from the editor.
                    { key: 'endpoint', label: 'Statements API URL (override)', kind: 'text',
                      placeholder: 'https://dbc-xxxxxxxx.cloud.databricks.com/api/2.0/sql/statements/',
                      description: 'Replaces the URL built from the workspace host above. Leave blank unless you go through a proxy or a non-standard host.' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'catalog', label: 'Catalog', kind: 'text', placeholder: 'main' },
                    { key: 'schema', label: 'Schema', kind: 'text', placeholder: 'default' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    {
                        key: 'batchSize',
                        label: 'Insert batch size',
                        kind: 'integer',
                        defaultValue: 1000,
                        description: 'Rows per multi-row INSERT. Larger = fewer round-trips, but the API has a body-size limit.',
                    },
                    {
                        key: 'waitTimeoutSeconds',
                        label: 'Sync wait (seconds, max 50)',
                        kind: 'integer',
                        defaultValue: 30,
                        description: 'How long to wait for each statement to complete. After this the statement continues async server-side; the engine treats it as success.',
                    },
                    ...upsertModeFields(),
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.snowflake') {
        return base(comp, [
            {
                label: 'Snowflake account',
                fields: [
                    { key: 'account', label: 'Account identifier', kind: 'text', required: true, placeholder: 'xy12345.us-east-1' },
                    {
                        key: 'authType',
                        label: 'Auth type',
                        kind: 'select',
                        defaultValue: 'pat',
                        options: [
                            { label: 'Personal Access Token (Bearer)', value: 'pat' },
                            { label: 'JWT (key-pair, RS256)', value: 'jwt' },
                        ],
                    },
                    { key: 'pat', label: 'Personal Access Token (PAT mode)', kind: 'text', placeholder: '••••••••', description: 'Required when Auth type is PAT.' },
                    { key: 'user', label: 'User (JWT mode)', kind: 'text', placeholder: 'MY_USER', description: 'Required when Auth type is JWT. Uppercased automatically.' },
                    { key: 'privateKeyPath', label: 'PEM private key path (JWT mode)', kind: 'file-path', description: 'Required when Auth type is JWT. Reads PKCS#8-encoded RSA private key from disk; the engine signs RS256 claims and computes the public-key fingerprint.' },
                    { key: 'warehouse', label: 'Warehouse', kind: 'text', placeholder: 'compute_wh' },
                    { key: 'role', label: 'Role', kind: 'text', placeholder: 'analyst' },
                    // Overrides the URL built from the account above. Read all
                    // along with no field, so a private-link or proxied host
                    // was not reachable from the editor.
                    { key: 'endpoint', label: 'API URL (override)', kind: 'text',
                      placeholder: 'https://myorg-account.snowflakecomputing.com/api/v2/statements',
                      description: 'Replaces the whole statements URL, which is otherwise built from the account above. Give the full path, not just the host. Leave blank unless you go through a proxy or a private-link host.' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'schema', label: 'Schema', kind: 'text', defaultValue: 'PUBLIC' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    {
                        key: 'batchSize',
                        label: 'Insert batch size',
                        kind: 'integer',
                        defaultValue: 1000,
                        description: 'Rows per multi-row INSERT. Larger = fewer round-trips, but the SQL API has a body-size limit (~16 MB).',
                    },
                    ...upsertModeFields(),
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.salesforce') {
        return base(comp, [
            {
                label: 'Salesforce org',
                fields: [
                    salesforceConnectionRefField(),
                    {
                        key: 'authMode',
                        label: 'Auth mode',
                        kind: 'select',
                        defaultValue: 'bearer',
                        options: [
                            { label: 'Bearer token (paste / refresh manually)', value: 'bearer' },
                            { label: 'OAuth 2.0 Client Credentials (mint per run)', value: 'clientCredentials' },
                        ],
                        description: 'Client Credentials mints a fresh short-lived token each run from a connected app, so you stop pasting an expiring token (#166).',
                        visibleWhen: [whenNoConnection()],
                    },
                    { key: 'instanceUrl', label: 'Instance URL', kind: 'text', placeholder: 'https://acme.my.salesforce.com', description: 'Org base URL (no trailing slash).', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'bearer' }] },
                    { key: 'accessToken', label: 'Access token', kind: 'text', secret: true, placeholder: '${ENV:SF_TOKEN}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'bearer' }] },
                    { key: 'loginUrl', label: 'Login URL', kind: 'text', placeholder: 'https://acme.my.salesforce.com', description: 'Your My Domain base. POSTs the client-credentials grant to {loginUrl}/services/oauth2/token.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                    { key: 'clientId', label: 'Client ID', kind: 'text', placeholder: 'Connected app consumer key', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                    { key: 'clientSecret', label: 'Client secret', kind: 'text', secret: true, placeholder: '${ENV:SF_CLIENT_SECRET}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                    { key: 'apiVersion', label: 'API version', kind: 'text', defaultValue: 'v60.0' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'object', label: 'sObject', kind: 'text', required: true, placeholder: 'Account', description: 'Salesforce object API name, e.g. Account, Contact, MyObject__c.' },
                    {
                        key: 'operation',
                        label: 'Operation',
                        kind: 'select',
                        defaultValue: 'insert',
                        options: [
                            { label: 'Insert', value: 'insert' },
                            { label: 'Update (by Id)', value: 'update' },
                            { label: 'Upsert (by external Id)', value: 'upsert' },
                            { label: 'Delete (by Id)', value: 'delete' },
                        ],
                    },
                    { key: 'externalIdField', label: 'External Id field (upsert)', kind: 'text', placeholder: 'External_Id__c', description: 'Required when Operation is Upsert.' },
                    { key: 'idField', label: 'Id column (update/delete)', kind: 'text', defaultValue: 'Id', description: 'Upstream column holding the Salesforce record Id.' },
                    {
                        key: 'batchSize',
                        label: 'Records per request',
                        kind: 'integer',
                        defaultValue: 200,
                        description: 'Salesforce caps sObject Collections at 200; higher values are clamped.',
                    },
                    { key: 'allOrNone', label: 'All-or-none', kind: 'bool', defaultValue: false, description: 'When on, any failing record rolls back the whole request (Salesforce-side).' },
                    { key: 'failOnError', label: 'Fail the run on record errors', kind: 'bool', defaultValue: true, description: 'When off, per-record errors are logged and the stage continues. Set Results directory to capture per-record outcomes either way.' },
                    { key: 'resultsPath', label: 'Results directory', kind: 'text', placeholder: '${workspace}/out/sf-results', description: 'When set, writes Data-Loader-style per-run result files, stamped {object}_{operation}_{runtime}: ..._success.csv (input columns + sf__Id) and ..._error.csv (+ sf__StatusCode, sf__Message) - written even when the run fails.' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.salesforce.bulk') {
        return base(comp, [
            {
                label: 'Salesforce org',
                fields: [
                    salesforceConnectionRefField(),
                    {
                        key: 'authMode',
                        label: 'Auth mode',
                        kind: 'select',
                        defaultValue: 'bearer',
                        options: [
                            { label: 'Bearer token (paste / refresh manually)', value: 'bearer' },
                            { label: 'OAuth 2.0 Client Credentials (mint per run)', value: 'clientCredentials' },
                        ],
                        description: 'Client Credentials mints a fresh short-lived token each run from a connected app, so you stop pasting an expiring token (#166).',
                        visibleWhen: [whenNoConnection()],
                    },
                    { key: 'instanceUrl', label: 'Instance URL', kind: 'text', placeholder: 'https://acme.my.salesforce.com', description: 'Org base URL (no trailing slash).', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'bearer' }] },
                    { key: 'accessToken', label: 'Access token', kind: 'text', secret: true, placeholder: '${ENV:SF_TOKEN}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'bearer' }] },
                    { key: 'loginUrl', label: 'Login URL', kind: 'text', placeholder: 'https://acme.my.salesforce.com', description: 'Your My Domain base. POSTs the client-credentials grant to {loginUrl}/services/oauth2/token.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                    { key: 'clientId', label: 'Client ID', kind: 'text', placeholder: 'Connected app consumer key', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                    { key: 'clientSecret', label: 'Client secret', kind: 'text', secret: true, placeholder: '${ENV:SF_CLIENT_SECRET}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                    { key: 'apiVersion', label: 'API version', kind: 'text', defaultValue: 'v60.0' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'object', label: 'sObject', kind: 'text', required: true, placeholder: 'Account', description: 'Salesforce object API name, e.g. Account, Contact, MyObject__c.' },
                    {
                        key: 'operation',
                        label: 'Operation',
                        kind: 'select',
                        defaultValue: 'insert',
                        options: [
                            { label: 'Insert', value: 'insert' },
                            { label: 'Update (by Id)', value: 'update' },
                            { label: 'Upsert (by external Id)', value: 'upsert' },
                            { label: 'Delete (by Id)', value: 'delete' },
                            { label: 'Hard delete (skip Recycle Bin)', value: 'hardDelete' },
                        ],
                        description: 'Hard delete needs the "Bulk API Hard Delete" user permission.',
                    },
                    { key: 'externalIdField', label: 'External Id field (upsert)', kind: 'text', placeholder: 'External_Id__c', description: 'Required when Operation is Upsert.' },
                    { key: 'idField', label: 'Id column (delete / hardDelete)', kind: 'text', defaultValue: 'Id', description: 'Upstream column holding the Salesforce record Id. Delete and hard delete upload only this column (Bulk API 2.0 requires an Id-only CSV).' },
                    { key: 'assignmentRuleId', label: 'Assignment rule Id (optional)', kind: 'text', placeholder: '01Q...', description: 'Applied to Case / Lead inserts.' },
                    { key: 'failOnError', label: 'Fail the run on record errors', kind: 'bool', defaultValue: true, description: 'When off, per-record errors are logged and the stage continues. Set Results directory to capture per-record outcomes either way.' },
                    { key: 'resultsPath', label: 'Results directory', kind: 'text', placeholder: '${workspace}/out/sf-results', description: 'When set, writes the CSV result sets Salesforce returns per job, stamped {object}_{operation}_{runtime}: ..._success.csv, ..._error.csv and ..._unprocessed.csv.' },
                ],
            },
            {
                label: 'Bulk job',
                fields: [
                    { key: 'pollIntervalSecs', label: 'Poll interval (s)', kind: 'integer', defaultValue: 5, description: 'Seconds between job-status checks.' },
                    { key: 'timeoutSecs', label: 'Job timeout (s)', kind: 'integer', defaultValue: 3600, description: 'Give up and abort the job after this long. Bulk jobs can run for minutes to hours; this bounds a stuck job.' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.redshift') {
        return base(comp, [
            { label: 'Redshift connection', fields: dbConnectionFields(comp.id) },
            { label: 'Destination', fields: [
                { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'public' },
                { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                {
                    key: 'mode',
                    label: 'Write mode',
                    kind: 'select',
                    defaultValue: 'overwrite',
                    options: [
                        { label: 'Create or replace', value: 'overwrite' },
                        { label: 'Append (insert)', value: 'append' },
                        { label: 'Truncate + insert', value: 'truncate' },
                        { label: 'Upsert on conflict', value: 'upsert' },
                    ],
                },
                {
                    key: 'conflictColumns',
                    label: 'Conflict columns (for upsert)',
                    kind: 'columns',
                },
            ] },
        ], 'upstream');
    }
    if (comp.id === 'snk.bigquery') {
        return base(comp, [
            {
                label: 'BigQuery project',
                fields: [
                    { key: 'project', label: 'Project ID', kind: 'text', required: true },
                    { key: 'dataset', label: 'Default dataset', kind: 'text', placeholder: 'analytics' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'schemaName', label: 'Dataset', kind: 'text', placeholder: 'analytics' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'events' },
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'overwrite',
                        options: [
                            { label: 'Create or replace', value: 'overwrite' },
                            { label: 'Append (insert)', value: 'append' },
                            { label: 'Truncate + insert', value: 'truncate' },
                        ],
                    },
                ],
            },
            {
                label: 'Auth',
                fields: [
                    {
                        key: 'credentialsPath',
                        label: 'Service account JSON path (optional)',
                        kind: 'file-path',
                        description: 'When empty the engine relies on the standard GCP credential discovery.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.motherduck') {
        // Mirror src.motherduck: compact form (database + token + schema +
        // tableName + mode) instead of the Snowflake-style warehouse fields.
        return base(comp, [
            {
                label: 'MotherDuck',
                fields: [
                    { key: 'database', label: 'Database', kind: 'text', required: true, placeholder: 'my_db' },
                    {
                        key: 'token',
                        label: 'MotherDuck token',
                        kind: 'text',
                        description: 'Optional. If empty, MOTHERDUCK_TOKEN from the environment is used.',
                    },
                    { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'main' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'overwrite',
                        options: [
                            { label: 'Create or replace', value: 'overwrite' },
                            { label: 'Append (insert)', value: 'append' },
                            { label: 'Truncate + insert', value: 'truncate' },
                            { label: 'Upsert (delete-by-key + re-insert)', value: 'upsert' },
                            { label: 'Merge (update only provided columns)', value: 'merge' },
                        ],
                        description: 'Upsert deletes rows matching the conflict columns, then re-inserts (issue #19). Merge updates only the columns the source provides, leaving other target columns untouched (issue #39).',
                    },
                    {
                        key: 'conflictColumns',
                        label: 'Conflict columns (upsert key)',
                        kind: 'columns',
                        description: 'Key columns to match on for Upsert. Required when Write mode is Upsert.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.quack') {
        // Mirror src.quack with an added write-mode picker. Reuses the
        // standard relational sink path so append / overwrite / truncate
        // all behave the same as snk.postgres / snk.motherduck.
        return base(comp, [
            {
                label: 'Connection',
                fields: [
                    { key: 'host', label: 'Host', kind: 'text', required: true, placeholder: 'duck.example.com' },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 9494, description: 'Default Quack port is 9494.' },
                    { key: 'token', label: 'Token', kind: 'text', placeholder: 'super_secret', description: 'Auth token; matches the value passed to quack_serve(token=...).' },
                ],
            },
            {
                label: 'Destination',
                fields: [
                    { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'main' },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'orders' },
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'overwrite',
                        options: [
                            { label: 'Create or replace', value: 'overwrite' },
                            { label: 'Append (insert)', value: 'append' },
                            // Truncate was offered and the planner refuses it:
                            // DuckDB cannot TRUNCATE a Quack table, which is a
                            // streaming scan rather than a base table, so
                            // picking it could only ever end in a config error.
                            // The refusal stays for pipelines already saved
                            // with it, and names overwrite as the way to
                            // replace the contents.
                        ],
                    },
                ],
            },
        ], 'upstream');
    }
    return base(
        comp,
        [
            {
                label: 'Account',
                fields: [
                    { key: 'account', label: 'Account identifier', kind: 'text', required: true },
                    { key: 'warehouse', label: 'Warehouse', kind: 'text' },
                    { key: 'role', label: 'Role', kind: 'text' },
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'schema', label: 'Schema', kind: 'text' },
                    ...credentialFields('snowflake'),
                ],
            },
            { label: 'Destination', fields: dbWriteFields() },
        ],
        'upstream',
    );
}

function synthStorageSource(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Object',
            fields: [
                { key: 'bucket', label: 'Bucket', kind: 'text', required: true, placeholder: 'my-bucket' },
                { key: 'key', label: 'Key / prefix', kind: 'text', required: true, placeholder: 'data/orders.parquet' },
                { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1' },
                {
                    key: 'glob',
                    label: 'Read as prefix glob',
                    kind: 'bool',
                    defaultValue: false,
                },
            ],
        },
        {
            label: 'Credentials',
            fields: [
                ...storageAuthFields(comp.id, true),
                {
                    key: 'connectionRef',
                    label: 'Or use saved connection',
                    kind: 'connection-ref',
                    accepts: ['s3', 'gcs', 'azure-blob'],
                },
            ],
        },
        {
            label: 'S3-compatible (MinIO / R2 / B2)',
            fields: [
                {
                    key: 'endpoint',
                    label: 'Endpoint',
                    kind: 'text',
                    description: 'host:port for MinIO; the provider host for R2 / B2. Leave empty for plain AWS S3.',
                    placeholder: 'localhost:9000',
                },
                {
                    key: 'urlStyle',
                    label: 'URL style',
                    kind: 'select',
                    defaultValue: '',
                    options: [
                        { label: 'Default', value: '' },
                        { label: 'Path (MinIO / B2)', value: 'path' },
                        { label: 'Virtual host (R2 / AWS)', value: 'vhost' },
                    ],
                },
                {
                    key: 'useSsl',
                    label: 'Use TLS',
                    kind: 'select',
                    defaultValue: '',
                    options: [
                        { label: 'Default (true)', value: '' },
                        { label: 'true', value: 'true' },
                        { label: 'false (local MinIO)', value: 'false' },
                    ],
                },
            ],
        },
        {
            label: 'Format',
            fields: [
                {
                    key: 'format',
                    label: 'File format',
                    kind: 'select',
                    defaultValue: 'parquet',
                    options: [
                        { label: 'Parquet', value: 'parquet' },
                        { label: 'CSV', value: 'csv' },
                        { label: 'JSON', value: 'json' },
                        { label: 'JSONL', value: 'jsonl' },
                    ],
                },
            ],
        },
    ]);
}

function synthStorageSink(comp: ComponentDef): ComponentManifest {
    return base(
        comp,
        [
            {
                label: 'Object',
                fields: [
                    { key: 'bucket', label: 'Bucket', kind: 'text', required: true },
                    { key: 'key', label: 'Key / prefix', kind: 'text', required: true },
                    { key: 'region', label: 'Region', kind: 'text' },
                ],
            },
            {
                label: 'Credentials',
                fields: [
                    ...storageAuthFields(comp.id, false),
                    {
                        key: 'connectionRef',
                        label: 'Or use saved connection',
                        kind: 'connection-ref',
                        accepts: ['s3', 'gcs', 'azure-blob'],
                    },
                ],
            },
            {
                label: 'S3-compatible (MinIO / R2 / B2)',
                fields: [
                    {
                        key: 'endpoint',
                        label: 'Endpoint',
                        kind: 'text',
                        description: 'host:port for MinIO; the provider host for R2 / B2. Leave empty for plain AWS S3.',
                        placeholder: 'localhost:9000',
                    },
                    {
                        key: 'urlStyle',
                        label: 'URL style',
                        kind: 'select',
                        defaultValue: '',
                        options: [
                            { label: 'Default', value: '' },
                            { label: 'Path (MinIO / B2)', value: 'path' },
                            { label: 'Virtual host (R2 / AWS)', value: 'vhost' },
                        ],
                    },
                    {
                        key: 'useSsl',
                        label: 'Use TLS',
                        kind: 'select',
                        defaultValue: '',
                        options: [
                            { label: 'Default (true)', value: '' },
                            { label: 'true', value: 'true' },
                            { label: 'false (local MinIO)', value: 'false' },
                        ],
                    },
                ],
            },
            {
                label: 'Format',
                fields: [
                    {
                        key: 'format',
                        label: 'File format',
                        kind: 'select',
                        defaultValue: 'parquet',
                        options: [
                            { label: 'Parquet', value: 'parquet' },
                            { label: 'CSV', value: 'csv' },
                            { label: 'JSON', value: 'json' },
                            { label: 'JSONL', value: 'jsonl' },
                        ],
                    },
                    writeModeField(),
                    compressionField(),
                    {
                        key: 'partitionBy',
                        label: 'Partition by columns',
                        kind: 'columns',
                        description: 'Hive-style partitioned output.',
                    },
                ],
            },
        ],
        'upstream',
    );
}

// Where a Kafka-protocol read starts. Shared by src.kafka / src.redpanda and
// src.eventhubs, which is the same read signed in another way.
const kafkaStartFields = (): Field[] => [
    {
        key: 'offset',
        // Default earliest: this is a batch ETL connector (capped by
        // maxRecords), so a fresh run should read the available
        // backlog, not start at the tip and see ~nothing. This also
        // matches the engine's absent-offset default, so an untouched
        // node's displayed default and its actual behavior agree.
        label: 'Initial offset',
        kind: 'select',
        defaultValue: 'earliest',
        options: [
            { label: 'Latest', value: 'latest' },
            { label: 'Earliest', value: 'earliest' },
        ],
    },
    {
        key: 'trackOffset',
        label: 'Resume where the last run stopped',
        kind: 'bool',
        defaultValue: false,
        description: 'Remember the offset reached and carry on from it next run, so a scheduled read becomes a continuous one. Without it, Earliest re-reads the whole backlog every run and Latest skips everything that arrived between runs. The position is saved only when the whole run succeeds, so a failure after the read re-delivers those records rather than losing them.',
    },
];

// Which partitions a Kafka-protocol read takes: one, or every one there is.
const kafkaPartitionFields = (of: string): Field[] => [
    {
        key: 'allPartitions',
        label: 'Read every partition',
        kind: 'bool',
        defaultValue: false,
        description: `Read all the partitions the ${of} has, in turn, each record with its partition. Max messages covers them together, and Resume keeps each one's place.`,
    },
    {
        key: 'partitionId',
        label: 'Partition',
        kind: 'integer',
        defaultValue: 0,
        visibleWhen: [{ key: 'allPartitions', equals: 'false' }],
        description: 'Which partition to read, when not reading every one.',
    },
];

function synthStreamingSource(comp: ComponentDef): ComponentManifest {
    // src.pulsar reads over Pulsar's WebSocket API, with neither brokers nor
    // partitions to name. Keys mirror PulsarSourceSpec's parse in plan/mod.rs.
    if (comp.id === 'src.pulsar') {
        return base(comp, [
            {
                label: 'Pulsar',
                fields: [
                    {
                        key: 'serviceUrl',
                        label: 'Service URL',
                        kind: 'text',
                        required: true,
                        placeholder: 'http://localhost:8080',
                        description: "The broker's HTTP address. Pulsar serves its WebSocket API there, so no client library is needed.",
                    },
                    {
                        key: 'topic',
                        label: 'Topic',
                        kind: 'text',
                        required: true,
                        placeholder: 'persistent://public/default/orders',
                        description: "A name alone is public/default's. One topic, or one partition of a partitioned topic (orders-partition-0).",
                    },
                    { key: 'token', label: 'Token', kind: 'text', secret: true, placeholder: '••••••••', description: 'For a cluster with token authentication.' },
                ],
            },
            {
                label: 'Read',
                fields: [
                    {
                        key: 'offset',
                        label: 'Start from',
                        kind: 'select',
                        defaultValue: 'earliest',
                        options: [
                            { label: 'The oldest message', value: 'earliest' },
                            { label: 'The newest message', value: 'latest' },
                        ],
                    },
                    {
                        key: 'trackOffset',
                        label: 'Resume where the last run stopped',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Remember the last message read and start after it next run, once the run succeeds. A first run from the newest keeps its place even when it reads nothing.',
                    },
                    { key: 'maxRecords', label: 'Max messages', kind: 'integer', defaultValue: 1000 },
                    { key: 'timeoutMs', label: 'Idle timeout (ms)', kind: 'integer', defaultValue: 5000, description: 'The read stops after this long with no message.' },
                ],
            },
        ]);
    }
    // Event Hubs speaks Kafka on its namespace's port 9093 and signs in with the
    // connection string itself, so the broker and security blocks below are one
    // secret here. The engine maps it onto the Kafka read (plan/mod.rs). No
    // message format either: it only decides Avro, against a Confluent Schema
    // Registry, and JSON and Plain text read the same.
    if (comp.id === 'src.eventhubs') {
        return base(comp, [
            {
                label: 'Event Hub',
                fields: [
                    {
                        key: 'connectionString',
                        label: 'Connection string',
                        kind: 'text',
                        required: true,
                        placeholder: 'Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...',
                        description: 'From the Azure portal: Shared access policies on the namespace or the event hub, a policy with Listen. Use ${ENV:NAME} rather than pasting the key into the pipeline.',
                    },
                    {
                        key: 'eventHub',
                        label: 'Event Hub',
                        kind: 'text',
                        placeholder: 'orders',
                        description: 'The event hub to read. Leave it empty when the connection string ends in EntityPath=..., which names it already; a string issued for one hub cannot read another.',
                    },
                    ...kafkaPartitionFields('event hub'),
                    ...kafkaStartFields(),
                    {
                        key: 'maxRecords',
                        label: 'Max messages',
                        kind: 'integer',
                        defaultValue: 1000,
                        description: 'The most messages one run will take. This is a batch connector, not a streaming pump.',
                    },
                ],
            },
        ]);
    }
    // src.websocket is a WebSocket client, not a Kafka-family broker consumer,
    // so it needs its own url / subscribe / maxMessages form rather than the
    // brokers + topic + SASL fields below (#192). Keys mirror the engine's
    // WebSocketSourceSpec parse in plan/mod.rs.
    if (comp.id === 'src.websocket') {
        return base(comp, [
            {
                label: 'Connection',
                fields: [
                    {
                        key: 'url',
                        label: 'URL',
                        kind: 'text',
                        required: true,
                        placeholder: 'wss://stream.example.com/socket',
                        description: 'ws:// or wss:// endpoint to connect to.',
                    },
                    {
                        key: 'subscribe',
                        label: 'Subscribe message',
                        kind: 'textarea',
                        rows: 3,
                        placeholder: '{"type":"subscribe","channel":"trades"}',
                        description: 'Optional. Sent as a text frame right after the connection opens (e.g. a subscribe/auth JSON).',
                    },
                    { key: 'headers', label: 'Headers', kind: 'key-value' },
                ],
            },
            {
                label: 'Collection',
                fields: [
                    {
                        key: 'maxMessages',
                        label: 'Max messages',
                        kind: 'integer',
                        defaultValue: 1,
                        description: 'Read this many frames, then close the socket.',
                    },
                    {
                        key: 'timeoutMs',
                        label: 'Timeout (ms)',
                        kind: 'integer',
                        defaultValue: 30000,
                        description: 'Global deadline for the whole collection window.',
                    },
                ],
            },
        ]);
    }
    return base(comp, [
        {
            label: 'Broker',
            fields: [
                {
                    key: 'brokers',
                    label: 'Bootstrap servers',
                    kind: 'text',
                    required: true,
                    placeholder: 'broker1:9092,broker2:9092',
                },
                { key: 'topic', label: 'Topic', kind: 'text', required: true },
                ...kafkaStartFields(),
            ],
        },
        {
            label: 'Security',
            fields: [
                {
                    key: 'security',
                    label: 'Security protocol',
                    kind: 'select',
                    defaultValue: 'plaintext',
                    options: [
                        { label: 'PLAINTEXT', value: 'plaintext' },
                        { label: 'SSL', value: 'ssl' },
                        { label: 'SASL_SSL', value: 'sasl_ssl' },
                        { label: 'SASL_PLAINTEXT', value: 'sasl_plaintext' },
                    ],
                },
                {
                    key: 'saslMechanism',
                    label: 'SASL mechanism',
                    kind: 'select',
                    defaultValue: 'PLAIN',
                    options: [
                        { label: 'PLAIN', value: 'PLAIN' },
                        { label: 'SCRAM-SHA-256', value: 'SCRAM-SHA-256' },
                        { label: 'SCRAM-SHA-512', value: 'SCRAM-SHA-512' },
                    ],
                    description: 'Only these three are implemented by the Kafka client Duckle uses. Anything else fails the run rather than connecting unauthenticated.',
                },
                { key: 'saslUsername', label: 'SASL username', kind: 'text' },
                { key: 'saslPassword', label: 'SASL password', kind: 'text', placeholder: '••••••••' },
            ],
        },
        {
            label: 'Format',
            fields: [
                {
                    key: 'format',
                    label: 'Message format',
                    kind: 'select',
                    defaultValue: 'json',
                    options: [
                        { label: 'JSON', value: 'json' },
                        { label: 'Avro (Confluent Schema Registry)', value: 'avro' },
                        { label: 'Plain text', value: 'text' },
                    ],
                    description: 'Avro decodes Confluent-framed messages against the registry below. JSON and Plain text both hand the message back as text for SQL to parse. Protobuf is not offered because it is not implemented - it would need the .proto descriptors, and picking it would have produced mangled text rather than an error.',
                },
                {
                    key: 'schemaRegistryUrl',
                    label: 'Schema Registry URL',
                    kind: 'text',
                    placeholder: 'https://schema-registry.internal:8081',
                    description: 'Required when the format is Avro. The schema id carried by each message is looked up here, once per id per run. Credentials can be embedded in the URL.',
                    visibleWhen: [{ key: 'format', equals: 'avro' }],
                },
                // Only the Kafka arm reads these, and it read both with no
                // field to set either: the editor could only ever consume
                // partition 0, and only the first 1000 messages of it, so a
                // multi-partition topic came back silently short.
                ...(comp.id === 'src.kafka' || comp.id === 'src.redpanda'
                    ? ([
                          ...kafkaPartitionFields('topic'),
                          {
                              key: 'maxRecords',
                              label: 'Max messages',
                              kind: 'integer',
                              defaultValue: 1000,
                              description: 'The most messages one run will take. This is a batch connector, not a streaming pump.',
                          },
                      ] as Field[])
                    : []),
            ],
        },
    ]);
}

function synthStreamingSink(comp: ComponentDef): ComponentManifest {
    // snk.pulsar produces over Pulsar's WebSocket API. Keys mirror
    // PulsarSinkSpec's parse in plan/mod.rs.
    if (comp.id === 'snk.pulsar') {
        return base(
            comp,
            [
            {
                    label: 'Pulsar',
                    fields: [
                        {
                            key: 'serviceUrl',
                            label: 'Service URL',
                            kind: 'text',
                            required: true,
                            placeholder: 'http://localhost:8080',
                            description: "The broker's HTTP address. Pulsar serves its WebSocket API there, so no client library is needed.",
                        },
                        {
                            key: 'topic',
                            label: 'Topic',
                            kind: 'text',
                            required: true,
                            placeholder: 'persistent://public/default/orders',
                            description: "A name alone is public/default's. One topic, or one partition of a partitioned topic (orders-partition-0).",
                        },
                        { key: 'token', label: 'Token', kind: 'text', secret: true, placeholder: '••••••••', description: 'For a cluster with token authentication.' },
                    ],
                },
                {
                    label: 'Messages',
                    fields: [
                        {
                            key: 'keyColumn',
                            label: 'Key column',
                            kind: 'column',
                            description: 'Each message keyed by this column. Leave empty for no key. Every message is the row as JSON.',
                        },
                    ],
                },
            ],
            'upstream',
        );
    }
    // snk.websocket is a WebSocket client sink (#192): connect, send each row
    // as a text frame, close. It has no brokers/topic/acks, so give it its own
    // form. Keys mirror the engine's WebSocketSinkSpec parse in plan/mod.rs.
    if (comp.id === 'snk.websocket') {
        return base(
            comp,
            [
                {
                    label: 'Connection',
                    fields: [
                        {
                            key: 'url',
                            label: 'URL',
                            kind: 'text',
                            required: true,
                            placeholder: 'wss://stream.example.com/socket',
                            description: 'ws:// or wss:// endpoint to send frames to.',
                        },
                        {
                            key: 'messageColumn',
                            label: 'Message column',
                            kind: 'column',
                            description: 'Optional. Send this column value per row. Leave blank to send the whole row as JSON.',
                        },
                        { key: 'headers', label: 'Headers', kind: 'key-value' },
                    ],
                },
            ],
            'upstream',
        );
    }
    // snk.kinesis puts each row as one record with PutRecords, signed with SigV4
    // as src.kinesis reads. Keys mirror the engine's KinesisSinkSpec parse in
    // plan/mod.rs.
    if (comp.id === 'snk.kinesis') {
        return base(
            comp,
            [
                {
                    label: 'Kinesis stream',
                    fields: [
                        { key: 'region', label: 'Region', kind: 'text', required: true, placeholder: 'us-east-1' },
                        { key: 'streamName', label: 'Stream', kind: 'text', required: true },
                        { key: 'accessKeyId', label: 'Access key ID', kind: 'text', required: true },
                        { key: 'secretAccessKey', label: 'Secret access key', kind: 'text', required: true, secret: true, placeholder: '••••••••' },
                        { key: 'sessionToken', label: 'Session token', kind: 'text', secret: true, description: 'Only for temporary STS credentials.' },
                    ],
                },
                {
                    label: 'Records',
                    fields: [
                        {
                            key: 'partitionKeyColumn',
                            label: 'Partition key column',
                            kind: 'column',
                            description: "The column whose value is each record's partition key, which picks its shard. Left empty, records spread over the shards by their position. A row with no value in it fails the run before anything is sent. Record order is not kept.",
                        },
                        {
                            key: 'batchSize',
                            label: 'Records per call',
                            kind: 'integer',
                            defaultValue: 500,
                            description: 'At most 500, which is what one PutRecords call takes. A call is also kept under 5 MiB, and a row over 1 MiB as a record fails the run before anything is sent.',
                        },
                        {
                            key: 'endpoint',
                            label: 'Endpoint',
                            kind: 'text',
                            placeholder: 'https://kinesis.us-east-1.amazonaws.com',
                            description: "Leave empty for the region's own endpoint. Set it for a VPC endpoint or LocalStack.",
                        },
                    ],
                },
            ],
            'upstream',
        );
    }
    if (comp.id === 'snk.sqs') {
        return base(
            comp,
            [
                {
                    label: 'SQS queue',
                    fields: [
                        { key: 'queueUrl', label: 'Queue URL', kind: 'text', required: true, placeholder: 'https://sqs.us-east-1.amazonaws.com/123456789012/orders', description: 'As the SQS console shows it. Calls go to the URL host, so a local SQS such as ElasticMQ or LocalStack works too.' },
                        { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1', description: 'Read from the queue URL when it is an AWS one. Set it for any other host.' },
                        { key: 'accessKeyId', label: 'Access key ID', kind: 'text', required: true },
                        { key: 'secretAccessKey', label: 'Secret access key', kind: 'text', required: true, secret: true, placeholder: '••••••••' },
                        { key: 'sessionToken', label: 'Session token', kind: 'text', secret: true, description: 'Only for temporary STS credentials.' },
                    ],
                },
                {
                    label: 'Messages',
                    fields: [
                        { key: 'bodyColumn', label: 'Body column', kind: 'column', description: 'The column sent as each message body. Left empty, the whole row is sent as JSON.' },
                        { key: 'groupIdColumn', label: 'Message group column', kind: 'column', description: 'For a FIFO queue, whose URL ends in .fifo, and needed there: messages of one group are delivered in order.' },
                        { key: 'deduplicationIdColumn', label: 'Deduplication id column', kind: 'column', description: 'For a FIFO queue without content-based deduplication: a message whose id was sent in the last five minutes is dropped.' },
                    ],
                },
            ],
            'upstream',
        );
    }
    if (comp.id === 'snk.influxdb') {
        return base(
            comp,
            [
                {
                    label: 'InfluxDB',
                    fields: [
                        { key: 'url', label: 'URL', kind: 'text', required: true, placeholder: 'http://localhost:8181', description: 'InfluxDB 3 listens on 8181, InfluxDB 1.x and 2.x on 8086.' },
                        { key: 'token', label: 'Token', kind: 'text', secret: true, description: 'Its API token. Left empty for a server that asks for none.' },
                        { key: 'database', label: 'Database', kind: 'text', required: true, placeholder: 'telemetry', description: 'The database, or on InfluxDB 2 the bucket. InfluxDB 3 makes it on first write.' },
                        { key: 'org', label: 'Organization', kind: 'text', description: 'InfluxDB 2 only, when the token does not imply it.' },
                    ],
                },
                {
                    label: 'Lines',
                    fields: [
                        { key: 'measurement', label: 'Measurement', kind: 'text', placeholder: 'cpu', description: 'Every row goes to this measurement. Or name a Measurement column instead.' },
                        { key: 'measurementColumn', label: 'Measurement column', kind: 'column', description: 'Each row goes to the measurement in this column.' },
                        { key: 'tags', label: 'Tag columns', kind: 'columns', description: 'Indexed, as text. An empty value leaves the tag out of that line.' },
                        { key: 'fields', label: 'Field columns', kind: 'columns', description: 'Left empty, every column that is not a tag, the measurement or the time. Integers go as integers, unsigned ones as unsigned, decimals and floats as floats, booleans as booleans, anything else as text.' },
                        { key: 'timeColumn', label: 'Time column', kind: 'column', description: 'A timestamp, a date, or a whole number already in the precision below. Left empty, the server stamps each line as it arrives.' },
                        {
                            key: 'precision',
                            label: 'Precision',
                            kind: 'select',
                            defaultValue: 'ns',
                            options: [
                                { label: 'Nanoseconds', value: 'ns' },
                                { label: 'Microseconds', value: 'us' },
                                { label: 'Milliseconds', value: 'ms' },
                                { label: 'Seconds', value: 's' },
                            ],
                        },
                    ],
                },
            ],
            'upstream',
        );
    }
    if (comp.id === 'snk.mqtt') {
        return base(
            comp,
            [
                {
                    label: 'Broker',
                    fields: [
                        { key: 'url', label: 'Broker URL', kind: 'text', required: true, placeholder: 'mqtt://broker.example.com:1883', description: 'mqtt:// in the clear, on port 1883 unless the URL names one; mqtts:// over TLS, on 8883.' },
                        { key: 'user', label: 'User name', kind: 'text' },
                        { key: 'password', label: 'Password', kind: 'text', secret: true },
                        { key: 'clientId', label: 'Client id', kind: 'text', description: 'Left empty, each run connects as a new client.' },
                    ],
                },
                {
                    label: 'Messages',
                    fields: [
                        { key: 'topic', label: 'Topic', kind: 'text', placeholder: 'plant/line-1/readings', description: 'Every row is sent to this topic. Or name a Topic column instead.' },
                        { key: 'topicColumn', label: 'Topic column', kind: 'column', description: 'Each row is sent to the topic in this column.' },
                        { key: 'payloadColumn', label: 'Payload column', kind: 'column', description: 'Sent as each message. Left empty, the whole row is sent as JSON.' },
                        {
                            key: 'qos',
                            label: 'QoS',
                            kind: 'select',
                            defaultValue: '1',
                            options: [
                                { label: 'At least once (1)', value: '1' },
                                { label: 'At most once (0)', value: '0' },
                            ],
                            description: 'At least once waits for the broker to acknowledge every message, and fails the run if one is not.',
                        },
                        { key: 'retain', label: 'Retain', kind: 'bool', defaultValue: false, description: 'The broker keeps the last message on each topic and hands it to the next subscriber. An empty payload clears it.' },
                    ],
                },
            ],
            'upstream',
        );
    }
    if (comp.id === 'snk.servicebus') {
        return base(
            comp,
            [
                {
                    label: 'Service Bus',
                    fields: [
                        { key: 'connectionString', label: 'Connection string', kind: 'text', required: true, secret: true, placeholder: 'Endpoint=sb://acme.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...', description: 'From Shared access policies in the Azure portal, for the namespace or for this queue or topic.' },
                        { key: 'entity', label: 'Queue or topic', kind: 'text', placeholder: 'orders', description: 'Taken from the connection string when it ends in EntityPath=...' },
                        { key: 'endpoint', label: 'Endpoint', kind: 'text', placeholder: 'https://acme.servicebus.windows.net', description: 'Leave empty for the namespace in the connection string. Set it for a proxy in between.' },
                    ],
                },
                {
                    label: 'Messages',
                    fields: [
                        { key: 'bodyColumn', label: 'Body column', kind: 'column', description: 'The column sent as each message body. Left empty, the whole row is sent as JSON.' },
                        { key: 'messageIdColumn', label: 'Message id column', kind: 'column', description: 'For a queue with duplicate detection: a message whose id was sent within its window is dropped.' },
                        { key: 'sessionIdColumn', label: 'Session id column', kind: 'column', description: 'For a queue or subscription with sessions, which needs one: the messages of a session are delivered in order.' },
                    ],
                },
            ],
            'upstream',
        );
    }
    // snk.wsserver is a WebSocket SERVER (#292): consumers connect to it, and the
    // follow loop keeps it listening between passes. Keys mirror the engine's
    // WsServerSinkSpec parse in plan/mod.rs.
    if (comp.id === 'snk.wsserver') {
        return base(
            comp,
            [
                {
                    label: 'Listener',
                    fields: [
                        {
                            key: 'host',
                            label: 'Host',
                            kind: 'text',
                            defaultValue: '127.0.0.1',
                            placeholder: '127.0.0.1',
                            description: 'Address to listen on. 0.0.0.0 accepts consumers from other machines.',
                        },
                        {
                            key: 'port',
                            label: 'Port',
                            kind: 'number',
                            required: true,
                            placeholder: '8765',
                            description: 'Consumers connect to ws://host:port/path.',
                        },
                        {
                            key: 'path',
                            label: 'Path',
                            kind: 'text',
                            defaultValue: '/',
                            placeholder: '/rows',
                            description: 'The one path consumers connect on; any other is turned away.',
                        },
                        {
                            key: 'queueSize',
                            label: 'Queue per consumer',
                            kind: 'number',
                            defaultValue: 1000,
                            description:
                                'The most rows held for one consumer. One that cannot keep up loses its oldest rows, counted in the pass report, instead of holding up the pipeline.',
                        },
                    ],
                },
            ],
            'upstream',
        );
    }
    return base(
        comp,
        [
            {
                label: 'Broker',
                fields: [
                    {
                        key: 'brokers',
                        label: 'Bootstrap servers',
                        kind: 'text',
                        required: true,
                    },
                    { key: 'topic', label: 'Topic', kind: 'text', required: true },
                    // An `Acks` select (all / 1 / 0) was here and nothing read
                    // it. rskafka hardcodes acks=-1 in its produce request -
                    // Kafka's "all" - and produce() takes only records and a
                    // compression, so the two weaker settings could not be
                    // asked for. Every write already gets the strongest
                    // guarantee; the choice was the fiction. Stated in the
                    // palette description instead, where it is a fact rather
                    // than a control.
                ],
            },
            {
                label: 'Format',
                fields: [
                    {
                        key: 'format',
                        label: 'Message format',
                        kind: 'select',
                        defaultValue: 'json',
                        options: [
                            { label: 'JSON', value: 'json' },
                            { label: 'Avro', value: 'avro' },
                            { label: 'Protobuf', value: 'protobuf' },
                        ],
                    },
                    { key: 'keyColumn', label: 'Message key column', kind: 'column' },
                    // Read by the Kafka arm with no field, so every row went
                    // to partition 0 whatever the topic's partition count.
                    ...(comp.id === 'snk.kafka' || comp.id === 'snk.redpanda'
                        ? ([
                              {
                                  key: 'partitionId',
                                  label: 'Partition',
                                  kind: 'integer',
                                  defaultValue: 0,
                                  description: 'Which partition to write to. Every row goes to this one partition.',
                              },
                              {
                                  key: 'batchSize',
                                  label: 'Batch size',
                                  kind: 'integer',
                                  defaultValue: 500,
                                  description: 'How many records are sent per produce request.',
                              },
                          ] as Field[])
                        : []),
                ],
            },
        ],
        'upstream',
    );
}

// src.webhook is a local HTTP listener, not an outbound REST call, so it
// cannot share the generic API-source form (url / method / pagination /
// auth). Without its own field set it fell through to synthApiSource and the
// panel never surfaced `port`, so saved nodes carried REST props instead and
// the engine rejected them with "port required" (issue #162). Field keys and
// defaults mirror the engine's WebhookSourceSpec parse in plan/mod.rs.
function synthWebhookSource(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Listener',
            fields: [
                {
                    key: 'port',
                    label: 'Port',
                    kind: 'integer',
                    required: true,
                    placeholder: '8000',
                    description: 'Binds 127.0.0.1 on this port (1-65535). Point a tunnel (ngrok / cloudflared) at it for public reach.',
                },
                {
                    key: 'maxRequests',
                    label: 'Max requests',
                    kind: 'integer',
                    defaultValue: 1,
                    description: 'Collect this many inbound requests, then close the listener.',
                },
                {
                    key: 'timeoutMs',
                    label: 'Timeout (ms)',
                    kind: 'integer',
                    defaultValue: 30000,
                    description: 'Global deadline for the whole collection window.',
                },
                {
                    key: 'pathFilter',
                    label: 'Path filter',
                    kind: 'text',
                    placeholder: '/webhook',
                    description: 'Optional. Only requests whose URL starts with this path count toward Max requests; others get a 404.',
                },
            ],
        },
    ]);
}

function synthApiSource(comp: ComponentDef): ComponentManifest {
    // #166: src.salesforce offers OAuth 2.0 client-credentials as an auth mode so
    // the source stops needing a manually-refreshed ~2h Bearer token. The extra
    // option + fields only surface on the Salesforce tile; every other REST alias
    // keeps the plain none / bearer / apikey auth.
    const isSalesforce = comp.id === 'src.salesforce';
    // #330: src.http is drawn by this synthesizer but the ENGINE does not treat
    // it as a REST source at all - it is in the cloud/object arm
    // (plan/builders.rs, beside src.s3 / src.gcs), reading a URL as a file. It
    // never reaches the code that substitutes a saved mark into a request, so
    // the cursor boxes were a control that could not work, and they were what
    // made the capability matrix claim src.http does incremental reads.
    const carriesCursor = comp.id !== 'src.http';
    // Same reason, same component: the REST arm is what reads how a response is
    // parsed and how it pages, and src.http never reaches it. Both would be
    // controls that do nothing.
    const readsRestResponse = comp.id !== 'src.http';
    const isGraphql =
        comp.id === 'src.graphql' || comp.id === 'src.linear' || comp.id === 'src.monday';
    return base(comp, [
        ...(comp.id === 'src.sap'
            ? [
                  {
                      label: 'SAP',
                      fields: [
                          {
                              key: 'odataVersion',
                              label: 'OData version',
                              kind: 'select' as const,
                              defaultValue: 'v2',
                              options: [
                                  { label: 'v2 (classic SAP Gateway)', value: 'v2' },
                                  { label: 'v4 (RAP / newer S/4HANA)', value: 'v4' },
                              ],
                              description:
                                  'v2 walks /d/results with __next paging; v4 walks /value with @odata.nextLink. Classic ECC and older S/4HANA Gateway services are usually v2.',
                          },
                          {
                              key: 'sapClient',
                              label: 'SAP client (mandate)',
                              kind: 'text' as const,
                              placeholder: '100',
                              description:
                                  'Appended as ?sap-client=NNN. Leave blank to use the system default client.',
                          },
                      ],
                  },
              ]
            : []),
        {
            label: isGraphql ? 'Endpoint' : 'Request',
            fields: [
                {
                    key: 'url',
                    label: isGraphql ? 'GraphQL endpoint' : 'URL',
                    kind: 'text',
                    required: true,
                    placeholder: isGraphql
                        ? 'https://api.example.com/graphql'
                        : 'https://api.example.com/v1/resource',
                },
                ...(isGraphql ? graphqlRequestFields() : restMethodAndBodyFields()),
                { key: 'headers', label: 'Headers', kind: 'key-value' },
            ],
        },
        {
            label: 'Auth',
            fields: [
                // Salesforce keeps its ref-only field (#166 stage 2). Every
                // other REST alias gets an ordinary picker for a saved `rest`
                // connection: two users asked for the vendor's auth to live in
                // one place so a rotated key is a single edit rather than one
                // per node. The connection carries the headers and the token;
                // the node keeps its own url and body, which the run-time merge
                // never overwrites.
                ...(isSalesforce
                    ? [salesforceConnectionRefField()]
                    : [connectionRefField('rest')]),
                transportRefField(),
                {
                    key: 'authType',
                    label: 'Auth type',
                    kind: 'select',
                    // Salesforce only accepts OAuth bearer tokens - no API-key
                    // header and no anonymous access - so its tile offers just
                    // Bearer / Client Credentials (default bearer, like the
                    // sink). Every other REST alias keeps the generic set.
                    defaultValue: isSalesforce ? 'bearer' : 'none',
                    options: isSalesforce
                        ? [
                              { label: 'Bearer token', value: 'bearer' },
                              { label: 'OAuth 2.0 Client Credentials (mint per run)', value: 'oauth_client_credentials' },
                          ]
                        : [
                              { label: 'None', value: 'none' },
                              { label: 'Bearer token', value: 'bearer' },
                              { label: 'API key (header)', value: 'apikey' },
                              { label: 'Basic (user:password)', value: 'basic' },
                              // #195: any REST alias can mint a token per run
                              // once it supplies its own token endpoint.
                              { label: 'OAuth 2.0 Client Credentials (mint per run)', value: 'oauth_client_credentials' },
                          ],
                    // visibleWhen stays Salesforce-only for now: on other API
                    // sources these fields keep rendering unconditionally.
                    ...(isSalesforce ? { visibleWhen: [whenNoConnection()] } : {}),
                },
                {
                    key: 'authToken',
                    label: 'Token / API key',
                    kind: 'text',
                    placeholder: '••••••••',
                    description:
                        'Bearer: the token. API key: the key. Basic: user:password, which is base64-encoded for you, so do not paste an already-encoded value. Use ${ENV:...} to keep the secret out of the pipeline JSON.',
                    ...(isSalesforce
                        ? { visibleWhen: [whenNoConnection(), { key: 'authType', equals: 'bearer' }] }
                        : {}),
                },
                {
                    key: 'authHeader',
                    label: 'API key header',
                    kind: 'text',
                    placeholder: 'X-API-Key',
                    description: 'Header name for API key auth (e.g. X-API-Key or X-Redmine-API-Key). Used only when Auth type is API key; leave blank to default to X-API-Key.',
                    // Salesforce's Auth type offers bearer and OAuth client
                    // credentials only, so this never shows there. The
                    // condition is still the right one - "only under API-key
                    // auth" - and it stays rather than the field being dropped,
                    // because the property must remain DECLARED: the engine
                    // honours it if a hand-authored pipeline sets
                    // authType = apikey, and an undeclared property fails
                    // `duckle-runner validate` with "does not read authHeader".
                    // check-visible-when knows about this pair by name.
                    ...(isSalesforce
                        ? { visibleWhen: [whenNoConnection(), { key: 'authType', equals: 'apikey' }] }
                        : {}),
                },
                ...(isSalesforce
                    ? [
                          { key: 'loginUrl', label: 'Login URL', kind: 'text' as const, placeholder: 'https://acme.my.salesforce.com', description: 'Your My Domain base. Mints a fresh token per run at {loginUrl}/services/oauth2/token so you stop pasting an expiring token (#166).', visibleWhen: [whenNoConnection(), { key: 'authType', equals: 'oauth_client_credentials' }] },
                          { key: 'clientId', label: 'Client ID', kind: 'text' as const, placeholder: 'Connected app consumer key', visibleWhen: [whenNoConnection(), { key: 'authType', equals: 'oauth_client_credentials' }] },
                          { key: 'clientSecret', label: 'Client secret', kind: 'text' as const, secret: true, placeholder: '${ENV:SF_CLIENT_SECRET}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [whenNoConnection(), { key: 'authType', equals: 'oauth_client_credentials' }] },
                      ]
                    : [
                          // #195: generic client-credentials for any REST alias
                          // (e.g. a Xero Custom Connection). Unlike Salesforce,
                          // the token endpoint is not derivable, so it is asked
                          // for outright.
                          { key: 'tokenUrl', label: 'Token URL', kind: 'text' as const, placeholder: 'https://identity.xero.com/connect/token', description: 'OAuth 2.0 token endpoint. A fresh access token is minted per run, so no expiring token has to be pasted.', visibleWhen: [{ key: 'authType', equals: 'oauth_client_credentials' }] },
                          { key: 'clientId', label: 'Client ID', kind: 'text' as const, visibleWhen: [{ key: 'authType', equals: 'oauth_client_credentials' }] },
                          { key: 'clientSecret', label: 'Client secret', kind: 'text' as const, secret: true, placeholder: '${ENV:OAUTH_CLIENT_SECRET}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [{ key: 'authType', equals: 'oauth_client_credentials' }] },
                          {
                              key: 'clientAuth',
                              label: 'Client authentication',
                              kind: 'select' as const,
                              defaultValue: 'body',
                              options: [
                                  { label: 'Credentials in POST body', value: 'body' },
                                  { label: 'HTTP Basic header', value: 'basic' },
                              ],
                              description: 'How the client id/secret reach the token endpoint. Xero requires HTTP Basic.',
                              visibleWhen: [{ key: 'authType', equals: 'oauth_client_credentials' }],
                          },
                          { key: 'scope', label: 'Scope', kind: 'text' as const, placeholder: 'accounting.transactions', description: 'Optional scope form field, required by some providers.', visibleWhen: [{ key: 'authType', equals: 'oauth_client_credentials' }] },
                      ]),
            ],
        },
        {
            label: 'Response',
            fields: [
                ...(readsRestResponse && comp.id !== 'src.soap'
                    ? ([{
                          // The arm parses XML when this says so, or when the
                          // source IS src.soap. With no field, a REST API that
                          // answers in XML was parsed as JSON and found no rows.
                          //
                          // Not offered on src.soap, where the arm forces XML
                          // whatever this holds: a control that cannot change
                          // the outcome is worse than no control.
                          key: 'responseFormat',
                          label: 'Response format',
                          kind: 'select',
                          defaultValue: 'json',
                          options: [
                              { label: 'JSON', value: 'json' },
                              { label: 'XML', value: 'xml' },
                              { label: 'Server-sent events', value: 'sse' },
                          ],
                          description: 'Pick XML for an API that answers in XML rather than JSON. Server-sent events reads each event\'s data: lines as one JSON document and applies the response path to each; a response labelled text/event-stream is read that way under JSON too.',
                      }] as Field[])
                    : []),
                ...(comp.id === 'src.soap'
                    ? ([{
                          // Read only for SOAP. Settable through Headers as
                          // well - the arm adds its own only when the headers
                          // do not already carry one - but a SOAP call should
                          // not need that to be known.
                          key: 'soapAction',
                          label: 'SOAPAction',
                          kind: 'text',
                          placeholder: 'urn:GetCustomer',
                          description: 'Sent as the SOAPAction header, which SOAP 1.1 services usually require. Ignored if you set that header yourself above.',
                      }] as Field[])
                    : []),
                {
                    key: 'responsePath',
                    label: 'Records JSON pointer',
                    kind: 'text',
                    placeholder: '/data',
                    description: 'RFC 6901 JSON pointer to the array of row objects in the response. Leave empty if the response root IS the array.',
                },
                {
                    key: 'jsonPath',
                    label: 'Records JSONPath (legacy)',
                    kind: 'text',
                    placeholder: '$.data[*]',
                    description: 'JSONPath form for compatibility with older pipelines. Prefer the JSON pointer above.',
                },
            ],
        },
        {
            label: 'Pagination',
            fields: [
                {
                    key: 'paginationType',
                    label: 'Style',
                    kind: 'select',
                    defaultValue: 'none',
                    options: [
                        { label: 'None (single-shot fetch)', value: 'none' },
                        { label: 'Cursor (token in response body)', value: 'cursor' },
                        { label: 'Offset / limit', value: 'offset' },
                        { label: 'Page number', value: 'page' },
                        { label: 'RFC 5988 Link header (rel="next")', value: 'link' },
                        { label: 'Next-link in the response body (OData)', value: 'nextUrl' },
                    ],
                },
                ...(readsRestResponse
                    ? ([{
                          // The engine has always read this. Without it in the
                          // list above, `nextUrl` was unreachable, and src.odata
                          // and the SAP OData sources - which DEFAULT to it -
                          // could not be put back once Style had been touched.
                          key: 'nextUrlPath',
                          label: 'Next-link JSON pointer (next-link style)',
                          kind: 'text',
                          placeholder: '/@odata.nextLink',
                          description: 'RFC 6901 JSON pointer to the field holding the full URL of the next page. Blank uses /@odata.nextLink for OData sources, /d/__next for SAP OData v2, and /next otherwise.',
                          visibleWhen: [{ key: 'paginationType', equals: 'nextUrl' }],
                      }] as Field[])
                    : []),
                {
                    key: 'cursorNextPath',
                    label: 'Cursor JSON pointer (cursor style)',
                    kind: 'text',
                    placeholder: '/meta/next_cursor',
                },
                {
                    key: 'cursorParam',
                    label: 'Cursor query parameter (cursor style)',
                    kind: 'text',
                    placeholder: 'cursor',
                },
                {
                    key: 'offsetParam',
                    label: 'Offset query parameter (offset style)',
                    kind: 'text',
                    placeholder: 'offset',
                },
                {
                    key: 'pageSize',
                    label: 'Page size (offset style)',
                    kind: 'integer',
                    defaultValue: 100,
                },
                {
                    key: 'totalCountPath',
                    label: 'Total-count JSON pointer (offset style)',
                    kind: 'text',
                    placeholder: '/total_count',
                    description: 'Optional. JSON pointer to a total-row count in the response (e.g. /total_count for Redmine). When set, offset paging stops once offset + page size reaches the total, instead of relying on a short page.',
                },
                {
                    key: 'hasMorePath',
                    label: 'More-pages flag JSON pointer (offset and page styles)',
                    kind: 'text',
                    placeholder: '/data/pagination/hasMore',
                    description: 'Optional. JSON pointer to a true/false in each response saying whether another page exists. When set, paging goes on while it is true and stops when it is false, instead of stopping on an empty page (page style) or a short one (offset style, where the next offset then counts the rows returned). The node fails if it is missing or not true/false.',
                },
                {
                    key: 'pageParam',
                    label: 'Page query parameter (page style)',
                    kind: 'text',
                    placeholder: 'page',
                    description: 'The name of the query parameter the API reads the page number from, as it appears in its URL: page for ?page=2. Not a path in the response.',
                },
                {
                    key: 'startPage',
                    label: 'Start page (page style)',
                    kind: 'integer',
                    defaultValue: 1,
                },
                {
                    key: 'totalPagesPath',
                    label: 'Total-pages JSON pointer (page style)',
                    kind: 'text',
                    placeholder: '/pagination/total_pages',
                    description: "Optional. JSON pointer to the API's own page count in each response (e.g. /pagination/total_pages). When set, paging stops after that many pages instead of asking for one more and waiting for an empty page. The node fails if it is missing or not a whole number.",
                },
                {
                    key: 'maxPages',
                    label: 'Max pages (safety cap)',
                    kind: 'integer',
                    defaultValue: 100,
                    description: 'Fails the run if it is reached while pages remain, so a partial read never passes as the whole. To read only the first pages on purpose, use Read only the first N pages.',
                },
                {
                    key: 'pageLimit',
                    label: 'Read only the first N pages',
                    kind: 'integer',
                    description: 'Optional. Stops after this many pages and keeps what was read, even if the API has more. Blank reads every page.',
                },
                {
                    key: 'urlTemplate',
                    label: 'URL per upstream row',
                    kind: 'text',
                    placeholder: 'https://api.example.com/companies/{id}/officers',
                    description: 'Makes one request per row of the connected input, substituting {column} from that row. This is how a parent endpoint feeds a child one: /companies, then /companies/{id}/officers. The headers, the token and a JSON body take {column} too, so a key can differ from row to row. Leave blank for a single request to the URL above. A column name that does not exist fails the run rather than requesting an empty path.',
                },
                {
                    key: 'parentKeyColumn',
                    label: 'Carry upstream column',
                    kind: 'text',
                    placeholder: 'id',
                    description: 'Stamped onto every row the child returns, so the results can be joined back to the row that produced them. /companies/42/officers returns officers with nothing in them saying 42.',
                },
                {
                    key: 'maxRequests',
                    label: 'Max requests (safety cap)',
                    kind: 'integer',
                    defaultValue: 1000,
                    description: 'How many upstream rows may each fire a request. The run fails rather than making more, so a careless upstream cannot become a request storm.',
                },
                ...(carriesCursor
                    ? [
                {
                    key: 'incrementalField',
                    label: 'Incremental field',
                    kind: 'text' as const,
                    placeholder: 'updated_at',
                    description: 'A field of each returned record (or a /pointer/into/it) whose highest value becomes the mark for the next run. Put {incremental} in the URL, a query parameter, the body or a header and the saved mark is substituted there before the request goes out. Filtering after the fetch is not incremental for an API - you still pay for the whole dataset every run - so the cursor has to reach the request. Set the response path to the record array, not the response envelope, or there is nothing to read the mark off. Leave blank for no incremental state.',
                },
                {
                    key: 'incrementalInitial',
                    label: 'Incremental starting value',
                    kind: 'text' as const,
                    placeholder: '1970-01-01',
                    description: 'What {incremental} is on the very first run, before a mark has been saved. Blank is a real choice for an API that reads an empty cursor as "from the beginning". The mark is saved only when the whole pipeline succeeds, and only when it moved forward.',
                },
                      ]
                    : []),
                {
                    key: 'concurrency',
                    label: 'Requests in flight',
                    kind: 'integer',
                    defaultValue: 1,
                    description: 'How many upstream rows are requested at the same time. 1 keeps the output in upstream order. Above 1 the rows arrive as their requests finish, so the ORDER IS NOT THE UPSTREAM ORDER - use Carry upstream column to keep each result traceable, and do not rely on a downstream LIMIT returning the same rows twice.',
                },
                {
                    key: 'checkpoint',
                    label: 'Remember completed rows',
                    kind: 'bool',
                    defaultValue: false,
                    description: 'Each upstream row is recorded as its requests finish, so a rerun does not fetch it again - a fan-out that died at row 900,001 resumes without repeating the 900,000 that worked. Kept in the same place the AI steps keep theirs. Changing the URL, method, body or response path starts a fresh record, since those change the answer.',
                },
                {
                    key: 'onParentError',
                    label: 'When a row request fails',
                    kind: 'select',
                    defaultValue: 'fail',
                    options: [
                        { label: 'Stop the run', value: 'fail' },
                        { label: 'Skip that row and carry on', value: 'skip' },
                        { label: 'Send it to the reject output', value: 'reject' },
                    ],
                    description: 'One failure out of a million requests does not have to discard the 999,999 that worked. The reject output gives each failure a row with the carried key, the URL, the error and the time, so a run that half-failed leaves its failures somewhere you can query rather than only in a log.',
                },
                    { key: 'responseMetadata', label: 'Add response metadata', kind: 'bool', defaultValue: false, description: 'Stamp every row with where it came from: _http_url (the exact URL fetched, per page), _http_status, _fetched_at, _response_content_type, _response_etag, _response_last_modified, _response_sha256 and _page_number. Parsed rows alone cannot tell you whether something changed because the source changed or because the parser did - the response hash can.' },
                    { key: 'rawResponseDestination', label: 'Keep the original response at', kind: 'text', description: 'A path to write each response body to BEFORE parsing - local, or s3:// using the object-storage connection on this node, so a later question about the source can be answered from the bytes rather than argued about. Put {sha256} in the path and the file is named after its own content: a changed body becomes a new file and an unchanged one rewrites the same file. Naming it after the URL instead would be unsafe, because a URL is a name that can be rebound - the old body would silently be kept when the resource changed. {date} is also substituted. Leave blank to capture nothing.' },
            ],
        },
    ]);
}

/// DHIS2 imports do not fit the generic API-sink form: the method is always
/// POST, there is no batch-mode choice (chunking is mandatory), and the useful
/// knobs are DHIS2's own import options. It gets its own field set.
function synthDhis2Sink(comp: ComponentDef): ComponentManifest {
    const whenTracker = [{ key: 'importType', equals: 'tracker' }];
    return base(
        comp,
        [
            {
                label: 'Endpoint',
                fields: [
                    {
                        key: 'url',
                        label: 'Import URL',
                        kind: 'text',
                        required: true,
                        placeholder: 'https://play.dhis2.org/api/dataValueSets',
                        description:
                            'Full endpoint. Aggregate: {host}/api/dataValueSets. Tracker: {host}/api/tracker.',
                    },
                    {
                        key: 'importType',
                        label: 'Import type',
                        kind: 'select',
                        defaultValue: 'aggregate',
                        options: [
                            { label: 'Aggregate data values', value: 'aggregate' },
                            { label: 'Tracker', value: 'tracker' },
                        ],
                        description:
                            'Picks both the payload wrapper and the response parser. The two endpoints share no response keys.',
                    },
                    {
                        key: 'trackerResource',
                        label: 'Tracker resource',
                        kind: 'select',
                        defaultValue: 'events',
                        options: [
                            { label: 'Events', value: 'events' },
                            { label: 'Tracked entities', value: 'trackedEntities' },
                            { label: 'Enrollments', value: 'enrollments' },
                            { label: 'Relationships', value: 'relationships' },
                        ],
                        description:
                            'The collection key rows are wrapped in. DHIS2 rejects a bare array, and a wrong key imports nothing.',
                        visibleWhen: whenTracker,
                    },
                ],
            },
            {
                label: 'Import options',
                fields: [
                    {
                        key: 'importStrategy',
                        label: 'Import strategy',
                        kind: 'select',
                        defaultValue: 'CREATE_AND_UPDATE',
                        options: [
                            { label: 'Create and update (upsert)', value: 'CREATE_AND_UPDATE' },
                            { label: 'Create only', value: 'CREATE' },
                            { label: 'Update only', value: 'UPDATE' },
                            { label: 'Delete', value: 'DELETE' },
                        ],
                        description:
                            'DHIS2 has no separate upsert flag: CREATE_AND_UPDATE is the upsert. Always sent explicitly, because the published docs and the DHIS2 source disagree about the default.',
                    },
                    {
                        key: 'chunkSize',
                        label: 'Rows per request',
                        kind: 'integer',
                        defaultValue: 1000,
                        description:
                            'Rows are split across requests so one import is not a single enormous POST.',
                    },
                    {
                        key: 'dryRun',
                        label: 'Dry run',
                        kind: 'bool',
                        defaultValue: false,
                        description:
                            'Validate and report without committing (dryRun for aggregate, importMode=VALIDATE for tracker).',
                    },
                    {
                        key: 'atomicMode',
                        label: 'Atomic mode',
                        kind: 'select',
                        defaultValue: 'ALL',
                        options: [
                            { label: 'ALL - roll back the whole request on any error', value: 'ALL' },
                            { label: 'OBJECT - commit what is valid', value: 'OBJECT' },
                        ],
                        description:
                            'Under OBJECT a rejected import may still have committed part of the data, so re-running can double-write.',
                        visibleWhen: whenTracker,
                    },
                    {
                        key: 'failOnConflict',
                        label: 'Fail the run on import conflicts',
                        kind: 'bool',
                        defaultValue: true,
                        description:
                            'DHIS2 answers HTTP 200 even when it rejects every record. Leave this on unless something downstream reconciles what was ignored.',
                    },
                ],
            },
            {
                label: 'Authentication',
                fields: [
                    {
                        key: 'authType',
                        label: 'Auth type',
                        kind: 'select',
                        defaultValue: 'apikey',
                        options: [
                            { label: 'Personal access token / API key', value: 'apikey' },
                            { label: 'Basic (user:password)', value: 'basic' },
                            { label: 'Bearer token', value: 'bearer' },
                            { label: 'None', value: 'none' },
                        ],
                    },
                    {
                        key: 'authHeader',
                        label: 'API key header',
                        kind: 'text',
                        defaultValue: 'Authorization',
                        description:
                            'For a DHIS2 personal access token keep this as Authorization; the token is sent verbatim, so the value must read "ApiToken d2pat_...".',
                        visibleWhen: [{ key: 'authType', equals: 'apikey' }],
                    },
                    {
                        key: 'authToken',
                        label: 'Token / credentials',
                        kind: 'text',
                        secret: true,
                        placeholder: '${ENV:DHIS2_AUTH}',
                        description:
                            'API key: "ApiToken d2pat_...". Basic: user:password, encoded for you. Use ${ENV:...} so no secret lands in the pipeline JSON.',
                    },
                ],
            },
        ],
    );
}

function synthApiSink(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'snk.dhis2') return synthDhis2Sink(comp);
    return base(
        comp,
        [
            {
                label: 'Request',
                fields: [
                    { key: 'url', label: 'URL', kind: 'text', required: true },
                    {
                        key: 'method',
                        label: 'Method',
                        kind: 'select',
                        defaultValue: 'POST',
                        options: [
                            { label: 'POST', value: 'POST' },
                            { label: 'PUT', value: 'PUT' },
                            { label: 'PATCH', value: 'PATCH' },
                        ],
                    },
                    { key: 'headers', label: 'Headers', kind: 'key-value' },
                    {
                        key: 'batchMode',
                        label: 'Batch mode',
                        kind: 'select',
                        defaultValue: 'one',
                        options: [
                            { label: 'One request per row', value: 'one' },
                            { label: 'Batch into array', value: 'array' },
                        ],
                    },
                    {
                        key: 'bodyType',
                        label: 'Body type',
                        kind: 'select',
                        defaultValue: 'json',
                        options: [
                            { label: 'JSON', value: 'json' },
                            { label: 'Plain text / raw', value: 'text' },
                        ],
                        description:
                            'JSON sends each row (or the batch) as JSON. Plain text renders each row through the template below and sends the rows newline-joined as one request (e.g. InfluxDB Line Protocol for QuestDB).',
                    },
                    // The executor has always honoured this and no form offered
                    // it, so an API needing a named wrapper could only be fed by
                    // hand-editing the pipeline. Not snk.graphql, which shares
                    // this form but hardcodes its wrapper to `variables`.
                    ...(comp.id === 'snk.rest' || comp.id === 'snk.webhook'
                        ? ([{
                              key: 'bodyWrap',
                              label: 'Wrap the batch in a key',
                              kind: 'text',
                              placeholder: 'records',
                              description: 'Sends {"records": [ ...rows ]} instead of a bare array. Blank sends the array on its own. Only applies when batching.',
                              visibleWhen: [{ key: 'batchMode', equals: 'array' }],
                          }] as Field[])
                        : []),
                    {
                        key: 'bodyTemplate',
                        label: 'Body template',
                        kind: 'expression',
                        rows: 4,
                        placeholder:
                            'weather,location=${location} temperature=${temperature} ${timestamp}',
                        description:
                            'Used when Body type is Plain text. Each row becomes one line; ${column} placeholders are filled from that row. Set a Content-Type header (default text/plain) if the endpoint needs one.',
                    },
                ],
            },
            {
                label: 'Auth',
                fields: [
                    {
                        key: 'authType',
                        label: 'Auth type',
                        kind: 'select',
                        defaultValue: 'none',
                        options: [
                            { label: 'None', value: 'none' },
                            { label: 'Bearer', value: 'bearer' },
                            { label: 'API key', value: 'apikey' },
                        ],
                    },
                    { key: 'authToken', label: 'Token', kind: 'text', placeholder: '••••••••' },
                    { key: 'authHeader', label: 'API key header', kind: 'text', placeholder: 'X-API-Key', description: 'Header name for API key auth (e.g. X-API-Key or X-Redmine-API-Key). Used only when Auth type is API key; leave blank to default to X-API-Key.' },
                ],
            },
        ],
        'upstream',
    );
}

function synthNoSqlSource(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'src.cassandra' || comp.id === 'src.scylla') {
        const vendor = comp.id === 'src.cassandra' ? 'Cassandra' : 'ScyllaDB';
        return base(comp, [
            {
                label: `${vendor} cluster`,
                fields: [
                    { key: 'contactPoints', label: 'Contact points', kind: 'text', required: true, placeholder: '127.0.0.1:9042,host2:9042' },
                    { key: 'user', label: 'User (optional)', kind: 'text' },
                    { key: 'password', label: 'Password (optional)', kind: 'text', placeholder: '••••••••' },
                    { key: 'keyspace', label: 'Keyspace', kind: 'text', placeholder: 'my_keyspace' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    { key: 'tableName', label: 'Table (for SELECT *)', kind: 'text', placeholder: 'users' },
                    { key: 'query', label: 'Or custom CQL', kind: 'expression', rows: 4, placeholder: 'SELECT * FROM ks.tbl WHERE ...' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.mongodb.cdc') {
        return base(comp, [
            {
                label: 'MongoDB connection',
                fields: [
                    { key: 'uri', label: 'Connection URI', kind: 'text', required: true, placeholder: 'mongodb://user:pass@host:27017/?replicaSet=rs0', secret: true, description: 'A replica set or a sharded cluster: a standalone server has no change streams.' },
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'collection', label: 'Collection', kind: 'text', required: true },
                ],
            },
            {
                label: 'Change feed',
                fields: [
                    {
                        key: 'fullDocument',
                        label: 'For an update',
                        kind: 'select',
                        defaultValue: 'updateLookup',
                        options: [
                            { label: 'Look up the whole document', value: 'updateLookup' },
                            { label: 'Only what changed', value: 'none' },
                        ],
                        description: 'Each change arrives as one row: _op, _token, _ts, _id, then document, updated and removed as JSON. The whole document is the one in the collection when the change is read.',
                    },
                    { key: 'maxEvents', label: 'Changes per run', kind: 'integer', defaultValue: 100000, description: 'The rest arrive on the next run.' },
                    { key: 'waitMs', label: 'Wait for changes (ms)', kind: 'integer', defaultValue: 1000, description: 'How long a read waits for a change before the run calls it done, up to 60000.' },
                ],
            },
        ]);
    }
    if (comp.id === 'src.mongodb') {
        return base(comp, [
            {
                label: 'MongoDB connection',
                fields: [
                    { key: 'uri', label: 'Connection URI', kind: 'text', required: true, placeholder: 'mongodb://user:pass@host:27017', secret: true },
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'collection', label: 'Collection', kind: 'text', required: true },
                ],
            },
            {
                label: 'Query',
                fields: [
                    {
                        key: 'filter',
                        label: 'Filter (JSON / extended JSON)',
                        kind: 'textarea',
                        rows: 4,
                        placeholder: '{"status": "active"}',
                        description: 'BSON document expressed as JSON. Empty = match all.',
                    },
                    {
                        key: 'projection',
                        label: 'Projection (JSON)',
                        kind: 'textarea',
                        rows: 2,
                        placeholder: '{"name": 1, "_id": 0}',
                    },
                    { key: 'limit', label: 'Limit (optional)', kind: 'integer' },
                    {
                        key: 'pipeline',
                        label: 'Aggregation pipeline (JSON)',
                        kind: 'expression',
                        rows: 8,
                        placeholder: '[{"$match": {"status": "active"}}, {"$lookup": {...}}, {"$group": {...}}]',
                        description: 'A MongoDB aggregation pipeline as a JSON array of stages. When set, it runs aggregate() (enabling $lookup cross-collection joins, $group, $project, ...) and the Filter / Projection / Limit above are ignored.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.elastic' || comp.id === 'src.opensearch') {
        const vendor = comp.id === 'src.elastic' ? 'Elasticsearch' : 'OpenSearch';
        return base(comp, [
            {
                label: `${vendor} cluster`,
                fields: [
                    { key: 'endpoint', label: 'Cluster endpoint', kind: 'text', required: true, placeholder: 'https://my-cluster.es.cloud.es.io' },
                    { key: 'index', label: 'Index (or pattern)', kind: 'text', required: true, placeholder: 'docs' },
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    {
                        key: 'query',
                        label: 'Query DSL (raw JSON)',
                        kind: 'textarea',
                        rows: 4,
                        placeholder: '{"match": {"status": "active"}}',
                        description: 'Body of the `query` field in the _search request. Empty = {"match_all": {}}.',
                    },
                    { key: 'size', label: 'Page size', kind: 'integer', defaultValue: 1000 },
                    { key: 'maxPages', label: 'Max pages (safety cap)', kind: 'integer', defaultValue: 100 },
                ],
            },
            {
                label: 'Paging',
                fields: [
                    // The arm has read these since search_after was added and
                    // neither had a field, so every run used from/size - which
                    // both engines refuse past index.max_result_window, 10,000
                    // documents by default. Reading a larger index from the
                    // editor was not possible.
                    {
                        key: 'paginationMode',
                        label: 'Paging mode',
                        kind: 'select',
                        defaultValue: 'from_size',
                        options: [
                            { label: 'from / size', value: 'from_size' },
                            { label: 'search_after (deep paging)', value: 'search_after' },
                        ],
                        description: `from / size is simplest but ${vendor} rejects it past index.max_result_window (10,000 documents by default). search_after pages without that ceiling.`,
                    },
                    {
                        key: 'sort',
                        label: 'Sort (raw JSON array)',
                        kind: 'textarea',
                        rows: 2,
                        placeholder: '[{"@timestamp": "asc"}]',
                        description: 'The sort that makes paging stable. Left blank it uses _shard_doc, the built-in shard-stable doc id, which needs no field of your own.',
                        visibleWhen: [{ key: 'paginationMode', equals: 'search_after' }],
                    },
                ],
            },
        ]);
    }
    return base(comp, [
        {
            label: 'Connection',
            fields: [
                { key: 'connectionString', label: 'Connection string', kind: 'text', required: true,
                  placeholder: 'mongodb://localhost:27017' },
                { key: 'database', label: 'Database', kind: 'text', required: true },
                { key: 'collection', label: 'Collection / Index', kind: 'text', required: true },
            ],
        },
        {
            label: 'Query',
            fields: [
                {
                    key: 'queryMode',
                    label: 'Query mode',
                    kind: 'select',
                    defaultValue: 'all',
                    options: [
                        { label: 'All documents', value: 'all' },
                        { label: 'Filter query', value: 'filter' },
                        { label: 'Aggregation pipeline', value: 'aggregation' },
                    ],
                },
                { key: 'filter', label: 'Filter (JSON)', kind: 'textarea', rows: 4, placeholder: '{"status": "active"}' },
                { key: 'projection', label: 'Projection (JSON)', kind: 'textarea', rows: 3 },
                { key: 'limit', label: 'Limit', kind: 'integer' },
            ],
        },
    ]);
}

function synthNoSqlSink(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'snk.cassandra' || comp.id === 'snk.scylla') {
        const vendor = comp.id === 'snk.cassandra' ? 'Cassandra' : 'ScyllaDB';
        return base(comp, [
            {
                label: `${vendor} cluster`,
                fields: [
                    { key: 'contactPoints', label: 'Contact points', kind: 'text', required: true, placeholder: '127.0.0.1:9042,host2:9042' },
                    { key: 'user', label: 'User (optional)', kind: 'text' },
                    { key: 'password', label: 'Password (optional)', kind: 'text', placeholder: '••••••••' },
                    { key: 'keyspace', label: 'Keyspace', kind: 'text', required: true },
                    { key: 'tableName', label: 'Table', kind: 'text', required: true },
                    { key: 'batchSize', label: 'Batch size (descriptive - CQL does single-row INSERTs)', kind: 'integer', defaultValue: 1000 },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.mongodb') {
        return base(comp, [
            {
                label: 'MongoDB connection',
                fields: [
                    { key: 'uri', label: 'Connection URI', kind: 'text', required: true, placeholder: 'mongodb://user:pass@host:27017', secret: true },
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'collection', label: 'Collection', kind: 'text', required: true },
                ],
            },
            {
                label: 'Write',
                fields: [
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'insert',
                        options: [
                            { label: 'Insert (insert_many)', value: 'insert' },
                            { label: 'Replace collection (drop + insert)', value: 'replace' },
                            { label: 'Upsert (replace_one on key)', value: 'upsert' },
                        ],
                    },
                    {
                        key: 'conflictColumns',
                        label: 'Upsert key fields',
                        kind: 'columns',
                        description: 'Upsert mode: document fields that form the match filter for replace_one(upsert=true). Required when Write mode is Upsert.',
                    },
                    {
                        key: 'deleteColumn',
                        label: 'Delete flag field (optional)',
                        kind: 'text',
                        placeholder: '_change_type',
                        description: 'Upsert only: documents whose value in this field equals the Delete value are delete_one\'d by key instead of upserted.',
                    },
                    {
                        key: 'deleteValue',
                        label: 'Delete flag value',
                        kind: 'text',
                        defaultValue: 'delete',
                        description: 'The value that marks a document for deletion. The default, "delete", also takes "deleted", the tag xf.cdc.diff gives a removed row; a value set here matches only itself.',
                    },
                    {
                        key: 'batchSize',
                        label: 'Batch size',
                        kind: 'integer',
                        defaultValue: 1000,
                        description: 'Docs per insert_many call (insert / replace mode).',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.elastic' || comp.id === 'snk.opensearch') {
        const vendor = comp.id === 'snk.elastic' ? 'Elasticsearch' : 'OpenSearch';
        return base(
            comp,
            [
                {
                    label: `${vendor} cluster`,
                    fields: [
                        { key: 'endpoint', label: 'Cluster endpoint', kind: 'text', required: true, placeholder: 'https://my-cluster.es.cloud.es.io' },
                        { key: 'index', label: 'Index', kind: 'text', required: true, placeholder: 'docs' },
                        { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                    ],
                },
                {
                    label: 'Body shape',
                    fields: [
                        {
                            key: 'shapeHint',
                            label: 'Row shape',
                            kind: 'note',
                            description: `Each upstream row is sent as a doc, preceded by a {"index":{"_index":"<index>"}} action line. Content-Type is application/x-ndjson.`,
                        },
                    ],
                },
            ],
            'upstream',
        );
    }
    return base(
        comp,
        [
            {
                label: 'Connection',
                fields: [
                    { key: 'connectionString', label: 'Connection string', kind: 'text', required: true },
                    { key: 'database', label: 'Database', kind: 'text', required: true },
                    { key: 'collection', label: 'Collection / Index', kind: 'text', required: true },
                ],
            },
            {
                label: 'Write',
                fields: [
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'insert',
                        options: [
                            { label: 'Insert', value: 'insert' },
                            { label: 'Upsert', value: 'upsert' },
                            { label: 'Replace', value: 'replace' },
                            { label: 'Delete', value: 'delete' },
                        ],
                    },
                    { key: 'idColumn', label: 'ID column', kind: 'column' },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 1000 },
                ],
            },
        ],
        'upstream',
    );
}

function synthMiscSource(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'src.sql') {
        // build_custom_sql with no input: the rows are what the query returns.
        return base(comp, [
            {
                label: 'Query',
                fields: [
                    {
                        key: 'sql',
                        label: 'SQL query',
                        kind: 'expression',
                        rows: 10,
                        required: true,
                        placeholder: "SELECT * FROM read_csv('data/*.csv')",
                        description:
                            'The rows this query returns: read_csv, read_json, read_xlsx, read_text, or a reader from an extension loaded below. A query, not statements; to run statements as written, use Inline SQL in Pure SQL mode.',
                    },
                    loadExtensionsField(),
                ],
            },
        ]);
    }
    if (id === 'src.ftp') {
        return base(comp, [
            {
                label: 'Connection',
                fields: [
                    { key: 'protocol', label: 'Protocol', kind: 'select', defaultValue: 'sftp',
                      options: [{label:'SFTP',value:'sftp'},{label:'FTP',value:'ftp'},{label:'FTPS',value:'ftps'}] },
                    { key: 'host', label: 'Host', kind: 'text', required: true },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 22,
                      description: 'SFTP: 22. FTP / FTPS: usually 21.' },
                    { key: 'user', label: 'Username', kind: 'text' },
                    { key: 'password', label: 'Password', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'SFTP key auth (optional)',
                fields: [
                    { key: 'privateKeyPath', label: 'Private key file', kind: 'file-path',
                      description: 'OpenSSH private key for SFTP key-based auth (instead of a password).' },
                    // The arm takes either a pasted PEM or a key file and only
                    // the file had a field here, while snk.ftp offered only the
                    // paste. Both sides now offer both.
                    { key: 'privateKey', label: 'Private key (PEM)', kind: 'text',
                      placeholder: '-----BEGIN OPENSSH PRIVATE KEY-----',
                      description: 'Paste the key instead of naming a file. Takes precedence over the file above.' },
                    { key: 'keyPassphrase', label: 'Key passphrase', kind: 'text', placeholder: '••••••••' },
                    { key: 'hostFingerprint', label: 'Host fingerprint', kind: 'text',
                      placeholder: 'SHA256:...',
                      description: 'Optional SFTP host-key pin. If set, the connection is refused unless the server key matches this SHA256 fingerprint. Leave empty and the first key seen for the host is recorded in <workspace>/.duckle/known_hosts, and a later connection offering a DIFFERENT key is refused - so a key change is noticed rather than accepted silently.' },
                ],
            },
            {
                label: 'Files',
                fields: [
                    { key: 'directory', label: 'Remote directory', kind: 'text', required: true,
                      defaultValue: '.', placeholder: '/incoming' },
                    { key: 'pattern', label: 'Filename pattern', kind: 'text', placeholder: '*.csv' },
                    { key: 'maxFiles', label: 'Max files', kind: 'integer', defaultValue: 100 },
                ],
            },
        ]);
    }
    if (id === 'src.http') {
        return synthApiSource(comp);
    }
    if (id === 'src.email') {
        // The engine reads user / mailbox / maxMessages (plan/mod.rs, the
        // src.email arm). This offered `username`, `folder` and a `filter` that
        // nothing reads, so the node refused with "user required" and there was
        // no field to answer it with.
        return base(comp, [
            {
                label: 'IMAP',
                fields: [
                    { key: 'host', label: 'IMAP host', kind: 'text', required: true, placeholder: 'imap.fastmail.com' },
                    { key: 'port', label: 'Port', kind: 'integer', defaultValue: 993, description: 'Defaults to 993 (IMAPS).' },
                    { key: 'user', label: 'Username', kind: 'text', required: true },
                    {
                        key: 'authType',
                        label: 'Sign in with',
                        kind: 'select',
                        defaultValue: 'password',
                        options: [
                            { label: 'Password', value: 'password' },
                            { label: 'OAuth2 (Gmail, Microsoft 365)', value: 'oauth2' },
                        ],
                    },
                    { key: 'password', label: 'Password', kind: 'text', required: true, placeholder: '••••••••', visibleWhen: [{ key: 'authType', equals: 'password' }] },
                    {
                        key: 'oauthProvider',
                        label: 'Provider',
                        kind: 'select',
                        defaultValue: 'google',
                        options: [
                            { label: 'Google', value: 'google' },
                            { label: 'Microsoft 365', value: 'microsoft' },
                            { label: 'Other', value: 'other' },
                        ],
                        visibleWhen: [{ key: 'authType', equals: 'oauth2' }],
                    },
                    {
                        key: 'tenantId',
                        label: 'Tenant',
                        kind: 'text',
                        placeholder: 'contoso.onmicrosoft.com',
                        description: 'Needed when an app signs in (no refresh token). Leave empty for a person.',
                        visibleWhen: [{ key: 'authType', equals: 'oauth2' }, { key: 'oauthProvider', equals: 'microsoft' }],
                    },
                    { key: 'clientId', label: 'Client id', kind: 'text', required: true, visibleWhen: [{ key: 'authType', equals: 'oauth2' }] },
                    { key: 'clientSecret', label: 'Client secret', kind: 'text', secret: true, placeholder: '••••••••', visibleWhen: [{ key: 'authType', equals: 'oauth2' }] },
                    {
                        key: 'refreshToken',
                        label: 'Refresh token',
                        kind: 'text',
                        secret: true,
                        placeholder: '••••••••',
                        description: "Signs in as the person who granted it, and is traded for an access token each run. Without one, an app signs in to Microsoft 365 by its client secret.",
                        visibleWhen: [{ key: 'authType', equals: 'oauth2' }],
                    },
                    { key: 'tokenUrl', label: 'Token endpoint', kind: 'text', description: "Leave empty for the provider's own. Required for Other.", visibleWhen: [{ key: 'authType', equals: 'oauth2' }] },
                    { key: 'scope', label: 'Scope', kind: 'text', description: "Leave empty for the provider's IMAP scope.", visibleWhen: [{ key: 'authType', equals: 'oauth2' }] },
                    { key: 'mailbox', label: 'Mailbox', kind: 'text', defaultValue: 'INBOX' },
                    {
                        key: 'maxMessages',
                        label: 'Max messages',
                        kind: 'integer',
                        defaultValue: 50,
                        description: 'How many messages to read from the mailbox in one run.',
                    },
                ],
            },
        ]);
    }
    if (id === 'src.ldap') {
        return base(comp, [
            {
                label: 'Directory',
                fields: [
                    { key: 'url', label: 'Directory URL', kind: 'text', required: true, placeholder: 'ldaps://dc1.corp.example.com', description: 'ldap:// on port 389 unless the URL names one; ldaps:// over TLS, on 636.' },
                    { key: 'startTls', label: 'StartTLS', kind: 'bool', defaultValue: false, description: 'For ldap://: turn the connection to TLS before signing in.' },
                    { key: 'bindDn', label: 'Bind DN', kind: 'text', placeholder: 'cn=reader,dc=example,dc=org', description: 'Who to sign in as. Active Directory also takes reader@corp.example.com. Left empty with no password, the search runs anonymously.' },
                    { key: 'password', label: 'Password', kind: 'text', secret: true },
                ],
            },
            {
                label: 'Search',
                fields: [
                    { key: 'baseDn', label: 'Base DN', kind: 'text', required: true, placeholder: 'dc=example,dc=org', description: 'Where the search starts.' },
                    {
                        key: 'scope',
                        label: 'Scope',
                        kind: 'select',
                        defaultValue: 'sub',
                        options: [
                            { label: 'The base and everything below it', value: 'sub' },
                            { label: 'The entries one level below the base', value: 'one' },
                            { label: 'The base entry alone', value: 'base' },
                        ],
                    },
                    { key: 'filter', label: 'Filter', kind: 'text', defaultValue: '(objectClass=*)', placeholder: '(&(objectClass=user)(mail=*))' },
                    { key: 'attributes', label: 'Attributes', kind: 'textarea', placeholder: 'cn, mail, memberOf', description: 'One per line or separated by commas. Each becomes a column holding a list of its values. Left empty, every attribute is read into one JSON column. Values that are not text come as base64; objectGUID and objectSid come as Windows shows them.' },
                    { key: 'pageSize', label: 'Page size', kind: 'integer', defaultValue: 500, description: 'Entries the directory sends at a time. Active Directory sends at most 1000.' },
                ],
            },
        ]);
    }
    if (id === 'src.git') {
        // Every field here was wrong. The reader shells out to the system `git`
        // against a LOCAL CLONE (plan/mod.rs, the src.git arm: "repo required
        // (path to local clone)"), so it never fetches and needs no token - and
        // it reads revision / pathFilter / maxRows, not branch / path.
        return base(comp, [
            {
                label: 'Repository',
                fields: [
                    {
                        key: 'repo',
                        label: 'Local clone',
                        kind: 'file-path',
                        required: true,
                        description: 'Path to a repository already on this machine. The reader runs the system `git` inside it; it does not clone or fetch, so a remote URL will not work here.',
                    },
                    {
                        key: 'mode',
                        label: 'Read',
                        kind: 'select',
                        defaultValue: 'log',
                        options: [
                            { label: 'Commits (git log)', value: 'log' },
                            { label: 'Files at a revision (git ls-tree)', value: 'files' },
                        ],
                    },
                    { key: 'revision', label: 'Revision', kind: 'text', defaultValue: 'HEAD', placeholder: 'HEAD, a branch, a tag or a SHA' },
                    { key: 'pathFilter', label: 'Limit to path', kind: 'text', placeholder: 'src/' },
                    { key: 'maxRows', label: 'Max rows', kind: 'integer', defaultValue: 1000 },
                ],
            },
        ]);
    }
    return synthGeneric(comp);
}

// Transforms ------------------------------------------------------------

function synthFieldsTransform(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    const schemaSource: SchemaSource = id === 'xf.map' || id === 'xf.project' ? 'declared' : 'upstream';

    if (id === 'xf.cast') {
        return base(comp, [
            {
                label: 'Type conversion',
                fields: [
                    {
                        key: 'casts',
                        label: 'Columns to convert',
                        kind: 'casts',
                        required: true,
                        description: 'Convert one or more columns to a new type in a single node. Each row picks a column, a target type, and (for date/timestamp) an optional strptime parse format.',
                    },
                    {
                        key: 'onError',
                        label: 'Default on conversion error',
                        kind: 'select',
                        defaultValue: 'null',
                        description: 'Applied to any column above whose On error is left at Default.',
                        options: [
                            { label: 'Set to NULL', value: 'null' },
                            // "Reject row" was offered here and could not reject:
                            // the builder sends it to TRY_CAST exactly like null
                            // (builders.rs, "row-level rejection isn't wired for
                            // cast yet"), and xf.cast declares no reject output
                            // port for a row to go to. A pipeline saved with the
                            // old value still nulls, which is what it always did.
                            // Use a qa.* gate upstream to route bad rows.
                            { label: 'Fail pipeline', value: 'fail' },
                        ],
                    },
                ],
            },
        ], schemaSource);
    }
    if (id === 'xf.rename') {
        return base(comp, [
            { label: 'Rename', fields: [
                { key: 'mapping', label: 'Columns to rename', kind: 'rename-columns', description: 'Check a column and edit its name. Only checked columns are renamed.' },
                { key: 'mappingFile', label: 'Mapping file (optional)', kind: 'file-path', description: 'Bulk rename from a file of old -> new pairs: a JSON object {"old":"new"} or array of {from,to}, a CSV (old,new), or YAML (old: new). Ideal for renaming many columns from an externally generated map. Inline pairs above take precedence.' },
            ] },
        ], schemaSource);
    }
    if (id === 'xf.addcol' || id === 'xf.coalesce') {
        return base(comp, [
            {
                label: 'New column',
                fields: [
                    { key: 'name', label: 'Column name', kind: 'text', required: true },
                    {
                        key: 'type',
                        label: 'Type',
                        kind: 'select',
                        defaultValue: 'string',
                        options: [
                            { label: 'string', value: 'string' },
                            { label: 'int64', value: 'int64' },
                            { label: 'float64', value: 'float64' },
                            { label: 'bool', value: 'bool' },
                            { label: 'timestamp', value: 'timestamp' },
                        ],
                    },
                    { key: 'expression', label: 'Expression', kind: 'expression', rows: 3, required: true,
                      placeholder: id === 'xf.coalesce' ? "COALESCE(col_a, col_b, 'default')" : 'amount * 1.08' },
                ],
            },
        ], 'declared');
    }
    if (id === 'xf.dropcol') {
        return base(comp, [
            { label: 'Drop', fields: [{ key: 'columns', label: 'Columns to drop', kind: 'columns', required: true }] },
        ], schemaSource);
    }
    if (id === 'xf.reorder') {
        return base(comp, [
            { label: 'Reorder', fields: [{ key: 'columns', label: 'Columns in new order', kind: 'columns', required: true }] },
        ], schemaSource);
    }
    if (id === 'xf.uuid') {
        return base(comp, [
            { label: 'UUID', fields: [
                { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'row_id' },
            ] },
        ], 'upstream');
    }
    if (id === 'xf.surrogatekey') {
        return base(comp, [
            {
                label: 'Surrogate key',
                fields: [
                    { key: 'keyColumns', label: 'Business key columns', kind: 'columns', required: true, description: 'The natural/business key columns that identify a dimension member.' },
                    {
                        key: 'mode',
                        label: 'Key type',
                        kind: 'select',
                        defaultValue: 'hash',
                        options: [
                            { label: 'Hash (stable across runs)', value: 'hash' },
                            { label: 'Sequence (1..N integer)', value: 'sequence' },
                        ],
                        description: 'hash = md5 of the business key (same key -> same surrogate every run). sequence = row_number ordered by the key columns.',
                    },
                    { key: 'separator', label: 'Hash separator', kind: 'text', defaultValue: '||', description: 'Joins the key columns before hashing (hash mode only).' },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'surrogate_key' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.compare') {
        return base(comp, [
            {
                label: 'Compare columns',
                fields: [
                    { key: 'leftColumn', label: 'Left column', kind: 'column', required: true },
                    {
                        key: 'op',
                        label: 'Operator',
                        kind: 'select',
                        defaultValue: 'eq',
                        options: [
                            { label: '= (equal)', value: 'eq' },
                            { label: '!= (not equal)', value: 'neq' },
                            { label: '< (less than)', value: 'lt' },
                            { label: '<= (less or equal)', value: 'le' },
                            { label: '> (greater)', value: 'gt' },
                            { label: '>= (greater or equal)', value: 'ge' },
                        ],
                    },
                    { key: 'rightColumn', label: 'Right column', kind: 'column', required: true },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<left>_<op>_<right>' },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, schemaSource);
}

function synthRowTransform(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'xf.sort') {
        return base(comp, [
            {
                label: 'Sort',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    {
                        key: 'direction',
                        label: 'Direction',
                        kind: 'select',
                        defaultValue: 'asc',
                        options: [{label:'Ascending',value:'asc'},{label:'Descending',value:'desc'}],
                    },
                    { key: 'nullsLast', label: 'NULLs last', kind: 'bool', defaultValue: true },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.distinct') {
        return base(comp, [
            { label: 'Distinct', fields: [{ key: 'columns', label: 'Columns', kind: 'columns', description: 'Leave empty to dedupe on the whole row.' }] },
        ], 'upstream');
    }
    if (id === 'xf.rank.filter') {
        return base(comp, [
            {
                label: 'Top N per group',
                fields: [
                    { key: 'partitionBy', label: 'Group by (optional)', kind: 'columns', description: 'Leave empty for top N across the whole input.' },
                    { key: 'orderBy', label: 'Order by column', kind: 'column', required: true },
                    {
                        key: 'desc',
                        label: 'Direction',
                        kind: 'select',
                        defaultValue: 'true',
                        options: [
                            { label: 'Descending (top N largest)', value: 'true' },
                            { label: 'Ascending (top N smallest)', value: 'false' },
                        ],
                    },
                    { key: 'n', label: 'N (rows to keep per group)', kind: 'integer', defaultValue: 10 },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.fill_forward') {
        return base(comp, [
            {
                label: 'Forward fill',
                fields: [
                    { key: 'column', label: 'Column to fill', kind: 'column', required: true },
                    { key: 'orderBy', label: 'Order by column', kind: 'column', required: true, description: 'The window is ordered by this column (usually a timestamp).' },
                    { key: 'partitionBy', label: 'Group by (optional)', kind: 'columns', description: 'Fill independently within each group.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.fill_backward') {
        return base(comp, [
            {
                label: 'Backward fill',
                fields: [
                    { key: 'column', label: 'Column to fill', kind: 'column', required: true },
                    { key: 'orderBy', label: 'Order by column', kind: 'column', required: true, description: 'The window is ordered by this column (usually a timestamp). Nulls take the next non-null value at a later position in the order.' },
                    { key: 'partitionBy', label: 'Group by (optional)', kind: 'columns', description: 'Fill independently within each group.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.fill_constant') {
        return base(comp, [
            {
                label: 'Constant fill',
                fields: [
                    { key: 'column', label: 'Column to fill', kind: 'column', required: true },
                    {
                        key: 'value',
                        label: 'Fill value',
                        kind: 'text',
                        required: true,
                        placeholder: 'unknown',
                        description: 'Numbers (e.g. 0, -1.5) pass through unquoted; anything else is treated as a string. Booleans true / false also pass through.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.topn' || id === 'xf.sample' || id === 'xf.skip') {
        return base(comp, [
            {
                label: id === 'xf.sample' ? 'Sample' : 'Limit',
                fields: [
                    { key: 'count', label: id === 'xf.sample' ? 'Sample size' : 'Row count', kind: 'integer', defaultValue: 100 },
                    {
                        // Without an ordering, LIMIT/OFFSET take an arbitrary
                        // slice that can differ run to run. The engine has
                        // accepted this opt-in since that was found; the form
                        // did not offer it, so the fix was unreachable.
                        key: 'orderBy',
                        label: 'Order by (optional)',
                        kind: 'columns',
                        description:
                            'Makes the chosen rows the same on every run. Left empty, the rows kept or skipped are whichever ones happen to arrive first, which can change between runs even on identical input.',
                    },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthAggregateTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.cumulative') {
        return base(comp, [
            {
                label: 'Cumulative',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    {
                        key: 'function',
                        label: 'Function',
                        kind: 'select',
                        defaultValue: 'sum',
                        options: ['sum', 'avg', 'count', 'min', 'max'].map(f => ({ label: f.toUpperCase(), value: f })),
                    },
                    { key: 'orderBy', label: 'Order by', kind: 'column', required: true },
                    { key: 'partitionBy', label: 'Group by (optional)', kind: 'columns' },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_running_<function>' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.approx.quantile') {
        return base(comp, [
            {
                label: 'Approx quantile',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    {
                        key: 'quantile',
                        label: 'Quantile (0 - 1)',
                        kind: 'number',
                        defaultValue: 0.5,
                        description: '0.5 = median, 0.95 = p95, 0.99 = p99',
                    },
                    { key: 'groupBy', label: 'Group by (optional)', kind: 'columns' },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_q50' },
                ],
            },
        ], 'declared');
    }
    if (comp.id === 'xf.aggwin') {
        // Window aggregate: an aggregate over a window that keeps every row.
        return base(comp, [
            {
                label: 'Window aggregate',
                fields: [
                    {
                        key: 'function',
                        label: 'Function',
                        kind: 'select',
                        defaultValue: 'sum',
                        options: ['sum', 'avg', 'count', 'min', 'max'].map(f => ({
                            label: f.toUpperCase(),
                            value: f,
                        })),
                    },
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'partitionBy', label: 'Partition by', kind: 'columns' },
                    { key: 'orderBy', label: 'Order by', kind: 'columns' },
                    { key: 'outputName', label: 'Output column', kind: 'text', defaultValue: 'window_value' },
                ],
            },
        ], 'declared');
    }
    return base(comp, [
        { label: 'Grouping', fields: [{ key: 'groupKeys', label: 'Group by', kind: 'columns', required: true }] },
        { label: 'Aggregations', fields: [{ key: 'aggregations', label: 'Aggregations', kind: 'aggregations', required: true }] },
        { label: 'Filter', fields: [{ key: 'havingClause', label: 'HAVING clause', kind: 'expression', rows: 2, placeholder: 'sum_amount > 1000' }] },
    ], 'declared');
}

function synthJoinTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.join.spatial') {
        return base(comp, [
            {
                label: 'Spatial join',
                fields: [
                    { key: 'leftGeomColumn', label: 'Left geometry column', kind: 'text', required: true, placeholder: 'orders.point' },
                    { key: 'rightGeomColumn', label: 'Right geometry column', kind: 'text', required: true, placeholder: 'zones.polygon' },
                    {
                        key: 'relation',
                        label: 'Spatial relation',
                        kind: 'select',
                        defaultValue: 'intersects',
                        options: [
                            { label: 'Intersects (any overlap)', value: 'intersects' },
                            { label: 'Contains (left contains right)', value: 'contains' },
                            { label: 'Within (left within right)', value: 'within' },
                            { label: 'Touches', value: 'touches' },
                            { label: 'Crosses', value: 'crosses' },
                            { label: 'Overlaps', value: 'overlaps' },
                            { label: 'Equals', value: 'equals' },
                            // Covers / Covered by differ from Contains / Within
                            // only at the boundary: a geometry covers another
                            // that touches its edge, which Contains rejects.
                            { label: 'Covers (left covers right)', value: 'covers' },
                            { label: 'Covered by (left covered by right)', value: 'coveredby' },
                        ],
                    },
                    {
                        key: 'joinType',
                        label: 'Join type',
                        kind: 'select',
                        defaultValue: 'inner',
                        options: [
                            { label: 'INNER', value: 'inner' },
                            { label: 'LEFT', value: 'left' },
                        ],
                    },
                ],
            },
        ], 'declared');
    }
    if (comp.id === 'xf.join.nearest') {
        return base(comp, [
            {
                label: 'Nearest join',
                fields: [
                    { key: 'leftVector', label: 'Driving vector column', kind: 'text', required: true, placeholder: 'embedding', description: 'The embedding on each driving row: an array of numbers.' },
                    { key: 'rightVector', label: 'Lookup vector column', kind: 'text', required: true, placeholder: 'embedding', description: 'The embedding on each lookup row, compared against the driving one.' },
                    { key: 'dimension', label: 'Dimension', kind: 'integer', required: true, placeholder: '384', description: 'The length of every vector. Both columns are read as FLOAT[dimension], so a list of another length fails the run.' },
                    {
                        key: 'distanceMetric',
                        label: 'Closeness',
                        kind: 'select',
                        defaultValue: 'cosine',
                        options: [
                            { label: 'Cosine similarity (higher is closer)', value: 'cosine' },
                            { label: 'Inner product (higher is closer)', value: 'inner_product' },
                            { label: 'Euclidean distance (lower is closer)', value: 'l2' },
                        ],
                    },
                    { key: 'topK', label: 'Matches per row (k)', kind: 'integer', defaultValue: 1, description: 'How many of the closest lookup rows to pair with each driving row.' },
                    { key: 'approx', label: 'Approximate', kind: 'bool', defaultValue: false, description: 'Let DuckDB find the matches approximately, which is faster on large inputs and may miss the exact closest.' },
                    {
                        key: 'joinType',
                        label: 'Join type',
                        kind: 'select',
                        defaultValue: 'inner',
                        options: [
                            { label: 'INNER', value: 'inner' },
                            { label: 'LEFT (keep every driving row)', value: 'left' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Score column', kind: 'text', defaultValue: 'similarity_score', description: 'The closeness of each pair: the similarity, or for euclidean the distance. Columns both inputs share come out with a _1 suffix on the lookup side.' },
                    { key: 'nearestNote', label: 'Needs DuckDB 2.0', kind: 'note', description: 'NEAREST joins arrived in DuckDB 2.0; an older engine refuses the SQL.' },
                ],
            },
        ], 'declared');
    }
    // The consolidated 'xf.join' node (#153) drives its kind purely from the
    // joinType dropdown, so it defaults to INNER; the legacy per-type ids
    // (xf.join.left, xf.semi, ...) still seed the dropdown from their suffix.
    // #153 offered cross/semi/anti on the legacy ids on the reasoning that they
    // ARE those shapes. Measured, that is backwards. xf.semi and xf.anti go to
    // build_semi, which never mentions joinType; xf.join.cross goes to
    // build_cross_join, which takes no props at all. On those three the
    // dropdown is a no-op in all seven positions - their shape IS the
    // component - so the control is gone rather than left pretending.
    //
    // xf.lookup does read it, through build_join, whose match covers exactly
    // inner/left/right/full. cross/semi/anti fell to the default and silently
    // became LEFT, so they are gone from its list too.
    const FIXED_BY_COMPONENT = [
        'xf.semi', 'xf.semi.join', 'xf.anti', 'xf.anti.join', 'xf.join.cross',
    ];
    const showsJoinType = !FIXED_BY_COMPONENT.includes(comp.id);
    // Was `comp.id.split('.').pop()`, which handed xf.lookup a default of
    // 'lookup' - a value absent from its own options, so the box showed
    // something unselectable while the engine quietly used LEFT.
    const joinType = comp.id === 'xf.join' ? 'inner' : 'left';
    const joinTypeOptions =
        [
                  { label: 'INNER', value: 'inner' },
                  { label: 'LEFT', value: 'left' },
                  { label: 'RIGHT', value: 'right' },
                  { label: 'FULL OUTER', value: 'full' },
              ];
    return base(comp, [
        {
            label: 'Join keys',
            fields: [
                // leftKey/rightKey are optional: a join can be keyed entirely by
                // the multi-column table below (issue #152). The engine requires
                // at least one key from either source at run time.
                { key: 'leftKey', label: 'Left key', kind: 'text', required: false, placeholder: 'orders.customer_id' },
                { key: 'rightKey', label: 'Right key', kind: 'text', required: false, placeholder: 'customers.id' },
                { key: 'multipleKeys', label: 'Multi-column key (left/right pairs)', kind: 'key-value' },
            ],
        },
        ...(showsJoinType ? [{
            label: 'Join type',
            fields: [
                {
                    key: 'joinType',
                    label: 'Type',
                    kind: 'select',
                    defaultValue: joinType,
                    options: joinTypeOptions,
                },
                // `sendUnmatchedToReject` was here and nothing read it. Wiring
                // the reject port IS the switch - build_reject_sql is only
                // called when the port has a consumer, the same way src.csv and
                // xf.filter work. A second control that has to agree with the
                // wiring is how the two drift apart.
            ],
        }] as FormSection[] : []),
    ], 'declared');
}

function synthSetTransform(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Set operation',
            fields: [
                {
                    key: 'matchBy',
                    label: 'Column match',
                    kind: 'select',
                    defaultValue: 'name',
                    options: [
                        { label: 'By column name', value: 'name' },
                        { label: 'By position', value: 'position' },
                    ],
                },
            ],
        },
    ], 'upstream');
}

function synthWindowTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.sessionize') {
        return base(comp, [
            {
                label: 'Sessionize',
                fields: [
                    { key: 'partitionBy', label: 'Partition by', kind: 'columns', description: 'The entity the sessions belong to, e.g. the user id column(s). Leave empty to sessionize the whole input as one stream.' },
                    { key: 'orderBy', label: 'Order by (timestamp)', kind: 'column', required: true, description: 'The event timestamp / order column. Sessions are computed in this order within each partition.' },
                    { key: 'gap', label: 'Inactivity gap', kind: 'number', required: true, defaultValue: 30, description: 'A new session starts when the gap from the previous event exceeds this threshold.' },
                    {
                        key: 'gapUnit',
                        label: 'Gap unit',
                        kind: 'select',
                        defaultValue: 'minutes',
                        options: ['seconds', 'minutes', 'hours'].map(u => ({ label: u, value: u })),
                    },
                    { key: 'sessionColumn', label: 'Session id column', kind: 'text', placeholder: 'session_id' },
                    { key: 'emitSeq', label: 'Add session_seq (event index within session)', kind: 'bool', defaultValue: true },
                    { key: 'seqColumn', label: 'Session seq column', kind: 'text', placeholder: 'session_seq' },
                ],
            },
        ], 'declared');
    }
    const fn = comp.id.split('.').pop() ?? 'rownum';
    return base(comp, [
        {
            label: 'Window function',
            fields: [
                {
                    key: 'function',
                    label: 'Function',
                    kind: 'select',
                    defaultValue: fn,
                    options: [
                        { label: 'ROW_NUMBER', value: 'rownum' },
                        { label: 'RANK', value: 'rank' },
                        { label: 'DENSE_RANK', value: 'denserank' },
                        { label: 'LEAD', value: 'lead' },
                        { label: 'LAG', value: 'lag' },
                        { label: 'FIRST_VALUE', value: 'first' },
                        { label: 'LAST_VALUE', value: 'last' },
                        { label: 'NTILE', value: 'ntile' },
                    ],
                },
                { key: 'targetColumn', label: 'Target column (lead/lag/first/last)', kind: 'column' },
                { key: 'offset', label: 'Offset (lead/lag)', kind: 'integer', defaultValue: 1 },
                { key: 'ntileBuckets', label: 'Buckets (ntile)', kind: 'integer', defaultValue: 4 },
            ],
        },
        {
            label: 'Window',
            fields: [
                { key: 'partitionBy', label: 'Partition by', kind: 'columns' },
                { key: 'orderBy', label: 'Order by', kind: 'columns' },
            ],
        },
        { label: 'Output', fields: [{ key: 'outputName', label: 'Output column name', kind: 'text', required: true, placeholder: 'row_num' }] },
    ], 'declared');
}

function synthStringTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.text.match') {
        return base(comp, [
            {
                label: 'Text match',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'needle', label: 'Search term', kind: 'text', required: true, placeholder: 'foo' },
                    {
                        key: 'mode',
                        label: 'Mode',
                        kind: 'select',
                        defaultValue: 'contains',
                        options: [
                            { label: 'Contains substring', value: 'contains' },
                            { label: 'Starts with prefix', value: 'starts_with' },
                            { label: 'Ends with suffix', value: 'ends_with' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_<mode>' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.text.reverse') {
        return base(comp, [{ label: 'Reverse', fields: [
            { key: 'column', label: 'Column', kind: 'column', required: true },
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_reversed' },
        ] }], 'upstream');
    }
    if (comp.id === 'xf.text.replace') {
        return base(comp, [{ label: 'Literal replace', fields: [
            { key: 'column', label: 'Column', kind: 'column', required: true },
            { key: 'search', label: 'Search string', kind: 'text', required: true },
            { key: 'replacement', label: 'Replacement', kind: 'text' },
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: 'leave blank to overwrite' },
        ] }], 'upstream');
    }
    if (comp.id === 'xf.text.tocolumns') {
        return base(comp, [
            {
                label: 'Text to columns',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    {
                        key: 'delimiter',
                        label: 'Delimiter',
                        kind: 'text',
                        required: true,
                        placeholder: 'a space, or , or | or ;',
                        description: 'The text each value is split on. Multi-character delimiters work.',
                    },
                    {
                        key: 'outputColumns',
                        label: 'Output columns',
                        kind: 'text',
                        required: true,
                        placeholder: 'latitude, longitude',
                        description:
                            'Comma-separated names, in order: the 1st name takes the part before the first delimiter, the 2nd the next, and so on. A part that is not there arrives as NULL.',
                    },
                    {
                        key: 'dropSource',
                        label: 'Remove the original column',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Off by default, so the value you split is still there to check against.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.text.slug') {
        return base(comp, [{ label: 'URL slug', fields: [
            { key: 'column', label: 'Column', kind: 'column', required: true },
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_slug' },
        ] }], 'upstream');
    }
    if (comp.id === 'xf.text.strip_html') {
        return base(comp, [{ label: 'Strip HTML', fields: [
            { key: 'column', label: 'Column', kind: 'column', required: true },
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: 'leave blank to overwrite' },
        ] }], 'upstream');
    }
    if (comp.id === 'xf.text.repeat') {
        return base(comp, [{ label: 'Repeat', fields: [
            { key: 'column', label: 'Column', kind: 'column', required: true },
            { key: 'count', label: 'Times', kind: 'integer', defaultValue: 2 },
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_repeated' },
        ] }], 'upstream');
    }
    if (comp.id === 'xf.text.padding') {
        return base(comp, [
            {
                label: 'Pad string',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'length', label: 'Target length', kind: 'integer', required: true, defaultValue: 10 },
                    { key: 'fill', label: 'Fill character', kind: 'text', defaultValue: ' ', placeholder: '0' },
                    {
                        key: 'side',
                        label: 'Side',
                        kind: 'select',
                        defaultValue: 'left',
                        options: [
                            { label: 'Left (lpad - zero-pad numeric IDs)', value: 'left' },
                            { label: 'Right (rpad - fixed-width output)', value: 'right' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: 'leave blank to overwrite' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.text.base64') {
        return base(comp, [
            {
                label: 'Base64',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    {
                        key: 'mode',
                        label: 'Mode',
                        kind: 'select',
                        defaultValue: 'encode',
                        options: [
                            { label: 'Encode (text/bytes -> base64 text)', value: 'encode' },
                            { label: 'Decode (base64 text -> bytes-as-text)', value: 'decode' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_<mode>' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.text.similarity') {
        return base(comp, [
            {
                label: 'Text similarity',
                fields: [
                    { key: 'leftColumn', label: 'Left column', kind: 'column', required: true },
                    { key: 'rightColumn', label: 'Right column', kind: 'column', required: true },
                    {
                        key: 'algorithm',
                        label: 'Algorithm',
                        kind: 'select',
                        defaultValue: 'levenshtein',
                        options: [
                            { label: 'Levenshtein (edit distance, integer)', value: 'levenshtein' },
                            { label: 'Damerau-Levenshtein (adds transpositions)', value: 'damerau_levenshtein' },
                            { label: 'Jaccard (trigram set similarity, 0-1)', value: 'jaccard' },
                            { label: 'Jaro-Winkler (similarity, 0-1, prefix-weighted)', value: 'jaro_winkler' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<left>_<right>_score' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.regex.match') {
        return base(comp, [
            {
                label: 'Regex match',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'pattern', label: 'Pattern', kind: 'text', required: true, placeholder: '^[A-Z]+$' },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_matches' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.url.parse') {
        return base(comp, [
            {
                label: 'URL parse',
                fields: [
                    { key: 'column', label: 'URL column', kind: 'column', required: true },
                    {
                        key: 'kind',
                        label: 'Extract',
                        kind: 'select',
                        defaultValue: 'host',
                        options: [
                            { label: 'Scheme (http, https, ...)', value: 'scheme' },
                            { label: 'Host', value: 'host' },
                            { label: 'Port', value: 'port' },
                            { label: 'Path', value: 'path' },
                            { label: 'Query string', value: 'query' },
                            { label: 'Fragment (#...)', value: 'fragment' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_<kind>' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.regex.extract') {
        return base(comp, [
            {
                label: 'Regex extract',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'pattern', label: 'Pattern', kind: 'text', required: true, placeholder: '([0-9]+)' },
                    {
                        key: 'groupIndex',
                        label: 'Group',
                        kind: 'number',
                        defaultValue: 0,
                        description: '0 = whole match, 1 = first capture group, 2 = second, ...',
                    },
                    {
                        key: 'groupNames',
                        label: 'Group names (optional)',
                        kind: 'text',
                        placeholder: 'id, type',
                        description: 'Comma-separated names for the capture groups. When set, the output is a STRUCT with these named fields (1st name = 1st group) and Group above is ignored.',
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: 'leave blank to overwrite' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.ip.parse') {
        return base(comp, [
            {
                label: 'IP Parse',
                fields: [
                    { key: 'column', label: 'IP / CIDR column', kind: 'column', required: true },
                    {
                        key: 'kind',
                        label: 'Extract',
                        kind: 'select',
                        defaultValue: 'host',
                        options: [
                            { label: 'Host (address without mask)', value: 'host' },
                            { label: 'Family (4 or 6)', value: 'family' },
                            { label: 'Broadcast address', value: 'broadcast' },
                            { label: 'Netmask', value: 'netmask' },
                            // Hostmask was offered and could not run: DuckDB's
                            // inet extension has no hostmask function, and it
                            // is the one kind here with no clean derivation -
                            // the bitwise complement of the netmask, across a
                            // dotted quad and a v6 hex group both.
                            { label: 'Mask length (bits)', value: 'masklen' },
                            { label: 'Network (address & netmask)', value: 'network' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_<kind>' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.hash') {
        return base(comp, [
            {
                label: 'Hash',
                fields: [
                    { key: 'column', label: 'Column to hash', kind: 'column', required: true },
                    {
                        key: 'algorithm',
                        label: 'Algorithm',
                        kind: 'select',
                        defaultValue: 'md5',
                        options: [
                            { label: 'MD5 (hex string)', value: 'md5' },
                            { label: 'SHA-1 (hex string)', value: 'sha1' },
                            { label: 'SHA-256 (hex string)', value: 'sha256' },
                            { label: 'DuckDB hash() (int64, fast non-cryptographic)', value: 'hash' },
                        ],
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_hash' },
                ],
            },
        ], 'upstream');
    }
    return base(comp, [
        {
            label: 'String operation',
            fields: [
                { key: 'column', label: 'Column', kind: 'column', required: true },
                { key: 'pattern', label: 'Pattern / args', kind: 'text' },
                { key: 'replacement', label: 'Replacement', kind: 'text' },
                { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: 'leave blank to overwrite' },
            ],
        },
    ], 'upstream');
}

const TIME_UNITS = ['year', 'quarter', 'month', 'week', 'day', 'hour', 'minute', 'second', 'dayofweek', 'isodow', 'dayofyear', 'epoch'];
// The four that are parts of a date but not amounts of time. date_part and
// date_trunc take them happily (checked against the pinned 1.5.4), so Extract,
// Truncate and Diff keep all twelve. ADD cannot: it builds `INTERVAL 1 <unit>`,
// and interval_unit maps anything it does not recognise to DAY - so "add 1
// epoch" silently added a DAY rather than a second, wrong by 86,400x, and
// dayofweek / isodow / dayofyear were meaningless as amounts and became a day
// too. The SQL was always valid, which is why nothing caught it.
const NOT_INTERVAL_UNITS = ['dayofweek', 'isodow', 'dayofyear', 'epoch'];
const unitField = (label: string, addable = false): Field => ({
    key: 'unit',
    label,
    kind: 'select',
    defaultValue: 'day',
    options: TIME_UNITS.filter(u => !addable || !NOT_INTERVAL_UNITS.includes(u)).map(u => ({
        label: u,
        value: u,
    })),
});
const outColField = (placeholder = 'leave blank to replace the column'): Field => ({
    key: 'outputColumn',
    label: 'Output column',
    kind: 'text',
    placeholder,
});

function synthDateTimeTransform(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    const col: Field = { key: 'column', label: 'Date column', kind: 'column', required: true };
    if (id === 'xf.dt.parse') {
        return base(comp, [{ label: 'Parse date', fields: [
            col,
            { key: 'format', label: 'Format pattern', kind: 'text', defaultValue: '%Y-%m-%d', placeholder: '%Y-%m-%d %H:%M:%S' },
            outColField(),
        ] }], 'upstream');
    }
    if (id === 'xf.dt.format') {
        return base(comp, [{ label: 'Format date', fields: [
            col,
            { key: 'format', label: 'Format pattern', kind: 'text', defaultValue: '%Y-%m-%d', placeholder: '%Y-%m-%d' },
            outColField(),
        ] }], 'upstream');
    }
    if (id === 'xf.dt.extract') {
        return base(comp, [{ label: 'Extract part', fields: [col, unitField('Part'), outColField()] }], 'upstream');
    }
    if (id === 'xf.dt.trunc') {
        return base(comp, [{ label: 'Truncate', fields: [col, unitField('Truncate to'), outColField()] }], 'upstream');
    }
    if (id === 'xf.dt.now') {
        return base(comp, [{ label: 'Current timestamp', fields: [
            { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'loaded_at' },
        ] }], 'upstream');
    }
    if (id === 'xf.dt.epoch') {
        return base(comp, [{ label: 'Epoch convert', fields: [
            col,
            {
                key: 'mode',
                label: 'Direction',
                kind: 'select',
                defaultValue: 'to',
                options: [
                    { label: 'Timestamp -> epoch seconds', value: 'to' },
                    { label: 'Epoch seconds -> timestamp', value: 'from' },
                ],
            },
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_epoch / <column>_timestamp' },
        ] }], 'upstream');
    }
    if (id === 'xf.dt.bin') {
        return base(comp, [{ label: 'Time bin', fields: [
            col,
            { key: 'count', label: 'Bucket size', kind: 'integer', defaultValue: 5 },
            {
                key: 'unit',
                label: 'Unit',
                kind: 'select',
                defaultValue: 'minute',
                options: ['second', 'minute', 'hour', 'day'].map(u => ({ label: u, value: u })),
            },
            outColField(),
        ] }], 'upstream');
    }
    if (id === 'xf.dt.tz') {
        return base(comp, [{ label: 'Timezone convert', fields: [
            col,
            { key: 'timezone', label: 'Timezone', kind: 'text', required: true, placeholder: 'America/New_York' },
            outColField(),
        ] }], 'upstream');
    }
    if (id === 'xf.dt.add') {
        return base(comp, [{ label: 'Date add', fields: [
            col,
            { key: 'amount', label: 'Amount (negative subtracts)', kind: 'integer', defaultValue: 1 },
            unitField('Unit', true),
            outColField(),
        ] }], 'upstream');
    }
    if (id === 'xf.dt.diff') {
        return base(comp, [{ label: 'Date diff', fields: [
            { key: 'startColumn', label: 'Start column', kind: 'column', required: true },
            { key: 'endColumn', label: 'End column', kind: 'column', required: true },
            unitField('Unit'),
            { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'date_diff' },
        ] }], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthNumericTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.num.sign') {
        return base(comp, [
            {
                label: 'Sign',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_sign' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.num.clamp') {
        return base(comp, [
            {
                label: 'Clamp',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'low', label: 'Low bound', kind: 'number', required: true, defaultValue: 0 },
                    { key: 'high', label: 'High bound', kind: 'number', required: true, defaultValue: 100 },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.num.zscore') {
        return base(comp, [
            {
                label: 'Z-Score',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_zscore' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.num.bucketize') {
        return base(comp, [
            {
                label: 'Bucketize',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'bounds', label: 'Labeled breakpoints (optional)', kind: 'text', placeholder: '18, 40, 65', description: 'Comma-separated ascending breakpoints for labeled cohort buckets (e.g. 18,40,65 -> "<18", "18-40", "40-65", ">=65"). Leave empty to use the equal-width numeric mode (low/high/buckets) below.' },
                    { key: 'labels', label: 'Bucket labels (optional)', kind: 'text', placeholder: 'minor, adult, senior', description: 'Comma-separated labels, one more than the breakpoints, to override the auto range labels.' },
                    { key: 'low', label: 'Low bound (equal-width)', kind: 'number', defaultValue: 0 },
                    { key: 'high', label: 'High bound (equal-width)', kind: 'number', defaultValue: 100 },
                    { key: 'buckets', label: 'Number of buckets (equal-width)', kind: 'integer', defaultValue: 10 },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_bucket' },
                ],
            },
        ], 'upstream');
    }
    return base(comp, [
        {
            label: 'Numeric operation',
            fields: [
                { key: 'column', label: 'Column', kind: 'column', required: true },
                { key: 'argument', label: 'Argument', kind: 'text' },
                { key: 'outputColumn', label: 'Output column', kind: 'text' },
            ],
        },
    ], 'upstream');
}

function synthPivotTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.unpivot') {
        // Unpivot: wide to long. Chosen columns become name/value rows.
        return base(comp, [
            {
                label: 'Unpivot',
                fields: [
                    { key: 'columns', label: 'Columns to unpivot', kind: 'columns', required: true },
                    { key: 'nameColumn', label: 'Name column', kind: 'text', defaultValue: 'name' },
                    { key: 'valueColumn', label: 'Value column', kind: 'text', defaultValue: 'value' },
                ],
            },
        ], 'declared');
    }
    if (comp.id === 'xf.denorm') {
        // Denormalize: collapse child rows into one row per group, joining
        // the chosen columns into delimited cells.
        return base(comp, [
            {
                label: 'Denormalize',
                fields: [
                    { key: 'groupBy', label: 'Group by', kind: 'columns', required: true },
                    { key: 'aggregateColumns', label: 'Aggregate columns (joined into one cell)', kind: 'columns', required: true },
                    { key: 'separator', label: 'Separator', kind: 'text', defaultValue: ', ' },
                ],
            },
        ], 'declared');
    }
    if (comp.id === 'xf.norm') {
        // Normalize: explode a delimited / array column into one row per
        // element, keeping the rest of the row intact.
        return base(comp, [
            {
                label: 'Normalize',
                fields: [
                    { key: 'column', label: 'Column to split', kind: 'column', required: true },
                    { key: 'separator', label: 'Separator', kind: 'text', defaultValue: ',', description: 'Leave empty if the column is already an array.' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.transpose') {
        // Transpose: swap rows and columns. Requires the input's columns
        // to share a compatible type.
        return base(comp, [{ label: 'Transpose', fields: [] }], 'declared');
    }
    return base(comp, [
        {
            label: 'Pivot',
            fields: [
                { key: 'pivotColumn', label: 'Pivot column (becomes columns)', kind: 'column', required: true },
                { key: 'valueColumn', label: 'Value column (filled in cells)', kind: 'column', required: true },
                { key: 'groupBy', label: 'Group by (rows)', kind: 'columns' },
                {
                    key: 'aggregation',
                    label: 'Aggregation',
                    kind: 'select',
                    defaultValue: 'sum',
                    options: ['sum','count','avg','min','max','first','last'].map(o=>({label:o.toUpperCase(),value:o})),
                },
            ],
        },
    ], 'declared');
}

function synthJsonTransform(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    const col: Field = { key: 'column', label: 'JSON column', kind: 'column', required: true };
    if (id === 'xf.json.path') {
        return base(comp, [{ label: 'JSONPath extract', fields: [
            col,
            { key: 'path', label: 'JSONPath', kind: 'text', required: true, placeholder: '$.user.email' },
            outColField(),
        ] }], 'upstream');
    }
    if (id === 'xf.json.flatten') {
        return base(comp, [{ label: 'Flatten', fields: [
            // #118: the other half of the pair. Someone reaching for Explode on
            // a STRUCT lands here, so say so from this side too.
            { key: 'column', label: 'Struct column to flatten', kind: 'column', required: true,
              description: "Expands the struct's fields into top-level columns, keeping one row. For a LIST or ARRAY column use Explode / Unnest instead, which produces one row per element." },
            ...unnestDepthFields('Nested structs are expanded all the way down, instead of one level.'),
        ] }], 'declared');
    }
    if (id === 'xf.json.merge') {
        return base(comp, [{ label: 'Merge objects', fields: [
            { key: 'column', label: 'First JSON column', kind: 'column', required: true },
            { key: 'secondColumn', label: 'Second JSON column', kind: 'column', required: true },
            { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'merged' },
        ] }], 'upstream');
    }
    if (id === 'xf.json.array_agg') {
        return base(comp, [
            {
                label: 'Array aggregate',
                fields: [
                    { key: 'column', label: 'Column to collect', kind: 'column', required: true },
                    {
                        key: 'groupBy',
                        label: 'Group by (optional)',
                        kind: 'columns',
                        description: 'Leave empty to collapse the entire input into one array.',
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_array' },
                ],
            },
        ], 'declared');
    }
    if (id === 'xf.jq') {
        return base(comp, [{ label: 'jq filter', fields: [
            col,
            {
                key: 'filter',
                label: 'jq filter',
                kind: 'textarea',
                required: true,
                placeholder: '.items[] | select(.active) | {id, name: (.name | ascii_upcase)}',
                description: 'A jq program applied to the JSON column of each row (evaluated in-process, no external jq). One result is stored as-is, several as a JSON array, none as null.',
            },
            { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'jq' },
            {
                key: 'onError',
                label: 'On error',
                kind: 'select',
                defaultValue: 'fail',
                options: [
                    { value: 'fail', label: 'Fail the run' },
                    { value: 'null', label: 'Emit null and continue' },
                ],
                description: 'What to do when a row is not valid JSON or the filter errors on it.',
            },
        ] }], 'upstream');
    }
    // parse / stringify
    return base(comp, [{ label: 'JSON operation', fields: [col, outColField()] }], 'upstream');
}

function synthArrayTransform(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    const col: Field = { key: 'column', label: 'Array column', kind: 'column', required: true };
    if (id === 'xf.arr.element') {
        return base(comp, [{ label: 'Element at', fields: [
            col,
            { key: 'index', label: 'Index (1-based)', kind: 'integer', defaultValue: 1 },
            outColField(),
        ] }], 'upstream');
    }
    if (id === 'xf.arr.contains') {
        return base(comp, [{ label: 'Contains', fields: [
            col,
            { key: 'value', label: 'Value to find', kind: 'text', required: true },
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: 'e.g. has_value' },
        ] }], 'upstream');
    }
    if (id === 'xf.arr.length') {
        return base(comp, [{ label: 'Array length', fields: [
            col,
            { key: 'outputColumn', label: 'Output column', kind: 'text', placeholder: '<column>_length' },
        ] }], 'upstream');
    }
    if (id === 'xf.arr.collect') {
        return base(comp, [{ label: 'Collect list', fields: [
            { key: 'valueColumn', label: 'Value column', kind: 'column', required: true },
            { key: 'groupBy', label: 'Group by', kind: 'columns', description: 'Leave empty to collect all rows into one list.' },
            { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'items' },
        ] }], 'declared');
    }
    if (id === 'xf.arr.explode') {
        return base(comp, [{ label: 'Explode / Unnest', fields: [
            // #118: says LIST/ARRAY, and names the component that handles the
            // other case. Pointed at a STRUCT this node fails with DuckDB's
            // `length(STRUCT(...))` binder error, which names an internal guard
            // rather than the choice the author actually got wrong.
            { key: 'column', label: 'Array column', kind: 'column', required: true,
              description: 'A LIST or ARRAY column: one output row per element, other columns repeated. A NULL or empty array still yields one row, so the row is not lost. For a STRUCT column use Flatten instead, which expands its fields into columns and keeps one row.' },
            ...unnestDepthFields('Elements that are themselves objects are expanded into columns as well, instead of arriving as a single struct column.'),
        ] }], 'declared');
    }
    if (id === 'xf.zip') {
        return base(comp, [{ label: 'Zip arrays to table', fields: [
            { key: 'headingsColumn', label: 'Headings column', kind: 'column', required: true,
              description: 'A list column of column names, e.g. headings = ["col1","col2","col3"].' },
            { key: 'valuesColumn', label: 'Rows column', kind: 'column', required: true,
              description: 'A list-of-lists column; each inner array becomes one output row, its values aligned to the headings by position.' },
        ] }], 'declared');
    }
    // distinct
    return base(comp, [{ label: 'Array distinct', fields: [col, outColField()] }], 'upstream');
}

function synthCdcTransform(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'xf.diffsummary') {
        return base(comp, [
            {
                label: 'Diff summary',
                fields: [
                    {
                        key: 'changeColumn',
                        label: 'Change-type column',
                        kind: 'text',
                        defaultValue: 'change_type',
                        description: 'The column holding insert / delete / update_postimage values (the DuckLake Data Diff feed uses change_type). Emits added / removed / updated / total_changes + a ready summary text - feed that row into LLM Transform for an AI narrative, or a validator to assert counts.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.incremental') {
        return base(comp, [
            {
                label: 'Incremental load',
                fields: [
                    {
                        key: 'column',
                        label: 'Watermark column',
                        kind: 'column',
                        required: true,
                        description: 'Monotonic column - a timestamp (updated_at) or an increasing id. Only rows past the last successful run pass through.',
                    },
                    {
                        key: 'initialValue',
                        label: 'Initial value (first run)',
                        kind: 'text',
                        placeholder: 'e.g. 2024-01-01 or 0',
                        description: 'Watermark to start from on the very first run, before any state is saved. Leave empty to load everything once.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.row_hash') {
        return base(comp, [
            {
                label: 'Row hash',
                fields: [
                    {
                        key: 'columns',
                        label: 'Columns to hash',
                        kind: 'columns',
                        required: true,
                        description: 'Listed in this order. concat_ws("||", col1, col2, ...) then hashed.',
                    },
                    {
                        key: 'algorithm',
                        label: 'Algorithm',
                        kind: 'select',
                        defaultValue: 'md5',
                        options: [
                            { label: 'md5  (16-byte hex, fastest)', value: 'md5' },
                            { label: 'sha1  (20-byte hex)', value: 'sha1' },
                            { label: 'sha256  (32-byte hex, collision-safe)', value: 'sha256' },
                        ],
                    },
                    {
                        key: 'outputColumn',
                        label: 'Output column',
                        kind: 'text',
                        defaultValue: '_row_hash',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.audit') {
        return base(comp, [
            {
                label: 'Audit columns',
                fields: [
                    { key: 'loadedAt', label: 'Add _loaded_at (current_timestamp)', kind: 'bool', defaultValue: true },
                    { key: 'loadedDate', label: 'Add _loaded_date (current_date)', kind: 'bool', defaultValue: false },
                    {
                        key: 'source',
                        label: 'Source label (_source)',
                        kind: 'text',
                        placeholder: 'orders_etl',
                        description: 'String literal stamped on every row. Use {{ context.var }} to pull a per-run value.',
                    },
                    {
                        key: 'batchId',
                        label: 'Batch ID (_batch_id)',
                        kind: 'text',
                        placeholder: '{{ context.run_id }}',
                    },
                ],
            },
        ], 'upstream');
    }
    return base(comp, [
        {
            label: 'Keys',
            fields: [
                { key: 'naturalKey', label: 'Natural key columns', kind: 'columns', required: true },
                { key: 'compareColumns', label: 'Columns to compare', kind: 'columns' },
            ],
        },
        {
            label: id.endsWith('.scd2')
                ? 'SCD Type 2 columns'
                : id.endsWith('.scd3')
                  ? 'SCD Type 3 columns'
                  : 'Behavior',
            fields: id.endsWith('.scd2')
                ? [
                      { key: 'validFromColumn', label: 'Valid-from column', kind: 'text', defaultValue: 'valid_from' },
                      { key: 'validToColumn', label: 'Valid-to column', kind: 'text', defaultValue: 'valid_to' },
                      { key: 'isCurrentColumn', label: 'Is-current flag column', kind: 'text', defaultValue: 'is_current' },
                  ]
                : id.endsWith('.scd3')
                  ? // SCD3 stamps an optional effective date and has no
                    // unchanged-row behaviour to configure. It was previously
                    // offered `rejectUnchanged`, which its builder never reads,
                    // and not offered this, which its builder does read - so the
                    // one control it has was unreachable from the editor.
                    [
                        {
                            key: 'effectiveDateColumn',
                            label: 'Effective-date column',
                            kind: 'text',
                            description:
                                'Optional. When set, each row is stamped with the time the previous value was captured, in a column of this name.',
                        },
                    ]
                  : [{ key: 'rejectUnchanged', label: 'Drop unchanged rows', kind: 'bool', defaultValue: true }],
        },
    ], 'declared');
}

// Control / Quality / Custom -------------------------------------------

function synthRoutingControl(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'ctl.switch') {
        return base(comp, [
            {
                label: 'Branches',
                fields: [
                    { key: 'branches', label: 'Branch conditions', kind: 'key-value',
                      description: 'branch_name → boolean expression. Rows go down the first matching branch.' },
                    // A `defaultBranch` name was here and build_switch hardcodes
                    // the fallback relation, so renaming it changed nothing.
                ],
            },
        ], 'upstream');
    }
    if (id === 'ctl.replicate' || id === 'ctl.merge') {
        return base(comp, [{ label: id === 'ctl.merge' ? 'Merge streams' : 'Replicate', fields: [] }], 'upstream');
    }
    if (id === 'ctl.iterate' || id === 'ctl.foreach') {
        // Both run a CHILD pipeline (pipelineRef): iterate runs it `count`
        // times (${ITER_INDEX}); foreach runs it once per upstream row
        // (${ITER_ITEM_<COLUMN>} + ${ITER_INDEX}). Without pipelineRef the run
        // fails with "pipelineRef required" - the old Loop fields (variable /
        // from / to / collection) were never read by the engine (issue #26).
        const isIterate = id === 'ctl.iterate';
        const fields: Field[] = [
            {
                key: 'pipelineRef',
                label: 'Pipeline to run',
                kind: 'pipeline-ref',
                required: true,
                description: isIterate
                    ? 'Child pipeline, run once per iteration. Use ${ITER_INDEX} (0-based) inside it.'
                    : 'Child pipeline, run once per upstream row. Use ${ITER_ITEM_<COLUMN>} (uppercased) and ${ITER_INDEX} inside it.',
            },
        ];
        if (isIterate) {
            fields.push({
                key: 'count',
                label: 'Iterations',
                kind: 'integer',
                defaultValue: 1,
                required: true,
                description: 'How many times to run the child pipeline.',
            });
        } else {
            fields.push({
                key: 'itemKey',
                label: 'Item key column',
                kind: 'column',
                description:
                    'Column whose value names each row\'s run, e.g. table_name. The child then runs as <pipeline>@<value>, so every row gets its own run log AND its own Incremental Load watermark. Leave blank and all rows share one watermark, which silently skips rows when each row is a different table. Never guessed: keying on row position would break when the driving query is reordered.',
            });
            // Read by the engine as RuntimeSpec::Foreach.settings and put into
            // the child by connectors::fill_settings.
            fields.push({
                key: 'settings',
                label: 'Settings from columns',
                kind: 'key-value',
                description:
                    'Fill a step\'s setting in the child from a column of each row, so one child pipeline can load tables of different shapes. Key: <step>.<setting>, the step\'s id or name in the child and the setting\'s key, e.g. keep.columns. Value: the column. The value goes in as the column holds it: a LIST column fills a list setting such as the columns a projection keeps, a STRUCT an object, text text. Build a list with list(...) or a JSON value with ::JSON in the query that feeds this step. Runs with Dispatch set to Run here.',
            });
            fields.push({
                key: 'concurrency',
                label: 'Concurrency',
                kind: 'integer',
                defaultValue: 1,
                description: 'How many rows to process at the same time. 1 runs sequentially; higher overlaps slow per-row work (e.g. a cloud sink that re-connects each run). Each row still runs in isolation.',
                // Hidden while queueing: the workers decide how much runs at
                // once, so a concurrency here would be a control that does
                // nothing. effectiveValue falls back to the field's
                // defaultValue, so a pipeline with no dispatch key still shows it.
                visibleWhen: { key: 'dispatch', equals: 'inline' },
            });
            fields.push({
                key: 'dispatch',
                label: 'Dispatch',
                kind: 'select',
                defaultValue: 'inline',
                options: [
                    { label: 'Run here', value: 'inline' },
                    { label: 'Queue for workers', value: 'queue' },
                ],
                description:
                    'Run here does the work in this process, bounded by this machine. Queue writes the rows to batches/<id>.ndjson and returns without running anything, so any number of duckle-runner workers can claim an item each and get through the batch together. Queued work does not start on its own: a worker has to pick it up.',
            });
            // Only meaningful for a queued batch. An inline For Each runs each
            // row once, in this run - there is no later pass for a retry to
            // happen on, so these would be controls that do nothing.
            fields.push({
                key: 'maxAttempts',
                label: 'Max attempts per item',
                kind: 'integer',
                defaultValue: 0,
                visibleWhen: { key: 'dispatch', equals: 'queue' },
                description:
                    'How many times an item may be tried in total, the first try included. A permanently bad row - a 404 that will always be a 404 - otherwise stays claimable and takes a worker slot on every pass, forever. Past this count the item is left alone and reported as dead by `duckle-runner work status`; `work retry --dead` starts it over. 0 means unlimited, which is what queued batches did before this existed.',
            });
            fields.push({
                key: 'retryBackoff',
                label: 'Backoff',
                kind: 'select',
                defaultValue: 'fixed',
                options: [
                    { label: 'Fixed wait', value: 'fixed' },
                    { label: 'Exponential (doubling)', value: 'exponential' },
                ],
                visibleWhen: { key: 'dispatch', equals: 'queue' },
                description:
                    'How long a worker waits before trying a failed item again. Fixed waits the same each time. Exponential doubles the wait per failure, up to the ceiling below, which suits a rate-limited API better than hammering it at a constant rate.',
            });
            fields.push({
                key: 'retryInitialSeconds',
                label: 'Wait before retry (seconds)',
                kind: 'integer',
                defaultValue: 0,
                visibleWhen: { key: 'dispatch', equals: 'queue' },
                description:
                    'The wait after the first failure, and the whole wait when the backoff is fixed. The clock runs from the failed attempt, so a worker that has been down for an hour finds the backlog ready rather than waiting another hour. 0 retries immediately, as before.',
            });
            fields.push({
                key: 'retryMaxSeconds',
                label: 'Longest wait (seconds)',
                kind: 'integer',
                defaultValue: 0,
                visibleWhen: { key: 'dispatch', equals: 'queue' },
                description:
                    'A ceiling on the exponential wait, so doubling does not run away to days between tries. 0 means no ceiling.',
            });
        }
        return base(comp, [{ label: isIterate ? 'Iterate' : 'For each row', fields }], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthTimingControl(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'ctl.wait') {
        return base(comp, [
            {
                label: 'Delay',
                fields: [
                    { key: 'duration', label: 'Duration', kind: 'integer', defaultValue: 0,
                      description: 'An absent duration waits zero, which is what the node did while this box showed 1.' },
                    {
                        key: 'unit',
                        label: 'Unit',
                        kind: 'select',
                        defaultValue: 'seconds',
                        options: ['milliseconds','seconds','minutes','hours'].map(u=>({label:u,value:u})),
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'ctl.schedule') {
        return base(comp, [
            {
                label: 'Schedule',
                fields: [
                    { key: 'cron', label: 'Cron expression', kind: 'text', placeholder: '0 0 * * *' },
                    { key: 'timezone', label: 'Timezone', kind: 'text', defaultValue: 'UTC' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'ctl.throttle') {
        return base(comp, [
            {
                label: 'Throttle',
                fields: [
                    { key: 'rate', label: 'Rows per second', kind: 'integer', defaultValue: 0,
                      description: 'The engine reads an absent or zero rate as no limit, so the box showed 100 while an untouched node throttled nothing.' },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthPipelineControl(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'ctl.runpipeline' || comp.id === 'ctl.trigger' || comp.id === 'ctl.runjob') {
        const isJob = comp.id === 'ctl.runjob';
        return base(comp, [
            {
                label: isJob ? 'Child job' : 'Pipeline',
                fields: [
                    { key: 'pipelineRef', label: isJob ? 'Child job / pipeline' : 'Pipeline', kind: 'pipeline-ref', required: true, description: 'Pick a pipeline from this workspace.' },
                    {
                        // Was `waitForCompletion`, which nothing read. The arm
                        // runs the child as a side effect before passing the
                        // upstream view through, so the call is ALWAYS
                        // synchronous and unticking the box changed nothing.
                        //
                        // `returnsRows` is the setting that does exist and had
                        // no field: the parent names a handoff file, passes it
                        // to the child as ${DUCKLE_RETURN}, and reads it once
                        // the child has run.
                        key: 'returnsRows',
                        label: 'Take the rows the child returns',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Off, a child runs for its side effects and hands nothing back. On, the parent passes it a handoff file as ${DUCKLE_RETURN} and reads the rows the child writes there. The child always runs to completion either way.',
                    },
                    {
                        // The other direction of the same handoff. With both on,
                        // a child is a reusable block: rows in, rows out.
                        key: 'passesRows',
                        label: 'Pass this node\'s input rows to the child',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'On, the rows arriving at this node are written to a handoff file the child reads as ${DUCKLE_INPUT} (for example a Parquet source with path ${DUCKLE_INPUT}). Needs an input connected. With "Take the rows the child returns" as well, the child works as a reusable transform.',
                    },
                    {
                        key: isJob ? 'contextVariables' : 'parameters',
                        label: isJob ? 'Context variables' : 'Parameters',
                        kind: 'key-value',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'ctl.parallelize') {
        return base(comp, [
            {
                label: 'Parallelize',
                fields: [
                    {
                        key: 'maxConcurrency',
                        label: 'Max concurrent branches',
                        kind: 'integer',
                        defaultValue: 0,
                        placeholder: '0 = auto',
                        description:
                            '0 = auto: runs one branch per CPU core (capped to the branch count). Set a number to cap concurrency explicitly.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'src.artifact') {
        return base(comp, [
            {
                label: 'Artifacts',
                fields: [
                    { key: 'path', label: 'Folder or file', kind: 'file-path', required: true, description: 'A folder whose files you want described, or a single file.' },
                    { key: 'glob', label: 'Pattern', kind: 'text', placeholder: '*.pdf', description: 'Which files to include. Everything, if left blank.' },
                    { key: 'recursive', label: 'Include sub-folders', kind: 'bool', defaultValue: false },
                    { key: 'hash', label: 'Compute sha256', kind: 'bool', defaultValue: false, description: 'Off by default because it reads every byte of every file, which is the one thing you do not want to do to a large model binary. Turn it on when you want a content hash for reproducibility or change detection.' },
                ],
            },
        ], 'declared');
    }
    // src.filelist and src.inline sit in the ctl.pipeline palette group, so
    // group-based synthesis drew them with the control form - a notes box and
    // nothing else. Both builders read props, and neither degrades loudly
    // without them: build_filelist_source with no directory globs '/*', which
    // lists the filesystem root, and build_inline_source with no columns
    // returns `SELECT NULL WHERE false`, zero rows and no error. Routed by id,
    // like src.artifact directly above.
    if (comp.id === 'src.filelist') {
        return base(comp, [
            {
                label: 'Files',
                fields: [
                    { key: 'directory', label: 'Folder', kind: 'file-path', description: 'The folder to list. Every file in it becomes a row.' },
                    { key: 'pattern', label: 'Pattern', kind: 'text', placeholder: '*', description: 'Which files to include. Everything, if left blank.' },
                    { key: 'recursive', label: 'Include sub-folders', kind: 'bool', defaultValue: false },
                    { key: 'path', label: 'Single file instead', kind: 'file-path', description: 'Naming one file yields one row if it exists and none if it does not, which makes this node a file-exists check. Takes precedence over the folder above.' },
                ],
            },
        ], 'declared');
    }
    if (comp.id === 'src.inline') {
        return base(comp, [
            {
                label: 'Rows',
                fields: [
                    { key: 'columns', label: 'Columns', kind: 'key-value', required: true, description: 'Each entry is one column: the name on the left, the value on the right. Values are written as text literals, never as SQL.' },
                    { key: 'rowCount', label: 'Row count', kind: 'integer', defaultValue: 1, description: 'How many identical rows to emit.' },
                ],
            },
        ], 'declared');
    }
    if (comp.id === 'ctl.setvar') {
        return base(comp, [
            {
                label: 'Set Run Variable',
                fields: [
                    {
                        key: 'name',
                        label: 'Variable name',
                        kind: 'text',
                        required: true,
                        placeholder: 'batch_date',
                        description: 'Later steps in this pipeline write ${name} to read the value.',
                    },
                    {
                        key: 'value',
                        label: 'Value expression',
                        kind: 'text',
                        required: true,
                        placeholder: 'max(TXNDATE)',
                        description:
                            'SQL evaluated when this node runs. Wired to rows it is read against them and the first row decides, so use an aggregate to read the whole input. Wired to nothing it stands on its own (current_date, a literal).',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'ctl.checkpoint') {
        return base(comp, [
            {
                label: 'Checkpoint',
                fields: [
                    { key: 'name', label: 'Checkpoint name', kind: 'text', required: true },
                    { key: 'storage', label: 'Storage path', kind: 'save-path' },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthErrorControl(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'ctl.retry') {
        // Max attempts / Backoff / Strategy were here and nothing read any
        // of them: the builder is `SELECT * FROM <upstream>` and never touches
        // props, so a Retry node set to 3 attempts performed zero retries.
        // This component's own palette entry already says per-stage retry lives
        // on the Advanced tab and that no separate component is needed - the
        // description was honest and the form contradicted it. The node keeps
        // its Advanced tab, which is where retry actually is.
        return base(comp, [], 'upstream');
    }
    if (id === 'ctl.deadletter') {
        return base(comp, [
            {
                label: 'Dead letter',
                fields: [
                    { key: 'destination', label: 'Destination', kind: 'save-path', required: true },
                    {
                        key: 'format',
                        label: 'Format',
                        kind: 'select',
                        defaultValue: 'json',
                        options: [{label:'JSON',value:'json'},{label:'CSV',value:'csv'},{label:'Parquet',value:'parquet'}],
                    },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthLoggingControl(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'ctl.log' || id === 'ctl.warn') {
        const isWarn = id === 'ctl.warn';
        return base(comp, [
            {
                label: isWarn ? 'Warn' : 'Log message',
                fields: [
                    {
                        key: 'message',
                        label: 'Message',
                        kind: 'text',
                        required: true,
                        placeholder: isWarn ? 'Unexpected {rows} rows' : 'Processed {rows} rows',
                        description: 'Use {rows} for the upstream row count. Written to the workspace run log (logs/duckle.jsonl).',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'ctl.die') {
        return base(comp, [
            {
                label: 'Die / Fail',
                fields: [
                    {
                        key: 'message',
                        label: 'Error message',
                        kind: 'text',
                        required: true,
                        placeholder: 'Rejected rows present - failing the run',
                        description: 'Use {rows} for the upstream row count, and {column} for that column of the first input row, e.g. {reason}. A name that is not a column stays as typed.',
                    },
                    {
                        key: 'condition',
                        label: 'Fire when',
                        kind: 'select',
                        defaultValue: 'always',
                        options: [
                            { label: 'Always', value: 'always' },
                            { label: 'Input has rows', value: 'has-rows' },
                            { label: 'Input is empty', value: 'no-rows' },
                        ],
                        description: 'Always stop, or only when the input has / has no rows (guard a reject branch or missing data).',
                    },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthQualityValidation(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    const onFail: Field = {
        key: 'onFail',
        label: 'On failure',
        kind: 'select',
        defaultValue: 'reject',
        options: [
            { label: 'Send to reject port', value: 'reject' },
            // Was "Log warning, keep row", and it kept nothing - warn took the
            // same filtered path as reject, so the rows it named were dropped.
            // The row-keeping half now works; nothing is logged, because a view
            // stage has no channel to log from, so the label no longer says so.
            { label: 'Keep row (failures still reach the reject port)', value: 'warn' },
            { label: 'Fail pipeline', value: 'fail' },
        ],
        description:
            'The reject port carries the failing rows whatever this says. This chooses what the MAIN output does with them: drop them, keep them, or stop the run.',
    };
    if (id === 'qa.outlier') {
        return base(comp, [
            {
                label: 'Outlier detection',
                fields: [
                    { key: 'column', label: 'Numeric column', kind: 'column', required: true },
                    {
                        key: 'method',
                        label: 'Method',
                        kind: 'select',
                        defaultValue: 'iqr',
                        options: [
                            { label: 'IQR (Tukey fences)', value: 'iqr' },
                            { label: 'Z-score (standard deviations)', value: 'zscore' },
                        ],
                    },
                    {
                        key: 'sensitivity',
                        label: 'Sensitivity',
                        kind: 'number',
                        description: 'IQR: k multiplier (default 1.5; outside [Q1 - k*IQR, Q3 + k*IQR]). Z-score: threshold (default 3; abs((x - mean) / stddev) above this).',
                    },
                    onFail,
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.schemavalidate') {
        return base(comp, [
            {
                label: 'Schema',
                fields: [
                    {
                        key: 'expectedColumns',
                        label: 'Expected columns',
                        kind: 'columns',
                        description: 'Rows missing or with extra columns fail.',
                    },
                    onFail,
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.regex') {
        return base(comp, [
            {
                label: 'Regex match',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'pattern', label: 'Regex pattern', kind: 'text', required: true, placeholder: '^[A-Z]{2}\\d{6}$' },
                    onFail,
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.range') {
        return base(comp, [
            {
                label: 'Range',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    { key: 'min', label: 'Min', kind: 'number' },
                    { key: 'max', label: 'Max', kind: 'number' },
                    { key: 'inclusive', label: 'Inclusive bounds', kind: 'bool', defaultValue: true },
                    onFail,
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.notnull') {
        return base(comp, [
            {
                label: 'Not-null',
                fields: [
                    { key: 'columns', label: 'Required columns', kind: 'columns', required: true },
                    onFail,
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.unique') {
        return base(comp, [
            {
                label: 'Uniqueness',
                fields: [
                    { key: 'columns', label: 'Uniqueness key', kind: 'columns', required: true },
                    {
                        // Same story: the engine reads tieBreak, the form never
                        // offered it, so "which duplicate survives" could not be
                        // pinned down from the editor.
                        key: 'tieBreak',
                        label: 'Tie-break columns (optional)',
                        kind: 'columns',
                        description:
                            'Which row of each duplicate group is kept. Left empty, the survivor is arbitrary and the same input can keep a different row on a later run. Row counts are unaffected either way.',
                    },
                    onFail,
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthQualityProfile(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'qa.profile.adv') {
        return base(comp, [{
            label: 'Column Profile (Advanced)',
            fields: [
                { key: 'column', label: 'Column', kind: 'column', required: true, description: 'The single column to profile in depth.' },
                { key: 'topN', label: 'Top N values', kind: 'integer', defaultValue: 10, description: 'How many of the most frequent values to list (by count).' },
            ],
        }], 'declared');
    }
    if (comp.id === 'qa.describe') {
        // Outputs the input's column names and types; no configuration.
        return base(comp, [{ label: 'Describe', fields: [] }], 'declared');
    }
    if (comp.id === 'qa.histogram') {
        // Outputs value/frequency rows for one column.
        return base(comp, [{
            label: 'Histogram',
            fields: [{ key: 'column', label: 'Column', kind: 'column', required: true }],
        }], 'declared');
    }
    return base(comp, [
        {
            label: 'Profile',
            fields: [
                { key: 'columns', label: 'Columns to profile', kind: 'columns', description: 'Leave empty for all.' },
            ],
        },
    ], 'declared');
}

function synthQualityGeometry(comp: ComponentDef): ComponentManifest {
    const geometryColumn = {
        key: 'geometryColumn',
        label: 'Geometry column',
        kind: 'column' as const,
        defaultValue: 'geometry',
        description: 'The geometry column to check or repair. The DuckDB spatial extension is loaded automatically for these tools.',
    };
    if (comp.id === 'qa.geomrepair') {
        return base(comp, [
            {
                label: 'Repair Geometry',
                fields: [
                    geometryColumn,
                    {
                        key: 'mode',
                        label: 'Repair',
                        kind: 'select',
                        defaultValue: 'all',
                        options: [
                            { label: 'All geometries (ST_MakeValid)', value: 'all' },
                            { label: 'Only invalid geometries (valid pass through untouched)', value: 'invalid' },
                        ],
                        description: 'Replaces the geometry column in place.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'qa.geomempty') {
        return base(comp, [
            {
                label: 'Check Empty Geometry',
                fields: [
                    geometryColumn,
                    {
                        key: 'mode',
                        label: 'Output',
                        kind: 'select',
                        defaultValue: 'flag',
                        options: [
                            { label: 'Add is_empty column (keep all)', value: 'flag' },
                            { label: 'Keep only empty geometries', value: 'empty' },
                            { label: 'Keep only non-empty geometries', value: 'nonempty' },
                        ],
                    },
                ],
            },
        ], 'upstream');
    }
    // qa.geomvalidate
    return base(comp, [
        {
            label: 'Validate Geometry',
            fields: [
                geometryColumn,
                {
                    key: 'mode',
                    label: 'Output',
                    kind: 'select',
                    defaultValue: 'flag',
                    options: [
                        { label: 'Add is_valid column (keep all)', value: 'flag' },
                        { label: 'Keep only valid geometries', value: 'valid' },
                        { label: 'Keep only invalid geometries', value: 'invalid' },
                    ],
                },
            ],
        },
    ], 'upstream');
}

// #253: routed by id, not by palette group. Both components sit in the file
// groups so they appear beside the other sources and sinks, and the group
// synthesisers would otherwise hand them Path / Encoding / Glob and never
// show the fields the engine actually reads.
function synthModelSource(comp: ComponentDef): ComponentManifest {
        return base(comp, [
            {
                label: 'Model',
                fields: [
                    {
                        key: 'model',
                        label: 'Model',
                        kind: 'text',
                        required: true,
                        placeholder: 'churn@latest',
                        description: 'name@version, or name@latest to follow the pointer that moves on every successful retrain. A bare name means latest.',
                    },
                    {
                        key: 'path',
                        label: 'Registry folder',
                        kind: 'text',
                        defaultValue: '${workspace}/models',
                        description: 'Where cards live. Must match the folder the registering pipeline writes to.',
                    },
                ],
            },
        ], 'declared');
}

function synthModelSink(comp: ComponentDef): ComponentManifest {
        return base(comp, [
            {
                label: 'Register',
                fields: [
                    {
                        key: 'name',
                        label: 'Model name',
                        kind: 'text',
                        required: true,
                        placeholder: 'churn',
                        description: 'Cards land under <registry folder>/<name>/.',
                    },
                    {
                        key: 'path',
                        label: 'Registry folder',
                        kind: 'text',
                        defaultValue: '${workspace}/models',
                        description: 'Where cards are written. Point Model Card sources at the same folder.',
                    },
                ],
            },
        ], 'upstream');
}

function synthQualityCleanse(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'qa.standardize') {
        return base(comp, [
            {
                label: 'Standardize',
                fields: [
                    { key: 'columns', label: 'Columns', kind: 'columns', required: true },
                    {
                        key: 'case',
                        label: 'Case',
                        kind: 'select',
                        defaultValue: 'none',
                        options: [
                            { label: 'Keep as-is', value: 'none' },
                            { label: 'UPPERCASE', value: 'upper' },
                            { label: 'lowercase', value: 'lower' },
                            { label: 'Title Case', value: 'title' },
                        ],
                    },
                    { key: 'trim', label: 'Trim whitespace', kind: 'bool', defaultValue: true },
                    { key: 'collapseWhitespace', label: 'Collapse inner whitespace', kind: 'bool', defaultValue: true },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.mask') {
        return base(comp, [
            {
                label: 'Mask / Anonymize',
                fields: [
                    { key: 'column', label: 'Column', kind: 'column', required: true },
                    {
                        key: 'mode',
                        label: 'Mode',
                        kind: 'select',
                        defaultValue: 'hash',
                        options: [
                            { label: 'Hash (deterministic pseudonym)', value: 'hash' },
                            { label: 'Partial (show last N)', value: 'partial' },
                            { label: 'Null out', value: 'null' },
                            { label: 'Constant', value: 'constant' },
                        ],
                    },
                    { key: 'salt', label: 'Salt (hash mode)', kind: 'text', description: 'Optional secret mixed in before hashing; the same value maps to the same token, and a shared salt keeps masked datasets joinable.' },
                    { key: 'showLast', label: 'Show last N (partial mode)', kind: 'integer', defaultValue: 4 },
                    { key: 'value', label: 'Replacement (constant mode)', kind: 'text', placeholder: 'REDACTED' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.survivor') {
        return base(comp, [
            {
                label: 'Survivorship (Golden Record)',
                fields: [
                    { key: 'groupBy', label: 'Group-by key column(s)', kind: 'columns', required: true, description: 'Rows sharing these key values are merged into one golden record.' },
                    {
                        key: 'rule',
                        label: 'Survivorship rule',
                        kind: 'select',
                        defaultValue: 'most_frequent',
                        options: [
                            { label: 'Most frequent value', value: 'most_frequent' },
                            { label: 'Most recent (by a date column)', value: 'most_recent' },
                            { label: 'Oldest (by a date column)', value: 'oldest' },
                            { label: 'Maximum value', value: 'max' },
                            { label: 'Minimum value', value: 'min' },
                        ],
                    },
                    { key: 'recencyColumn', label: 'Recency column (for most-recent / oldest)', kind: 'column', description: 'The date/version column used to rank rows when the rule is most-recent or oldest.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.block') {
        return base(comp, [
            {
                label: 'Candidate pairs',
                fields: [
                    {
                        key: 'leftId',
                        label: 'Id column',
                        kind: 'column',
                        required: true,
                        description: 'The column that identifies a record on the main input. It comes out as id_a.',
                    },
                    {
                        key: 'rightId',
                        label: 'Id column (reference)',
                        kind: 'text',
                        description: 'Only needed when the reference input names its id differently. Comes out as id_b.',
                    },
                    {
                        key: 'rules',
                        label: 'Blocking rules',
                        kind: 'key-value',
                        required: true,
                        description: 'A name, and the column(s) that must be EQUAL for a pair to be worth comparing, comma-separated. For example postcode_surname = postcode, surname. Each rule is one pass; a pair caught by several rules is still compared once.',
                    },
                    {
                        key: 'carryColumns',
                        label: 'Carry columns',
                        kind: 'columns',
                        description: 'Attribute columns to bring along on both sides, as a_<col> and b_<col>, so the next node can compare them without joining back.',
                    },
                ],
            },
        ], 'declared');
    }
    if (id === 'qa.link') {
        return base(comp, [
            {
                label: 'Record linkage',
                fields: [
                    { key: 'leftColumns', label: 'Main compare columns', kind: 'columns', required: true, description: 'Column(s) on the main input to compare. Multiple columns are concatenated into one key.' },
                    { key: 'rightColumns', label: 'Reference compare columns', kind: 'columns', required: true, description: 'Column(s) on the reference input (lookup port) to compare against.' },
                    { key: 'threshold', label: 'Similarity threshold', kind: 'number', defaultValue: 0.85, description: '0.0 to 1.0; higher is stricter. Pairs scoring at or above this are emitted.' },
                    {
                        key: 'algorithm',
                        label: 'Algorithm',
                        kind: 'select',
                        defaultValue: 'jaro-winkler',
                        options: [
                            { label: 'Jaro-Winkler', value: 'jaro-winkler' },
                            { label: 'Levenshtein', value: 'levenshtein' },
                        ],
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.reconcile') {
        return base(comp, [
            {
                label: 'Reconcile (Source vs Target)',
                fields: [
                    { key: 'keyColumns', label: 'Key column(s)', kind: 'columns', required: true, description: 'The column(s) that identify a row. Source and target are joined on these (NULL-safe). Use the same column names on both inputs.' },
                    { key: 'measureColumns', label: 'Measure column(s) to sum-compare', kind: 'columns', description: 'Optional numeric columns. For each one the report adds a source_sum, target_sum, and difference (source minus target) metric.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.classify') {
        return base(comp, [
            {
                label: 'Classify / PII Detect',
                fields: [
                    { key: 'columns', label: 'Columns to classify', kind: 'columns', description: 'Leave empty to classify every column.' },
                    { key: 'threshold', label: 'Match threshold', kind: 'number', defaultValue: 0.8, description: '0.0 to 1.0. A column is tagged with a type only when that pattern matches at least this fraction of its non-null values; otherwise it is classified as text.' },
                ],
            },
        ], 'declared');
    }
    if (id === 'qa.refintegrity') {
        return base(comp, [
            {
                label: 'Referential Integrity',
                fields: [
                    { key: 'leftKey', label: 'Main key column', kind: 'column', required: true, description: 'The foreign-key column on the main input to validate.' },
                    { key: 'rightKey', label: 'Reference key column', kind: 'text', required: true, description: 'The key column on the reference input (lookup port) that holds the valid values.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.matchgroup') {
        return base(comp, [
            {
                label: 'Match grouping',
                fields: [
                    { key: 'leftKey', label: 'Left id column', kind: 'column', defaultValue: 'id_a', description: 'Column naming the first record of each matched pair.' },
                    { key: 'rightKey', label: 'Right id column', kind: 'column', defaultValue: 'id_b', description: 'Column naming the second record of each matched pair.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.expect') {
        return base(comp, [
            {
                label: 'Expectations',
                fields: [
                    {
                        key: 'rules',
                        label: 'Rules',
                        kind: 'key-value',
                        required: true,
                        description: 'column -> check. Checks: not_null, unique, non_negative, or with args after a colon: in_set:a,b,c | in_range:min,max | regex:pattern. Emits one scorecard row per rule (total, failed, pass_rate, passed).',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.freshness') {
        return base(comp, [
            {
                label: 'Freshness',
                fields: [
                    { key: 'column', label: 'Timestamp column', kind: 'column', required: true, description: 'A timestamp or date column. Data age is computed as now - max(this column).' },
                    { key: 'maxAge', label: 'Max age', kind: 'number', required: true, defaultValue: 24, description: 'The freshness SLA: the newest row must be no older than this.' },
                    {
                        key: 'maxAgeUnit',
                        label: 'Unit',
                        kind: 'select',
                        defaultValue: 'hours',
                        options: [
                            { label: 'Minutes', value: 'minutes' },
                            { label: 'Hours', value: 'hours' },
                            { label: 'Days', value: 'days' },
                        ],
                    },
                    {
                        key: 'mode',
                        label: 'Mode',
                        kind: 'select',
                        defaultValue: 'gate',
                        options: [
                            { label: 'Gate (fail the run if stale)', value: 'gate' },
                            { label: 'Report (emit a one-row scorecard)', value: 'report' },
                        ],
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.contract') {
        return base(comp, [
            {
                label: 'Data Contract',
                fields: [
                    {
                        key: 'rules',
                        label: 'Rules',
                        kind: 'key-value',
                        required: true,
                        description: 'column -> check. Checks: not_null, unique, non_negative, or with args after a colon: in_set:a,b,c | in_range:min,max | regex:pattern. If any rule is violated the run fails with a message naming the failed rule(s); otherwise all rows pass through unchanged.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.sample.adv') {
        return base(comp, [
            {
                label: 'Sample',
                fields: [
                    { key: 'percent', label: 'Sample percent', kind: 'number', required: true, defaultValue: 10, description: '0 to 100. Fractions allowed (e.g. 2.5).' },
                    {
                        key: 'method',
                        label: 'Method',
                        kind: 'select',
                        defaultValue: 'reservoir',
                        options: [
                            { label: 'Reservoir (even probability per row)', value: 'reservoir' },
                            { label: 'Bernoulli (independent per row)', value: 'bernoulli' },
                        ],
                    },
                    { key: 'seed', label: 'Seed (optional, for reproducibility)', kind: 'integer', description: 'Set a seed so the same rows are picked every run. Leave blank for a fresh random sample each run.' },
                ],
            },
        ], 'upstream');
    }
    if (id === 'qa.dedupe' || id === 'qa.match') {
        const isMatch = id === 'qa.match';
        return base(comp, [
            {
                label: isMatch ? 'Record match' : 'Fuzzy deduplicate',
                fields: [
                    { key: 'columns', label: 'Compare columns', kind: 'columns', required: true },
                    { key: 'threshold', label: 'Similarity threshold', kind: 'number', defaultValue: 0.85, description: '0.0 to 1.0; higher is stricter.' },
                    {
                        key: 'algorithm',
                        label: 'Algorithm',
                        kind: 'select',
                        defaultValue: 'jaro-winkler',
                        options: [
                            { label: 'Jaro-Winkler', value: 'jaro-winkler' },
                            { label: 'Levenshtein', value: 'levenshtein' },
                        ],
                    },
                ],
            },
        ], isMatch ? 'declared' : 'upstream');
    }
    return base(comp, [
        {
            label: 'Cleanse',
            fields: [
                { key: 'columns', label: 'Columns', kind: 'columns' },
                { key: 'rules', label: 'Rules', kind: 'key-value', description: 'rule_name → pattern_or_value' },
            ],
        },
    ], 'upstream');
}

function synthCustomCode(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'code.sql' || id === 'code.sqltemplate') {
        return base(comp, [
            {
                label: 'SQL',
                fields: [
                    {
                        key: 'routineRef',
                        label: 'Use saved SQL routine (optional)',
                        kind: 'routine-ref',
                        accepts: ['sql'],
                        description: 'Pick a saved SQL routine, or write inline below.',
                    },
                    {
                        key: 'sql',
                        label: 'SQL',
                        kind: 'expression',
                        rows: 10,
                        placeholder: 'SELECT *, upper(status) AS status FROM input',
                        description: 'The upstream rows are available as `input` (unless Raw SQL mode is on).',
                    },
                    {
                        key: 'rawSql',
                        label: 'Raw SQL mode',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Run your SQL verbatim with no "WITH input AS (...)" wrapper, so queries that start with their own WITH (or use multiple CTEs / UNIONs) are not broken. In this mode reference each upstream input by its node id (or its SQL name), quoted, e.g. SELECT * FROM "node_id".',
                    },
                    {
                        key: 'pureSql',
                        label: 'Pure SQL mode',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Run your statements exactly as written - no "WITH input" wrapper AND no "CREATE ... AS" wrapper. Use this for multiple statements, DDL, PRAGMAs or writes into an attached database. This node produces no output relation of its own: to feed rows downstream, create one yourself, e.g. CREATE OR REPLACE TABLE "this_node_id" AS SELECT ... (the node id / SQL name is shown at the top of this panel).',
                    },
                    {
                        key: 'loadSpatial',
                        label: 'Load spatial extension',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Load the DuckDB spatial extension so ST_* functions (ST_Point, ST_AsText, ...) work over any source, including CSV lat/lon. Auto-loads when the SQL references an ST_ function; enable this to force it.',
                    },
                    loadExtensionsField(),
                ],
            },
        ], 'declared');
    }
    // A compiled module is not source code, and the generic form below gave
    // code.wasm a required "Source" textarea, a Language select and a routine
    // picker that its arm reads none of - while offering the module as
    // `wasmPath`, which is not the key the arm reads either. A node built from
    // that form failed with "either wasmB64 or path required" and a filled-in
    // file picker on screen.
    if (id === 'code.wasm') {
        return base(comp, [
            {
                label: 'Module',
                fields: [
                    {
                        key: 'path',
                        label: 'WASM file',
                        kind: 'file-path',
                        filters: [{ name: 'WebAssembly', extensions: ['wasm'] }],
                        description: 'The compiled module. Supply this or the inline bytes below.',
                    },
                    {
                        key: 'wasmB64',
                        label: 'Inline module (base64)',
                        kind: 'textarea',
                        rows: 4,
                        monospace: true,
                        description: 'The module bytes, base64-encoded, kept in the pipeline itself. Used in preference to the file when both are set.',
                    },
                    {
                        key: 'function',
                        label: 'Exported function',
                        kind: 'text',
                        defaultValue: 'transform',
                        description: 'Must take (i32, i32) and return an i64 packing (out_ptr << 32) | out_len. The module must also export its `memory`.',
                    },
                ],
            },
            {
                label: 'Columns',
                fields: [
                    { key: 'inputColumn', label: 'Text column', kind: 'column', defaultValue: 'text' },
                    { key: 'outputColumn', label: 'Write to', kind: 'text', defaultValue: 'result' },
                ],
            },
            {
                label: 'Execution',
                fields: [
                    {
                        key: 'reuseInstance',
                        label: 'Reuse the module instance across rows',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Faster, but module memory and state persist between rows. A fresh instance per row is the default for that reason.',
                    },
                ],
            },
            ...outputCacheSection(comp),
        ], 'declared');
    }
    const langDefault =
        id === 'code.python' ? 'python' :
        id === 'code.rust' ? 'rust' :
        id === 'code.javascript' ? 'javascript' :
        id === 'code.shell' ? 'bash' :
        id === 'code.wasm' ? 'wasm' : 'plain';
    return base(comp, [
        {
            label: 'Code',
            fields: [
                {
                    key: 'routineRef',
                    label: 'Use saved routine (optional)',
                    kind: 'routine-ref',
                    accepts: [langDefault],
                    description: 'Pick a saved routine, or write inline below.',
                },
                {
                    key: 'language',
                    label: 'Language',
                    kind: 'select',
                    defaultValue: langDefault,
                    options: [
                        { label: 'Python', value: 'python' },
                        { label: 'Rust', value: 'rust' },
                        { label: 'JavaScript', value: 'javascript' },
                        { label: 'Bash', value: 'bash' },
                        { label: 'WASM', value: 'wasm' },
                    ],
                },
                { key: 'code', label: 'Source', kind: 'textarea', rows: 12, monospace: true, required: true,
                  placeholder: id === 'code.python' ? 'def process(row):\n    return row' : '// custom code',
                  description: id === 'code.python'
                      ? 'Three entry points, and the one you define picks the mode. process(row): a dict in, a dict or None out, a row at a time. transform(table): the whole table at once as a pyarrow Table. transform_batches(batch): streamed a RecordBatch at a time, so a table larger than memory still runs. The last two need pyarrow, and both keep types that the row path would stringify. INPUT_PATH holds the Parquet file the rows arrive in, if you would rather scan it yourself.'
                      : undefined },
            ],
        },
        // The shell arm reads all three and the shared code form offered none,
        // so a shell node always ran in the process's own working directory,
        // through the platform default interpreter, with no time limit.
        ...(id === 'code.shell'
            ? ([{
                  label: 'Shell',
                  fields: [
                      {
                          key: 'workingDir',
                          label: 'Working directory',
                          kind: 'file-path',
                          description: "Where the command runs. Left blank it inherits the engine's own working directory, which is not where a pipeline's files usually are.",
                      },
                      {
                          key: 'shell',
                          label: 'Interpreter',
                          kind: 'text',
                          placeholder: 'bash',
                          description: 'The interpreter to run the command through. Blank uses the platform default: cmd on Windows, sh elsewhere.',
                      },
                      {
                          key: 'timeoutMs',
                          label: 'Timeout (ms)',
                          kind: 'integer',
                          description: 'Kill the command after this long. Blank means it runs until it exits, which a hung command never does.',
                      },
                  ],
              }] as FormSection[])
            : []),
        ...outputCacheSection(comp),
    ], 'declared');
}

// #238: the JSON source has carried `recursive` / `keep_parent_names` since the
// flatten fix; the transforms had not, so a pipeline that exploded an array and
// then flattened it met `Id`, `Id_1`, `Id_2` again downstream - the naming the
// source option exists to avoid. Shared so the two nodes cannot describe the
// same DuckDB arguments differently.
//
// `Keep parent names` is gated on `recursive` because it does nothing without
// it: at a single level DuckDB produces the same columns either way (measured
// on 1.5.4), and a control that changes nothing is worse than an absent one.
const unnestDepthFields = (recursiveHelp: string): Field[] => [
    {
        key: 'recursive',
        label: 'Expand nested objects',
        kind: 'bool',
        defaultValue: false,
        description: recursiveHelp,
    },
    {
        key: 'keepParentNames',
        label: 'Keep parent names',
        kind: 'bool',
        defaultValue: false,
        // The condition compares String(value), and recursive defaults to
        // false, so an untouched node evaluates this as 'false' and hides it.
        visibleWhen: [{ key: 'recursive', equals: ['true'] }],
        description:
            'Name each expanded column after the object it came from - owner.Id and account.Id rather than Id, Id_1 and Id_2. Without this, several objects carrying the same field produce columns whose names say nothing about where they came from.',
    },
];

// AI / Vector ----------------------------------------------------------

// A Provider select (OpenAI / Anthropic / Cohere / HuggingFace / Ollama) lived
// here and no engine arm read it - there is no `provider` literal anywhere in
// crates/ or apps/. The control that does work is `baseUrl`, which every AI arm
// honours, so pointing that at a provider is how a provider is chosen.

// #258: the two knobs that decide how a batch-inference stage behaves at
// scale. Parallel requests defaults to 1, which is exactly the sequential
// behaviour these stages had before, so an existing pipeline does not change
// until someone raises it.
// #258: rate limiting controls how fast money leaves, not how much. Shared by
// the three transforms that call an API, because a ceiling on one of them is
// not a ceiling on the pipeline.
const aiBudgetFields = (): Field[] => [
    {
        key: 'maxRequests',
        label: 'Max requests',
        kind: 'integer',
        description: 'Stop this step once it has issued this many requests. Blank = no limit. This one works against any endpoint, including a self-hosted one with no price to quote.',
    },
    {
        key: 'maxInputTokens',
        label: 'Max input tokens',
        kind: 'integer',
        description: 'Stop once the provider has reported this many prompt tokens. Blank = no limit.',
    },
    {
        key: 'maxOutputTokens',
        label: 'Max output tokens',
        kind: 'integer',
        description: 'Stop once the provider has reported this many completion tokens. Blank = no limit.',
    },
    {
        key: 'maxEstimatedCostUsd',
        label: 'Max estimated cost (USD)',
        kind: 'number',
        description: 'Stop once the token counts multiplied by the prices below reach this. Needs at least one price: a cost ceiling with no prices could never be reached, so it is refused rather than accepted and never fired.',
    },
    {
        key: 'inputUsdPerMillionTokens',
        label: 'Input price per million tokens (USD)',
        kind: 'number',
        description: 'From your provider\'s price list. Only used for the cost ceiling.',
    },
    {
        key: 'outputUsdPerMillionTokens',
        label: 'Output price per million tokens (USD)',
        kind: 'number',
        description: 'From your provider\'s price list. Only used for the cost ceiling.',
    },
];

const aiThroughputFields = (): Field[] => [
    {
        key: 'concurrency',
        label: 'Parallel requests',
        kind: 'integer',
        defaultValue: 1,
        description:
            'How many requests to keep in flight at once. 1 sends them one at a time. Output row order is the input row order either way.',
    },
    {
        key: 'checkpoint',
        label: 'Remember completed rows',
        kind: 'bool',
        defaultValue: false,
        description:
            'Store each row answer as it arrives, and reuse it on a later run instead of paying for it again. The failure this prevents: 399,999 successful paid calls, request 400,000 fails permanently, and a rerun buys all 399,999 a second time. A row is recorded the moment it succeeds, not when the stage finishes. Off by default, because a cache nobody knows is there is worse than paying twice.',
    },
    {
        key: 'checkpointKey',
        label: 'Row identity columns',
        kind: 'columns',
        description:
            'The columns that say which row this IS - a company id, a document id. Identity is those columns AND the whole input row AND the model/prompt configuration, so a row whose text changed is recomputed rather than answered from the old text, and changing the prompt or model invalidates everything. Leave blank and the whole row is the key: a volatile column like a run id then costs reuse rather than causing a wrong answer, which is the safe direction.',
    },
    {
        key: 'checkpointFingerprint',
        label: 'Columns that decide the input changed',
        kind: 'columns',
        description:
            'Which columns count as the work when deciding whether a stored answer still applies. Leave blank and the whole row decides, which never reuses a stale answer and also never reuses anything at all if one volatile column - a run id, an ingestion timestamp - moves every run. Name the columns that actually feed the request and the reuse comes back. Narrowing this is the one setting here that can cause a wrong answer: a column left out is a column whose change goes unnoticed.',
    },
    {
        key: 'maxRetries',
        label: 'Retries on rate limit',
        kind: 'integer',
        defaultValue: 3,
        description:
            'Retries for a single request on HTTP 429 or 5xx, honouring Retry-After. Without this one rate limit throws away every row the stage already paid for. 0 disables retrying.',
    },
];

// #142: fields for pointing an AI transform at a custom OpenAI-compatible
// endpoint (vLLM, LiteLLM, a private gateway, etc). All optional: blank keeps
// the OpenAI default, so existing pipelines are unaffected.
const aiCustomEndpointFields = (): Field[] => [
    {
        key: 'baseUrl',
        label: 'Base URL',
        kind: 'text',
        placeholder: 'https://api.openai.com',
        description:
            'OpenAI-compatible API base. Set this for a Custom provider or self-hosted gateway (vLLM, LiteLLM, Ollama). Leave blank for OpenAI.',
    },
    {
        key: 'endpointPath',
        label: 'Endpoint path',
        kind: 'text',
        placeholder: '/v1/chat/completions',
        description:
            'Override only if your gateway uses a non-standard path. Blank uses this component default.',
    },
    {
        key: 'headers',
        label: 'Custom headers',
        kind: 'key-value',
        description:
            'Extra request headers (e.g. a gateway token). A custom Authorization header overrides the API key.',
    },
];

const distanceMetricField = (): Field => ({
    key: 'metric',
    label: 'Distance metric',
    kind: 'select',
    defaultValue: 'cosine',
    options: [
        { label: 'Cosine', value: 'cosine' },
        { label: 'Euclidean (L2)', value: 'l2' },
        { label: 'Dot product', value: 'dot' },
    ],
});

function synthVectorSink(comp: ComponentDef): ComponentManifest {
    // snk.chroma: keys mirror ChromaSinkSpec's parse in plan/mod.rs.
    if (comp.id === 'snk.chroma') {
        return base(comp, [
        {
            label: 'Chroma',
            fields: [
                {
                    key: 'endpoint',
                    label: 'Endpoint',
                    kind: 'text',
                    placeholder: 'http://localhost:8000',
                    description: 'The Chroma server, or https://api.trychroma.com for Chroma Cloud. Leave empty for a local server.',
                },
                { key: 'collection', label: 'Collection', kind: 'text', required: true },
                { key: 'tenant', label: 'Tenant', kind: 'text', placeholder: 'default_tenant' },
                { key: 'database', label: 'Database', kind: 'text', placeholder: 'default_database' },
                {
                    key: 'apiKey',
                    label: 'API key',
                    kind: 'text',
                    secret: true,
                    placeholder: '••••••••',
                    description: 'For Chroma Cloud. A server of your own takes none.',
                },
            ],
        },
            {
                label: 'Records',
                fields: [
                    { key: 'idColumn', label: 'Id column', kind: 'column', defaultValue: 'id', description: 'Each record\'s id. A record with an id already there is replaced.' },
                    {
                        key: 'vectorColumn',
                        label: 'Embedding column',
                        kind: 'column',
                        defaultValue: 'vector',
                        description: 'A list of numbers. Chroma takes no record without its embedding.',
                    },
                    { key: 'documentColumn', label: 'Document column', kind: 'column', description: 'The text each record keeps, if any. Every other column becomes metadata.' },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 100, description: 'Records a call. Held to what the server takes.' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.pinecone') {
        return base(comp, [
            {
                label: 'Pinecone index',
                fields: [
                    {
                        key: 'indexHost',
                        label: 'Index host',
                        kind: 'text',
                        required: true,
                        placeholder: 'idx-abc123.svc.us-east1-gcp.pinecone.io',
                        description: 'The host part of your index URL. Strip the leading https://.',
                    },
                    { key: 'apiKey', label: 'API key', kind: 'text', required: true, placeholder: '••••••••' },
                ],
            },
            {
                label: 'Body shape',
                fields: [
                    {
                        key: 'shapeHint',
                        label: 'Row shape',
                        kind: 'note',
                        description: 'Each upstream row should already have {id, values, metadata}. Use a Project / Add Column upstream to rename your embedding column to "values" and any extras into a "metadata" struct.',
                    },
                ],
            },
        ], 'upstream');
    }
    // #223. Rows reach Pixeltable as Parquet, which Table.insert accepts
    // directly, so there is nothing to configure beyond the table and mode.
    if (comp.id === 'snk.pixeltable') {
        return base(comp, [
            {
                label: 'Pixeltable',
                fields: [
                    {
                        key: 'table',
                        label: 'Table',
                        kind: 'text',
                        required: true,
                        placeholder: 'myapp.captions',
                        description: 'Pixeltable table path, e.g. myapp.captions.',
                    },
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'insert',
                        options: [
                            { label: 'Insert into existing table', value: 'insert' },
                            { label: 'Create table from these rows', value: 'create' },
                        ],
                        description:
                            'Insert requires the table to exist already. Create infers its schema from the incoming rows.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'snk.lancedb') {
        return base(comp, [
            {
                label: 'LanceDB',
                fields: [
                    { key: 'uri', label: 'Dataset URI', kind: 'text', required: true, placeholder: '/path/to/dataset  or  db://my-db  or  s3://bucket/ds' },
                    { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'embeddings' },
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'create',
                        options: [
                            { label: 'Create / overwrite', value: 'create' },
                            { label: 'Append', value: 'append' },
                        ],
                    },
                ],
            },
            {
                label: 'Cloud / auth (optional)',
                fields: [
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: 'for db:// LanceDB Cloud' },
                    { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.qdrant') {
        return base(comp, [
            {
                label: 'Qdrant cluster',
                fields: [
                    {
                        key: 'clusterUrl',
                        label: 'Cluster URL',
                        kind: 'text',
                        required: true,
                        placeholder: 'https://xyz-east1.aws.cloud.qdrant.io:6333',
                    },
                    { key: 'collection', label: 'Collection', kind: 'text', required: true, placeholder: 'documents' },
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'Body shape',
                fields: [
                    {
                        key: 'shapeHint',
                        label: 'Row shape',
                        kind: 'note',
                        description: 'Each upstream row should already have {id, vector, payload}. Use Project / Add Column upstream to reshape if needed.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.weaviate') {
        return base(comp, [
            {
                label: 'Weaviate cluster',
                fields: [
                    {
                        key: 'endpoint',
                        label: 'Cluster endpoint',
                        kind: 'text',
                        required: true,
                        placeholder: 'https://my-cluster.weaviate.network',
                    },
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'Body shape',
                fields: [
                    {
                        key: 'shapeHint',
                        label: 'Row shape',
                        kind: 'note',
                        description: 'Each upstream row should already have {class, properties, vector}. The engine wraps the batch in {objects: [...]}.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.milvus') {
        return base(comp, [
            {
                label: 'Milvus cluster',
                fields: [
                    { key: 'endpoint', label: 'Cluster endpoint', kind: 'text', required: true, placeholder: 'https://in03-...api.cloud.zilliz.com' },
                    { key: 'collection', label: 'Collection', kind: 'text', required: true, placeholder: 'documents' },
                    { key: 'apiKey', label: 'API key (Bearer)', kind: 'text', placeholder: '••••••••' },
                ],
            },
            {
                label: 'Body shape',
                fields: [
                    {
                        key: 'shapeHint',
                        label: 'Row shape',
                        kind: 'note',
                        description: 'Each upstream row should have {id, vector, ...}. The engine wraps as {collectionName, data: [...]}.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'snk.pgvector') {
        return base(comp, [
            { label: 'Connection', fields: dbConnectionFields(comp.id) },
            { label: 'Destination', fields: [
                { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'public' },
                { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'embeddings' },
                {
                    key: 'mode',
                    label: 'Write mode',
                    kind: 'select',
                    defaultValue: 'overwrite',
                    options: [
                        { label: 'Create or replace', value: 'overwrite' },
                        { label: 'Append (insert)', value: 'append' },
                        { label: 'Upsert on conflict', value: 'upsert' },
                        { label: 'Truncate + insert', value: 'truncate' },
                    ],
                },
                {
                    key: 'conflictColumns',
                    label: 'Conflict columns (for upsert)',
                    kind: 'columns',
                    description: 'Required when mode is upsert.',
                },
            ]},
        ], 'upstream');
    }
    return base(
        comp,
        [
            {
                label: 'Vector store',
                fields: [
                    { key: 'endpoint', label: 'Endpoint / host', kind: 'text', placeholder: 'http://localhost:6333' },
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                    { key: 'collection', label: 'Collection / index', kind: 'text', required: true, placeholder: 'documents' },
                    { ...connectionRefField(connectionKindFor(comp.id)), label: 'Or use saved connection' },
                ],
            },
            {
                label: 'Vectors',
                fields: [
                    { key: 'embeddingColumn', label: 'Embedding column', kind: 'column', required: true, description: 'Column holding the vector (array of floats).' },
                    { key: 'idColumn', label: 'ID column', kind: 'column' },
                    { key: 'metadataColumns', label: 'Metadata columns', kind: 'columns', description: 'Stored alongside each vector.' },
                    { key: 'dimension', label: 'Dimensions', kind: 'integer', defaultValue: 1536 },
                    distanceMetricField(),
                    {
                        key: 'mode',
                        label: 'Write mode',
                        kind: 'select',
                        defaultValue: 'upsert',
                        options: [
                            { label: 'Upsert', value: 'upsert' },
                            { label: 'Insert', value: 'insert' },
                        ],
                    },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 100 },
                    { key: 'createIfMissing', label: 'Create collection if missing', kind: 'bool', defaultValue: true },
                ],
            },
        ],
        'upstream',
    );
}

function synthVectorSource(comp: ComponentDef): ComponentManifest {
    // src.pinecone: keys mirror PineconeSourceSpec's parse in plan/mod.rs.
    if (comp.id === 'src.pinecone') {
        return base(comp, [
            {
                label: 'Pinecone',
                fields: [
                    {
                        key: 'indexHost',
                        label: 'Index host',
                        kind: 'text',
                        required: true,
                        placeholder: 'idx-abc123.svc.us-east1-gcp.pinecone.io',
                        description: 'The address the console shows for the index. A full http:// address reads a local one.',
                    },
                    { key: 'apiKey', label: 'API key', kind: 'text', required: true, secret: true, placeholder: '••••••••' },
                    { key: 'namespace', label: 'Namespace', kind: 'text', description: 'Leave empty for the default namespace.' },
                ],
            },
            {
                label: 'Read',
                fields: [
                    { key: 'prefix', label: 'Id prefix', kind: 'text', placeholder: 'doc#', description: 'Only the records whose ids start with this.' },
                    { key: 'withVector', label: 'Include vectors', kind: 'bool', defaultValue: false, description: 'Adds each record\'s values as a vector column.' },
                    { key: 'pageSize', label: 'Page size', kind: 'integer', defaultValue: 100, description: 'Ids listed a page; Pinecone lists at most 100.' },
                    {
                        key: 'maxPages',
                        label: 'Max pages',
                        kind: 'integer',
                        defaultValue: 100,
                        description: 'A namespace with more records than this many pages hold fails the run rather than reading part of it.',
                    },
                ],
            },
        ]);
    }
    // src.chroma: keys mirror ChromaSourceSpec's parse in plan/mod.rs.
    if (comp.id === 'src.chroma') {
        return base(comp, [
        {
            label: 'Chroma',
            fields: [
                {
                    key: 'endpoint',
                    label: 'Endpoint',
                    kind: 'text',
                    placeholder: 'http://localhost:8000',
                    description: 'The Chroma server, or https://api.trychroma.com for Chroma Cloud. Leave empty for a local server.',
                },
                { key: 'collection', label: 'Collection', kind: 'text', required: true },
                { key: 'tenant', label: 'Tenant', kind: 'text', placeholder: 'default_tenant' },
                { key: 'database', label: 'Database', kind: 'text', placeholder: 'default_database' },
                {
                    key: 'apiKey',
                    label: 'API key',
                    kind: 'text',
                    secret: true,
                    placeholder: '••••••••',
                    description: 'For Chroma Cloud. A server of your own takes none.',
                },
            ],
        },
            {
                label: 'Read',
                fields: [
                    {
                        key: 'filter',
                        label: 'Metadata filter (JSON)',
                        kind: 'textarea',
                        rows: 3,
                        placeholder: '{"category": "docs"}',
                        description: "Chroma's own where filter on the metadata. Leave empty for every record.",
                    },
                    { key: 'withVector', label: 'Include embeddings', kind: 'bool', defaultValue: false, description: 'Adds each record\'s embedding as a vector column.' },
                    { key: 'pageSize', label: 'Page size', kind: 'integer', defaultValue: 100 },
                    {
                        key: 'maxPages',
                        label: 'Max pages',
                        kind: 'integer',
                        defaultValue: 100,
                        description: 'A collection with more records than this many pages hold fails the run rather than reading part of it.',
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'src.pgvector') {
        // pgvector tables live inside a regular Postgres server, so the
        // same connection + table form as src.postgres applies. Vector
        // columns come through DuckDB's postgres extension as FLOAT[N].
        return base(comp, [
            { label: 'Connection', fields: dbConnectionFields(comp.id) },
            { label: 'Table', fields: [
                { key: 'schemaName', label: 'Schema', kind: 'text', defaultValue: 'public' },
                { key: 'tableName', label: 'Table', kind: 'text', required: true, placeholder: 'embeddings' },
            ]},
        ]);
    }
    // #223. Pixeltable exchanges through Parquet, so the schema is only known
    // once the table is exported - hence 'upstream' rather than an autodetect
    // placeholder we could not honestly fill in.
    if (comp.id === 'src.pixeltable') {
        return base(
            comp,
            [
                {
                    label: 'Pixeltable',
                    fields: [
                        {
                            key: 'table',
                            label: 'Table',
                            kind: 'text',
                            required: true,
                            placeholder: 'myapp.media',
                            description:
                                'Pixeltable table path. Append :N to read a past version, e.g. myapp.media:3.',
                        },
                        {
                            key: 'columns',
                            label: 'Columns (optional)',
                            kind: 'text',
                            placeholder: 'id, caption, score',
                            description: 'Comma-separated. Empty reads every column.',
                        },
                        {
                            key: 'filter',
                            label: 'Where (optional)',
                            kind: 'text',
                            placeholder: 't.score > 0.8',
                            description:
                                'A Pixeltable expression, evaluated by Pixeltable before export. The table is bound as t.',
                        },
                        { key: 'limit', label: 'Limit (optional)', kind: 'integer' },
                    ],
                },
            ],
            'upstream',
        );
    }
    if (comp.id === 'src.lancedb') {
        return base(comp, [
            {
                label: 'LanceDB',
                fields: [
                    { key: 'uri', label: 'Dataset URI', kind: 'text', required: true, placeholder: '/path/to/dataset  or  db://my-db  or  s3://bucket/ds' },
                    { key: 'table', label: 'Table', kind: 'text', required: true, placeholder: 'embeddings' },
                    { key: 'limit', label: 'Limit (optional)', kind: 'integer' },
                ],
            },
            {
                label: 'Cloud / auth (optional)',
                fields: [
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: 'for db:// LanceDB Cloud' },
                    { key: 'region', label: 'Region', kind: 'text', placeholder: 'us-east-1' },
                ],
            },
        ]);
    }
    return base(comp, [
        {
            label: 'Vector store',
            fields: [
                { key: 'endpoint', label: 'Endpoint / host', kind: 'text' },
                { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                { key: 'collection', label: 'Collection / index', kind: 'text', required: true },
                { ...connectionRefField(connectionKindFor(comp.id)), label: 'Or use saved connection' },
            ],
        },
        {
            label: 'Query',
            fields: [
                {
                    key: 'queryMode',
                    label: 'Mode',
                    kind: 'select',
                    defaultValue: 'fetch',
                    options: [
                        { label: 'Fetch all', value: 'fetch' },
                        { label: 'Similarity search', value: 'search' },
                    ],
                },
                { key: 'queryText', label: 'Query text', kind: 'textarea', rows: 2, description: 'For similarity search.' },
                { key: 'topK', label: 'Top K', kind: 'integer', defaultValue: 10 },
                { key: 'filter', label: 'Metadata filter (JSON)', kind: 'textarea', rows: 3, placeholder: '{"source": "docs"}' },
            ],
        },
    ]);
}

function synthAiTransform(comp: ComponentDef): ComponentManifest {
    const id = comp.id;
    if (id === 'xf.ai.text_search') {
        return base(comp, [
            {
                label: 'Full-text search',
                fields: [
                    {
                        key: 'idColumn',
                        label: 'ID column',
                        kind: 'column',
                        required: true,
                        description: 'Unique row identifier; required by the BM25 index.',
                    },
                    {
                        key: 'textColumns',
                        label: 'Text columns to index',
                        kind: 'columns',
                        required: true,
                    },
                    {
                        key: 'query',
                        label: 'Search query',
                        kind: 'text',
                        required: true,
                        placeholder: 'duckdb analytics',
                    },
                    {
                        key: 'topK',
                        label: 'Top K',
                        kind: 'integer',
                        description: 'Optional: keep only the K highest-scoring rows.',
                    },
                    {
                        key: 'outputColumn',
                        label: 'Score column',
                        kind: 'text',
                        defaultValue: 'score',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.ai.vector_search') {
        return base(comp, [
            {
                label: 'Vector similarity search',
                fields: [
                    {
                        key: 'vectorColumn',
                        label: 'Vector column',
                        kind: 'column',
                        required: true,
                        description: 'Column holding the embeddings (array of floats).',
                    },
                    {
                        key: 'targetVector',
                        label: 'Query vector',
                        kind: 'expression',
                        rows: 3,
                        required: true,
                        placeholder: '[0.1, 0.2, 0.3, ...]',
                        description: 'JSON array of floats, length must equal Dimension.',
                    },
                    {
                        key: 'dimension',
                        label: 'Dimension',
                        kind: 'integer',
                        required: true,
                        defaultValue: 384,
                    },
                    {
                        key: 'distanceMetric',
                        label: 'Distance metric',
                        kind: 'select',
                        defaultValue: 'cosine',
                        options: [
                            { label: 'Cosine similarity (higher = closer)', value: 'cosine' },
                            { label: 'L2 distance (lower = closer)', value: 'l2' },
                            { label: 'Inner product (higher = closer)', value: 'inner_product' },
                        ],
                    },
                    {
                        key: 'topK',
                        label: 'Top K',
                        kind: 'integer',
                        description: 'Leave empty to score every row; set K to keep only the K closest.',
                    },
                    {
                        key: 'outputColumn',
                        label: 'Score column',
                        kind: 'text',
                        defaultValue: 'similarity_score',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.ai.embed') {
        return base(comp, [
            {
                label: 'Embeddings',
                fields: [
                    { key: 'inputColumn', label: 'Text column', kind: 'column', required: true },
                    { key: 'model', label: 'Model', kind: 'text', defaultValue: 'text-embedding-3-small' },
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'embedding' },
                    { key: 'dimension', label: 'Dimensions', kind: 'integer', defaultValue: 1536 },
                    { key: 'batchSize', label: 'Batch size', kind: 'integer', defaultValue: 100 },
                    ...aiThroughputFields(),
                    ...aiBudgetFields(),
                    ...aiCustomEndpointFields(),
                ],
            },
        ], 'declared');
    }
    if (id === 'xf.ai.llm') {
        return base(comp, [
            {
                label: 'Model',
                fields: [
                    { key: 'model', label: 'Model', kind: 'text', defaultValue: 'gpt-4o-mini' },
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' },
                    ...aiCustomEndpointFields(),
                ],
            },
            {
                label: 'Prompt',
                fields: [
                    {
                        key: 'promptTemplate',
                        label: 'Prompt template',
                        kind: 'textarea',
                        rows: 6,
                        monospace: true,
                        required: true,
                        placeholder: 'Clean and normalize this address:\n{address}',
                        description: 'Reference columns with {column_name}.',
                    },
                    {
                        // Sent as the system message on every request. The arm
                        // has always read it and no field offered it, so the
                        // one control that sets a model's standing instructions
                        // was reachable only by hand-editing the pipeline.
                        key: 'systemPrompt',
                        label: 'System prompt',
                        kind: 'textarea',
                        rows: 3,
                        placeholder: 'You are a data cleaning assistant. Answer with the value only.',
                        description: 'Standing instructions sent with every row, separate from the per-row prompt above. Blank sends none.',
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', required: true, defaultValue: 'ai_result' },
                    { key: 'temperature', label: 'Temperature', kind: 'number', defaultValue: 0 },
                    { key: 'maxTokens', label: 'Max tokens', kind: 'integer', defaultValue: 256 },
                    ...aiThroughputFields(),
                    ...aiBudgetFields(),
                ],
            },
            // #258: extraction wants columns, not a paragraph that happens to
            // contain the answer.
            {
                label: 'Structured output',
                fields: [
                    {
                        key: 'responseFormat',
                        label: 'Reply shape',
                        kind: 'select',
                        defaultValue: 'text',
                        options: [
                            { label: 'Free text', value: 'text' },
                            { label: 'Any JSON object', value: 'json_object' },
                            { label: 'A JSON Schema you define', value: 'json_schema' },
                        ],
                        description: 'With a schema, the provider enforces the shape while it writes, and the reply is checked again here in case the endpoint accepted the setting and ignored it.',
                    },
                    {
                        key: 'jsonSchema',
                        label: 'JSON Schema',
                        kind: 'textarea',
                        rows: 10,
                        monospace: true,
                        placeholder: '{\n  "type": "object",\n  "properties": {\n    "vendor": { "type": "string" },\n    "total": { "type": "number" }\n  },\n  "required": ["vendor", "total"]\n}',
                        description: 'Only used when the reply shape is a JSON Schema. Parsed before the first request, so a mistake here costs nothing.',
                    },
                    {
                        key: 'schemaName',
                        label: 'Schema name',
                        kind: 'text',
                        defaultValue: 'extraction',
                        description: 'Sent alongside the schema; providers require one.',
                    },
                    {
                        key: 'expandColumns',
                        label: 'Turn the reply fields into columns',
                        kind: 'bool',
                        defaultValue: false,
                        description: 'Each top-level field of the reply becomes its own column instead of one JSON column downstream has to unpack. A field with the same name as an incoming column is refused before the run starts rather than overwriting it.',
                    },
                    {
                        key: 'onInvalid',
                        label: 'When a reply does not match',
                        kind: 'select',
                        defaultValue: 'fail',
                        options: [
                            { label: 'Stop the run', value: 'fail' },
                            { label: 'Leave the row empty and carry on', value: 'null' },
                        ],
                        description: 'Stopping is the default: an extraction that quietly produced nulls for a tenth of its rows is worse than one that stopped.',
                    },
                ],
            },
        ], 'declared');
    }
    if (id === 'xf.ai.chunk') {
        return base(comp, [
            {
                label: 'Chunking',
                fields: [
                    { key: 'inputColumn', label: 'Text column', kind: 'column', required: true },
                    // A `strategy` select (sentence / recursive / semantic) was here.
                    // AiChunkSpec has no strategy member and the arm never looks for
                    // one - the splitter is fixed-size only.
                    // Characters, not tokens: `chunk_text` windows `text.chars()`
                    // and nothing in the workspace tokenizes. The defaults are the
                    // ENGINE's own fallbacks, because a defaultValue is only shown
                    // and never written into the node, so an untouched node ran
                    // 1000/100 while the form displayed 512/64.
                    {
                        key: 'chunkSize',
                        label: 'Chunk size (characters)',
                        kind: 'integer',
                        defaultValue: 1000,
                        description: 'Characters, not tokens - the splitter is a plain character window. English runs about 4 characters per token, so 1000 characters is roughly 250 tokens.',
                    },
                    // The engine reads `chunkOverlap`, which is also the name used
                    // everywhere else; `overlap` reached nothing.
                    { key: 'chunkOverlap', label: 'Overlap (characters)', kind: 'integer', defaultValue: 100 },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'chunk' },
                    // The arm reads `mode` and it decides the SHAPE of the
                    // output, which every downstream node has to match. With
                    // no field it was always explode, and the array form was
                    // reachable only by hand-editing the pipeline.
                    {
                        key: 'mode',
                        label: 'Output shape',
                        kind: 'select',
                        defaultValue: 'explode',
                        options: [
                            { label: 'One row per chunk', value: 'explode' },
                            { label: 'One row per input, chunks as a JSON array', value: 'array' },
                        ],
                        description: 'One row per chunk also carries chunk_index and chunk_count alongside the rest of the source row. The array form keeps one row per input and puts the chunks in the output column.',
                    },
                ],
            },
        ], 'declared');
    }
    if (id === 'xf.ai.pii') {
        return base(comp, [
            {
                // Every field here used to be a different name than the arm
                // reads. It wrote `columns`, `entities` and `action`; the arm
                // reads `inputColumn`, `outputColumn` and `types`, and has no
                // action concept - redaction is always replacement with
                // [REDACTED-X].
                //
                // The one that mattered: `entities` never reached `types`, so
                // `types` stayed empty, and empty means ALL in pii_patterns.
                // A narrower selection silently over-redacted, and the
                // placeholder advertised `name`, which the redactor cannot
                // detect at all - so free text redacted in the belief that
                // names were masked went out with the names in it.
                label: 'PII redaction',
                fields: [
                    {
                        key: 'inputColumn',
                        label: 'Text column',
                        kind: 'column',
                        required: true,
                        description: 'The column whose text is scanned. One column per node.',
                    },
                    {
                        key: 'outputColumn',
                        label: 'Write to',
                        kind: 'text',
                        placeholder: 'leave blank to redact in place',
                        description: 'Blank overwrites the text column with its redacted form.',
                    },
                    {
                        key: 'types',
                        label: 'Types to redact',
                        kind: 'text',
                        placeholder: 'leave blank for all four',
                        description: 'Comma-separated, from exactly: email, phone, ssn, credit_card. Blank redacts all four. These are regex shapes, deliberately conservative - a name, an address or a date of birth has no reliable shape and is NOT detected, so do not rely on this to remove them.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (id === 'xf.ai.classify') {
        return base(comp, [
            {
                label: 'Classify',
                fields: [
                    {
                        key: 'provider',
                        label: 'Decision engine',
                        kind: 'select',
                        defaultValue: 'openai',
                        options: [
                            { label: 'Chat model (OpenAI-compatible)', value: 'openai' },
                            { label: 'Jev evaluation model (Vercel AI Gateway)', value: 'jev' },
                            { label: 'Kev decision model (your own server)', value: 'kev' },
                        ],
                        description: 'A chat model is asked for the label and its prose is matched back to your list, so an off-list reply becomes UNKNOWN. Jev and Kev are asked a typed choice question whose options ARE your labels, so they cannot answer off-list, and they also write <output column>_confidence with the probability given to the label picked. Kev (github.com/jaredpalmer/kev) is a Jev-like model you run yourself: a blank Base URL means its server on http://127.0.0.1:8008.',
                    },
                    { key: 'inputColumn', label: 'Text column', kind: 'column', required: true },
                    { key: 'categories', label: 'Labels', kind: 'text', required: true, placeholder: 'positive, neutral, negative', description: 'Comma-separated candidate labels.' },
                    { key: 'model', label: 'Model', kind: 'text', defaultValue: 'gpt-4o-mini', description: 'Left empty, a chat provider uses gpt-4o-mini, Jev uses typesafe-ai/jev and Kev uses kev-latest.' },
                    { key: 'apiKey', label: 'API key', kind: 'text', placeholder: '••••••••' , description: 'For Jev this is a Vercel AI Gateway API key, sent as a bearer token. Kev needs one only when its server was started with KEV_API_KEY.' },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'category' },
                    ...aiCustomEndpointFields(),
                    ...aiThroughputFields(),
                    ...aiBudgetFields(),
                ],
            },
        ], 'declared');
    }
    if (id === 'xf.ai.dedupe') {
        return base(comp, [
            {
                label: 'Semantic dedupe',
                fields: [
                    { key: 'embeddingColumn', label: 'Embedding column', kind: 'column', description: 'Vector column to compare.' },
                    { key: 'textColumn', label: 'Or text column', kind: 'column', description: 'Embedded on the fly if no vector column.' },
                    { key: 'threshold', label: 'Similarity threshold', kind: 'number', defaultValue: 0.95, description: '0.0-1.0; higher keeps only very-close rows as duplicates.' },
                    distanceMetricField(),
                    {
                        key: 'keep',
                        label: 'Keep',
                        kind: 'select',
                        defaultValue: 'first',
                        options: [
                            { label: 'First', value: 'first' },
                            { label: 'Last', value: 'last' },
                        ],
                    },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthGeoTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.geo.distance') {
        return base(comp, [
            {
                label: 'Spatial distance',
                fields: [
                    { key: 'geomColumn', label: 'Geometry column', kind: 'column', required: true },
                    {
                        key: 'targetWkt',
                        label: 'Target geometry (WKT)',
                        kind: 'text',
                        required: true,
                        placeholder: 'POINT(0 0)',
                        description: 'Well-Known Text. The measurement function is chosen from the input CRS: geographic (degrees) uses the spheroid distance (metres); projected (metres/feet) uses the planar distance. Geometry with no CRS is rejected.',
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'distance' },
                ],
            },
        ], 'upstream');
    }
    // Issue #177: CRS-aware Length / Perimeter / Area. Each auto-selects the
    // spheroidal function for a geographic CRS (degrees) or the planar one for a
    // projected CRS (metres/feet), and errors when the geometry has no CRS.
    const measure = (label: string, out: string, blurb: string) =>
        base(comp, [
            {
                label,
                fields: [
                    { key: 'geomColumn', label: 'Geometry column', kind: 'column', required: true },
                    {
                        key: 'outputColumn',
                        label: 'Output column',
                        kind: 'text',
                        defaultValue: out,
                        description: blurb,
                    },
                ],
            },
        ], 'upstream');
    if (comp.id === 'xf.geo.length') {
        return measure(
            'Spatial length',
            'length',
            'Length of each line geometry. Geographic CRS returns metres (spheroid); projected CRS returns the CRS linear unit. No CRS is rejected.',
        );
    }
    if (comp.id === 'xf.geo.perimeter') {
        return measure(
            'Spatial perimeter',
            'perimeter',
            'Perimeter of each polygon. Geographic CRS returns metres (spheroid); projected CRS returns the CRS linear unit. No CRS is rejected.',
        );
    }
    if (comp.id === 'xf.geo.area') {
        return measure(
            'Spatial area',
            'area',
            'Area of each polygon. Geographic CRS returns square metres (spheroid); projected CRS returns squared CRS linear unit. No CRS is rejected.',
        );
    }
    if (comp.id === 'xf.geo.buffer') {
        return base(comp, [
            {
                label: 'Spatial buffer',
                fields: [
                    { key: 'geomColumn', label: 'Geometry column', kind: 'column', required: true },
                    { key: 'distance', label: 'Buffer distance', kind: 'number', required: true, defaultValue: 1.0 },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'buffer' },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.geo.flip') {
        return base(comp, [
            {
                label: 'Flip coordinates',
                fields: [
                    {
                        key: 'geomColumn',
                        label: 'Geometry column',
                        kind: 'column',
                        required: true,
                        description: 'Swaps the X/Y of every vertex (fixes lat,lon data stored as lon,lat and vice versa). The geometry column is replaced in place; all other columns pass through.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.geo.setcrs') {
        return base(comp, [
            {
                label: 'Define projection',
                fields: [
                    { key: 'geomColumn', label: 'Geometry column', kind: 'column', required: true },
                    {
                        key: 'crs',
                        label: 'Coordinate reference system',
                        kind: 'text',
                        required: true,
                        defaultValue: 'EPSG:4326',
                        placeholder: 'EPSG:4326',
                        description: 'Assigns this CRS to the geometry without moving the coordinates (ST_SetCRS) - use it when the data has correct coordinates but missing or unknown CRS metadata. Any authority code the DuckDB Spatial extension knows works, e.g. EPSG:4326 (WGS 84) or EPSG:3857 (Web Mercator). The geometry column is replaced in place; all other columns pass through.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.geo.reproject') {
        return base(comp, [
            {
                label: 'Reproject geometry',
                fields: [
                    { key: 'geomColumn', label: 'Geometry column', kind: 'column', required: true },
                    {
                        key: 'sourceCrs',
                        label: 'Current CRS',
                        kind: 'text',
                        required: true,
                        defaultValue: 'EPSG:4326',
                        placeholder: 'EPSG:4326',
                        description: 'The CRS the geometry is currently in. It is pinned with ST_SetCRS before the transform, so reprojection works even when the input carries no CRS metadata.',
                    },
                    {
                        key: 'targetCrs',
                        label: 'New CRS',
                        kind: 'text',
                        required: true,
                        defaultValue: 'EPSG:3857',
                        placeholder: 'EPSG:3857',
                        description: 'The CRS to reproject into (ST_Transform). Must differ from the current CRS.',
                    },
                    {
                        key: 'alwaysXy',
                        label: 'Always XY (lon/lat axis order)',
                        kind: 'bool',
                        defaultValue: true,
                        description: 'Force lon/lat (X/Y) axis order, matching the GeoParquet / de-facto standard. Leave on unless you specifically need authority-defined axis order.',
                    },
                ],
            },
        ], 'upstream');
    }
    // #217 / #218: the two overlay transforms take a second layer on the
    // lookup input, so both need a geometry column per side.
    if (comp.id === 'xf.geo.clip' || comp.id === 'xf.geo.erase') {
        const isClip = comp.id === 'xf.geo.clip';
        const otherLabel = isClip ? 'Clip' : 'Erase';
        const otherKey = isClip ? 'clipGeomColumn' : 'eraseGeomColumn';
        return base(comp, [
            {
                label: `${otherLabel} layers`,
                fields: [
                    {
                        key: 'geomColumn',
                        label: 'Input geometry column',
                        kind: 'column',
                        required: true,
                        description:
                            'Geometry column on the main input. Its attributes are all preserved; only this column is replaced.',
                    },
                    {
                        key: otherKey,
                        label: `${otherLabel} layer geometry column`,
                        kind: 'text',
                        description: `Geometry column on the second input (the ${otherLabel.toLowerCase()} layer). Defaults to the same name as the input geometry column.`,
                    },
                ],
            },
        ]);
    }
    if (comp.id === 'xf.geo.create') {
        return base(comp, [
            {
                label: 'Create geometry',
                fields: [
                    {
                        key: 'source',
                        label: 'Build from',
                        kind: 'select',
                        defaultValue: 'xy',
                        options: [
                            { label: 'X / Y coordinate columns (Point)', value: 'xy' },
                            { label: 'WKT text column', value: 'wkt' },
                            { label: 'WKB binary column', value: 'wkb' },
                        ],
                        description: 'How the geometry is stored in the input. X/Y builds a point; WKT and WKB parse whatever geometry they contain.',
                    },
                    { key: 'xColumn', label: 'X (longitude) column', kind: 'column', visibleWhen: [{ key: 'source', equals: 'xy' }] },
                    { key: 'yColumn', label: 'Y (latitude) column', kind: 'column', visibleWhen: [{ key: 'source', equals: 'xy' }] },
                    { key: 'wktColumn', label: 'WKT column', kind: 'column', visibleWhen: [{ key: 'source', equals: 'wkt' }] },
                    { key: 'wkbColumn', label: 'WKB column', kind: 'column', visibleWhen: [{ key: 'source', equals: 'wkb' }] },
                    {
                        key: 'crs',
                        label: 'Coordinate reference system',
                        kind: 'text',
                        defaultValue: 'EPSG:4326',
                        placeholder: 'EPSG:4326',
                        description: 'Stamped onto the new geometry with ST_SetCRS. Leave blank to build the geometry without a CRS.',
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'geom' },
                    {
                        key: 'removeSource',
                        label: 'Remove source field(s)',
                        kind: 'bool',
                        defaultValue: true,
                        description: 'Drop the X/Y, WKT, or WKB column(s) once the geometry column is built.',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.geo.intersects') {
        return base(comp, [
            {
                label: 'Spatial intersects',
                fields: [
                    { key: 'geomColumn', label: 'Geometry column', kind: 'column', required: true },
                    {
                        key: 'targetWkt',
                        label: 'Target geometry (WKT)',
                        kind: 'text',
                        required: true,
                        placeholder: 'POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))',
                        description: 'Each row gets a boolean: does its geometry overlap this target? Pair with Filter Rows to keep only the matches.',
                    },
                    { key: 'outputColumn', label: 'Output column', kind: 'text', defaultValue: 'intersects' },
                ],
            },
        ], 'upstream');
    }
    return base(comp, [], 'upstream');
}

function synthDebugTransform(comp: ComponentDef): ComponentManifest {
    if (comp.id === 'xf.assert') {
        return base(comp, [
            {
                label: 'Assertion',
                fields: [
                    {
                        key: 'predicate',
                        label: 'SQL predicate (must be true on every row)',
                        kind: 'expression',
                        required: true,
                        rows: 2,
                        placeholder: 'amount >= 0',
                        description: 'Plain SQL boolean expression evaluated per row. If any row returns false, the pipeline raises with the message below.',
                    },
                    {
                        key: 'message',
                        label: 'Error message (optional)',
                        kind: 'text',
                        placeholder: 'amount must be non-negative',
                    },
                ],
            },
        ], 'upstream');
    }
    if (comp.id === 'xf.log') {
        return base(comp, [
            {
                label: 'Log Rows',
                fields: [
                    {
                        key: 'label',
                        label: 'Log label',
                        kind: 'text',
                        placeholder: 'after-filter',
                        description: 'Shown in the Output / Console next to the logged rows.',
                    },
                    {
                        key: 'limit',
                        label: 'Max rows to print',
                        kind: 'integer',
                        defaultValue: 100,
                    },
                    {
                        key: 'columns',
                        label: 'Columns (blank = all)',
                        kind: 'columns',
                    },
                ],
            },
        ], 'upstream');
    }
    return synthGeneric(comp, 'upstream');
}

function synthGeneric(comp: ComponentDef, schemaSource: SchemaSource = 'upstream'): ComponentManifest {
    return base(comp, [
        {
            label: 'Settings',
            fields: [
                { key: 'notes', label: 'Notes', kind: 'textarea', rows: 3, description: 'Component-specific configuration not yet modeled - describe the intent here.' },
            ],
        },
    ], schemaSource);
}

// xf.dbt lives in the Custom Code palette section (group code.dbt) but needs
// its own settings, so it is dispatched by id at the top of synthesizeManifest
// rather than via the group table.
function synthDbt(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Inline model',
            fields: [
                {
                    key: 'model',
                    label: 'Model SQL',
                    kind: 'textarea',
                    rows: 8,
                    placeholder:
                        "select country, sum(amount) as revenue\nfrom {{ var('duckle_input') }}\ngroup by country",
                    description: "Write one dbt model right here - no external project needed. Reference the upstream node with {{ var('duckle_input') }}. The engine scaffolds an ephemeral dbt project and runs it. Leave empty to use an existing project below instead.",
                },
                {
                    key: 'modelName',
                    label: 'Model name',
                    kind: 'text',
                    defaultValue: 'duckle_model',
                    description: 'Name of the inline model and its output table.',
                },
            ],
        },
        {
            label: 'Existing project (alternative to inline)',
            fields: [
                {
                    key: 'projectDir',
                    label: 'Project directory',
                    kind: 'text',
                    placeholder: 'C:\\work\\my_dbt_project',
                    description: 'Folder containing dbt_project.yml. Use this to run an existing dbt project instead of an inline model. The engine generates profiles.yml for the dbt-duckdb adapter pointed at this run.',
                },
                {
                    key: 'command',
                    label: 'dbt command',
                    kind: 'text',
                    defaultValue: 'run',
                    placeholder: 'run --select staging+',
                    description: 'dbt subcommand and flags, split on spaces. Examples: run, build (run + test), test, "run --select my_model".',
                },
                {
                    key: 'outputModel',
                    label: 'Output model (optional)',
                    kind: 'text',
                    placeholder: 'fct_daily_revenue',
                    description: 'Read this model back as the node output. Leave empty (project mode) to emit a per-model run summary. In inline mode this defaults to the model name.',
                },
            ],
        },
        {
            label: 'Advanced',
            fields: [
                {
                    key: 'schema',
                    label: 'Schema',
                    kind: 'text',
                    defaultValue: 'main',
                    description: 'Schema dbt materializes into (the generated profile target schema).',
                },
                {
                    key: 'database',
                    label: 'Target database file (optional)',
                    kind: 'text',
                    placeholder: 'leave empty to use the run database',
                    description: 'A specific DuckDB file to build into. Default: the pipeline run database, so dbt composes with the rest of the canvas.',
                },
                {
                    key: 'dbtBin',
                    label: 'dbt executable (optional)',
                    kind: 'text',
                    placeholder: 'dbt',
                    description: 'Path to dbt if it is not on PATH / not the bundled one. Needs the DuckDB adapter (dbt-duckdb).',
                },
                {
                    key: 'timeoutMs',
                    label: 'Timeout (ms, optional)',
                    kind: 'number',
                    placeholder: 'e.g. 600000',
                    description: 'Kill the dbt process after this many milliseconds. Empty = no timeout.',
                },
            ],
        },
    ]);
}

// Main entry ------------------------------------------------------------

export function synthesizeManifest(componentId: string): ComponentManifest | undefined {
    const manifest = dispatchManifest(componentId);
    // Cross-cutting: Postgres wire-family components gain a collapsible advanced
    // TLS/libpq section (issue #161), regardless of which synth path built them.
    if (manifest && PG_ADVANCED_IDS.has(componentId)) injectPgAdvancedSection(manifest);
    // Cross-cutting: every HTTP-backed source gains the shared transport section
    // (issue #256), so a proxy or timeout is reachable without hand-editing JSON.
    if (manifest && HTTP_TRANSPORT_IDS.has(componentId)) injectHttpTransportSection(manifest);
    return manifest;
}

// src.salesforce.bulk: Bulk API 2.0 query source. Auth mirrors
// snk.salesforce.bulk (authMode / instanceUrl / accessToken - the sink-shaped
// keys, NOT src.salesforce's REST-form authType/authToken), which is what the
// saved-connection resolution injects for both Bulk nodes.
function synthSalesforceBulkSource(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Salesforce org',
            fields: [
                salesforceConnectionRefField(),
                {
                    key: 'authMode',
                    label: 'Auth mode',
                    kind: 'select',
                    defaultValue: 'bearer',
                    options: [
                        { label: 'Bearer token (paste / refresh manually)', value: 'bearer' },
                        { label: 'OAuth 2.0 Client Credentials (mint per run)', value: 'clientCredentials' },
                    ],
                    description: 'Client Credentials mints a fresh short-lived token each run from a connected app, so you stop pasting an expiring token (#166).',
                    visibleWhen: [whenNoConnection()],
                },
                { key: 'instanceUrl', label: 'Instance URL', kind: 'text', placeholder: 'https://acme.my.salesforce.com', description: 'Org base URL (no trailing slash).', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'bearer' }] },
                { key: 'accessToken', label: 'Access token', kind: 'text', secret: true, placeholder: '${ENV:SF_TOKEN}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'bearer' }] },
                { key: 'loginUrl', label: 'Login URL', kind: 'text', placeholder: 'https://acme.my.salesforce.com', description: 'Your My Domain base. POSTs the client-credentials grant to {loginUrl}/services/oauth2/token.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                { key: 'clientId', label: 'Client ID', kind: 'text', placeholder: 'Connected app consumer key', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                { key: 'clientSecret', label: 'Client secret', kind: 'text', secret: true, placeholder: '${ENV:SF_CLIENT_SECRET}', description: 'Use ${ENV:...} so no secret lands in the pipeline JSON.', visibleWhen: [whenNoConnection(), { key: 'authMode', equals: 'clientCredentials' }] },
                { key: 'apiVersion', label: 'API version', kind: 'text', defaultValue: 'v60.0' },
            ],
        },
        {
            label: 'Query',
            fields: [
                {
                    key: 'query',
                    label: 'SOQL query',
                    kind: 'textarea',
                    rows: 4,
                    required: true,
                    placeholder: 'SELECT Id, Name FROM Account',
                    description: 'Bulk 2.0 queries do not support GROUP BY, OFFSET, aggregates, or parent-to-child subqueries; compound fields must be queried by component. Salesforce rejects those at job creation.',
                },
                {
                    key: 'operation',
                    label: 'Operation',
                    kind: 'select',
                    defaultValue: 'query',
                    options: [
                        { label: 'Query (non-deleted records)', value: 'query' },
                        { label: 'Query all (includes deleted / archived)', value: 'queryAll' },
                    ],
                },
                { key: 'maxRecords', label: 'Page size (maxRecords)', kind: 'integer', placeholder: 'server default', description: 'Records per result-set fetch. Pages are walked via Sforce-Locator either way; this only tunes round-trip granularity.' },
            ],
        },
        {
            label: 'Bulk job',
            fields: [
                { key: 'pollIntervalSecs', label: 'Poll interval (s)', kind: 'integer', defaultValue: 5, description: 'Seconds between job-status checks.' },
                { key: 'timeoutSecs', label: 'Job timeout (s)', kind: 'integer', defaultValue: 3600, description: 'Give up and abort the query job after this long.' },
            ],
        },
    ], 'declared');
}

// What can fill a generated column. The label's prefix is its heading in the list, and
// `the_form_offers_every_generator_the_engine_has` holds this to plan/generate.rs.
const GENERATORS: SelectOption[] = [
    { label: 'Basic: Sequence', value: 'sequence' },
    { label: 'Basic: Whole number', value: 'integer' },
    { label: 'Basic: Decimal', value: 'decimal' },
    { label: 'Basic: True or false', value: 'boolean' },
    { label: 'Basic: Date', value: 'date' },
    { label: 'Basic: Date and time', value: 'timestamp' },
    { label: 'Basic: UUID', value: 'uuid' },
    { label: 'Basic: Pick from a list', value: 'pick' },
    { label: 'Basic: Pattern', value: 'pattern' },
    { label: 'Basic: Fixed text', value: 'constant' },
    { label: 'Person: First name', value: 'person.firstName' },
    { label: 'Person: Last name', value: 'person.lastName' },
    { label: 'Person: Full name', value: 'person.fullName' },
    { label: 'Person: Title', value: 'person.title' },
    { label: 'Internet: Email', value: 'internet.email' },
    { label: 'Internet: Username', value: 'internet.username' },
    { label: 'Internet: IPv4 address', value: 'internet.ipv4' },
    { label: 'Internet: IPv6 address', value: 'internet.ipv6' },
    { label: 'Internet: MAC address', value: 'internet.mac' },
    { label: 'Internet: User agent', value: 'internet.userAgent' },
    { label: 'Address: Street', value: 'address.street' },
    { label: 'Address: City', value: 'address.city' },
    { label: 'Address: State', value: 'address.state' },
    { label: 'Address: State abbreviation', value: 'address.stateAbbr' },
    { label: 'Address: ZIP or postcode', value: 'address.zip' },
    { label: 'Address: Country', value: 'address.country' },
    { label: 'Address: Country code', value: 'address.countryCode' },
    { label: 'Address: Time zone', value: 'address.timezone' },
    { label: 'Address: Latitude', value: 'address.latitude' },
    { label: 'Address: Longitude', value: 'address.longitude' },
    { label: 'Phone: Number', value: 'phone.number' },
    { label: 'Phone: Cell number', value: 'phone.cell' },
    { label: 'Company: Name', value: 'company.name' },
    { label: 'Company: Industry', value: 'company.industry' },
    { label: 'Company: Profession', value: 'company.profession' },
    { label: 'Company: Catch phrase', value: 'company.catchPhrase' },
    { label: 'Company: Job title', value: 'job.title' },
    { label: 'Finance: Card number', value: 'finance.creditCard' },
    { label: 'Finance: Currency code', value: 'finance.currencyCode' },
    { label: 'Finance: Currency name', value: 'finance.currencyName' },
    { label: 'Finance: BIC', value: 'finance.bic' },
    { label: 'Finance: ISIN', value: 'finance.isin' },
    { label: 'Text: Word', value: 'text.word' },
    { label: 'Text: Sentence', value: 'text.sentence' },
    { label: 'Text: Paragraph', value: 'text.paragraph' },
    { label: 'File: Name', value: 'file.name' },
    { label: 'File: Path', value: 'file.path' },
    { label: 'File: Extension', value: 'file.extension' },
    { label: 'File: MIME type', value: 'file.mimeType' },
    { label: 'Other: ISBN', value: 'book.isbn' },
];

function synthAssert(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Assert',
            fields: [
                { key: 'description', label: 'What is being checked', kind: 'text', placeholder: 'Every order has an amount', description: 'Said in the run log and in the error. The expression is used if this is blank.' },
                { key: 'expression', label: 'Condition', kind: 'expression', required: true, placeholder: 'sum(amount) = 1200', description: 'A SQL condition. With an aggregate it is one statement about all the rows; without one, every row has to meet it. NULL counts as not met.' },
                {
                    key: 'onFail',
                    label: 'If it does not hold',
                    kind: 'select',
                    defaultValue: 'fail',
                    options: [
                        { label: 'Stop the run', value: 'fail' },
                        { label: 'Record it and carry on', value: 'continue' },
                    ],
                },
            ],
        },
    ], 'upstream');
}

function synthGenerator(comp: ComponentDef): ComponentManifest {
    return base(comp, [
        {
            label: 'Rows',
            fields: [
                { key: 'rowCount', label: 'Rows', kind: 'integer', defaultValue: 100, description: 'How many rows to make. A preview shows the first few at once, however large this is.' },
                { key: 'seed', label: 'Seed', kind: 'text', placeholder: 'duckle', description: 'Names one set of rows: the same seed gives the same rows on every run and every machine, which is what lets a test rely on them. Any text works, including a variable, for rows that change with it.' },
                {
                    key: 'locale',
                    label: 'Locale',
                    kind: 'select',
                    defaultValue: 'en',
                    options: [
                        { label: 'English', value: 'en' },
                        { label: 'Arabic', value: 'ar' },
                        { label: 'Chinese (Simplified)', value: 'zh-CN' },
                        { label: 'Chinese (Traditional)', value: 'zh-TW' },
                        { label: 'Dutch', value: 'nl' },
                        { label: 'French', value: 'fr' },
                        { label: 'German', value: 'de' },
                        { label: 'Italian', value: 'it' },
                        { label: 'Japanese', value: 'ja' },
                        { label: 'Persian', value: 'fa' },
                        { label: 'Portuguese (Brazil)', value: 'pt-BR' },
                        { label: 'Portuguese (Portugal)', value: 'pt-PT' },
                        { label: 'Turkish', value: 'tr' },
                        { label: 'Welsh', value: 'cy' },
                    ],
                },
                { key: 'columns', label: 'Columns', kind: 'generator-columns', required: true, options: GENERATORS, description: 'One entry per column: its name, what fills it and how often it is NULL. In a pipeline file each entry is {name, generator, nullPercent} plus the options that generator takes: sequence start and step, integer and decimal min and max, decimal scale, boolean percent, date and timestamp min and max, pick values, pattern pattern, constant value.' },
            ],
        },
    ], 'declared');
}

function dispatchManifest(componentId: string): ComponentManifest | undefined {
    const entry = findPaletteEntry(componentId);
    if (!entry) return undefined;
    const { groupId, comp } = entry;

    // Id-specific dispatch for components whose palette group has no dedicated
    // synth path (e.g. xf.dbt sits in the Custom Code section).
    if (componentId === 'xf.dbt') return synthDbt(comp);
    // src.webhook is a local listener, not a REST call, so it needs its own
    // form rather than the generic src.apis one (issue #162).
    if (componentId === 'src.webhook') return synthWebhookSource(comp);

    // Sources
    // src.salesforce.bulk lives in the saas.crm group but is NOT a REST-form
    // source (it drives the Bulk API 2.0 query-job lifecycle with the
    // sink-shaped auth keys); route by id ahead of the group checks.
    if (comp.id === 'src.salesforce.bulk') return synthSalesforceBulkSource(comp);
    // Neo4j / Turso / DB2: their sinks sit in groups whose generic synth would
    // otherwise claim them, so they are routed by id ahead of the group checks.
    {
        // src.spool sits in the files group, whose generic file-source synth
        // would otherwise claim it and offer a path picker with no offset
        // fields. Routed by id, like the connectors above.
        const m = synthNewConnector(comp);
        if (m) return m;
    }
    {
        // #330 follow-up: components drawn by another family's synthesizer,
        // which could not produce a node that plans. Same by-id routing.
        const m = synthWrongFamilyForm(comp);
        if (m) return m;
    }
    // Sits in the databases group, whose generic synth would give it a query
    // form; routed by id ahead of the group checks.
    if (comp.id === 'src.postgres.cdc') return synthPostgresCdc(comp);
    if (comp.id === 'src.sqlserver.cdc') return synthSqlServerCdc(comp);
    if (comp.id === 'src.mysql.cdc') return synthMysqlCdc(comp);
    if (comp.id === 'src.generate') return synthGenerator(comp);
    if (comp.id === 'qa.assert') return synthAssert(comp);
    if (comp.id === 'src.model') return synthModelSource(comp);
    if (comp.id === 'snk.model') return synthModelSink(comp);
    if (groupId === 'src.files') return synthFileSource(comp);
    if (groupId === 'src.lakehouse') return synthLakehouseSource(comp);
    if (groupId === 'snk.lakehouse') return synthLakehouseSink(comp);
    if (groupId === 'src.databases') return synthDbSource(comp);
    // Synapse is a TDS database wearing a warehouse label; see the note by
    // the snk.synapse route below. Ahead of the src.warehouses group check.
    if (comp.id === 'src.synapse') return synthDbSource(comp);
    // #330: src.couchdb is a REST source to the engine - it is in the arm that
    // builds a RestSourceSpec, and the engine has no couchdb-specific handling
    // whatsoever, so it needs url / responsePath / auth. The palette entry says
    // as much ("Rides src.rest - Basic auth, responsePath /rows"), but the
    // component sits in the src.nosql group and was drawn with the MongoDB
    // form: connectionString, collection, filter, projection. Not one of those
    // is read for it, and not one of the fields it does need could be set.
    if (comp.id === 'src.couchdb') return synthApiSource(comp);
    // src.milvus reads endpoint / collection / outputFields / apiKey / filter /
    // pageSize / maxPages and nothing else. The shared vector form offered it a
    // Mode select with "Similarity search" and a Query text box, and the arm has
    // no search path at all: Milvus search wants a query VECTOR and there is no
    // embedding step here, so "search by text" could never have been honoured.
    if (comp.id === 'src.milvus') {
        return base(comp, [
            {
                label: 'Milvus',
                fields: [
                    // Kept from the form this replaces: a saved connection is
                    // expanded into whatever fields the node's arm reads.
                    connectionRefField(connectionKindFor(comp.id)),
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', required: true, placeholder: 'https://in03-xxxx.api.gcp-us-west1.zillizcloud.com' },
                    { key: 'collection', label: 'Collection', kind: 'text', required: true },
                    { key: 'apiKey', label: 'API key', kind: 'text', secret: true, placeholder: '••••••••' },
                ],
            },
            {
                label: 'Query',
                fields: [
                    { key: 'outputFields', label: 'Fields to return', kind: 'text', placeholder: 'id, title, source', description: 'Comma-separated. Blank returns the collection default.' },
                    { key: 'filter', label: 'Filter expression', kind: 'text', placeholder: 'id > 0', description: "Milvus boolean expression. Blank uses 'id > 0', which matches everything." },
                    { key: 'pageSize', label: 'Page size', kind: 'integer', defaultValue: 100 },
                    { key: 'maxPages', label: 'Max pages', kind: 'integer', defaultValue: 100 },
                ],
            },
        ]);
    }
    // src.redis is a key scan, not a document store: the arm reads url (or
    // connectionString), keyPattern and limit. The NoSQL group synth drew it the
    // MongoDB form - queryMode, collection, database, projection - none of which
    // it reads.
    if (comp.id === 'src.redis') {
        return base(comp, [
            {
                label: 'Redis',
                fields: [
                    { key: 'connectionString', label: 'Connection URL', kind: 'text', required: true, placeholder: 'redis://default:pass@host:6379/0' },
                    { key: 'keyPattern', label: 'Key pattern', kind: 'text', defaultValue: '*', description: 'SCAN match pattern. * reads every key.' },
                    { key: 'limit', label: 'Max keys', kind: 'integer', defaultValue: 10000 },
                ],
            },
        ]);
    }
    // src.excel-online sits in a saas.* group, which draws the REST form, and
    // reads none of it. Keys mirror ExcelOnlineSourceSpec's parse in plan/mod.rs.
    // The Format section is src.excel's: the downloaded workbook is read as one.
    if (comp.id === 'src.excel-online') {
        return base(comp, [
            {
                label: 'Workbook',
                fields: [
                    {
                        key: 'workbook',
                        label: 'Workbook link',
                        kind: 'text',
                        required: true,
                        placeholder: 'https://contoso.sharepoint.com/:x:/s/Finance/...',
                        description: 'The link Share > Copy link gives in Excel, for a workbook in OneDrive or SharePoint Online.',
                    },
                ],
            },
            {
                label: 'App registration',
                fields: [
                    {
                        key: 'tenantId',
                        label: 'Tenant',
                        kind: 'text',
                        required: true,
                        placeholder: 'contoso.onmicrosoft.com',
                        description: 'The directory (tenant) id, or one of its domains.',
                    },
                    { key: 'clientId', label: 'Application (client) id', kind: 'text', required: true },
                    {
                        key: 'clientSecret',
                        label: 'Client secret',
                        kind: 'text',
                        required: true,
                        secret: true,
                        placeholder: '••••••••',
                        description: "The secret's value, not its id. The app needs the Files.Read.All application permission for Microsoft Graph, with an admin's consent.",
                    },
                ],
            },
            ...fileFormatSection({ ...comp, id: 'src.excel' }),
            {
                label: 'Advanced',
                fields: [
                    {
                        key: 'loginEndpoint',
                        label: 'Sign-in endpoint',
                        kind: 'text',
                        placeholder: 'https://login.microsoftonline.com',
                        description: "Leave empty for Microsoft's public cloud. For a national cloud, set both endpoints.",
                    },
                    {
                        key: 'graphEndpoint',
                        label: 'Graph endpoint',
                        kind: 'text',
                        placeholder: 'https://graph.microsoft.com',
                        description: "Leave empty for Microsoft's public cloud. For a national cloud, set both endpoints.",
                    },
                ],
            },
        ]);
    }
    // src.grpc: keys mirror GrpcSourceSpec's parse in plan/mod.rs.
    if (comp.id === 'src.grpc') {
        return base(comp, [
            {
                label: 'gRPC',
                fields: [
                    { key: 'endpoint', label: 'Endpoint', kind: 'text', required: true, placeholder: 'http://localhost:50051', description: 'http:// or https://, then host and port. The server must offer reflection.' },
                    { key: 'method', label: 'Method', kind: 'text', required: true, placeholder: 'grpc.health.v1.Health/Check', description: 'The service\'s full name, then a slash or a dot, then the method, as grpcurl takes it.' },
                    { key: 'request', label: 'Request (JSON)', kind: 'textarea', rows: 4, placeholder: '{"service": ""}', description: 'The request message as JSON. Leave empty for an empty message.' },
                    { key: 'headers', label: 'Metadata', kind: 'key-value', description: 'Sent with the call, an authorization token say.' },
                ],
            },
            {
                label: 'Limits',
                fields: [
                    { key: 'maxRecords', label: 'Max messages', kind: 'integer', defaultValue: 1000, description: 'For a server-streaming method: at most this many responses.' },
                    { key: 'timeoutMs', label: 'Timeout (ms)', kind: 'integer', defaultValue: 30000, description: 'How long to wait for an answer: connecting, a unary response, or the next message of a stream. A stream that goes quiet this long ends the read.' },
                ],
            },
        ]);
    }
    // src.gsheets sits in a saas.* group, which draws the REST form, and reads
    // none of it. Keys mirror GSheetsSourceSpec's parse in plan/mod.rs.
    if (comp.id === 'src.gsheets') {
        return base(comp, [
            {
                label: 'Spreadsheet',
                fields: [
                    {
                        key: 'spreadsheet',
                        label: 'Spreadsheet',
                        kind: 'text',
                        required: true,
                        placeholder: 'https://docs.google.com/spreadsheets/d/1AbC.../edit',
                        description: "The link from the browser's address bar, or the id in it.",
                    },
                    {
                        key: 'range',
                        label: 'Range',
                        kind: 'text',
                        placeholder: 'Orders!A1:F',
                        description: 'A sheet, a sheet and its cells, or a named range, in A1 notation. Left empty, the first sheet.',
                    },
                    {
                        key: 'hasHeader',
                        label: 'First row names the columns',
                        kind: 'bool',
                        defaultValue: true,
                        description: 'Off, the columns are column1, column2, ... A row Sheets cut short is filled out with nulls, and an empty cell is null.',
                    },
                ],
            },
            {
                label: 'Sign in',
                fields: [
                    {
                        key: 'serviceAccountKey',
                        label: 'Service account key (JSON)',
                        kind: 'text',
                        placeholder: '${ENV:GOOGLE_SHEETS_KEY}',
                        description: "The key file Google Cloud gives a service account. Share the sheet with the account's email (client_email in the file) as a viewer. Use ${ENV:NAME} rather than pasting the key into the pipeline.",
                    },
                    {
                        key: 'apiKey',
                        label: 'API key',
                        kind: 'text',
                        description: 'For a sheet anyone with the link can view. It is sent as a header, never in a URL. Not used when a service account key is set.',
                    },
                    {
                        key: 'endpoint',
                        label: 'API endpoint',
                        kind: 'text',
                        placeholder: 'https://sheets.googleapis.com',
                        description: 'Leave empty for Google. Set it for a Private Service Connect endpoint.',
                    },
                ],
            },
        ]);
    }
    if (groupId === 'src.warehouses') return synthWarehouseSource(comp);
    if (groupId === 'src.storage') return synthStorageSource(comp);
    if (groupId === 'src.streaming') return synthStreamingSource(comp);
    if (groupId === 'src.apis') return synthApiSource(comp);
    if (groupId === 'src.nosql') return synthNoSqlSource(comp);
    if (groupId === 'src.misc') return synthMiscSource(comp);
    if (groupId === 'src.vector') return synthVectorSource(comp);

    // Sinks
    // snk.gsheets sits in snk.saas, which has no synthesizer of its own. Keys
    // mirror GSheetsSinkSpec's parse in plan/mod.rs.
    if (comp.id === 'snk.gsheets') {
        return base(
            comp,
            [
                {
                    label: 'Spreadsheet',
                    fields: [
                        {
                            key: 'spreadsheet',
                            label: 'Spreadsheet',
                            kind: 'text',
                            required: true,
                            placeholder: 'https://docs.google.com/spreadsheets/d/1AbC.../edit',
                            description: "The link from the browser's address bar, or the id in it.",
                        },
                        {
                            key: 'range',
                            label: 'Range',
                            kind: 'text',
                            placeholder: 'Orders!A1',
                            description: 'Where the rows go: a sheet, or a sheet and the cell to start at, in A1 notation. Left empty, the first sheet.',
                        },
                        {
                            key: 'mode',
                            label: 'Write mode',
                            kind: 'select',
                            defaultValue: 'replace',
                            options: [
                                { label: 'Replace the range', value: 'replace' },
                                { label: 'Append below what is there', value: 'append' },
                            ],
                            description: 'Replace clears the range, then writes a header and the rows. Append adds the rows below the table already there, inserting rows so nothing under it is written over.',
                        },
                        {
                            key: 'writeHeader',
                            label: 'Write a header row',
                            kind: 'bool',
                            defaultValue: true,
                            visibleWhen: [{ key: 'mode', equals: 'replace' }],
                            description: 'The column names as the first row. Append never writes one, since the sheet has its own.',
                        },
                    ],
                },
                {
                    label: 'Sign in',
                    fields: [
                        {
                            key: 'serviceAccountKey',
                            label: 'Service account key (JSON)',
                            kind: 'text',
                            required: true,
                            placeholder: '${ENV:GOOGLE_SHEETS_KEY}',
                            description: "The key file Google Cloud gives a service account. Share the sheet with the account's email (client_email in the file) as an editor. Use ${ENV:NAME} rather than pasting the key into the pipeline.",
                        },
                        {
                            key: 'endpoint',
                            label: 'API endpoint',
                            kind: 'text',
                            placeholder: 'https://sheets.googleapis.com',
                            description: 'Leave empty for Google. Set it for a Private Service Connect endpoint.',
                        },
                    ],
                },
            ],
            'upstream',
        );
    }
    if (groupId === 'snk.files') return synthFileSink(comp);
    if (comp.id === 'snk.execsource') return synthExecSource(comp);
    // snk.salesforce[.bulk] live in the new snk.saas palette group; their field
    // synth sits alongside the other id-specific sink branches in
    // synthWarehouseSink. Route by id so a new group member never falls through
    // to the generic "Notes" panel.
    if (comp.id === 'snk.salesforce' || comp.id === 'snk.salesforce.bulk') return synthWarehouseSink(comp);
    // Azure Synapse rides the SQL Server TDS wire (specs.rs:1476/1507: host,
    // port, user, trustCert, encrypt), and synthDbSource / synthDbSink each
    // carry a `sqlserver || synapse` branch written for it. Both were dead
    // code: Synapse sits in the *.warehouses palette group, so it was drawn
    // with the Snowflake form instead - account / warehouse / role, and no
    // field for a host. Routed by id for the same reason snk.salesforce is.
    if (comp.id === 'snk.synapse') return synthDbSink(comp);
    if (groupId === 'snk.databases') return synthDbSink(comp);
    if (groupId === 'snk.warehouses') return synthWarehouseSink(comp);
    if (groupId === 'snk.storage') return synthStorageSink(comp);
    if (groupId === 'snk.streaming') return synthStreamingSink(comp);
    if (groupId === 'snk.apis') return synthApiSink(comp);
    if (groupId === 'snk.nosql') return synthNoSqlSink(comp);
    if (groupId === 'snk.vector') return synthVectorSink(comp);

    // Transforms
    if (groupId === 'xf.fields') return synthFieldsTransform(comp);
    if (groupId === 'xf.rows') return synthRowTransform(comp);
    if (groupId === 'xf.aggregate') return synthAggregateTransform(comp);
    if (groupId === 'xf.join') return synthJoinTransform(comp);
    if (groupId === 'xf.set') return synthSetTransform(comp);
    if (groupId === 'xf.window') return synthWindowTransform(comp);
    if (groupId === 'xf.strings') return synthStringTransform(comp);
    if (groupId === 'xf.datetime') return synthDateTimeTransform(comp);
    if (groupId === 'xf.numeric') return synthNumericTransform(comp);
    if (groupId === 'xf.pivot') return synthPivotTransform(comp);
    if (groupId === 'xf.json') return synthJsonTransform(comp);
    if (groupId === 'xf.array') return synthArrayTransform(comp);
    if (groupId === 'xf.cdc') return synthCdcTransform(comp);
    if (groupId === 'xf.ai') return synthAiTransform(comp);
    if (groupId === 'xf.geo') return synthGeoTransform(comp);
    if (groupId === 'xf.debug') return synthDebugTransform(comp);

    // Control
    if (groupId === 'ctl.routing') return synthRoutingControl(comp);
    if (groupId === 'ctl.timing') return synthTimingControl(comp);
    if (groupId === 'ctl.pipeline') return synthPipelineControl(comp);
    if (groupId === 'ctl.errors') return synthErrorControl(comp);
    if (groupId === 'ctl.logging') return synthLoggingControl(comp);

    // Quality
    if (groupId === 'qa.validation') return synthQualityValidation(comp);
    if (groupId === 'qa.profile') return synthQualityProfile(comp);
    if (groupId === 'qa.cleanse') return synthQualityCleanse(comp);
    if (groupId === 'qa.geometry') return synthQualityGeometry(comp);

    // Custom code
    if (groupId === 'code.sql') return synthCustomCode(comp);
    if (groupId === 'code.scripts') return synthCustomCode(comp);

    // SaaS - treat as API sources for now
    if (groupId.startsWith('saas.')) return synthApiSource(comp);

    return synthGeneric(comp);
}
