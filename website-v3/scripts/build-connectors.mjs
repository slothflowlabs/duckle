// One page for every system Duckle reads from or writes to, at
// website-v3/connectors/<name>.html, with an index of them and their sitemap
// entries, all from the component catalog (crates/duckle-mcp/catalog.json).
//
// The integrations directory is a single page drawn by script, with no address
// for any one connector, so a search for "PostgreSQL CDC" or "load Salesforce
// into Snowflake" had nothing on this site to land on. Each page says what
// Duckle does with that system in the catalog's own words, and lists the
// settings each of its components takes.
//
//   node website-v3/scripts/build-connectors.mjs
//
// The pages are generated: change this script, not them. CI regenerates them
// and fails when the result differs from what is committed.

import { readFileSync, writeFileSync, mkdirSync, rmSync, existsSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { ICON, head, header, footer, scripts } from './chrome.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const site = join(here, '..')
const catalog = JSON.parse(readFileSync(join(site, '..', 'crates', 'duckle-mcp', 'catalog.json'), 'utf8'))
const ORIGIN = 'https://duckle.org'
const DIR = 'connectors'

// Sources and sinks that are part of how a pipeline works, not a system
// anyone looks for by name.
const NOT_A_SYSTEM = new Set(['artifact', 'changed', 'clipboard', 'execsource', 'filelist', 'generate', 'http',
    'inline', 'model', 'runevents', 'scaleout', 'spool', 'sql', 'text', 'wsserver'])
// Where the shortest component label is not what people call the system.
const NAME = { rest: 'REST API', pdf: 'PDF' }
// The usual other ends of a pipeline, linked from each page.
const COMMON_DESTINATIONS = ['parquet', 'duckdb', 'ducklake', 'postgres', 'snowflake', 'bigquery', 'databricks', 's3', 'iceberg', 'csv']
const COMMON_SOURCES = ['postgres', 'mysql', 'sqlserver', 'oracle', 'salesforce', 'csv', 'excel', 's3', 'kafka', 'rest']
const PY_KEYWORDS = new Set(['False', 'None', 'True', 'and', 'as', 'assert', 'async', 'await', 'break', 'class',
    'continue', 'def', 'del', 'elif', 'else', 'except', 'finally', 'for', 'from', 'global', 'if', 'import', 'in',
    'is', 'lambda', 'nonlocal', 'not', 'or', 'pass', 'raise', 'return', 'try', 'while', 'with', 'yield'])

const esc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;')
const slug = s => s.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '')
const prose = s => esc(s).replace(/`([^`]+)`/g, '<code>$1</code>')
const and = words => words.length < 2 ? words.join('') : `${words.slice(0, -1).join(', ')} and ${words.at(-1)}`
const isCdc = c => c.id.endsWith('.cdc')

// The logo for a system, where the site has one (assets/img/logos: simple-icons,
// CC0, and the project's own). Near-black marks are inverted on the dark theme.
const LOGO = {
    postgres: 'postgresql', s3: 'amazon-s3', gcs: 'googlecloud', pubsub: 'googlecloud', azureblob: 'azure',
    synapse: 'azure', eventhubs: 'azure', servicebus: 'azure', rabbit: 'rabbitmq', elastic: 'elasticsearch',
    gsheets: 'sheets',
}
const DARK_LOGOS = new Set(['kafka', 'github', 'sqlite', 'mariadb', 'delta', 'mqtt', 'notion', 'zendesk', 'arrow'])
const logoFile = stem => {
    const key = LOGO[stem] ?? stem
    return existsSync(join(site, 'assets', 'img', 'logos', `${key}.svg`)) ? key : null
}
// Otherwise an icon for the kind of system it is.
const GROUP_ICON = [[/file/i, 'doc'], [/lakehouse/i, 'lake'], [/warehouse/i, 'layers'], [/database|nosql/i, 'server'],
    [/storage/i, 'cloud'], [/stream/i, 'refresh'], [/vector/i, 'bot'], [/dev tools/i, 'code']]
const logoCell = p => {
    const key = logoFile(p.stem)
    if (key) return `<span class="cn-logo"><img src="../assets/img/logos/${key}.svg" alt="" width="36" height="36"${DARK_LOGOS.has(key) ? ' class="dk"' : ''} /></span>`
    const icon = (GROUP_ICON.find(([re]) => re.test(p.group)) ?? [null, 'plug'])[1]
    return `<span class="cn-logo ic">${ICON[icon]}</span>`
}

// A system is every available source and sink whose id shares the stem:
// src.postgres, src.postgres.cdc and snk.postgres are PostgreSQL.
const systems = new Map()
for (const c of catalog.components) {
    if ((c.kind !== 'source' && c.kind !== 'sink') || c.availability !== 'available') continue
    const stem = c.id.split('.')[1]
    if (NOT_A_SYSTEM.has(stem)) continue
    if (!systems.has(stem)) systems.set(stem, [])
    systems.get(stem).push(c)
}
const rank = c => (c.kind === 'sink' ? 2 : isCdc(c) ? 1 : 0)
const pages = [...systems].map(([stem, comps]) => {
    comps.sort((a, b) => rank(a) - rank(b))
    const name = NAME[stem] ?? comps.map(c => c.label.replace(/\s*\(.*$/, '').trim()).sort((a, b) => a.length - b.length)[0]
    return {
        stem, name, comps,
        file: `${slug(name)}.html`,
        group: comps[0].group,
        reads: comps.some(c => c.kind === 'source' && !isCdc(c)),
        cdc: comps.some(isCdc),
        writes: comps.some(c => c.kind === 'sink'),
    }
}).sort((a, b) => a.name.localeCompare(b.name, 'en'))
const byStem = new Map(pages.map(p => [p.stem, p]))
const files = new Set()
for (const p of pages) {
    if (files.has(p.file)) throw new Error(`two connectors would both be ${DIR}/${p.file}`)
    files.add(p.file)
}
// Groups in the order the editor's palette lists them.
const groups = [...new Set(catalog.components.map(c => c.group))].filter(g => pages.some(p => p.group === g))

const page = ({ file, title, description, crumb, side, main }) => {
    const url = `${ORIGIN}/${DIR}/${file}`
    const crumbs = [['Home', `${ORIGIN}/`], ['Connectors', `${ORIGIN}/${DIR}/index.html`], ...(crumb ? [[crumb, url]] : [])]
    const ld = {
        '@context': 'https://schema.org',
        '@type': 'BreadcrumbList',
        itemListElement: crumbs.map(([name, item], i) => ({ '@type': 'ListItem', position: i + 1, name, item })),
    }
    return `<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>${esc(title)}</title>
<meta name="description" content="${esc(description)}" />
<link rel="icon" href="../assets/img/duckle-mark.v4.svg" />
${head('../')}
<link rel="canonical" href="${url}" />
<meta name="robots" content="index, follow" />
<meta property="og:type" content="website" />
<meta property="og:site_name" content="Duckle" />
<meta property="og:url" content="${url}" />
<meta property="og:title" content="${esc(title)}" />
<meta property="og:description" content="${esc(description)}" />
<meta property="og:image" content="${ORIGIN}/assets/img/og-card.png" />
<meta name="twitter:card" content="summary_large_image" />
<meta name="theme-color" content="#06070b" />
<link rel="manifest" href="../site.webmanifest" />
<script type="application/ld+json">
${JSON.stringify(ld, null, 2)}
</script>
</head>
<body>
${header('../')}
<div class="wrap section" id="main">
  <div class="docs-shell">
    <aside class="docs-side">
${side.join('\n')}
    </aside>
    <main class="docs-main">
${main.join('\n')}
    </main>
  </div>
</div>
${footer('../')}
${scripts('../')}
</body>
</html>
`
}

// Short, because on a phone the side list sits above the page.
const SITE_LINKS = [
    '      <h4>Connectors</h4>',
    '      <a href="index.html">All connectors</a>',
    '      <a href="../docs/integrations.html">Integrations directory</a>',
    '      <a href="../docs/components.html">Component reference</a>',
    '      <a href="../docs/getting-started.html">Install &amp; quickstart</a>',
]
const GET_DUCKLE = [
    '<h2 id="get-duckle">Get Duckle</h2>',
    '<p>Download the desktop app for Windows, macOS or Linux from the <a href="../docs/getting-started.html">install guide</a>, or run <code>pip install duckle</code> for Python and headless runs. Duckle is free and open source under MIT OR Apache-2.0, and the code behind every connector is on <a href="https://github.com/slothflowlabs/duckle" target="_blank" rel="noopener">GitHub</a>.</p>',
]

// The component reference's heading for a component's group, as
// build-llms.mjs writes it.
const referenceAnchor = c => {
    const home = c.kind === 'source' ? 'Sources' : 'Sinks'
    return slug(`${home} ${c.category === home ? c.group : `${c.category}: ${c.group}`}`)
}
const pythonPath = id => id.split('.').every(s => /^[A-Za-z_][A-Za-z0-9_]*$/.test(s) && !PY_KEYWORDS.has(s)) ? `duckle.${id}(...)` : null

const component = c => {
    const chips = [c.kind === 'sink' ? 'Destination' : 'Source', isCdc(c) && 'CDC'].filter(Boolean)
    const settings = (c.manifest?.sections ?? [])
        .map(s => [s.label || 'Settings', (s.fields ?? []).map(f => f.label).filter(Boolean)])
        .filter(([, labels]) => labels.length)
    const python = pythonPath(c.id)
    return [
        '<section class="cn-comp">',
        `<h2 id="${slug(c.id)}">${esc(c.label)} ${chips.map(x => `<span class="chip">${x}</span>`).join(' ')}</h2>`,
        `<p>${prose(c.summary || c.manifest?.description || '')}</p>`,
        ...(settings.length ? [
            '<ul>',
            ...settings.map(([label, labels]) => `  <li><b>${esc(label)}:</b> ${labels.map(esc).join(', ')}</li>`),
            '</ul>',
        ] : []),
        `<p>In a pipeline file it is <code>${esc(c.id)}</code>${python ? `, and in Python <code>${esc(python)}</code>` : ''}. See it in the <a href="../docs/components.html#${referenceAnchor(c)}">component reference</a>.</p>`,
        '</section>',
    ]
}

const linkTo = stems => stems.map(s => byStem.get(s)).map(p => `<a href="${p.file}">${esc(p.name)}</a>`)

// A search result shows about 160 characters: say what you can do with the
// system first, then what Duckle is. The catalog's own first sentence was used
// here before, and it reads as implementation detail ("Read via DuckDB httpfs",
// "HubSpot REST") rather than an answer to the search.
const DESC_TO = ['parquet', 'postgres', 'snowflake', 'bigquery', 'duckdb']
const DESC_FROM = ['postgres', 'mysql', 'salesforce', 'csv', 'sqlserver']
const describe = p => {
    const names = (stems, ok) => and(stems.filter(s => s !== p.stem && ok(byStem.get(s))).slice(0, 3).map(s => byStem.get(s).name))
    const lead = (p.reads || p.cdc)
        ? (p.writes ? `Move data in and out of ${p.name}`
            : p.reads ? `Extract ${p.name} data into ${names(DESC_TO, q => q?.writes)}`
                : `Capture changes from ${p.name} into ${names(DESC_TO, q => q?.writes)}`)
        : `Load data into ${p.name} from ${names(DESC_FROM, q => q?.reads)}`
    const cdc = p.cdc && p.reads ? ', including change data capture,' : ''
    const options = [
        `${lead}${cdc} with Duckle, free open-source ETL on DuckDB, on infrastructure you own.`,
        `${lead}${cdc} with Duckle, free open-source ETL on DuckDB.`,
        `${lead} with Duckle, free open-source ETL on DuckDB.`,
    ]
    return options.find(d => d.length <= 160) ?? options.at(-1)
}

const connectorPage = p => {
    const does = and([p.reads && 'reads from', p.cdc && 'captures changes from', p.writes && 'writes to'].filter(Boolean))
    const parts = and([(p.reads || p.cdc) && 'extract', p.cdc && 'CDC', p.writes && 'load'].filter(Boolean))
    const description = describe(p)
    const into = COMMON_DESTINATIONS.filter(s => s !== p.stem && byStem.get(s)?.writes)
    const from = COMMON_SOURCES.filter(s => s !== p.stem && byStem.get(s)?.reads)
    const siblings = pages.filter(q => q.group === p.group && q !== p)
    const role = c => (c.kind === 'sink' ? 'destination' : 'source')
    return page({
        file: p.file,
        title: `${p.name} ETL connector: ${parts} | Duckle`,
        description,
        crumb: p.name,
        side: [
            '      <h4>On this page</h4>',
            ...p.comps.map(c => `      <a href="#${slug(c.id)}">${esc(c.label)}, ${role(c)}</a>`),
            '      <a href="#move-the-data">Move the data</a>',
            ...(siblings.length ? [`      <a href="#more">More in ${esc(p.group)}</a>`] : []),
            '      <a href="#get-duckle">Get Duckle</a>',
            ...SITE_LINKS,
        ],
        main: [
            `<div class="cn-head">${logoCell(p)}<div><span class="eyebrow">Connector &middot; ${esc(p.group)}</span>`,
            `<h1>${esc(p.name)}</h1></div></div>`,
            `<div class="cn-roles">${[(p.reads) && '<span class="role src">Source</span>', p.cdc && '<span class="role cdc">CDC</span>', p.writes && '<span class="role snk">Destination</span>'].filter(Boolean).join('')}</div>`,
            `<p class="lead">Duckle ${does} ${esc(p.name)}, in pipelines you build on a visual canvas, write in Python or have an AI agent write over MCP, then deploy to every environment: servers you own, any cloud, Kubernetes or air-gapped. Duckle is free and open source, built on DuckDB.</p>`,
            '',
            ...p.comps.flatMap(c => [...component(c), '']),
            '<h2 id="move-the-data">Move the data</h2>',
            ...((p.reads || p.cdc) ? [`<p>Load ${esc(p.name)} data into ${and(linkTo(into))}, or into <a href="index.html">any other destination</a>.</p>`] : []),
            ...(p.writes ? [`<p>Load data into ${esc(p.name)} from ${and(linkTo(from))}, or from <a href="index.html">any other source</a>.</p>`] : []),
            '<p>Between the two ends, filter, join, reshape and check the rows with Duckle\'s transforms and data-quality checks. Each step compiles to DuckDB SQL you can read.</p>',
            '',
            ...(siblings.length ? [
                `<h2 id="more">More in ${esc(p.group)}</h2>`,
                `<p>${siblings.map(q => `<a href="${q.file}">${esc(q.name)}</a>`).join(' &middot; ')}</p>`,
                '',
            ] : []),
            ...GET_DUCKLE,
        ],
    })
}

const yes = '<span class="yes">Yes</span>'
const indexPage = () => page({
    file: 'index.html',
    title: 'Connectors: every system Duckle reads and writes | Duckle',
    description: `The ${pages.length} systems Duckle, open-source ETL on DuckDB, reads from and writes to: databases, warehouses, lakehouses, files, streams and SaaS apps, one page each.`,
    side: SITE_LINKS,
    main: [
        '<span class="eyebrow">Connectors</span>',
        '<h1>Every system Duckle connects to</h1>',
        `<p class="lead">${pages.length} systems, one page each: what Duckle does with it and the settings each part takes. For a grid to search and filter, see the <a href="../docs/integrations.html">integrations directory</a>.</p>`,
        `<nav class="jump" aria-label="Groups">${groups.map(g => `<a href="#${slug(g)}">${esc(g)}</a>`).join('')}</nav>`,
        '',
        ...groups.flatMap(g => [
            '<section class="cn-index-group">',
            `<h2 id="${slug(g)}">${esc(g)}</h2>`,
            '<div style="overflow-x:auto">',
            '<table>',
            '  <thead><tr><th>Connector</th><th>Reads</th><th>Writes</th></tr></thead>',
            '  <tbody>',
            ...pages.filter(p => p.group === g).map(p =>
                `    <tr><td><a href="${p.file}">${esc(p.name)}</a></td><td>${p.reads ? yes : ''}${p.cdc ? `${p.reads ? ', and ' : ''}CDC` : ''}</td><td>${p.writes ? yes : ''}</td></tr>`),
            '  </tbody>',
            '</table>',
            '</div>',
            '</section>',
            '',
        ]),
        ...GET_DUCKLE,
    ],
})

// Written from scratch each time, so a connector that leaves the catalog
// takes its page with it.
const outDir = join(site, DIR)
rmSync(outDir, { recursive: true, force: true })
mkdirSync(outDir)
for (const p of pages) writeFileSync(join(outDir, p.file), connectorPage(p), 'utf8')
writeFileSync(join(outDir, 'index.html'), indexPage(), 'utf8')

const sitemapPath = join(site, 'sitemap.xml')
const sitemap = readFileSync(sitemapPath, 'utf8')
const eol = sitemap.includes('\r\n') ? '\r\n' : '\n'
const begin = '  <!-- BEGIN GENERATED connectors (website-v3/scripts/build-connectors.mjs writes these) -->'
const end = '  <!-- END GENERATED connectors -->'
const entries = ['index.html', ...pages.map(p => p.file)]
    .map(f => `  <url><loc>${ORIGIN}/${DIR}/${f}</loc><changefreq>monthly</changefreq><priority>${f === 'index.html' ? '0.8' : '0.6'}</priority></url>`)
const region = [begin, ...entries, end].join(eol)
const from = sitemap.indexOf(begin)
const to = sitemap.indexOf(end)
let next
if (from >= 0 && to > from) next = sitemap.slice(0, from) + region + sitemap.slice(to + end.length)
else if (sitemap.includes('</urlset>')) next = sitemap.replace('</urlset>', region + eol + '</urlset>')
else throw new Error('sitemap.xml has no </urlset>')
writeFileSync(sitemapPath, next, 'utf8')

console.log(`build-connectors: wrote ${pages.length} connector pages and the index in website-v3/${DIR}/, and their sitemap entries`)
