// node website-v3/scripts/sitemap-dates.mjs <sitemap.xml>
//
// Gives every URL in a sitemap a <lastmod>: the date of the last commit that
// changed that page. Bing leans on lastmod to decide what to crawl again, and
// Google uses it when it is consistently right, which a date read from git is
// and a hand-typed one is not (11 of 139 URLs had one, most of them stale).
//
// The Pages workflow runs this on the copy minify.mjs writes, from a checkout
// with history, so the repository's sitemap.xml carries no dates of its own.
import { readFileSync, writeFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const ORIGIN = 'https://duckle.org/'
const repo = join(dirname(fileURLToPath(import.meta.url)), '..', '..')
const file = process.argv[2]
if (!file) {
    console.error('usage: node website-v3/scripts/sitemap-dates.mjs <sitemap.xml>')
    process.exit(1)
}

// One pass over history, newest first: the first date a path appears under is
// the date of its newest change. --no-renames, because rename detection reads
// file contents, which the workflow's history-only clone fetches one by one.
const log = execFileSync('git', ['log', '--no-renames', '--format=%x00%cs', '--name-only', '--', 'website-v3'],
    { cwd: repo, encoding: 'utf8', maxBuffer: 1 << 28 })
const dates = new Map()
let date = null
for (const line of log.split('\n')) {
    if (line.startsWith('\0')) date = line.slice(1)
    else if (line && date && !dates.has(line)) dates.set(line, date)
}

const pathOf = loc => {
    const rel = loc.slice(ORIGIN.length)
    return `website-v3/${rel === '' || rel.endsWith('/') ? `${rel}index.html` : rel}`
}
let dated = 0
const undated = []
const xml = readFileSync(file, 'utf8').replace(/<url>([\s\S]*?)<\/url>/g, (_, body) => {
    const loc = body.match(/<loc>([^<]+)<\/loc>/)?.[1]
    body = body.replace(/<lastmod>[^<]*<\/lastmod>/, '')
    const when = loc?.startsWith(ORIGIN) && dates.get(pathOf(loc))
    if (!when) { undated.push(loc); return `<url>${body}</url>` }
    dated++
    return `<url>${body.replace('</loc>', `</loc><lastmod>${when}</lastmod>`)}</url>`
})
writeFileSync(file, xml)
console.log(`sitemap-dates: dated ${dated} URLs${undated.length ? `; no commit found for ${undated.join(', ')}` : ''}`)
