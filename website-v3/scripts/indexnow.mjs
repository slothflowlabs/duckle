// node website-v3/scripts/indexnow.mjs [<commit before the push>] [--dry-run]
//
// Tells the IndexNow search engines (Bing, Yandex, Seznam, Naver, Yep) which
// pages a deploy changed, so they are crawled within hours instead of whenever
// a crawler next finds a link. Bing's index is the one ChatGPT search and
// Microsoft Copilot answer from.
//
// The pages are the ones changed since the given commit, or every page in the
// sitemap when there is no earlier commit to compare with (a manual run). The
// key file at the site root, <key>.txt holding the key, shows the ping comes
// from whoever controls duckle.org; IndexNow keys are public by design.
import { readFileSync, readdirSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const HOST = 'duckle.org'
const ORIGIN = `https://${HOST}/`
const site = join(dirname(fileURLToPath(import.meta.url)), '..')
const repo = join(site, '..')
const args = process.argv.slice(2)
const dryRun = args.includes('--dry-run')
const before = args.find(a => !a.startsWith('--')) ?? ''

const keyFile = readdirSync(site).find(f => /^[0-9a-f]{32}\.txt$/.test(f))
if (!keyFile) throw new Error('no IndexNow key file (<32 hex digits>.txt) at the site root')
const key = readFileSync(join(site, keyFile), 'utf8').trim()
if (`${key}.txt` !== keyFile) throw new Error(`${keyFile} must hold its own name as the key`)

// The sitemap spells each page's address the way its canonical link does.
const locs = [...readFileSync(join(site, 'sitemap.xml'), 'utf8').matchAll(/<loc>([^<]+)<\/loc>/g)].map(m => m[1])
const relOf = loc => {
    const rel = loc.slice(ORIGIN.length)
    return rel === '' || rel.endsWith('/') ? `${rel}index.html` : rel
}
const byRel = new Map(locs.map(loc => [relOf(loc), loc]))
const isPage = rel => rel === 'llms.txt' || rel === 'llms-full.txt'
    || (rel.endsWith('.html') && !rel.startsWith('scripts/') && !/^(404|google[0-9a-f]+)\.html$/.test(rel))

let changed = null
if (before && !/^0+$/.test(before)) {
    try {
        // --no-renames: rename detection reads file contents, which this
        // history-only clone would fetch one by one.
        changed = execFileSync('git', ['diff', '--name-only', '--no-renames', before, 'HEAD', '--', 'website-v3'],
            { cwd: repo, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] })
            .split('\n').filter(Boolean).map(p => p.slice('website-v3/'.length))
    } catch {
        changed = null // the earlier commit is not in this clone: send every page
    }
}
// A deleted page is sent too, so the engines drop it.
const urls = changed
    ? [...new Set(changed.filter(isPage).map(rel => byRel.get(rel) ?? ORIGIN + rel))]
    : [...locs, `${ORIGIN}llms.txt`, `${ORIGIN}llms-full.txt`]

if (!urls.length) {
    console.log('indexnow: no page changed')
    process.exit(0)
}
console.log(`indexnow: ${urls.length} URL(s)${changed ? '' : ', every page'}`)
for (const url of urls) console.log(`  ${url}`)
if (dryRun) process.exit(0)

const res = await fetch('https://api.indexnow.org/indexnow', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json; charset=utf-8' },
    body: JSON.stringify({ host: HOST, key, keyLocation: `${ORIGIN}${keyFile}`, urlList: urls }),
})
console.log(`indexnow: HTTP ${res.status} ${res.statusText}`)
// 202 means accepted while the engine checks the key file.
if (res.status !== 200 && res.status !== 202) {
    console.log(await res.text())
    process.exit(1)
}
