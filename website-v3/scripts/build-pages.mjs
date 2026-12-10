// Writes the shared chrome (scripts/chrome.mjs) into every hand-written page.
//
//   node website-v3/scripts/build-pages.mjs
//
// Each block sits between <!-- v3:NAME --> and <!-- /v3:NAME --> markers and is replaced
// in place on every run. A page that has no markers yet (one carried over from the older
// site) has its old head links, theme script, announcement bar, header, footer and script
// tag swapped for the markers once. learn.html and 404.html stand alone and are skipped.
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { head, header, footer, scripts } from './chrome.mjs';

const site = join(dirname(fileURLToPath(import.meta.url)), '..');
const PAGES = ['index.html', 'use-cases.html', 'deploy.html', 'docs/index.html', 'docs/getting-started.html',
    'docs/integrations.html', 'docs/components.html', 'docs/learn.html', 'docs/automation.html', 'docs/ai-duckie.html',
    'docs/migrate-from-talend.html'];

const block = (name, html, body) => {
    const re = new RegExp(`<!-- v3:${name} -->[\\s\\S]*?<!-- /v3:${name} -->`);
    if (!re.test(html)) throw new Error(`no v3:${name} marker`);
    return html.replace(re, () => body);
};

// One-time conversion of a page from the older site. Each step must match exactly once,
// so a page that drifted fails loudly instead of keeping half of its old chrome.
function convert(html, file) {
    const once = (re, to, what) => {
        const n = (html.match(new RegExp(re.source, re.flags.includes('g') ? re.flags : re.flags + 'g')) || []).length;
        if (n !== 1) throw new Error(`${file}: expected one ${what}, found ${n}`);
        html = html.replace(re, to);
    };
    const drop = (re) => { html = html.replace(re, ''); };
    drop(/[ \t]*<link rel="preconnect" href="https:\/\/fonts\.(googleapis|gstatic)\.com"[^>]*>\r?\n/g);
    drop(/[ \t]*<link href="https:\/\/fonts\.googleapis\.com[^>]*>\r?\n/g);
    once(/<link rel="stylesheet" href="[./]*assets\/css\/site\.v\d+\.css" \/>/, '<!-- v3:head --><!-- /v3:head -->', 'site stylesheet');
    // Not every older page set the theme before paint (deploy.html never did); v3:head does.
    drop(/<script>\(function\(\)\{try\{var t=localStorage\.getItem\("duckle-theme"\)[^\n]*<\/script>\r?\n/);
    drop(/<div class="announce"[\s\S]*?<\/div>\r?\n/);
    once(/<header class="nav">[\s\S]*?<\/header>/, '<!-- v3:header --><!-- /v3:header -->', 'header');
    once(/<footer class="footer">[\s\S]*?<\/footer>/, '<!-- v3:footer --><!-- /v3:footer -->', 'footer');
    once(/<script src="[./]*assets\/js\/site\.js"><\/script>/, '<!-- v3:scripts --><!-- /v3:scripts -->', 'site.js tag');
    // The skip link in the header targets #main: give it to the first block after the header.
    if (!/id="main"/.test(html)) {
        const at = html.indexOf('<!-- /v3:header -->') + '<!-- /v3:header -->'.length;
        const rest = html.slice(at);
        const m = rest.match(/<(main|section|div)\b([^>]*)>/);
        if (!m) throw new Error(`${file}: nothing after the header to carry id="main"`);
        const tag = /\bid=/.test(m[2]) ? `<span id="main"></span>${m[0]}` : `<${m[1]} id="main"${m[2]}>`;
        html = html.slice(0, at) + rest.replace(m[0], tag);
    }
    return html;
}

for (const page of PAGES) {
    const file = join(site, page);
    const p = relative(dirname(file), site).split(sep).filter(Boolean).map(() => '../').join('');
    let html = readFileSync(file, 'utf8');
    const eol = html.includes('\r\n') ? '\r\n' : '\n';
    html = html.replace(/\r\n/g, '\n');
    if (!html.includes('<!-- v3:header -->')) html = convert(html, page);
    html = block('head', html, head(p));
    html = block('header', html, header(p));
    html = block('footer', html, footer(p, { closing: page !== 'index.html' }));
    html = block('scripts', html, scripts(p));
    writeFileSync(file, eol === '\n' ? html : html.replace(/\n/g, eol));
    console.log(`chrome: ${page}`);
}
