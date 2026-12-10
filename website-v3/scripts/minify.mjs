// node scripts/minify.mjs <out-dir>
// Writes the site as it is deployed: every HTML, CSS and JS file minified, so the shipped
// source is hard to read. The repository keeps the readable files. Build scripts are left
// out, and the search-console verification file is copied byte for byte.
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const site = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const out = process.argv[2] ? path.resolve(process.argv[2]) : '';
if (!out || out === site || out.startsWith(site + path.sep) || site.startsWith(out + path.sep)) {
  console.error('usage: node scripts/minify.mjs <out-dir>, a new folder outside the site');
  process.exit(1);
}
if (fs.existsSync(out) && fs.readdirSync(out).length) {
  console.error(`${out} is not empty; give a new folder`);
  process.exit(1);
}
// esbuild is already a dependency of the desktop app's frontend.
const esbuild = createRequire(path.join(site, '..', 'frontend', 'package.json'))('esbuild');
const js = (code) => esbuild.transformSync(code, { loader: 'js', minify: true, legalComments: 'none' }).code.trim();
const css = (code) => esbuild.transformSync(code, { loader: 'css', minify: true, legalComments: 'none' }).code.trim();

// Blocks whose whitespace is content (pre, textarea, code) are kept as written; inline
// scripts and styles are minified on their own. Everywhere else a run of whitespace becomes
// one space, which renders the same, and comments go.
const BLOCK = /<(pre|textarea|code|script|style)\b[^>]*>[\s\S]*?<\/\1>/gi;
function html(src) {
  const kept = [];
  const rest = src.replace(BLOCK, (block, tag) => {
    tag = tag.toLowerCase();
    const m = /^(<[^>]*>)([\s\S]*)(<\/[^>]*>)$/.exec(block);
    if ((tag === 'script' || tag === 'style') && m[2].trim()) {
      const type = (/\stype="([^"]*)"/i.exec(m[1]) || [])[1] || '';
      if (tag === 'style') block = m[1] + css(m[2]) + m[3];
      else if (type === 'application/ld+json') block = m[1] + JSON.stringify(JSON.parse(m[2])) + m[3];
      else if (!type || type === 'text/javascript') block = m[1] + js(m[2]) + m[3];
    }
    kept.push(block);
    return `\u0000${kept.length - 1}\u0000`;
  });
  // Only HTML's own whitespace: a non-breaking space is content.
  return rest.replace(/<!--[\s\S]*?-->/g, '').replace(/[ \t\n\r\f]+/g, ' ').trim()
    .replace(/\u0000(\d+)\u0000/g, (_, i) => kept[+i]) + '\n';
}

let files = 0, before = 0, after = 0;
(function walk(dir) {
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    const from = path.join(dir, e.name), rel = path.relative(site, from), to = path.join(out, rel);
    if (e.isDirectory()) { if (rel !== 'scripts') walk(from); continue; }
    fs.mkdirSync(path.dirname(to), { recursive: true });
    const ext = path.extname(e.name);
    const minify = ext === '.html' ? (/^google[0-9a-f]+\.html$/.test(e.name) ? null : html)
      : ext === '.css' ? css
      : ext === '.js' && !e.name.endsWith('.min.js') ? js : null;
    if (!minify) { fs.copyFileSync(from, to); continue; }
    const src = fs.readFileSync(from, 'utf8'), min = minify(src);
    fs.writeFileSync(to, min);
    files++; before += Buffer.byteLength(src); after += Buffer.byteLength(min);
  }
})(site);
console.log(`minified ${files} files, ${(before / 1024).toFixed(0)} KB to ${(after / 1024).toFixed(0)} KB, in ${out}`);
