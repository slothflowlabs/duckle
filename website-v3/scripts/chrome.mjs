// The chrome every page shares: head block, header (nav, hanging tab, menu), the Download
// band, footer and scripts. build-pages.mjs writes it into the hand-written pages
// between <!-- v3:NAME --> markers, and build-connectors.mjs builds the generated pages
// with it. Change the nav here, run both, and every page follows.
//
// `p` is the path from the page to the site root: '' for /index.html, '../' for /docs/x.html.

const svg = (body, extra = '') =>
    `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"${extra}>${body}</svg>`;

export const ICON = {
    arrow: svg('<path d="M5 12h14"/><path d="m12 5 7 7-7 7"/>'),
    up: svg('<path d="M12 19V5"/><path d="m5 12 7-7 7 7"/>'),
    cloud: svg('<path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"/>'),
    server: svg('<rect width="20" height="8" x="2" y="2" rx="2"/><rect width="20" height="8" x="2" y="14" rx="2"/><path d="M6 6h.01"/><path d="M6 18h.01"/>'),
    refresh: svg('<path d="M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/><path d="M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16"/><path d="M8 16H3v5"/>'),
    lake: svg('<path d="M2 6c.6.5 1.2 1 2.5 1C7 7 7 5 9.5 5c2.6 0 2.4 2 5 2 2.5 0 2.5-2 5-2 1.3 0 1.9.5 2.5 1"/><path d="M2 12c.6.5 1.2 1 2.5 1 2.5 0 2.5-2 5-2 2.6 0 2.4 2 5 2 2.5 0 2.5-2 5-2 1.3 0 1.9.5 2.5 1"/><path d="M2 18c.6.5 1.2 1 2.5 1 2.5 0 2.5-2 5-2 2.6 0 2.4 2 5 2 2.5 0 2.5-2 5-2 1.3 0 1.9.5 2.5 1"/>'),
    layers: svg('<path d="m12.83 2.18a2 2 0 0 0-1.66 0L2.6 6.08a1 1 0 0 0 0 1.83l8.58 3.91a2 2 0 0 0 1.66 0l8.58-3.9a1 1 0 0 0 0-1.83Z"/><path d="m22 17.65-9.17 4.16a2 2 0 0 1-1.66 0L2 17.65"/><path d="m22 12.65-9.17 4.16a2 2 0 0 1-1.66 0L2 12.65"/>'),
    bot: svg('<path d="M12 8V4H8"/><rect width="16" height="12" x="4" y="8" rx="2"/><path d="M2 14h2"/><path d="M20 14h2"/><path d="M15 13v2"/><path d="M9 13v2"/>'),
    doc: svg('<path d="M15 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V7Z"/><path d="M14 2v4a2 2 0 0 0 2 2h4"/><path d="M16 13H8"/><path d="M16 17H8"/><path d="M10 9H8"/>'),
    code: svg('<path d="m16 18 6-6-6-6"/><path d="m8 6-6 6 6 6"/>'),
    plug: svg('<path d="M12 22v-5"/><path d="M9 8V2"/><path d="M15 8V2"/><path d="M18 8v5a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V8Z"/>'),
    github: '<svg viewBox="0 0 24 24" aria-hidden="true" fill="currentColor"><path d="M12 .3a12 12 0 0 0-3.8 23.38c.6.12.83-.26.83-.57L9 21.07c-3.34.72-4.04-1.61-4.04-1.61-.55-1.39-1.34-1.76-1.34-1.76-1.08-.74.09-.73.09-.73 1.2.09 1.83 1.24 1.83 1.24 1.07 1.83 2.81 1.3 3.5 1 .1-.78.42-1.31.76-1.61-2.67-.3-5.47-1.33-5.47-5.93 0-1.31.47-2.38 1.24-3.22-.14-.3-.54-1.52.1-3.18 0 0 1-.32 3.3 1.23a11.5 11.5 0 0 1 6 0c2.28-1.55 3.29-1.23 3.29-1.23.64 1.66.24 2.88.12 3.18a4.65 4.65 0 0 1 1.23 3.22c0 4.61-2.8 5.63-5.48 5.92.42.36.81 1.1.81 2.22l-.01 3.29c0 .31.2.69.82.57A12 12 0 0 0 12 .3"/></svg>',
};

const GH = 'https://github.com/slothflowlabs/duckle';
const DISCORD = 'https://discord.gg/rUeAStJbWb';
const ext = 'target="_blank" rel="noopener"';

export function head(p) {
    return `<!-- v3:head -->
<link rel="preload" href="${p}assets/fonts/anybody-wide.woff2" as="font" type="font/woff2" crossorigin />
<link rel="preload" href="${p}assets/fonts/outfit-var.woff2" as="font" type="font/woff2" crossorigin />
<link rel="stylesheet" href="${p}assets/css/v3.css" />
<script>(function(){var d=document.documentElement;d.setAttribute("data-theme","dark");if(!(window.matchMedia&&matchMedia("(prefers-reduced-motion: reduce)").matches))d.classList.add("motion")})();</script>
<!-- /v3:head -->`;
}

// The nav is a bar with the logo, a tab hanging from it that offers the download,
// and a menu button. It takes the colour of the section under it (motion.js).
export function header(p) {
    const big = [['Home', `${p}index.html`], ['Use cases', `${p}use-cases.html`], ['Connectors', `${p}connectors/index.html`],
        ['Deploy', `${p}deploy.html`], ['Docs', `${p}docs/index.html`], ['Download', `${GH}/releases/latest`, ext]];
    const small = [['Python API', `${GH}/blob/main/docs/python.md`, ext], ['Duckie AI', `${p}docs/ai-duckie.html`],
        ['Components', `${p}docs/components.html`], ['Automation and MCP', `${p}docs/automation.html`],
        ['Integrations', `${p}docs/integrations.html`], ['Learn', `${p}docs/learn.html`], ['Interactive course', `${p}learn.html`],
        ['GitHub', GH, ext], ['Releases', `${GH}/releases`, ext], ['Contact', '#contact', 'class="js-contact"']];
    return `<!-- v3:header -->
<a class="skip" href="#main">Skip to content</a>
<div class="loadbar" aria-hidden="true"></div>
<header class="nav" id="nav">
  <div class="nav-inner">
    <a class="brand" href="${p}index.html" aria-label="Duckle home"><img src="${p}assets/img/duckle-mark.v4.svg" alt="" width="46" height="46" /><span>Duckle</span></a>
    <a class="tab" href="${GH}/releases/latest" ${ext} aria-label="Download Duckle"><span>Download</span><span>Duckle</span></a>
    <button class="burger" id="menuBtn" type="button" aria-label="Open the menu" aria-controls="menu" aria-expanded="false"><i></i><i></i><i></i></button>
  </div>
</header>
<div class="menu" id="menu">
  <nav class="menu-big" aria-label="Main">
    ${big.map(([t, u, a], i) => `<a href="${u}"${a ? ' ' + a : ''} style="--i:${i}">${t}</a>`).join('\n    ')}
  </nav>
  <div class="menu-small">${small.map(([t, u, a]) => `<a href="${u}"${a ? ' ' + a : ''}>${t}</a>`).join('')}</div>
</div>
<div class="fly" id="fly" aria-hidden="true" hidden>
  <div class="fly-in">
    <button class="fly-x" type="button" tabindex="-1" title="Stop the banner">&times;</button>
    <a class="fly-go" href="${GH}/releases/latest" ${ext} tabindex="-1"><span class="fly-banner">Download Duckle <i>&#10033;</i> Open source pipelines for every machine <b>&rarr;</b></span><span class="fly-rope"></span><img class="fly-cloud" src="${p}assets/img/cloud.svg" alt="" width="124" height="80" /></a>
  </div>
</div>
<!-- /v3:header -->`;
}

// Every page but the home page (which has its own Download section) closes on the red
// call-out, then the footer: links, four cards and the wordmark cropped by the page's edge.
export function footer(p, { closing = true } = {}) {
    const list = links => `<ul class="ft-list">${links.map(([t, u, a]) => `<li><a href="${u}"${a ? ' ' + a : ''}>${ICON.arrow}${t}</a></li>`).join('')}</ul>`;
    const logos = ['postgresql', 'snowflake', 'kafka', 'amazon-s3', 'bigquery', 'salesforce'];
    const tape = 'open source <i>&#10033;</i> pipelines you own <i>&#10033;</i> ';
    const band = !closing ? '' : `<section class="sec cta-sec" aria-labelledby="closingLine">
  <div class="wrap">
    <div class="cta-box" data-rv>
      <p class="cta-h" id="closingLine"><span>Download</span> <span>Duckle.</span> <span class="k">Open source.</span></p>
      <div class="cta-r">
        <p>Pipelines for every machine: one file for Windows, macOS or Linux, x64 or arm64, with no account and no sign-up.</p>
        <a class="pill-btn pill-sm" href="${GH}/releases/latest" ${ext}>Download ${svg('<path d="M5 12h14"/><path d="m12 5 7 7-7 7"/>', ' class="i"')}</a>
      </div>
      <img class="cta-obj" src="${p}assets/img/duckle-mark.v4.svg" alt="" width="190" height="190" />
    </div>
  </div>
</section>
`;
    return `<!-- v3:footer -->
${band}<footer class="footer" data-nav="red">
  <div class="wrap">
    <div class="ft-top">
      <div class="ft-legal">
        <p>&copy; 2026 Duckle by SlothFlowLabs. MIT OR Apache-2.0.<br />Direct any questions to: <a class="js-contact" href="#contact">the contact form</a></p>
        ${list([['Code signing policy', `${GH}/blob/main/CODE_SIGNING_POLICY.md`, ext], ['Security', `${GH}/blob/main/SECURITY.md`, ext]])}
      </div>
      <div class="ft-cols">
        ${list([['Home', `${p}index.html`], ['Use cases', `${p}use-cases.html`], ['Connectors', `${p}connectors/index.html`], ['Deploy', `${p}deploy.html`], ['Docs', `${p}docs/index.html`]])}
        ${list([['GitHub', GH, ext], ['Releases', `${GH}/releases`, ext], ['Discord', DISCORD, ext], ['Python API', `${GH}/blob/main/docs/python.md`, ext], ['Learn', `${p}docs/learn.html`]])}
      </div>
      <a class="ft-up" href="#"><span>${ICON.up}</span>Back to Top</a>
    </div>
    <div class="ft-cards">
      <div class="fc fc-dark" data-rv>
        <p class="fc-n">239<i class="pl"><span class="sr-only">+</span></i></p>
        <p>Connectors, from databases to SaaS APIs.</p>
        <div class="fc-logos">${logos.map(l => `<span><img src="${p}assets/img/logos/${l}.svg" alt="" width="20" height="20" /></span>`).join('')}</div>
      </div>
      <div class="fc fc-light" data-rv style="--i:1">
        <p class="fc-n">449</p>
        <p>Components, every one on the same canvas.</p>
        <div class="fc-tags"><span>Sources</span><span>Transforms</span><span>Sinks</span><span>Quality checks</span></div>
      </div>
      <a class="fc fc-dark fc-gh" href="${GH}" ${ext} data-rv style="--i:2">
        <span class="fc-ghl">${ICON.github}GitHub</span>
        <span class="fc-stars" id="ghCount">&#9733;</span>
        <span class="fc-ghs">Star the repository</span>
        <span class="tapes" aria-hidden="true"><span><b>${tape.repeat(4)}</b></span><span><b>${tape.repeat(4)}</b></span></span>
      </a>
      <div class="fc fc-light fc-obj" data-rv style="--i:3">
        <p class="fc-n">100<i>%</i></p>
        <p>Open source, MIT OR Apache-2.0.</p>
        <img src="${p}assets/img/duckle-mark.v4.svg" alt="" width="120" height="120" />
      </div>
    </div>
    <p class="ft-note">Duckle is an independent project, not part of, affiliated with, or endorsed by DuckDB Labs or MotherDuck.</p>
  </div>
  <p class="ft-word" aria-hidden="true"><span>Duckle</span><img src="${p}assets/img/duckle-mark.v4.svg" alt="" width="200" height="200" /></p>
</footer>
<!-- /v3:footer -->`;
}

export function scripts(p) {
    return `<!-- v3:scripts -->
<script src="${p}assets/js/guard.js"></script>
<script src="${p}assets/js/site.js"></script>
<script src="${p}assets/js/motion.js" defer onerror="document.documentElement.classList.remove('motion')"></script>
<!-- /v3:scripts -->`;
}
