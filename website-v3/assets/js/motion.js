/* Duckle website v3: motion and the home page's interactive parts.

   Everything here is an enhancement. Without this script, or with reduced motion asked
   for, every element is already in its final place: the stylesheet only hides things
   under html.motion, which the head script sets and this file's onerror removes. */
(function () {
    'use strict';
    var d = document, w = window, root = d.documentElement;
    var still = !root.classList.contains('motion');
    function all(sel, el) { return Array.prototype.slice.call((el || d).querySelectorAll(sel)); }
    var hasIO = 'IntersectionObserver' in w;
    function watch(els, fn, opts) {
        if (!els.length) return;
        if (!hasIO) { els.forEach(fn); return; }
        var io = new IntersectionObserver(function (es) {
            es.forEach(function (e) { if (e.isIntersecting) { fn(e.target); io.unobserve(e.target); } });
        }, opts || { rootMargin: '0px 0px -8% 0px', threshold: .12 });
        els.forEach(function (el) { io.observe(el); });
    }

    // The cursor: the Duckle mark rides the pointer, as the reference's mascot does. Only for
    // a mouse; the system cursor is hidden from the first move, and text fields keep their caret.
    (function () {
        if (!w.matchMedia || !w.matchMedia('(hover: hover) and (pointer: fine)').matches) return;
        var mark = d.createElement('div');
        mark.className = 'cursor';
        mark.setAttribute('aria-hidden', 'true');
        d.body.appendChild(mark);
        d.addEventListener('pointermove', function (e) {
            if (e.pointerType !== 'mouse') return;
            mark.style.transform = 'translate3d(' + e.clientX + 'px,' + e.clientY + 'px,0)';
            mark.classList.toggle('on', !(e.target.closest && e.target.closest('input, textarea, select')));
            root.classList.add('cursor-on');
        }, { passive: true });
        d.addEventListener('mouseout', function (e) { if (!e.relatedTarget) mark.classList.remove('on'); });
    })();

    // Now and then a cloud with the Duckle mark flies across towing a Download banner: first
    // 4 s into a visit, then at most every 90 s, counted across pages. Never with reduced
    // motion or once the visitor has followed a Download link; not again this session once
    // they wave it off (its x, or Escape). It waits while the menu or a form is open, or the
    // tab is hidden.
    (function () {
        var fly = d.getElementById('fly');
        if (!fly || still) return;
        var KEY = 'duckle-fly', GOT = 'duckle-downloaded', FIRST = 4000, GAP = 90000, timer = 0;
        var read = function (store, k) { try { return w[store].getItem(k); } catch (e) { return null; } };
        var note = function (v) { try { w.sessionStorage.setItem(KEY, v); } catch (e) {} };
        var got = function () { return read('localStorage', GOT); };
        if (got() || read('sessionStorage', KEY) === 'off') return;
        var land = function (again) {
            fly.classList.remove('go');
            fly.hidden = true;
            clearTimeout(timer);
            if (again) timer = setTimeout(launch, GAP);
        };
        var launch = function () {
            if (got()) return;
            if (d.hidden || root.classList.contains('menu-open') || d.querySelector('.modal-overlay:not([hidden])')) {
                timer = setTimeout(launch, 5000);
                return;
            }
            note(String(Date.now()));
            fly.hidden = false;
            fly.classList.add('go');
        };
        var off = function () { land(false); note('off'); };
        fly.addEventListener('animationend', function (e) { if (e.animationName === 'fly-across') land(true); });
        // A Download link anywhere, the banner's own included, means the visitor has Duckle.
        d.addEventListener('click', function (e) {
            if (!(e.target.closest && e.target.closest('a[href$="/releases/latest"]'))) return;
            try { w.localStorage.setItem(GOT, '1'); } catch (err) {}
            land(false);
        });
        fly.querySelector('.fly-x').addEventListener('click', off);
        d.addEventListener('keydown', function (e) { if (e.key === 'Escape' && !fly.hidden) off(); });
        timer = setTimeout(launch, Math.max(FIRST, (+read('sessionStorage', KEY) || 0) + GAP - Date.now()));
    })();

    // A copy button on every code block. The block is wrapped so the button stays put
    // when a long line scrolls sideways.
    all('pre').forEach(function (pre) {
        if (pre.closest('.tile, .diff, .term, .cmd, .prompt-card, .pre-wrap')) return;
        var wrap = d.createElement('div');
        wrap.className = 'pre-wrap';
        pre.parentNode.insertBefore(wrap, pre);
        wrap.appendChild(pre);
        var b = d.createElement('button');
        b.type = 'button';
        b.className = 'copy-btn';
        b.textContent = 'Copy';
        b.setAttribute('aria-label', 'Copy this code');
        b.addEventListener('click', function () {
            var text = (pre.querySelector('code') || pre).textContent.replace(/\s+$/, '');
            var said = function (ok) {
                b.textContent = ok ? 'Copied' : 'Press Ctrl+C';
                b.classList.toggle('done', ok);
                setTimeout(function () { b.textContent = 'Copy'; b.classList.remove('done'); }, 1600);
            };
            if (navigator.clipboard && navigator.clipboard.writeText) {
                navigator.clipboard.writeText(text).then(function () { said(true); }, function () { said(false); });
            } else said(false);
        });
        wrap.appendChild(b);
    });

    // Headings marked data-split rise word by word from a mask when they come into view.
    // The words stay real text; the heading keeps its plain wording as its accessible
    // name, and any decoration marked aria-hidden stays out of both.
    var splits = all('[data-split]');
    if (!still) {
        var spoken = function (n) {
            if (n.nodeType === 3) return n.textContent;
            if (n.nodeType !== 1 || n.getAttribute('aria-hidden') === 'true') return '';
            return n.tagName === 'BR' ? ' ' : Array.prototype.map.call(n.childNodes, spoken).join('');
        };
        splits.forEach(function (h) {
            var i = 0;
            h.setAttribute('aria-label', spoken(h).replace(/\s+/g, ' ').trim());
            (function split(el) {
                Array.prototype.slice.call(el.childNodes).forEach(function (n) {
                    if (n.nodeType === 1) { if (n.getAttribute('aria-hidden') !== 'true' && n.tagName !== 'BR') split(n); return; }
                    if (n.nodeType !== 3 || !n.textContent.trim()) return;
                    var frag = d.createDocumentFragment();
                    n.textContent.split(/(\s+)/).forEach(function (t) {
                        if (!t) return;
                        if (/^\s+$/.test(t)) { frag.appendChild(d.createTextNode(' ')); return; }
                        var o = d.createElement('span'), r = d.createElement('span');
                        o.className = 'sw'; o.setAttribute('aria-hidden', 'true');
                        r.textContent = t; r.style.setProperty('--d', (i++ * .07).toFixed(2));
                        o.appendChild(r); frag.appendChild(o);
                    });
                    el.replaceChild(frag, n);
                });
            })(h);
        });
    }
    watch(splits, function (h) { h.classList.add('in'); }, { rootMargin: '0px 0px -10% 0px', threshold: .3 });

    // Cards and blocks rise into place; the decorative objects pop once their section shows.
    watch(all('[data-rv]'), function (el) { el.classList.add('in'); });
    var heroObjs = all('.hero .obj');
    var objs = all('.obj').filter(function (o) { return heroObjs.indexOf(o) < 0; });
    watch(objs, function (o) { o.classList.add('in'); }, { rootMargin: '0px 0px -12% 0px', threshold: 0 });
    if (heroObjs.length) {
        getComputedStyle(heroObjs[0]).scale;
        heroObjs.forEach(function (o) { o.classList.add('in'); });
    }

    // The nav takes the colour of the section under it: red over a red section, black elsewhere.
    var nav = d.getElementById('nav');
    var reds = all('[data-nav="red"]');
    if (nav) {
        var queued = false;
        var paint = function () {
            queued = false;
            var y = nav.offsetHeight, on = false;
            for (var k = 0; k < reds.length && !on; k++) {
                var r = reds[k].getBoundingClientRect();
                on = r.top <= y && r.bottom > y;
            }
            nav.classList.toggle('on-red', on);
        };
        var ask = function () { if (!queued) { queued = true; w.requestAnimationFrame(paint); } };
        w.addEventListener('scroll', ask, { passive: true });
        w.addEventListener('resize', ask);
        paint();
    }

    // The connector ticker loops: one copy of its logos follows the first.
    all('.ticker-row').forEach(function (row) {
        Array.prototype.slice.call(row.children).forEach(function (c) {
            var k = c.cloneNode(true);
            k.setAttribute('aria-hidden', 'true');
            row.appendChild(k);
        });
        row.classList.add('go');
    });

    // Use-case filters show the cards carrying the chosen tag.
    var cases = all('.cs[data-tags]');
    all('.filters button[data-f]').forEach(function (b, _, btns) {
        b.addEventListener('click', function () {
            var f = b.getAttribute('data-f');
            btns.forEach(function (x) { x.classList.toggle('on', x === b); x.setAttribute('aria-pressed', x === b ? 'true' : 'false'); });
            cases.forEach(function (c) {
                var show = f === 'all' || (' ' + c.getAttribute('data-tags') + ' ').indexOf(' ' + f + ' ') >= 0;
                c.hidden = !show;
                if (show) c.classList.add('in');
            });
        });
    });

    // On a phone the use cases and the downloads are sideways sliders; dots follow each.
    [['cases', 'casesDots', '.cs'], ['builds', 'buildsDots', '.bd']].forEach(function (s) {
        var list = d.getElementById(s[0]), dots = d.getElementById(s[1]);
        if (!list || !dots) return;
        var items = all(s[2], list);
        items.forEach(function () { dots.appendChild(d.createElement('i')); });
        var mark = function () {
            var shown = items.filter(function (c) { return !c.hidden; });
            var step = shown.length > 1 ? shown[1].offsetLeft - shown[0].offsetLeft : 1;
            var at = Math.round(list.scrollLeft / (step || 1));
            all('i', dots).forEach(function (dot, k) { dot.hidden = k >= shown.length; dot.classList.toggle('on', k === at); });
        };
        list.addEventListener('scroll', function () { w.requestAnimationFrame(mark); }, { passive: true });
        all('.filters button').forEach(function (b) { b.addEventListener('click', function () { list.scrollLeft = 0; mark(); }); });
        mark();
    });

    // Releases: one card at a time, picked by the dots, and turning on its own unless the
    // visitor is reading it or asked for less motion.
    var stack = d.getElementById('relStack'), relDots = all('#relDots button');
    if (stack && relDots.length) {
        var rels = all('.rl', stack), cur = 0, timer = null;
        stack.classList.add('live');
        var show = function (k) {
            cur = (k + rels.length) % rels.length;
            rels.forEach(function (r, i) { r.classList.toggle('on', i === cur); });
            relDots.forEach(function (b, i) {
                b.classList.toggle('on', i === cur);
                if (i === cur) b.setAttribute('aria-current', 'true'); else b.removeAttribute('aria-current');
            });
        };
        var stop = function () { if (timer) { clearInterval(timer); timer = null; } };
        var go = function () { stop(); if (!still) timer = setInterval(function () { show(cur + 1); }, 6500); };
        relDots.forEach(function (b, i) { b.addEventListener('click', function () { show(i); go(); }); });
        stack.addEventListener('mouseenter', stop);
        stack.addEventListener('mouseleave', go);
        stack.addEventListener('focusin', stop);
        stack.addEventListener('focusout', go);
        watch([stack], go);
    }

    // The FAQ opens on its first questions; one button shows the rest.
    var faq = d.getElementById('faqList'), more = d.getElementById('faqMore');
    if (faq && more && faq.querySelector('.fq.more')) {
        faq.classList.add('folded');
        more.hidden = false;
        more.addEventListener('click', function () {
            faq.classList.remove('folded');
            more.hidden = true;
            var first = faq.querySelector('.fq.more summary');
            if (first) first.focus();
        });
    }

    // Downloads: every button goes to the latest release page; the visitor's system gets
    // its card marked.
    (function () {
        var uad = navigator.userAgentData;
        var sys = ((uad && uad.platform) || '') + ' ' + (navigator.platform || '') + ' ' + (navigator.userAgent || '');
        var os = /android|iphone|ipad|ipod|cros|chrome os/i.test(sys) ? ''
            : /windows|win32|win64/i.test(sys) ? 'win'
            : /macintosh|macintel|mac os x|macos/i.test(sys) ? (navigator.maxTouchPoints > 1 ? '' : 'mac')
            : /linux|x11/i.test(sys) ? 'linux' : '';
        if (!os) return;
        all('.os[data-os]').forEach(function (el) { el.classList.toggle('mine', el.getAttribute('data-os') === os); });
    })();
})();
