// The hero's 3D model: the Duckle mark as three glossy cubes on a pipe, with packets of data
// flowing through them. A small raymarched WebGL shader draws it, no library. It turns toward
// the cursor, and a cube hops when the cursor reaches it. Without WebGL the flat mark keeps
// its place; with reduced motion the model is drawn once and holds still.
(function () {
    'use strict';
    var w = window, d = document;
    var fig = d.querySelector('.o-3d');
    var cv = fig && fig.querySelector('canvas');
    if (!cv) return;
    var gl = cv.getContext('webgl', { alpha: true, premultipliedAlpha: true, antialias: false, depth: false, stencil: false, powerPreference: 'low-power' });
    if (!gl) return;

    var TAN = 0.45, CAM = 7.5;
    var FS = [
        '#ifdef GL_FRAGMENT_PRECISION_HIGH',
        'precision highp float;',
        '#else',
        'precision mediump float;',
        '#endif',
        'uniform vec2 uRes;',
        'uniform float uPa;',
        'uniform mat3 uRot, uInv, uQ0, uQ1, uQ2;',
        'uniform vec3 uC0, uC1, uC2, uP0, uP1, uP2, uPulse;',
        'const vec3 RED = vec3(1., .027, 0.);',
        'float box(vec3 p) {',
        '    vec3 q = abs(p) - .33;',
        '    return length(max(q, 0.)) + min(max(q.x, max(q.y, q.z)), 0.) - .17;',
        '}',
        'float pipe(vec3 p, vec3 a, vec3 b) {',
        '    vec3 pa = p - a, ba = b - a;',
        '    return length(pa - ba * clamp(dot(pa, ba) / dot(ba, ba), 0., 1.)) - .07;',
        '}',
        // The distance to the model and what is nearest (0-2 a cube, 3 the pipe, 4 a packet);
        // k is the distance to the nearest packet, for their glow.
        'vec2 map(vec3 p, out float k) {',
        '    vec2 r = vec2(box(uQ0 * (p - uC0)), 0.);',
        '    float s = box(uQ1 * (p - uC1));',
        '    if (s < r.x) r = vec2(s, 1.);',
        '    s = box(uQ2 * (p - uC2));',
        '    if (s < r.x) r = vec2(s, 2.);',
        '    s = min(pipe(p, uC0, uC1), pipe(p, uC1, uC2));',
        '    if (s < r.x) r = vec2(s, 3.);',
        '    k = min(min(length(p - uP0), length(p - uP1)), length(p - uP2)) - .085;',
        '    if (k < r.x) r = vec2(k, 4.);',
        '    return r;',
        '}',
        'float dist(vec3 p) { float k; return map(p, k).x; }',
        'vec3 normal(vec3 p) {',
        '    vec2 e = vec2(.001, -.001);',
        '    return normalize(e.xyy * dist(p + e.xyy) + e.yyx * dist(p + e.yyx) + e.yxy * dist(p + e.yxy) + e.xxx * dist(p + e.xxx));',
        '}',
        'float occlusion(vec3 p, vec3 n) {',
        '    float o = 0., s = 1.;',
        '    for (int i = 1; i <= 5; i++) {',
        '        float h = .045 * float(i);',
        '        o += (h - dist(p + n * h)) * s;',
        '        s *= .7;',
        '    }',
        '    return clamp(1. - 2. * o, 0., 1.);',
        '}',
        'vec3 aces(vec3 x) { return clamp(x * (2.51 * x + .03) / (x * (2.43 * x + .59) + .14), 0., 1.); }',
        'void main() {',
        '    vec2 uv = (2. * gl_FragCoord.xy - uRes) / uRes.y;',
        '    vec3 rw = normalize(vec3(uv * ' + TAN.toFixed(3) + ', -1.));',
        '    vec3 ro = uInv * vec3(0., 0., ' + CAM.toFixed(2) + '), rd = uInv * rw;',
        // Only rays that meet the model's bounding sphere are marched.
        '    float b = dot(ro, rd), h = b * b - dot(ro, ro) + 10.24;',
        '    if (h < 0.) { gl_FragColor = vec4(0.); return; }',
        '    h = sqrt(h);',
        '    float t = max(-b - h, 0.), te = -b + h, near = 1e3, tn = t, m = 0., g = 1e3, md = 1e3;',
        '    bool hit = false;',
        '    for (int i = 0; i < 96; i++) {',
        '        float k;',
        '        vec2 r = map(ro + rd * t, k);',
        '        g = min(g, k);',
        '        md = min(md, r.x);',
        '        if (r.x < .0006 * t) { hit = true; m = r.y; break; }',
        '        if (r.x / t < near) { near = r.x / t; tn = t; m = r.y; }',
        '        t += r.x;',
        '        if (t > te) break;',
        '    }',
        // A ray that only grazes the model is its anti-aliased edge, shaded where it came closest.
        '    float a = hit ? 1. : 1. - smoothstep(.25 * uPa, 1.5 * uPa, near);',
        '    vec3 col = vec3(0.);',
        '    if (a > 0.) {',
        '        vec3 p = ro + rd * (hit ? t : tn), n = normal(p), nw = uRot * n, v = -rw;',
        '        float fr = pow(1. - clamp(dot(nw, v), 0., 1.), 3.);',
        '        if (m > 3.5) {',
        '            col = mix(vec3(1., .82, .65) * 2.6, RED * 3.5, fr);',
        '        } else {',
        '            vec3 q = vec3(0.), nl = n, tp = vec3(.918, .494, .259), sd = tp, bt = vec3(.663, .314, .11);',
        '            float pulse = 0.;',
        '            if (m < .5) { q = uQ0 * (p - uC0); nl = uQ0 * n; pulse = uPulse.x; tp = vec3(1., .78, .56); sd = vec3(.96, .64, .36); bt = vec3(.74, .42, .2); }',
        '            else if (m < 1.5) { q = uQ1 * (p - uC1); nl = uQ1 * n; pulse = uPulse.y; tp = vec3(1., .56, .3); sd = vec3(.92, .43, .18); bt = vec3(.66, .29, .09); }',
        '            else if (m < 2.5) { q = uQ2 * (p - uC2); nl = uQ2 * n; pulse = uPulse.z; tp = vec3(1., .44, .17); sd = vec3(.88, .3, .09); bt = vec3(.6, .2, .05); }',
        '            vec3 alb = pow(mix(mix(sd, tp, clamp(.5 + q.y, 0., 1.)), bt, clamp(-nl.y, 0., 1.)), vec3(2.2));',
        '            float oc = occlusion(p, n);',
        '            vec3 l1 = normalize(vec3(-.6, .75, .55)), l2 = normalize(vec3(.85, -.2, .45));',
        '            float d1 = clamp((dot(nw, l1) + .3) / 1.3, 0., 1.), d2 = clamp(dot(nw, l2), 0., 1.);',
        '            float sp = pow(clamp(dot(nw, normalize(l1 + v)), 0., 1.), 60.);',
        '            vec3 rf = reflect(rw, nw);',
        '            float bx = smoothstep(.45, .8, rf.y) * smoothstep(.75, .2, abs(rf.x + .3));',
        '            col = alb * (d1 * vec3(1., .95, .88) * 1.1 + d2 * vec3(.35, .4, .55) * .5 + mix(vec3(.06, .035, .03), vec3(.3, .28, .27), .5 + .5 * nw.y) * oc);',
        '            col += (sp * .7 + bx * .35) * (.25 + .75 * fr) * oc + RED * fr * .9 * oc + vec3(1., .12, .02) * pulse * .6;',
        '        }',
        '        col = pow(aces(col), vec3(1. / 2.2));',
        '    }',
        '    float gk = exp(-max(g, 0.) * 9.) * .85, halo = exp(-md * 5.) * .2 * (1. - a);',
        '    gl_FragColor = vec4(col * a + vec3(1., .19, 0.) * (gk + halo), clamp(a + gk + halo, 0., 1.));',
        '}'
    ].join('\n');

    function shader(type, src) {
        var s = gl.createShader(type);
        gl.shaderSource(s, src);
        gl.compileShader(s);
        return gl.getShaderParameter(s, gl.COMPILE_STATUS) ? s : null;
    }
    var vs = shader(gl.VERTEX_SHADER, 'attribute vec2 a;void main(){gl_Position=vec4(a,0.,1.);}');
    var fs = shader(gl.FRAGMENT_SHADER, FS);
    if (!vs || !fs) return;
    var prog = gl.createProgram();
    gl.attachShader(prog, vs);
    gl.attachShader(prog, fs);
    gl.linkProgram(prog);
    if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) return;
    gl.useProgram(prog);
    gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW);
    var at = gl.getAttribLocation(prog, 'a');
    gl.enableVertexAttribArray(at);
    gl.vertexAttribPointer(at, 2, gl.FLOAT, false, 0, 0);
    var U = {};
    'uRes uPa uRot uInv uQ0 uQ1 uQ2 uC0 uC1 uC2 uP0 uP1 uP2 uPulse'.split(' ').forEach(function (n) { U[n] = gl.getUniformLocation(prog, n); });

    // 3x3 rotations, column-major as WebGL takes them.
    function rx(a) { var c = Math.cos(a), s = Math.sin(a); return [1, 0, 0, 0, c, s, 0, -s, c]; }
    function ry(a) { var c = Math.cos(a), s = Math.sin(a); return [c, 0, -s, 0, 1, 0, s, 0, c]; }
    function rz(a) { var c = Math.cos(a), s = Math.sin(a); return [c, s, 0, -s, c, 0, 0, 0, 1]; }
    function mul(a, b) {
        var r = [];
        for (var j = 0; j < 3; j++) for (var i = 0; i < 3; i++) r[j * 3 + i] = a[i] * b[j * 3] + a[3 + i] * b[j * 3 + 1] + a[6 + i] * b[j * 3 + 2];
        return r;
    }
    function tr(m) { return [m[0], m[3], m[6], m[1], m[4], m[7], m[2], m[5], m[8]]; }
    function apply(m, v) { return [m[0] * v[0] + m[3] * v[1] + m[6] * v[2], m[1] * v[0] + m[4] * v[1] + m[7] * v[2], m[2] * v[0] + m[5] * v[1] + m[8] * v[2]]; }

    var still = !d.documentElement.classList.contains('motion');
    var BASE = [[-1.1, 1.6, 0], [0, 0, 0], [1.1, -1.6, 0]];
    var yaw = -0.5, pitch = 0.45, aimX = 0, aimY = 0;
    var hop = [0, 0, 0], vel = [0, 0, 0], over = [false, false, false], spots = [];
    var cap = 2, running = false, seen = true, last = 0, t0 = performance.now(), frames = 0, spent = 0;

    function size() {
        var cw = cv.clientWidth, ch = cv.clientHeight;
        var r = Math.min(w.devicePixelRatio || 1, cap);
        if (cw * ch * r * r > 1.2e6) r = Math.sqrt(1.2e6 / (cw * ch));
        cv.width = Math.max(1, Math.round(cw * r));
        cv.height = Math.max(1, Math.round(ch * r));
        gl.viewport(0, 0, cv.width, cv.height);
    }

    function draw(t, dt) {
        var i, k;
        for (i = 0; i < 3; i++) {
            vel[i] += (-60 * hop[i] - 9 * vel[i]) * dt;
            hop[i] += vel[i] * dt;
        }
        var away = Math.min(1, (w.scrollY || 0) / (w.innerHeight || 1));
        var ty = -0.5 + aimX * 0.5 + Math.sin(t * 0.45) * 0.14 + away * 0.7;
        var tp = 0.45 + aimY * 0.3 + Math.sin(t * 0.6) * 0.05;
        var ease = still ? 1 : 1 - Math.exp(-dt * 3.5);
        yaw += (ty - yaw) * ease;
        pitch += (tp - pitch) * ease;
        var R = mul(ry(yaw), rx(pitch));
        gl.uniformMatrix3fv(U.uRot, false, R);
        gl.uniformMatrix3fv(U.uInv, false, tr(R));
        var c = [];
        for (i = 0; i < 3; i++) {
            c[i] = [BASE[i][0], BASE[i][1] + Math.sin(t * 1.3 + i * 1.15) * 0.07 + hop[i], Math.sin(t * 0.9 + i * 0.7) * 0.06];
            gl.uniformMatrix3fv(U['uQ' + i], false, tr(mul(rz(Math.sin(t * 0.8 + i * 2.1) * 0.1), rx(Math.sin(t * 0.7 + i * 1.3) * 0.12))));
            gl.uniform3fv(U['uC' + i], c[i]);
        }
        // Three packets run from the first cube through the second into the third; a cube
        // glows while one passes through it.
        var pulse = [0, 0, 0];
        for (k = 0; k < 3; k++) {
            var s = (t * 0.16 + k / 3) % 1, u = s < 0.5 ? s * 2 : s * 2 - 1, a = c[s < 0.5 ? 0 : 1], z = c[s < 0.5 ? 1 : 2];
            var p = [a[0] + (z[0] - a[0]) * u, a[1] + (z[1] - a[1]) * u, a[2] + (z[2] - a[2]) * u];
            gl.uniform3fv(U['uP' + k], p);
            for (i = 0; i < 3; i++) {
                var dx = p[0] - c[i][0], dy = p[1] - c[i][1], dz = p[2] - c[i][2];
                pulse[i] = Math.max(pulse[i], Math.exp(-(dx * dx + dy * dy + dz * dz) / 0.2));
            }
        }
        gl.uniform3fv(U.uPulse, pulse);
        gl.uniform2f(U.uRes, cv.width, cv.height);
        gl.uniform1f(U.uPa, 2 * TAN / cv.height);
        gl.drawArrays(gl.TRIANGLES, 0, 3);
        // Where each cube sits on screen, so the cursor can find it.
        var box = cv.getBoundingClientRect();
        for (i = 0; i < 3; i++) {
            var v = apply(R, c[i]), f = 1 / ((CAM - v[2]) * TAN);
            spots[i] = [box.left + box.width / 2 + v[0] * f * box.height / 2, box.top + (0.5 - v[1] * f * 0.5) * box.height, 0.31 * f * box.height];
        }
    }

    function poke(x, y, tap) {
        for (var i = 0; i < 3; i++) {
            var m = spots[i], on = !!m && (x - m[0]) * (x - m[0]) + (y - m[1]) * (y - m[1]) < m[2] * m[2];
            if (on && (tap || !over[i])) vel[i] += 2.6;
            over[i] = on;
        }
    }

    function frame(now) {
        if (!running) return;
        var dt = Math.min(0.05, Math.max(0, now - last) / 1000);
        last = now;
        draw((now - t0) / 1000, dt);
        // A machine that cannot keep up gets fewer pixels.
        if (++frames < 90) spent += dt;
        else if (frames === 90 && spent / 89 > 0.026 && cap > 0.75) { cap = Math.max(0.75, Math.min(cap, w.devicePixelRatio || 1) * 0.6); size(); frames = 0; spent = 0; }
        w.requestAnimationFrame(frame);
    }
    function play() {
        var on = seen && !d.hidden;
        if (on && !running) { running = true; last = performance.now(); w.requestAnimationFrame(frame); }
        else if (!on) running = false;
    }

    fig.classList.add('live');
    size();
    cv.addEventListener('webglcontextlost', function (e) { e.preventDefault(); running = false; fig.classList.remove('live'); });
    w.addEventListener('resize', function () { size(); if (still) draw(1.56, 0); });
    if (still) { draw(1.56, 0); return; }
    w.addEventListener('pointermove', function (e) {
        var box = cv.getBoundingClientRect();
        aimX = Math.max(-1, Math.min(1, (e.clientX - box.left - box.width / 2) / (w.innerWidth / 2)));
        aimY = Math.max(-1, Math.min(1, (e.clientY - box.top - box.height / 2) / (w.innerHeight / 2)));
        if (e.pointerType === 'mouse') poke(e.clientX, e.clientY, false);
    }, { passive: true });
    w.addEventListener('pointerdown', function (e) { poke(e.clientX, e.clientY, true); }, { passive: true });
    if ('IntersectionObserver' in w) new IntersectionObserver(function (es) { seen = es[0].isIntersecting; play(); }).observe(fig);
    d.addEventListener('visibilitychange', play);
    play();
})();
