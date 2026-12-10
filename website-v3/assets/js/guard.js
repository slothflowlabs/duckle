/* Duckle website: no context menu, no view-source, DevTools or save-page keys, and no
   dragging images off the page. Selecting and copying text still work. */
(function () {
    "use strict";
    var d = document;
    d.addEventListener("contextmenu", function (e) { e.preventDefault(); });
    d.addEventListener("keydown", function (e) {
        // AltGr reports Ctrl+Alt on Windows; it types letters such as "ś" and "ć", so it passes.
        if (e.getModifierState && e.getModifierState("AltGraph")) return;
        var c = e.code, mod = e.ctrlKey || e.metaKey;
        if (c === "F12"
            || (mod && (c === "KeyU" || c === "KeyS"))
            || (mod && (e.shiftKey || e.altKey) && (c === "KeyI" || c === "KeyJ" || c === "KeyC" || c === "KeyK"))) {
            e.preventDefault();
        }
    });
    d.addEventListener("dragstart", function (e) { if (e.target.tagName === "IMG") e.preventDefault(); });
})();
