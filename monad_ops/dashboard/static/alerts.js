// Alerts history page. Queries persisted events using the selected filters.
// Refresh the last hour and last six hours while they are being viewed.
// Longer windows stay still so they can be read without interruption.

const AUTO_REFRESH_WINDOWS = new Set([3600, 21600]);
let latestRequest = 0;

const _tzShort = (() => {
    const s = new Intl.DateTimeFormat(undefined, { timeZoneName: "short" })
        .formatToParts(new Date()).find(p => p.type === "timeZoneName");
    return s ? s.value : "local";
})();

function _fmtLocal(ms) {
    const d = new Date(ms);
    const z = (n, w = 2) => String(n).padStart(w, "0");
    return `${d.getFullYear()}-${z(d.getMonth() + 1)}-${z(d.getDate())} `
         + `${z(d.getHours())}:${z(d.getMinutes())}:${z(d.getSeconds())}`;
}

function fmtTime(ms) {
    if (!ms) return "—";
    return _fmtLocal(ms).slice(5);
}
// Exact local tz with year+seconds — shown in the tooltip on hover/tap.
// Matches the dashboard's fmtFullTs format so the two pages read identically.
function fmtFullTs(ms) {
    return _fmtLocal(ms) + " " + _tzShort;
}
function fmtInt(n) { return Number(n).toLocaleString("en-US"); }
function escapeHTML(s) {
    return String(s).replace(/[&<>"']/g, c => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
    })[c]);
}

// Foundation colour-code chip — matches the dashboard's rendering so both
// pages share the same vocabulary. Server ships ``a.code_color`` as of F2;
// derive from severity for payloads served from a stale cache.
const _CODE_COLOR_BY_SEV = {
    critical: "red",
    warn:     "orange",
    info:     "green",
    recovered: "green",
};
function codeColorFor(alert) {
    const fromServer = (alert && alert.code_color) || "";
    if (fromServer === "red" || fromServer === "orange" || fromServer === "green") {
        return fromServer;
    }
    return _CODE_COLOR_BY_SEV[(alert && alert.severity) || ""] || "";
}
function codeColorChip(alert) {
    const c = codeColorFor(alert);
    if (!c) return "";
    return `<span class="cc cc-${c}">CODE ${c.toUpperCase()}</span>`;
}

// Reorg alert detail starts with "Block #<n> id changed: …" (pre-2026-05-03)
// or "Block #<n> exec-layer id changed: …" (post-reframe). Tolerant on both
// so existing alert history keeps its trace link after the rename. Returns
// null if neither matches (future-proofs the rendering — caller just won't
// emit a button).
function _parseReorgBlockNumber(detail) {
    const m = /Block #(\d+) (?:exec-layer )?id changed/.exec(detail || "");
    return m ? parseInt(m[1], 10) : null;
}

// Wrap entity references inside an already-escaped detail string with
// deep-links into the dashboard's popup. /alerts has no popup of its
// own, so the hrefs navigate to "/" with the relevant ?reorg=N or
// ?block=N param — _readPopupFromURL on app.js opens the popup on
// arrival. Cross-page link, but visually consistent with main-page
// rendering and zero JS handlers needed (browser handles navigation).
function _linkifyBlockRefs(escapedDetail, rule) {
    if (rule === "reorg") {
        return escapedDetail.replace(
            /Block #(\d+)/,
            (m, n) => `<a class="reorg-link" href="/?reorg=${n}" `
                    + `title="open reorg trace popup on dashboard">${m}</a>`
        );
    }
    return escapedDetail.replace(
        /block #(\d+)/gi,
        (m, n) => `<a class="block-link" href="/?block=${n}" `
                + `title="open block detail popup on dashboard">${m}</a>`
    );
}

// Set of block_numbers whose reorg has a captured journal artifact.
// Populated once on page load via /api/reorgs and refreshed before
// every fetchHistory render so a journal that lands while the page is
// open eventually surfaces the 📥 journal button without a manual
// reload.
const _journalAvailable = new Set();
async function refreshJournalIndex() {
    try {
        const r = await fetch("/api/reorgs?limit=500");
        if (!r.ok) return;
        const d = await r.json();
        _journalAvailable.clear();
        for (const row of (d.reorgs || [])) {
            if (row.has_journal && row.block_number != null) {
                _journalAvailable.add(row.block_number);
            }
        }
    } catch (_e) { /* network blip — keep last known set */ }
}

async function fetchHistory(filtersChanged = false) {
    const request = ++latestRequest;
    const windowSec = parseInt(document.getElementById("alerts-window").value, 10);
    const sevChoice = document.getElementById("alerts-severity").value;
    const rule = document.getElementById("alerts-rule").value;
    const limit = parseInt(document.getElementById("alerts-limit").value, 10);
    const qs = new URLSearchParams();
    if (rule) qs.set("rule", rule);
    // "color:red" presets map onto the Foundation colour code rather
    // than one severity — GREEN is info + recovered together.
    const colorPreset = sevChoice.startsWith("color:") ? sevChoice.slice(6) : "";
    if (colorPreset) qs.set("code_color", colorPreset);
    else if (sevChoice) qs.set("severity", sevChoice);
    const sevLabel = colorPreset ? "CODE " + colorPreset.toUpperCase()
                   : sevChoice ? "severity=" + sevChoice : "";

    const body = document.getElementById("history-body");
    const hint = document.getElementById("alerts-hint");
    const countPill = document.getElementById("alerts-count-pill").querySelector(".label");

    if (filtersChanged) {
        const url = new URL(location.href);
        for (const key of ["window", "severity", "code_color", "rule", "limit"]) {
            url.searchParams.delete(key);
        }
        for (const [key, value] of qs) url.searchParams.set(key, value);
        if (windowSec) url.searchParams.set("window", String(windowSec));
        if (limit !== 100) url.searchParams.set("limit", String(limit));
        history.replaceState(null, "", url);
        body.innerHTML = '<tr class="empty"><td colspan="4">loading…</td></tr>';
        countPill.textContent = "—";
        hint.textContent = "";
    }
    qs.set("limit", String(limit));
    if (windowSec > 0) qs.set("from_ts_ms", String(Date.now() - windowSec * 1000));

    try {
        // Refresh the journal-availability index alongside the alerts
        // fetch so a fresh capture appears as soon as it's written.
        await refreshJournalIndex();
        const r = await fetch(`/api/alerts/history?${qs}`);
        if (!r.ok) throw new Error(r.statusText);
        const d = await r.json();
        if (request !== latestRequest) return;
        document.getElementById("ts").textContent =
            _fmtLocal(Date.now()) + " " + _tzShort;

        countPill.textContent = `${fmtInt(d.count)} rows`;
        const wLabel = windowSec === 0 ? "all time" :
                       windowSec === 3600 ? "last hour" :
                       windowSec === 21600 ? "last 6h" :
                       windowSec === 86400 ? "last 24h" :
                       windowSec === 604800 ? "last 7d" : `last ${windowSec}s`;
        hint.textContent = `${wLabel}${sevLabel ? " · " + sevLabel : ""} · saved in local database`;

        if (!d.alerts || d.alerts.length === 0) {
            body.innerHTML = '<tr class="empty"><td colspan="4">no matching alerts</td></tr>';
            return;
        }
        const _SEV_OK = /^[a-z_-]+$/i;
        body.innerHTML = d.alerts.map(a => {
            const sev = a.severity || "";
            const sevClass = _SEV_OK.test(sev) ? sev : "";
            const fullTs = a.ts_ms ? fmtFullTs(a.ts_ms) : "";
            // Reorg alerts get a trace-download link — /api/reorgs/{n}
            // returns the reorged block plus N neighbors as JSON, safe
            // to save and share in operator discussions. A second
            // download exposes the sanitized monad-bft journal lines
            // around the event when a capture artifact exists.
            let traceBtn = "";
            if (a.rule === "reorg") {
                const bn = _parseReorgBlockNumber(a.detail);
                if (bn != null) {
                    const href = `/api/reorgs/${bn}?window=30`;
                    traceBtn = `<a class="alert-trace-btn" href="${href}" `
                             + `download="reorg-${bn}.json" `
                             + `title="download trace JSON (±30 blocks)">`
                             + `📥 trace</a>`;
                    if (_journalAvailable.has(bn)) {
                        const jhref = `/api/reorgs/${bn}/journal`;
                        traceBtn += ` <a class="alert-trace-btn" href="${jhref}" `
                                  + `download="reorg-${bn}.jsonl.gz" `
                                  + `title="download sanitized monad-bft journal lines around the event">`
                                  + `📥 journal</a>`;
                    }
                }
            }
            return `
                <tr>
                    <td class="mono-time" title="${escapeHTML(fullTs)}">${fmtTime(a.ts_ms)}</td>
                    <td><span class="sev ${sevClass}">${escapeHTML(sev)}</span> ${codeColorChip(a)}</td>
                    <td class="rule">${escapeHTML(a.rule || "")}</td>
                    <td class="detail-cell">
                        <div class="alert-title">${escapeHTML(a.title || "")}</div>
                        ${a.detail ? `<div class="alert-detail">${_linkifyBlockRefs(escapeHTML(a.detail), a.rule)}</div>` : ""}
                        ${traceBtn}
                    </td>
                </tr>`;
        }).join("");
    } catch (e) {
        if (request !== latestRequest) return;
        countPill.textContent = "—";
        body.innerHTML = '<tr class="empty"><td colspan="4">query failed</td></tr>';
    }
}

// Pre-select dropdowns from URL query string so a link like
//   /alerts?severity=critical&window=0   or   /alerts?code_color=red
// opens with those filters already applied.
function _setSelectIfValid(selectId, val) {
    if (val == null) return;
    const sel = document.getElementById(selectId);
    if (!sel) return;
    const options = Array.from(sel.options).map(o => o.value);
    if (options.includes(String(val))) sel.value = String(val);
}
(function applyUrlFilters() {
    const p = new URLSearchParams(window.location.search);
    _setSelectIfValid("alerts-window",   p.get("window"));
    _setSelectIfValid("alerts-severity", p.get("severity"));
    if (p.get("code_color")) _setSelectIfValid("alerts-severity", "color:" + p.get("code_color"));
    _setSelectIfValid("alerts-limit",    p.get("limit"));
    const rule = p.get("rule");
    if (rule) {
        const select = document.getElementById("alerts-rule");
        // Preserve a bookmark even on a node which has never recorded this rule.
        if (!Array.from(select.options).some(option => option.value === rule)) {
            select.add(new Option(rule, rule));
        }
        select.value = rule;
    }
})();

for (const id of ["alerts-window", "alerts-severity", "alerts-rule", "alerts-limit"]) {
    document.getElementById(id).addEventListener("change", () => fetchHistory(true));
}

// CSV export (G4) — exports the visible table as a downloadable CSV.
fetchHistory();

document.getElementById("export-csv").addEventListener("click", () => {
    const rows = document.querySelectorAll("#history-body tr:not(.empty)");
    if (!rows.length) return;
    const lines = ["time,severity,rule,title,detail"];
    rows.forEach(tr => {
        const cells = tr.querySelectorAll("td");
        if (cells.length < 4) return;
        const time = (cells[0].getAttribute("title") || cells[0].textContent).trim();
        const sev = cells[1].textContent.trim();
        const rule = cells[2].textContent.trim();
        const detailEl = cells[3];
        const title = (detailEl.querySelector(".alert-title") || {}).textContent || "";
        const detail = (detailEl.querySelector(".alert-detail") || {}).textContent || "";
        const esc = s => '"' + s.replace(/"/g, '""') + '"';
        lines.push([esc(time), esc(sev), esc(rule), esc(title.trim()), esc(detail.trim())].join(","));
    });
    // BOM + CRLF so Excel on Windows opens UTF-8 correctly.
    const blob = new Blob(["\uFEFF" + lines.join("\r\n")], { type: "text/csv;charset=utf-8" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `monad-ops-alerts-${new Date().toISOString().slice(0,10)}.csv`;
    a.click();
    URL.revokeObjectURL(a.href);
});

setInterval(() => {
    const w = parseInt(document.getElementById("alerts-window").value, 10);
    if (AUTO_REFRESH_WINDOWS.has(w)) fetchHistory();
}, 15000);
