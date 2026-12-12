// Shared by every page of the dashboard site (Home, Review Tracking, Backport Tracking, Author View), so the pages cannot drift.
// Each page defines DATA (its data, filled in by generate.py) and ROOT (the relative path from the page to the
// site root, "./" or "../") in a script before this file, and its own code after it.
const $ = id => document.getElementById(id);
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
// Every duration on the page is the exact time from an event to the page's generation time (generatedAtIso,
// not the browser clock), cut down to whole hours under a day, then whole days; "<1h" under an hour or when
// the event is later than the generation time. since(): exact seconds from an ISO timestamp, null when missing.
const GEN = Date.parse(DATA.generatedAtIso);
const since = ts => { const t = ts ? Date.parse(ts) : NaN; return Number.isNaN(t) ? null : (GEN - t) / 1000; };
const dur = s => { if (s == null || Number.isNaN(s)) return "-"; const h = s / 3600; return h < 1 ? "<1h" : h < 24 ? `${Math.floor(h)}h` : `${Math.floor(h / 24)}d`; };
// The Status column: one turn pill (who acts next, data.json "stage"), then one tag per current approval.
// STAGE_ORDER is the rule order, taken from generate.STAGES through the page data (stageLabels), so it is defined
// once; the first rule that applies gives the turn (docs/review-tracking.md, "Status: turn and approval tags"). Every page's data carries stageLabels.
// STAGE_CLASS and STAGE_TIP have one entry per turn (a test checks the keys against generate.STAGES).
const STAGE_ORDER = Object.keys(DATA.stageLabels);
const STAGE_CLASS = {draft: "mute", author: "warn", first: "bad", merge: "ok", reviewer: "info"};
const STAGE_TIP = {
  draft: "This PR is a draft.",
  author: "A reviewer left feedback that the author has not answered yet.",
  first: "No one has reviewed this PR yet.",
  merge: "A maintainer approved the current code and no feedback is outstanding.",
  reviewer: "The author responded to feedback, the code changed after approval, or only non-maintainers have approved.",
};
// The Status entry of "What do these columns mean?" on Review Tracking and Author View (#statusLegend), kept here
// so the two pages say the same thing. It is the one place either page states the plain-comments rule.
const STATUS_LEGEND = `<p>Status shows who needs to act next. Every PR has exactly one status. The rules are checked in the order below and the first one that fits wins.</p>
<p><b>Draft</b> means the author is still working on it.</p>
<p><b>Waiting on merge</b> means a maintainer has approved the current code, nobody is requesting changes, and no review feedback has come in since that approval. CI results and merge conflicts are shown in the Checks column.</p>
<p><b>Waiting on author</b> means a reviewer is requesting changes or has left review comments without approving, and the author has not pushed a commit or replied since the newest of that feedback. A merge commit does not count as an answer.</p>
<p><b>Needs first review</b> means no person other than the author has submitted a review yet.</p>
<p><b>Waiting on reviewer</b> covers everything else. For example, the author has answered the feedback, the code changed after it was approved, or the only approvals are from people who are not maintainers.</p>
<p>Only reviews submitted on GitHub count as reviewer feedback. A plain comment on the PR does not count as a review. A comment from the author does count as their answer to feedback.</p>
<p>After the status you may see approval tags. There is one tag for each kind of reviewer who has approved the current code. The tags are <b>&check; maintainer</b>, <b>&check; first pass</b> and <b>&check; reviewer</b>, where reviewer means someone outside both pools. An approval stops counting when a new commit is pushed, unless that commit is only a merge. The reviewer's pill then turns grey and reads "approved, stale". A stale approval does not add a tag. Hover its pill to see when the approval was given. The hover also says "code changed since".</p>
<p>Hover a status to see why it applies. Hover a tag to see who approved and when.</p>`;
// Approval tags (data.json "approvals"): a standing approval with no non-merge commit after it.
// TAG_ORDER is generate.APPROVAL_TAGS (a test checks it, and the keys of TAG_LABEL and TAG_WHO).
const TAG_ORDER = ["maintainer", "first-pass", "reviewer"];
const TAG_LABEL = {maintainer: "\u2713 maintainer", "first-pass": "\u2713 first pass", reviewer: "\u2713 reviewer"};
const TAG_WHO = {maintainer: "the maintainer pool", "first-pass": "the first-pass pool", reviewer: "someone outside both pools"};
const STATUS = {"Approved": ["ok", "approved"], "Changes requested": ["bad", "changes requested"], "Commented": ["info", "commented"], "Pending": ["mute", "not reviewed"]};
const STAGE_LABEL = DATA.stageLabels;
const prByNum = Object.fromEntries((DATA.prs || []).map(p => [p.number, p]));
// A person's login: a link to their GitHub profile for a user, plain text for a bot or a deleted account.
const person = (l, kind) => kind === "user" ? `<a href="https://github.com/${encodeURIComponent(l)}">${esc(l)}</a>` : esc(l);
// "1 PR" / "N PRs", and the verb that agrees with it.
const nPRs = n => `${n} ${n === 1 ? "PR" : "PRs"}`;
const nPRsHave = n => `${nPRs(n)} ${n === 1 ? "has" : "have"}`;
// "1.3", "1.2 and 1.3", "1.1, 1.2 and 1.3".
const andList = xs => xs.length > 1 ? `${xs.slice(0, -1).join(", ")} and ${xs[xs.length - 1]}` : xs.join("");
// The backports count with some release boards read and others not (overview.unreadBoards): Home and Backport
// Tracking use these words, which say nothing about the board status of the unread releases' pairs.
const BP_UNFINISHED = "not backported yet (board status not Done)";
const bpUnfinishedLabel = unread => !unread.length ? BP_UNFINISHED
  : `${BP_UNFINISHED}, plus every tracked pair of ${andList(unread)} (board${unread.length > 1 ? "s" : ""} not read)`;
const prLink = p => `<a href="${esc(p.url)}">#${p.number}</a>`;

const CHECKS = {
  pass: ["ok", "CI passing", "GitHub reports the head commit's check rollup as successful"],
  fail: ["bad", "CI failing", "GitHub reports the head commit's check rollup as failing"],
  pending: ["warn", "CI running", "GitHub reports the head commit's check rollup as pending"],
  none: ["mute", "no CI", "GitHub reports no check rollup for the head commit"],
};
function checksCell(p) {
  const [cls, label, tip] = CHECKS[p.checks];
  const n = p.checks === "fail" && p.failedChecks ? p.failedChecks : 0;
  let h;
  if (n && p.checksNeedAction)
    h = `<span class="pill warn" title="${n} check${n > 1 ? "s are" : " is"} waiting for someone to act (for example DCO or a workflow approval). The PR is still counted as failing CI.">CI needs action (${n})</span>`;
  else
    h = `<span class="pill ${cls}" title="${n ? `${n} check${n > 1 ? "s" : ""} failed, timed out, ${n > 1 ? "were" : "was"} cancelled or need${n > 1 ? "" : "s"} action` : tip}">${label}${n ? ` (${n})` : ""}</span>`;
  if (p.conflict) h += `<span class="pill bad" title="GitHub reports a merge conflict with the base branch">merge conflict</span>`;
  else if (p.mergeable === "UNKNOWN") h += `<span class="pill mute" title="GitHub has not finished checking whether this PR merges cleanly">merge check pending</span>`;
  return h;
}
function stageCell(p) {
  const tags = TAG_ORDER.filter(k => p.approvals.includes(k)).map(k => {
    const who = p.reviewers.filter(r => r.approvalTag === k).map(r => `${r.login} approved ${dur(since(r.statusAt))} ago`);
    return `<span class="pill ok" title="${esc(`${who.join(". ")}. No commits other than merge commits came after ${who.length > 1 ? "them, so these approvals" : "it, so this approval"} from ${TAG_WHO[k]} still ${who.length > 1 ? "count" : "counts"}.`)}">${TAG_LABEL[k]}</span>`;
  });
  return `<span class="pill ${STAGE_CLASS[p.stage]}" title="${esc(STAGE_TIP[p.stage])}">${esc(STAGE_LABEL[p.stage])}</span>` + tags.join("");
}
// Another reviewer's status, short; "re-requested" when GitHub asked them again after their latest review.
const revLabel = r => (r.dismissed ? "dismissed" : STATUS[r.status][1]) + (r.staleApproval ? ", stale" : "") + (r.reRequested ? ", re-requested" : "");
// Pill colour of a reviewer's status; a stale approval is muted, so it never looks like a current one.
const revClass = r => r.staleApproval ? "mute" : STATUS[r.status][0];
// Tooltip note on an approval that a later non-merge commit made stale.
const staleNote = r => r.staleApproval ? `, approved ${dur(since(r.statusAt))} ago, code changed since` : "";
function reviewerCell(p, skip) {
  const rs = p.reviewers.filter(r => r.login !== skip);
  if (!rs.length) return `<span class="mute">none</span>`;
  return rs.map(r => `<span class="pill ${revClass(r)}" title="${esc(r.pool)} pool, ${r.via}${staleNote(r)}">${esc(r.login)}${r.via === "auto" ? " (auto)" : ""}: ${revLabel(r)}</span>`).join("");
}
// Cells shared by the All open PRs table, every per-reviewer table and every per-author table, so they cannot drift.
const prCells = p => ({
  pr: `<td class="num">${prLink(p)}</td>`, title: `<td class="pr-title">${esc(p.title)}${truncCell(p)}</td>`,
  author: `<td>${person(p.author, p.authorKind)}</td>`, age: `<td class="num">${dur(since(p.createdAt))}</td>`,
  idle: `<td class="num">${dur(since(p.lastHumanActivityAt))}</td>`, checks: `<td>${checksCell(p)}</td>`, stage: `<td>${stageCell(p)}</td>`,
});
const truncCell = p => p.truncated.length ? ` <span class="pill warn" title="Only part of this PR's ${esc(p.truncated.join(", "))} was read">partial data</span>` : "";

// Site navigation, the same on every page; current: the label of this page. A folder link opened from a local
// folder (file://) shows a directory listing, so there the links name index.html.
// In this order: Home, Review Tracking, Backport Tracking, Author View (the least important).
// On a narrow screen the tabs scroll inside their bar (shared.css), so the current one is scrolled to the middle of the bar.
const PAGES = [["", "Home"], ["reviewers/", "Review Tracking"], ["backports/", "Backport Tracking"], ["authors/", "Author View"]];
const href = path => ROOT + path + (globalThis.location?.protocol === "file:" ? "index.html" : "");
function siteNav(current) {
  $("nav").innerHTML = PAGES.map(([path, label]) =>
    `<a href="${href(path)}"${label === current ? ' aria-current="page"' : ""}>${label}</a>`).join("");
  // Not scrollIntoView: it also moves the keyboard's starting point, so Tab would skip the tabs before it.
  const nav = $("nav"), cur = nav.querySelector('[aria-current="page"]');
  if (cur) nav.scrollLeft = cur.offsetLeft - nav.offsetLeft - (nav.clientWidth - cur.offsetWidth) / 2;
}

// Freshness line: intro (HTML), then when the data was generated and how long ago, from GitHub's pull request data
// and sources (more sources, as ", the bot's comments"); a warning when over an hour.
function freshLine(intro, sources = "") {
  $("sub").innerHTML = `${intro}
  Generated ${esc(DATA.generatedAt)} (<span id="ago"></span>) from GitHub's pull request data${sources}.`;
  freshness();
  setInterval(freshness, 60000);
}
function freshness() {
  const mins = Math.max(0, Math.round((Date.now() - Date.parse(DATA.generatedAtIso)) / 60000));
  $("ago").textContent = mins < 60 ? `${mins} min ago` : `${Math.floor(mins / 60)} h ${mins % 60} min ago`;
  const st = $("stale");
  st.hidden = mins <= 60;
  st.textContent = `This page is ${$("ago").textContent.replace(" ago", "")} old. It normally refreshes every 20 minutes, so the update job may be failing.`;
}

// Headline cards of Review Tracking: [key, value (HTML), label]; Home shows four of them, picked by key (card()).
// The turn cards follow STAGE_ORDER, one per turn, labelled by TURN_CARD_LABEL.
const SUMMARY = DATA.summary;
const TURN_CARD_LABEL = {draft: "drafts", merge: "waiting on merge", author: "waiting on author",
  first: "needs first review (non-draft)", reviewer: "waiting on reviewer"};
const cards = !SUMMARY ? [] : [
  ["open", SUMMARY.open, "open PRs"],
  ["medianAge", dur(SUMMARY.medianAgeSeconds), "median age"],
  ["oldest", SUMMARY.oldest ? `<a href="${esc(SUMMARY.oldest.url)}">${dur(SUMMARY.oldest.ageSeconds)}</a>` : "-", SUMMARY.oldest ? `oldest (#${SUMMARY.oldest.number})` : "oldest"],
  ...STAGE_ORDER.map(k => [k, SUMMARY.stages[k], TURN_CARD_LABEL[k]]),
  ["failingCI", SUMMARY.failing, `failing CI (${SUMMARY.failingAndConflict} also conflicted)`],
  ["conflicts", SUMMARY.conflicts, "merge conflicts" + (SUMMARY.mergePending ? ` (+${SUMMARY.mergePending} pending)` : "") + ` (${SUMMARY.failingAndConflict} also failing CI)`],
  ["medianIdle", dur(SUMMARY.medianIdleHumanSeconds), "median idle (human)"],
];
const card = key => cards.find(c => c[0] === key);
// Said under the cards on every page that shows them.
const CARDS_NOTE = !SUMMARY ? "" : `Each card counts PRs on its own, so one PR can be in several cards (for example failing CI and a merge conflict, or no human review and failing CI). `
  + `Drafts, the three "waiting on" cards and needs first review are turns: they never overlap and add up to the ${nPRs(SUMMARY.open).replace(/ /, " open ")}. `
  + `The approval tags are counted under "PRs by whose turn".`;
// Every card, then the sentence under them.
function drawCards() {
  $("cards").innerHTML = cards.map(([, v, k]) => `<div class="card" role="group" aria-label="${esc(k)}"><div class="v">${v}</div><div class="k">${esc(k)}</div></div>`).join("");
  $("cardsNote").textContent = CARDS_NOTE;
}

// The pages that list PRs by person (Review Tracking, Author View): the turn and approval-tag filters (the selects
// #fStage and #fTag), the per-person summary numbers, the table headers that are numbers, and the footer.
function fillTurnTagFilters() {
  $("fStage").innerHTML += STAGE_ORDER.map(k => `<option value="${k}">${esc(STAGE_LABEL[k])}</option>`).join("");
  $("fTag").innerHTML += TAG_ORDER.map(k => `<option value="${k}">${TAG_LABEL[k]}</option>`).join("");
}
// turn, tag: the filters' values ("" = any; tag "none" = no current approval).
const matchesTurnTag = (p, turn, tag) => (!turn || p.stage === turn)
  && (!tag || (tag === "none" ? !p.approvals.length : p.approvals.includes(tag)));
const stat = (label, v, cls) => `<div class="stat ${cls || ""}"><b>${v}</b><span class="lbl">${label}</span></div>`;
const NUM_HEAD = new Set(["PR", "Age", "Idle"]);
// doc: this page's design note in docs/; extra: said after the data.json link.
const prFooter = (doc, extra = "") => `Age = time since the PR was opened. Idle = time since the latest non-bot review, non-bot comment or head commit, or since the PR was opened.
  ${SUMMARY.truncated ? `PRs with more data than one query reads are marked "partial data" (${SUMMARY.truncated} now). ` : ""}
  Definitions: <code>.github/pr-dashboard/docs/${doc}</code>. Raw data: <a href="${ROOT}data.json">data.json</a>${extra}.`;

// Sortable lists. heads: header cells with data-k (the row field to sort on), class "num" for numbers, and a
// button; st: {key, dir}. The first click on a column sorts numbers largest first and text A to Z; the next
// click on it flips the order. Ties keep the order tie() gives.
const byKey = (st, tie) => (a, b) => {
  const x = a[st.key], y = b[st.key];
  return (typeof x === "string" ? x.localeCompare(y, undefined, {sensitivity: "base"}) : x - y) * st.dir || tie(a, b);
};
function sortable(heads, st, draw) {
  for (const th of heads) {
    th.querySelector("button").addEventListener("click", () => {
      if (st.key === th.dataset.k) st.dir = -st.dir;
      else { st.key = th.dataset.k; st.dir = th.classList.contains("num") ? -1 : 1; }
      draw();
    });
  }
}
// aria-sort is exposed only on table headers, so a heading that is not a th (Author View) also names the active
// sort in its button's accessible name.
function markSort(heads, st) {
  for (const th of heads) {
    const dir = st.dir > 0 ? "ascending" : "descending", b = th.tagName === "TH" ? null : th.querySelector("button");
    if (th.dataset.k === st.key) {
      th.setAttribute("aria-sort", dir);
      if (b) b.setAttribute("aria-label", `${b.textContent.trim()}, sorted ${dir}`);
    } else {
      th.removeAttribute("aria-sort");
      if (b) b.removeAttribute("aria-label");
    }
  }
}
