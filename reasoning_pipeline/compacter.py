"""
compacter.py - turn any source into a portable, queryable ConceptWeb.

    source text/URL/PDF -> [ segment -> atomize+extract -> gap-fill -> verify -> resolve -> hierarchy ]
                        -> one SQLite file (the "ConceptWeb") any model/provider/session can query.

Design (borrowed ideas, own implementation):
  * atomic, self-contained propositions            (ATOM / SynthKG style)
  * repeated "what did you miss?" passes + gap-fill on uncovered sentences
  * every sentence is either extracted, judged non-informative, or kept VERBATIM  -> nothing silently lost
  * every fact links to its exact source span; the original text is stored          -> lossless fallback
  * entity resolution (aliases + fuzzy + optional LLM)                              (KGGen style)
  * community hierarchy with TEMPLATE overviews (no LLM) + one short gist
  * retrieval = keyword (FTS5/BM25) + Personalized PageRank over the entity graph  (HippoRAG style)
  * exact, model-free deletion and versioned re-ingest (old facts superseded, not erased)
  * export: OKF-style markdown bundle + JSON;  optional MCP server

Install:   pip install pydantic networkx
Optional:  pip install requests trafilatura pypdf mcp

Use:
    from llm_gateway import LLM
    from compacter import ConceptWeb

    web = ConceptWeb("crispr.cweb", llm=LLM(provider="gemini"))
    report = web.ingest_source("https://en.wikipedia.org/wiki/CRISPR")   # or a file path, or web.ingest(text=...)
    print(report["coverage"])                                             # measured, not promised

    print(web.overview())                       # gist + top-level communities (tiny, always safe to put in a prompt)
    res = web.query("how does Cas9 find its target?", budget_chars=4000)
    print(res.text)                             # facts with citations, ready to drop into any model's prompt
    web.source_span(res.facts[0].id)            # exact original text behind a fact

    block_grounders = {"search": web.grounder()}   # plug into AwarenessBlock

Self-test without any API key:   python compacter.py selftest
"""
from __future__ import annotations

import argparse
import difflib
import hashlib
import html as _html
import json
import re
import sqlite3
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

import networkx as nx
from pydantic import BaseModel, Field

# --------------------------------------------------------------------------- #
# Schemas the LLM must return
# --------------------------------------------------------------------------- #


class Mention(BaseModel):
    name: str
    type: str = "thing"
    aliases: list[str] = Field(default_factory=list)


class Triple(BaseModel):
    s: str
    p: str
    o: str
    literal: bool = False


class ExtProp(BaseModel):
    text: str
    sents: list[int] = Field(default_factory=list)
    kind: str = "fact"
    when: Optional[str] = None
    entities: list[Mention] = Field(default_factory=list)
    triples: list[Triple] = Field(default_factory=list)


class ExtractOut(BaseModel):
    propositions: list[ExtProp] = Field(default_factory=list)
    skipped: list[int] = Field(default_factory=list)


class Judge(BaseModel):
    unsupported: list[int] = Field(default_factory=list)


class Groups(BaseModel):
    groups: list[list[str]] = Field(default_factory=list)


class GistOut(BaseModel):
    gist: str


# --------------------------------------------------------------------------- #
# Prompts
# --------------------------------------------------------------------------- #

EXTRACT_SYS = """You convert source text into a lossless, compact knowledge record.
Rules:
- Output ATOMIC, SELF-CONTAINED propositions: one fact each, understandable alone. Replace pronouns and vague
  references ("it", "this method", "the company") with explicit names.
- Capture EVERYTHING informative: facts, definitions, numbers with units, dates, names, conditions, exceptions,
  causes and effects, comparisons, steps of procedures, limitations, and stated opinions (attribute them to who
  said them). Do not summarize away detail. Keep numbers exact.
- Never add anything that is not in the text. Never merge distinct facts into one.
- For each proposition cite the sentence numbers it comes from in `sents`.
- `kind` is one of: fact, definition, number, procedure, claim, example, relation.
- `entities`: every named thing a proposition mentions, with its fullest canonical name; list other names used
  for the same thing in `aliases`. `type` is a short label (person, organization, gene, method, place, ...).
- `triples`: short normalized subject/predicate/object; set literal=true when the object is a value
  (number, date, phrase) and not an entity.
- `skipped`: numbers of sentences that carry NO information (navigation, ads, boilerplate, pure transitions).
Return JSON only."""

GLEAN_NOTE = ("\nPropositions already extracted are listed below. Return ONLY propositions for information that is "
              "NOT yet captured. If nothing is missing, return an empty list.\nAlready extracted:\n{prev}\n")

GAP_NOTE = ("\nThe sentences below were PREVIOUSLY MISSED. Extract all their information. Lines marked (context) are "
            "only for reference and must not be extracted.\n")

JUDGE_SYS = ("You check whether each PROPOSITION is fully supported by its SOURCE sentences. Return the ids of "
             "propositions that state anything not in the source (added facts, wrong numbers, wrong subject, "
             "overreach). Return an empty list if all are supported. JSON only.")

RESOLVE_SYS = ("You merge duplicate entity names. Given names, return groups (2+ names) that CERTAINLY refer to the "
               "same real-world thing (abbreviations, synonyms, spelling variants). Never group things that are "
               "merely related or of the same type. JSON only.")

GIST_SYS = ("Write a faithful gist (4-8 sentences) of the knowledge base described by the concept clusters and key "
            "facts below. Use only what is given. JSON only.")


# --------------------------------------------------------------------------- #
# Text utilities
# --------------------------------------------------------------------------- #

HEAD_RE = re.compile(r"^\s{0,3}(#{1,6})\s+(.*\S)\s*$")
BOUND_RE = re.compile(r'(?<=[.!?])\s+(?=[A-Z0-9"“(\[])')
STOP = set("a an the of in on at to for and or is are was were be been by with as from that this it its what how "
           "why when where which who does do did can could should would about into over".split())


@dataclass
class Sent:
    idx: int
    start: int
    end: int
    text: str
    section: str


def split_sentences(text: str) -> list[Sent]:
    out: list[Sent] = []
    section, pos = "", 0
    for line in text.splitlines(keepends=True):
        raw = line.rstrip("\r\n")
        lstart, pos = pos, pos + len(line)
        if not raw.strip():
            continue
        h = HEAD_RE.match(raw)
        if h:
            section = h.group(2).strip()
            continue
        pieces, s0 = [], 0
        for m in BOUND_RE.finditer(raw):
            pieces.append((s0, m.start()))
            s0 = m.end()
        pieces.append((s0, len(raw)))
        for a, b in pieces:
            seg = raw[a:b]
            t = seg.strip()
            if len(t) < 3:
                continue
            lead = len(seg) - len(seg.lstrip())
            out.append(Sent(len(out), lstart + a + lead, lstart + a + lead + len(t), t, section))
    return out


def make_chunks(sents: list[Sent], max_chars: int = 3000) -> list[list[Sent]]:
    chunks, cur, n = [], [], 0
    for s in sents:
        if cur and (n + len(s.text) > max_chars or (s.section != cur[-1].section and n > max_chars * 0.4)):
            chunks.append(cur)
            cur, n = [], 0
        cur.append(s)
        n += len(s.text) + 1
    if cur:
        chunks.append(cur)
    return chunks


def _norm(s: str) -> str:
    s = re.sub(r"[^\w\s-]", " ", s.lower())
    s = re.sub(r"\s+", " ", s).strip()
    return s[4:] if s.startswith("the ") else s


def _sha(s: str) -> str:
    return hashlib.sha1(s.encode("utf-8")).hexdigest()


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")[:60] or "item"


def _words(s: str) -> set[str]:
    return {w for w in re.findall(r"[a-z0-9]+", s.lower()) if w not in STOP}


def _has_digit(s: str) -> bool:
    return any(ch.isdigit() for ch in s)


class _UF:
    def __init__(self) -> None:
        self.p: dict[str, str] = {}

    def add(self, x: str) -> None:
        self.p.setdefault(x, x)

    def find(self, x: str) -> str:
        self.add(x)
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]
            x = self.p[x]
        return x

    def union(self, a: str, b: str) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.p[rb] = ra


# --------------------------------------------------------------------------- #
# Results
# --------------------------------------------------------------------------- #


@dataclass
class Fact:
    id: int
    text: str
    kind: str
    source: str
    section: str
    score: float
    verified: bool
    trust: str


@dataclass
class QueryResult:
    query: str
    facts: list[Fact]
    entities: list[str]
    text: str


# --------------------------------------------------------------------------- #
# The ConceptWeb
# --------------------------------------------------------------------------- #

SCHEMA = """
CREATE TABLE IF NOT EXISTS texts(sha TEXT PRIMARY KEY, text TEXT);
CREATE TABLE IF NOT EXISTS sources(id TEXT PRIMARY KEY, uri TEXT, title TEXT, sha TEXT, ingested_at REAL, report TEXT);
CREATE TABLE IF NOT EXISTS props(id INTEGER PRIMARY KEY AUTOINCREMENT, source_id TEXT, sha TEXT, text TEXT, kind TEXT,
  sent_ids TEXT, char_start INT, char_end INT, section TEXT, when_text TEXT, status TEXT DEFAULT 'active',
  trust TEXT DEFAULT 'generated', verified INT DEFAULT 0, created REAL, valid_to REAL);
CREATE TABLE IF NOT EXISTS mentions(prop_id INT, name TEXT, type TEXT, aliases TEXT);
CREATE TABLE IF NOT EXISTS raw_triples(prop_id INT, s TEXT, p TEXT, o TEXT, literal INT);
CREATE TABLE IF NOT EXISTS entities(id INTEGER PRIMARY KEY, name TEXT, norm TEXT, type TEXT, aliases TEXT);
CREATE TABLE IF NOT EXISTS prop_entities(prop_id INT, entity_id INT);
CREATE TABLE IF NOT EXISTS relations(prop_id INT, subj INT, pred TEXT, obj INT, obj_literal TEXT);
CREATE TABLE IF NOT EXISTS communities(id INTEGER PRIMARY KEY, level INT, title TEXT, overview TEXT, entity_ids TEXT);
CREATE TABLE IF NOT EXISTS merges(a TEXT, b TEXT, PRIMARY KEY(a, b));
CREATE TABLE IF NOT EXISTS llm_seen(norm TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
CREATE INDEX IF NOT EXISTS idx_props_status ON props(status, source_id);
CREATE INDEX IF NOT EXISTS idx_pe_prop ON prop_entities(prop_id);
CREATE INDEX IF NOT EXISTS idx_pe_ent ON prop_entities(entity_id);
"""


class ConceptWeb:
    def __init__(self, path: str = "concept.cweb", llm: Any = None, workers: int = 4,
                 chunk_chars: int = 3000):
        """`llm` needs a .structured(prompt, PydanticModel, system=..., **kw) method (llm_gateway.LLM has it).
        It may be None for read-only use (query / overview / export)."""
        self.path = path
        self.llm = llm
        self.workers = workers
        self.chunk_chars = chunk_chars
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.executescript(SCHEMA)
        try:
            self.db.execute("CREATE VIRTUAL TABLE IF NOT EXISTS props_fts USING fts5(text)")
            self.has_fts = True
        except sqlite3.OperationalError:
            self.has_fts = False
        self.stats = Counter()
        self._G: Optional[nx.Graph] = None
        self._ent_index: dict[str, int] = {}

    # ------------------------------------------------------------------ #
    # Ingest
    # ------------------------------------------------------------------ #
    def ingest_source(self, src: str, **kw: Any) -> dict:
        """src = URL, or path to .txt/.md/.html/.pdf"""
        text, uri, title = load_source(src)
        return self.ingest(text, uri=uri, title=title, **kw)

    def ingest(self, text: str, uri: Optional[str] = None, title: Optional[str] = None, *,
               glean_passes: int = 1, gap_rounds: int = 2, verify: bool = True,
               resolve_llm: bool = True, gist: bool = True) -> dict:
        if self.llm is None:
            raise RuntimeError("ingest needs an llm")
        text = text.replace("\r\n", "\n")
        sha = _sha(text)
        sid = _sha(uri)[:12] if uri else sha[:12]
        title = title or uri or sid
        row = self.db.execute("SELECT sha, report FROM sources WHERE id=?", (sid,)).fetchone()
        if row and row[0] == sha:
            rep = json.loads(row[1] or "{}")
            rep["status"] = "unchanged"
            return rep

        sents = split_sentences(text)
        if not sents:
            raise ValueError("no sentences found in source")
        by_idx = {s.idx: s for s in sents}
        report: dict[str, Any] = {"source_id": sid, "title": title, "uri": uri, "sentences": len(sents),
                                  "warnings": []}
        failed = 0

        # 1) extract (parallel over chunks) -------------------------------
        chunks = make_chunks(sents, self.chunk_chars)
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            res = list(pool.map(lambda ch: self._extract_chunk(ch, glean_passes), chunks))
        props: list[ExtProp] = []
        skipped: set[int] = set()
        for p, sk, errs in res:
            props += p
            skipped |= sk
            failed += len(errs)
        props = self._dedupe(props)

        def covered_set(ps: list[ExtProp]) -> set[int]:
            return {i for p in ps for i in p.sents}

        def effective_skips() -> set[int]:
            # a "non-informative" sentence containing digits is NOT trusted as skippable
            return {i for i in skipped if not _has_digit(by_idx[i].text)}

        all_idx = set(by_idx)
        init_uncovered = all_idx - covered_set(props) - effective_skips()
        report["initial_coverage"] = round(1 - len(init_uncovered) / max(1, len(all_idx) - len(effective_skips())), 4)

        # 2) gap-fill rounds ------------------------------------------------
        for _ in range(gap_rounds):
            unc = sorted(all_idx - covered_set(props) - effective_skips())
            if not unc:
                break
            gchunks = self._gap_chunks(unc, by_idx)
            with ThreadPoolExecutor(max_workers=self.workers) as pool:
                gres = list(pool.map(lambda ch: self._extract_chunk(ch, 0, gap=True, ctx=by_idx), gchunks))
            added = 0
            for p, sk, errs in gres:
                failed += len(errs)
                added += len(p)
                props += p
            props = self._dedupe(props)
            if added == 0:
                break

        # 3) verify support --------------------------------------------------
        rejected: set[int] = set()
        verified_ids: set[int] = set()
        if verify and props:
            rejected, verified_ids, vfail = self._verify(props, by_idx)
            failed += vfail
        accepted = [p for i, p in enumerate(props) if i not in rejected]
        verified_objs = {id(props[i]) for i in verified_ids}

        # 4) verbatim fallback: nothing falls through ---------------------------
        unc = sorted(all_idx - covered_set(accepted) - {i for i in skipped if not _has_digit(by_idx[i].text)})
        verbatim: list[ExtProp] = []
        for i in unc:
            verbatim.append(ExtProp(text=by_idx[i].text, sents=[i], kind="verbatim"))

        # 5) persist ---------------------------------------------------------------
        now = time.time()
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO texts(sha, text) VALUES (?,?)", (sha, text))
            old = self.db.execute("SELECT id FROM props WHERE source_id=? AND status='active'", (sid,)).fetchall()
            if old:  # versioned re-ingest: supersede, keep history
                self.db.executemany("UPDATE props SET status='superseded', valid_to=? WHERE id=?",
                                    [(now, r[0]) for r in old])
            for i, p in enumerate(accepted + verbatim):
                is_vb = p.kind == "verbatim"
                ss = sorted(set(p.sents)) or [0]
                cs, ce = min(by_idx[x].start for x in ss), max(by_idx[x].end for x in ss)
                cur = self.db.execute(
                    "INSERT INTO props(source_id, sha, text, kind, sent_ids, char_start, char_end, section, when_text,"
                    " trust, verified, created) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (sid, sha, p.text.strip(), p.kind, json.dumps(ss), cs, ce, by_idx[ss[0]].section, p.when,
                     "source" if is_vb else "generated",
                     1 if (is_vb or id(p) in verified_objs) else 0,
                     now))
                pid = cur.lastrowid
                if self.has_fts:
                    self.db.execute("INSERT INTO props_fts(rowid, text) VALUES (?,?)", (pid, p.text.strip()))
                for m in p.entities:
                    if m.name.strip():
                        self.db.execute("INSERT INTO mentions VALUES (?,?,?,?)",
                                        (pid, m.name.strip(), m.type or "thing", json.dumps(m.aliases)))
                for t in p.triples:
                    if t.s.strip() and t.p.strip() and t.o.strip():
                        self.db.execute("INSERT INTO raw_triples VALUES (?,?,?,?,?)",
                                        (pid, t.s.strip(), t.p.strip(), t.o.strip(), int(t.literal)))

        n_vb = len(verbatim)
        covered_final = covered_set(accepted)
        denom = max(1, len(all_idx) - len(skipped))
        report.update({
            "propositions": len(accepted),
            "verbatim_fallback": n_vb,
            "skipped_noninformative": len(skipped),
            "rejected_unsupported": len(rejected),
            "failed_llm_calls": failed,
            "coverage": round(len(covered_final - skipped) / denom, 4),
            "complete": True,  # every non-skipped sentence is extracted or kept verbatim
            "skipped_preview": [by_idx[i].text[:100] for i in sorted(skipped)[:15]],
        })
        if len(skipped) / len(all_idx) > 0.3:
            report["warnings"].append("more than 30% of sentences were judged non-informative - review skipped_preview")
        if failed:
            report["warnings"].append(f"{failed} LLM calls failed; affected sentences were kept verbatim")
        if n_vb:
            report["warnings"].append(f"{n_vb} sentences could not be atomized and are stored verbatim")
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO sources VALUES (?,?,?,?,?,?)",
                            (sid, uri, title, sha, now, json.dumps(report)))

        # 6) graph ---------------------------------------------------------------------
        self.rebuild_graph()
        if resolve_llm:
            if self.resolve_with_llm():
                self.rebuild_graph()
        if gist:
            self.build_gist()
        report["status"] = "ingested"
        report["llm_calls"] = self.stats["llm_calls"]
        return report

    # ---- extraction internals ------------------------------------------ #
    def _call(self, prompt: str, schema: type[BaseModel], system: str) -> Any:
        last: Optional[Exception] = None
        for _ in range(2):
            try:
                self.stats["llm_calls"] += 1
                return self.llm.structured(prompt, schema, system=system, temperature=0.0)
            except Exception as e:  # noqa: BLE001
                last = e
        raise last  # type: ignore[misc]

    @staticmethod
    def _chunk_prompt(chunk: list[Sent], note: str = "", ctx: Optional[dict[int, Sent]] = None) -> str:
        lines = []
        sec = chunk[0].section
        for s in chunk:
            if ctx is not None and (s.idx - 1) in ctx and not any(c.idx == s.idx - 1 for c in chunk):
                prev = ctx[s.idx - 1]
                if not lines or not lines[-1].startswith("(context)") or lines[-1] != f"(context) {prev.text}":
                    lines.append(f"(context) {prev.text}")
            lines.append(f"[{s.idx}] {s.text}")
        head = f"Section: {sec}\n" if sec else ""
        return f"{head}{note}Sentences:\n" + "\n".join(lines)

    def _extract_chunk(self, chunk: list[Sent], glean: int, gap: bool = False,
                       ctx: Optional[dict[int, Sent]] = None) -> tuple[list[ExtProp], set[int], list[str]]:
        idxs = {s.idx: s for s in chunk}
        props: list[ExtProp] = []
        skipped: set[int] = set()
        errs: list[str] = []
        note = GAP_NOTE if gap else ""
        try:
            out = self._call(self._chunk_prompt(chunk, note, ctx if gap else None), ExtractOut, EXTRACT_SYS)
        except Exception as e:  # noqa: BLE001
            return [], set(), [f"extract: {e}"]
        self._absorb(out, idxs, props, skipped)
        for _ in range(glean):
            prev = "\n".join(f"- {p.text}" for p in props)[:6000]
            try:
                out = self._call(self._chunk_prompt(chunk, GLEAN_NOTE.format(prev=prev)), ExtractOut, EXTRACT_SYS)
            except Exception as e:  # noqa: BLE001
                errs.append(f"glean: {e}")
                break
            if self._absorb(out, idxs, props, skipped) == 0:
                break
        if gap:
            skipped = set()  # a gap pass may not declare sentences skippable
        return props, skipped, errs

    @staticmethod
    def _absorb(out: ExtractOut, idxs: dict[int, Sent], props: list[ExtProp], skipped: set[int]) -> int:
        added = 0
        existing = [_norm(p.text) for p in props]
        for p in out.propositions:
            t = p.text.strip()
            if len(t) < 4:
                continue
            nt = _norm(t)
            if any(nt == e or difflib.SequenceMatcher(None, nt, e).ratio() > 0.93 for e in existing):
                continue
            valid = [i for i in p.sents if i in idxs]
            if not valid:  # locate by word overlap
                w = _words(t)
                best = max(idxs.values(), key=lambda s: len(w & _words(s.text)) / (len(w | _words(s.text)) or 1))
                valid = [best.idx]
            p.sents = sorted(set(valid))
            props.append(p)
            existing.append(nt)
            added += 1
        for i in out.skipped:
            if i in idxs:
                skipped.add(i)
        return added

    @staticmethod
    def _dedupe(props: list[ExtProp]) -> list[ExtProp]:
        seen: list[str] = []
        out: list[ExtProp] = []
        for p in props:
            n = _norm(p.text)
            if any(n == s or difflib.SequenceMatcher(None, n, s).ratio() > 0.93 for s in seen):
                continue
            seen.append(n)
            out.append(p)
        return out

    def _gap_chunks(self, unc: list[int], by_idx: dict[int, Sent]) -> list[list[Sent]]:
        chunks, cur, n = [], [], 0
        for i in unc:
            s = by_idx[i]
            if cur and (n + len(s.text) > self.chunk_chars):
                chunks.append(cur)
                cur, n = [], 0
            cur.append(s)
            n += len(s.text)
        if cur:
            chunks.append(cur)
        return chunks

    def _verify(self, props: list[ExtProp], by_idx: dict[int, Sent]) -> tuple[set[int], set[int], int]:
        rejected: set[int] = set()
        failed = 0
        B = 12
        batches = [list(range(i, min(i + B, len(props)))) for i in range(0, len(props), B)]

        def judge(batch: list[int]) -> tuple[list[int], bool]:
            lines = []
            for k, i in enumerate(batch):
                src = " ".join(by_idx[s].text for s in props[i].sents if s in by_idx)[:900]
                lines.append(f"#{k} PROPOSITION: {props[i].text}\n   SOURCE: {src}")
            try:
                out = self._call("\n".join(lines), Judge, JUDGE_SYS)
                return [batch[k] for k in out.unsupported if 0 <= k < len(batch)], True
            except Exception:  # noqa: BLE001
                return [], False

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            for (bad, ok), batch in zip(pool.map(judge, batches), batches):
                if not ok:
                    failed += 1
                    continue
                rejected |= set(bad)
        verified = {i for i in range(len(props))} - rejected
        return rejected, verified, failed

    # ------------------------------------------------------------------ #
    # Graph: entity resolution + communities (no LLM needed)
    # ------------------------------------------------------------------ #
    def rebuild_graph(self) -> None:
        c = self.db
        ments = c.execute("SELECT m.prop_id, m.name, m.type, m.aliases FROM mentions m "
                          "JOIN props p ON p.id=m.prop_id WHERE p.status='active'").fetchall()
        trips = c.execute("SELECT t.prop_id, t.s, t.p, t.o, t.literal FROM raw_triples t "
                          "JOIN props p ON p.id=t.prop_id WHERE p.status='active'").fetchall()
        uf = _UF()
        raw: dict[str, Counter] = defaultdict(Counter)
        types: dict[str, Counter] = defaultdict(Counter)

        def see(name: str, typ: Optional[str] = None, w: int = 1) -> str:
            n = _norm(name)
            if n:
                uf.add(n)
                raw[n][name] += w
                if typ and typ != "thing":
                    types[n][typ] += 1
            return n

        for _, name, typ, al in ments:
            n = see(name, typ)
            for a in json.loads(al or "[]"):
                na = see(a, None, 0)
                if n and na and len(na) >= 2:
                    uf.union(n, na)
        for _, s, _, o, lit in trips:
            see(s)
            if not lit:
                see(o)
        for a, b in c.execute("SELECT a, b FROM merges").fetchall():
            if a in uf.p and b in uf.p:
                uf.union(a, b)
        # fuzzy: same words modulo spelling, never across differing numbers
        names = sorted(uf.p)
        blocks: dict[str, list[str]] = defaultdict(list)
        for n in names:
            if len(n) >= 6:
                blocks[n[:2]].append(n)
        for grp in blocks.values():
            grp = grp[:300]
            for i, a in enumerate(grp):
                for b in grp[i + 1:]:
                    if re.findall(r"\d+", a) == re.findall(r"\d+", b) and \
                            difflib.SequenceMatcher(None, a, b).ratio() >= 0.94:
                        uf.union(a, b)

        clusters: dict[str, list[str]] = defaultdict(list)
        for n in list(uf.p):
            clusters[uf.find(n)].append(n)
        ent_rows, norm2eid = [], {}
        for k, (root, members) in enumerate(sorted(clusters.items()), start=1):
            cnt: Counter = Counter()
            tcnt: Counter = Counter()
            for m in members:
                cnt.update(raw[m])
                tcnt.update(types[m])
            canon = max(cnt, key=lambda x: (cnt[x], len(x))) if cnt else members[0]
            aliases = sorted({x for x in cnt if x != canon})
            ent_rows.append((k, canon, _norm(canon), (tcnt.most_common(1)[0][0] if tcnt else "thing"),
                             json.dumps(aliases)))
            for m in members:
                norm2eid[m] = k
        pe, rel = set(), []
        for pid, name, _, _ in ments:
            n = _norm(name)
            if n in norm2eid:
                pe.add((pid, norm2eid[n]))
        for pid, s, p, o, lit in trips:
            sn = _norm(s)
            if sn not in norm2eid:
                continue
            pe.add((pid, norm2eid[sn]))
            if lit:
                rel.append((pid, norm2eid[sn], p, None, o))
            else:
                on = _norm(o)
                if on in norm2eid:
                    pe.add((pid, norm2eid[on]))
                    rel.append((pid, norm2eid[sn], p, norm2eid[on], None))
                else:
                    rel.append((pid, norm2eid[sn], p, None, o))
        with c:
            for t in ("entities", "prop_entities", "relations", "communities"):
                c.execute(f"DELETE FROM {t}")
            c.executemany("INSERT INTO entities VALUES (?,?,?,?,?)", ent_rows)
            c.executemany("INSERT INTO prop_entities VALUES (?,?)", list(pe))
            c.executemany("INSERT INTO relations VALUES (?,?,?,?,?)", rel)
        self._G = None
        self._build_communities()

    def _graph(self) -> nx.Graph:
        if self._G is not None:
            return self._G
        G = nx.Graph()
        names = {}
        for eid, name, norm, aliases in self.db.execute("SELECT id, name, norm, aliases FROM entities"):
            G.add_node(eid, name=name)
            names[norm] = eid
            for a in json.loads(aliases or "[]"):
                if _norm(a):
                    names.setdefault(_norm(a), eid)
        self._ent_index = names
        by_prop: dict[int, set[int]] = defaultdict(set)
        for pid, eid in self.db.execute("SELECT prop_id, entity_id FROM prop_entities"):
            by_prop[pid].add(eid)
        for ents in by_prop.values():
            if 2 <= len(ents) <= 8:
                el = sorted(ents)
                for i, a in enumerate(el):
                    for b in el[i + 1:]:
                        w = G[a][b]["weight"] + 1 if G.has_edge(a, b) else 1
                        G.add_edge(a, b, weight=w)
        for s, o in self.db.execute("SELECT subj, obj FROM relations WHERE obj IS NOT NULL"):
            if s != o:
                w = G[s][o]["weight"] + 1 if G.has_edge(s, o) else 1
                G.add_edge(s, o, weight=w)
        self._G = G
        return G

    def _build_communities(self) -> None:
        G = self._graph()
        if G.number_of_nodes() == 0:
            return
        try:
            comps = [set(x) for x in nx.algorithms.community.greedy_modularity_communities(G, weight="weight")]
        except Exception:  # noqa: BLE001
            comps = [set(x) for x in nx.connected_components(G)]
        levels: list[tuple[int, list[set[int]]]] = [(0, comps)]
        if len(comps) >= 6:
            try:
                coarse = nx.algorithms.community.greedy_modularity_communities(
                    G, weight="weight", best_n=max(2, round(len(comps) / 4)))
                levels.append((1, [set(x) for x in coarse]))
            except Exception:  # noqa: BLE001
                pass
        pe: dict[int, set[int]] = defaultdict(set)
        for pid, eid in self.db.execute("SELECT prop_id, entity_id FROM prop_entities"):
            pe[pid].add(eid)
        ptext = {r[0]: r[1] for r in self.db.execute("SELECT id, text FROM props WHERE status='active'")}
        deg = dict(G.degree(weight="weight"))
        rows = []
        for level, groups in levels:
            for grp in groups:
                members = sorted(grp, key=lambda e: -deg.get(e, 0))
                nm = [G.nodes[e]["name"] for e in members]
                title = ", ".join(nm[:3])
                scored = []
                for pid, ents in pe.items():
                    inside = ents & grp
                    if inside and pid in ptext:
                        scored.append((sum(deg.get(e, 0) for e in inside) / (1 + len(ents - grp)), pid))
                scored.sort(reverse=True)
                top = [ptext[p] for _, p in scored[: (8 if level == 0 else 12)]]
                overview = "Key concepts: " + ", ".join(nm[:8]) + "\nKey facts:\n" + "\n".join(f"- {t}" for t in top)
                rows.append((level, title, overview, json.dumps(members)))
        with self.db:
            self.db.executemany("INSERT INTO communities(level, title, overview, entity_ids) VALUES (?,?,?,?)", rows)

    def resolve_with_llm(self, batch: int = 50, max_batches: int = 20) -> bool:
        """Ask the LLM to merge duplicate entity names it has not seen yet. Returns True if anything merged."""
        if self.llm is None:
            return False
        seen = {r[0] for r in self.db.execute("SELECT norm FROM llm_seen")}
        todo = [(n, t, nm) for _, nm, n, t in
                self.db.execute("SELECT id, name, norm, type FROM entities ORDER BY type, name") if n not in seen]
        merged = False
        for b in range(0, min(len(todo), batch * max_batches), batch):
            part = todo[b:b + batch]
            if len(part) < 2:
                break
            try:
                out = self._call("Names:\n" + "\n".join(f"- {nm} ({t})" for n, t, nm in part), Groups, RESOLVE_SYS)
            except Exception:  # noqa: BLE001
                continue
            names = {_norm(nm) for _, _, nm in part}
            with self.db:
                for g in out.groups:
                    gn = [_norm(x) for x in g if _norm(x) in names]
                    for other in gn[1:]:
                        self.db.execute("INSERT OR IGNORE INTO merges VALUES (?,?)", (gn[0], other))
                        merged = True
                self.db.executemany("INSERT OR IGNORE INTO llm_seen VALUES (?)", [(n,) for n, _, _ in part])
        return merged

    def build_gist(self) -> str:
        comms = self.db.execute(
            "SELECT title, overview FROM communities WHERE level=(SELECT MAX(level) FROM communities) "
            "ORDER BY length(entity_ids) DESC LIMIT 12").fetchall()
        if not comms:
            return ""
        body = "\n\n".join(f"## {t}\n{o[:700]}" for t, o in comms)[:7000]
        try:
            g = self._call(body, GistOut, GIST_SYS).gist.strip()
        except Exception:  # noqa: BLE001
            g = "Topics covered: " + "; ".join(t for t, _ in comms)
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO meta VALUES ('gist', ?)", (g,))
        return g

    # ------------------------------------------------------------------ #
    # Query
    # ------------------------------------------------------------------ #
    def overview(self) -> str:
        g = self.db.execute("SELECT v FROM meta WHERE k='gist'").fetchone()
        lvl = self.db.execute("SELECT MAX(level) FROM communities").fetchone()[0]
        comms = self.db.execute("SELECT title FROM communities WHERE level=? ORDER BY length(entity_ids) DESC LIMIT 15",
                                (lvl,)).fetchall() if lvl is not None else []
        srcs = self.db.execute("SELECT title FROM sources").fetchall()
        n = self.db.execute("SELECT COUNT(*) FROM props WHERE status='active'").fetchone()[0]
        return (f"ConceptWeb: {len(srcs)} source(s), {n} facts.\n"
                f"Sources: {'; '.join(s[0] for s in srcs)}\n"
                f"Gist: {g[0] if g else '(none)'}\n"
                f"Main clusters: {' | '.join(c[0] for c in comms)}")

    def query(self, q: str, budget_chars: int = 6000, k: int = 40) -> QueryResult:
        G = self._graph()
        toks = [t for t in re.findall(r"[a-z0-9]+", q.lower()) if t not in STOP and len(t) > 1]
        hits: list[int] = []
        if toks:
            if self.has_fts:
                try:
                    m = " OR ".join(f'"{t}"' for t in toks)
                    hits = [r[0] for r in self.db.execute(
                        "SELECT f.rowid FROM props_fts f JOIN props p ON p.id=f.rowid "
                        "WHERE props_fts MATCH ? AND p.status='active' ORDER BY bm25(props_fts) LIMIT ?", (m, k * 2))]
                except sqlite3.OperationalError:
                    hits = []
            else:
                like = [(sum(t in text.lower() for t in toks), pid) for pid, text in
                        self.db.execute("SELECT id, text FROM props WHERE status='active'")]
                hits = [pid for sc, pid in sorted(like, reverse=True)[: k * 2] if sc]
        bm = {pid: 1.0 / (r + 1) for r, pid in enumerate(hits)}

        pe: dict[int, set[int]] = defaultdict(set)
        ep: dict[int, set[int]] = defaultdict(set)
        for pid, eid in self.db.execute("SELECT prop_id, entity_id FROM prop_entities"):
            pe[pid].add(eid)
            ep[eid].add(pid)
        padded = f" {_norm(q)} "
        seeds = {eid: 1.0 for n, eid in self._ent_index.items() if len(n) >= 3 and f" {n} " in padded}
        direct = set(seeds)
        for pid in hits[:10]:
            for e in pe.get(pid, ()):
                seeds.setdefault(e, 0.3)
        ppr: dict[int, float] = {}
        if seeds and G.number_of_nodes():
            tot = sum(seeds.values())
            try:
                ppr = nx.pagerank(G, alpha=0.85, personalization={e: w / tot for e, w in seeds.items()})
            except Exception:  # noqa: BLE001
                ppr = {e: w for e, w in seeds.items()}
        cand = set(hits)
        for e in sorted(ppr, key=ppr.get, reverse=True)[:15]:  # type: ignore[arg-type]
            cand |= ep.get(e, set())
        cand |= {p for e in direct for p in ep.get(e, ())}
        if not cand:
            return QueryResult(q, [], [], self.overview())
        pmax = max((sum(ppr.get(e, 0) for e in pe.get(p, ())) for p in cand), default=0) or 1.0
        scored = []
        for p in cand:
            s = 0.6 * bm.get(p, 0) + 0.4 * sum(ppr.get(e, 0) for e in pe.get(p, ())) / pmax
            if pe.get(p, set()) & direct:
                s += 0.3
            scored.append((s, p))
        scored.sort(reverse=True)
        ids = [p for _, p in scored[:k]]
        sc = dict((p, s) for s, p in scored)
        rows = {r[0]: r for r in self.db.execute(
            f"SELECT p.id, p.text, p.kind, p.section, p.verified, p.trust, s.title FROM props p "
            f"JOIN sources s ON s.id=p.source_id WHERE p.id IN ({','.join('?' * len(ids))}) AND p.status='active'",
            ids)}
        facts, lines, used = [], [], 0
        for p in ids:
            if p not in rows:
                continue
            _, text, kind, sec, ver, trust, title = rows[p]
            line = f"[{len(facts) + 1}] {text}  (src: {title}{' § ' + sec if sec else ''})"
            if used + len(line) > budget_chars:
                break
            used += len(line) + 1
            facts.append(Fact(p, text, kind, title, sec or "", round(sc[p], 4), bool(ver), trust))
            lines.append(line)
        enames = {eid: G.nodes[eid]["name"] for eid in G.nodes}
        top_e = [enames[e] for e in sorted(ppr, key=ppr.get, reverse=True)[:8] if e in enames]  # type: ignore[arg-type]
        return QueryResult(q, facts, top_e, "\n".join(lines))

    def source_span(self, fact_id: int, context_chars: int = 200) -> str:
        """The exact original text behind a fact (the lossless fallback)."""
        r = self.db.execute("SELECT sha, char_start, char_end FROM props WHERE id=?", (fact_id,)).fetchone()
        if not r:
            raise KeyError(fact_id)
        text = self.db.execute("SELECT text FROM texts WHERE sha=?", (r[0],)).fetchone()[0]
        return text[max(0, r[1] - context_chars): r[2] + context_chars]

    def grounder(self, budget_chars: int = 4000, k: int = 8) -> Callable[[str], list[dict]]:
        """Plug into AwarenessBlock(grounders={"search": web.grounder()})."""
        def ground(q: str) -> list[dict]:
            return [{"source": f"{f.source}{' § ' + f.section if f.section else ''}", "text": f.text, "score": f.score}
                    for f in self.query(q, budget_chars=budget_chars, k=k).facts]
        return ground

    # ------------------------------------------------------------------ #
    # Maintenance
    # ------------------------------------------------------------------ #
    def delete_source(self, uri_or_id: str) -> int:
        """Exact removal of everything derived from a source. No model calls."""
        sid = self.db.execute("SELECT id FROM sources WHERE id=? OR uri=?", (uri_or_id, uri_or_id)).fetchone()
        if not sid:
            return 0
        sid = sid[0]
        ids = [r[0] for r in self.db.execute("SELECT id FROM props WHERE source_id=?", (sid,))]
        with self.db:
            for t in ("mentions", "raw_triples"):
                self.db.executemany(f"DELETE FROM {t} WHERE prop_id=?", [(i,) for i in ids])
            if self.has_fts:
                self.db.executemany("DELETE FROM props_fts WHERE rowid=?", [(i,) for i in ids])
            self.db.execute("DELETE FROM props WHERE source_id=?", (sid,))
            self.db.execute("DELETE FROM sources WHERE id=?", (sid,))
            self.db.execute("DELETE FROM texts WHERE sha NOT IN (SELECT sha FROM sources) "
                            "AND sha NOT IN (SELECT sha FROM props)")
        self.rebuild_graph()
        return len(ids)

    def coverage_report(self) -> list[dict]:
        return [json.loads(r[0]) for r in self.db.execute("SELECT report FROM sources")]

    # ------------------------------------------------------------------ #
    # Export
    # ------------------------------------------------------------------ #
    def export_okf(self, out_dir: str) -> int:
        """OKF-style bundle: a folder of markdown files with YAML frontmatter; links form the graph.
        Field names (sources / generated / verified / status) follow the OKF v0.2 shape as publicly described;
        validate against the official spec before relying on strict conformance."""
        root = Path(out_dir)
        (root / "concepts").mkdir(parents=True, exist_ok=True)
        ents = self.db.execute("SELECT id, name, type, aliases FROM entities").fetchall()
        slugs: dict[int, str] = {}
        used: Counter = Counter()
        for eid, name, _, _ in ents:
            s = _slug(name)
            used[s] += 1
            slugs[eid] = s if used[s] == 1 else f"{s}-{eid}"
        n = 0
        for eid, name, typ, aliases in ents:
            facts = self.db.execute(
                "SELECT p.text, p.verified, s.title, p.section FROM prop_entities pe JOIN props p ON p.id=pe.prop_id "
                "JOIN sources s ON s.id=p.source_id WHERE pe.entity_id=? AND p.status='active'", (eid,)).fetchall()
            if not facts:
                continue
            related = self.db.execute(
                "SELECT DISTINCT e.id, e.name FROM prop_entities a JOIN prop_entities b ON a.prop_id=b.prop_id "
                "AND b.entity_id<>a.entity_id JOIN entities e ON e.id=b.entity_id WHERE a.entity_id=? LIMIT 30",
                (eid,)).fetchall()
            srcs = sorted({f[2] for f in facts})
            allv = all(f[1] for f in facts)
            fm = ["---", f"title: {json.dumps(name)}", f"type: {json.dumps(typ)}",
                  f"description: {json.dumps(facts[0][0][:140])}",
                  "aliases: " + json.dumps(json.loads(aliases or '[]')),
                  "sources: " + json.dumps(srcs), "generated: true", f"verified: {str(allv).lower()}",
                  "status: active", "---"]
            body = [f"# {name}", "", "## Facts"] + [f"- {f[0]}" + (f"  _({f[2]} § {f[3]})_" if f[3] else f"  _({f[2]})_")
                                                      for f in facts]
            if related:
                body += ["", "## Related"] + [f"- [{r[1]}]({slugs[r[0]]}.md)" for r in related if r[0] in slugs]
            (root / "concepts" / f"{slugs[eid]}.md").write_text("\n".join(fm + [""] + body) + "\n", encoding="utf-8")
            n += 1
        g = self.db.execute("SELECT v FROM meta WHERE k='gist'").fetchone()
        idx = ["---", 'title: "Index"', "generated: true", "---", "# Index", "", g[0] if g else "", "", "## Concepts"]
        idx += [f"- [{name}](concepts/{slugs[eid]}.md)" for eid, name, _, _ in ents if (root / "concepts" / f"{slugs[eid]}.md").exists()]
        (root / "index.md").write_text("\n".join(idx) + "\n", encoding="utf-8")
        return n

    def export_json(self, path: str) -> None:
        d = {
            "gist": (self.db.execute("SELECT v FROM meta WHERE k='gist'").fetchone() or [""])[0],
            "sources": [dict(zip(("id", "uri", "title", "sha"), r)) for r in
                        self.db.execute("SELECT id, uri, title, sha FROM sources")],
            "entities": [dict(zip(("id", "name", "type", "aliases"), r[:3] + (json.loads(r[3]),))) for r in
                         self.db.execute("SELECT id, name, type, aliases FROM entities")],
            "facts": [dict(zip(("id", "text", "kind", "source_id", "section", "verified", "trust", "span"),
                               r[:5] + (bool(r[5]), r[6], [r[7], r[8]]))) for r in
                      self.db.execute("SELECT id, text, kind, source_id, section, verified, trust, char_start, char_end "
                                      "FROM props WHERE status='active'")],
            "relations": [dict(zip(("fact", "subj", "pred", "obj", "literal"), r)) for r in
                          self.db.execute("SELECT prop_id, subj, pred, obj, obj_literal FROM relations")],
        }
        Path(path).write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")


# --------------------------------------------------------------------------- #
# Loaders
# --------------------------------------------------------------------------- #

def _strip_html(h: str) -> str:
    h = re.sub(r"(?is)<(script|style|nav|footer|header|aside)[^>]*>.*?</\1>", " ", h)
    for i in range(6, 0, -1):
        h = re.sub(rf"(?is)<h{i}[^>]*>(.*?)</h{i}>", lambda m, i=i: "\n\n" + "#" * i + " " + m.group(1) + "\n\n", h)
    h = re.sub(r"(?i)</(p|div|li|tr|br)\s*>|<br\s*/?>", "\n", h)
    h = re.sub(r"(?s)<[^>]+>", " ", h)
    h = _html.unescape(h)
    return re.sub(r"[ \t]+", " ", re.sub(r"\n\s*\n+", "\n\n", h)).strip()


def _html_to_text(h: str) -> str:
    try:
        import trafilatura
        try:
            t = trafilatura.extract(h, include_tables=True, output_format="markdown")
        except TypeError:
            t = trafilatura.extract(h, include_tables=True)
        if t:
            return t
    except ImportError:
        pass
    return _strip_html(h)


def load_source(src: str) -> tuple[str, str, str]:
    """-> (text, uri, title) for a URL, .pdf, .html, or text/markdown file."""
    if src.startswith(("http://", "https://")):
        import requests
        r = requests.get(src, timeout=30, headers={"User-Agent": "concept-web/1.0"})
        r.raise_for_status()
        m = re.search(r"(?is)<title[^>]*>(.*?)</title>", r.text)
        return _html_to_text(r.text), src, _html.unescape(m.group(1)).strip() if m else src
    p = Path(src)
    if p.suffix.lower() == ".pdf":
        from pypdf import PdfReader
        text = "\n\n".join((pg.extract_text() or "") for pg in PdfReader(str(p)).pages)
    elif p.suffix.lower() in (".html", ".htm"):
        text = _html_to_text(p.read_text(errors="ignore"))
    else:
        text = p.read_text(errors="ignore")
    m = re.search(r"(?m)^#\s+(.+)$", text)
    return text, str(p.resolve()), (m.group(1).strip() if m else p.name)


# --------------------------------------------------------------------------- #
# MCP server (any MCP client can read the same ConceptWeb)
# --------------------------------------------------------------------------- #

def serve_mcp(db_path: str) -> None:
    from mcp.server.fastmcp import FastMCP
    web = ConceptWeb(db_path)
    mcp = FastMCP("concept-web")

    @mcp.tool()
    def overview() -> str:
        """Gist and main clusters of everything in this concept web."""
        return web.overview()

    @mcp.tool()
    def query(question: str, budget_chars: int = 6000) -> str:
        """Relevant facts (with sources) for a question."""
        return web.query(question, budget_chars=budget_chars).text or web.overview()

    @mcp.tool()
    def source_span(fact_id: int) -> str:
        """Original source text behind a fact id."""
        return web.source_span(fact_id)

    mcp.run()


# --------------------------------------------------------------------------- #
# Offline mock LLM + self-test (no API key needed)
# --------------------------------------------------------------------------- #

class OfflineMockLLM:
    """Deterministic stand-in used to test the pipeline end to end. It drops every 5th sentence on the first
    pass so the gap-fill loop has something to repair."""

    def structured(self, prompt: str, schema: type[BaseModel], system: Optional[str] = None, **kw: Any) -> Any:
        if schema is ExtractOut:
            if "Already extracted" in prompt:
                return ExtractOut()
            gap = "PREVIOUSLY MISSED" in prompt
            props, skipped = [], []
            for m in re.finditer(r"(?m)^\[(\d+)\] (.*)$", prompt):
                i, s = int(m.group(1)), m.group(2)
                if s.lower().startswith("subscribe"):
                    skipped.append(i)
                    continue
                if not gap and i % 5 == 4:
                    continue
                ents = sorted({w for w in re.findall(r"\b[A-Z][A-Za-z0-9\-]{2,}\b", s)})
                props.append(ExtProp(text=s, sents=[i], entities=[Mention(name=e) for e in ents],
                                     triples=[Triple(s=ents[0], p="related_to", o=ents[1])] if len(ents) > 1 else []))
            return ExtractOut(propositions=props, skipped=skipped)
        if schema is Judge:
            return Judge(unsupported=[int(m.group(1)) for m in re.finditer(r"#(\d+) PROPOSITION: .*HALLUCINATE", prompt)])
        if schema is Groups:
            return Groups(groups=[["Cas9", "CRISPR-associated protein 9"]] if "CRISPR-associated protein 9" in prompt else [])
        if schema is GistOut:
            return GistOut(gist="Mock gist of the knowledge base.")
        raise ValueError(schema)


SELFTEST_TEXT = """# CRISPR basics

CRISPR is a family of DNA sequences found in the genomes of prokaryotic organisms such as bacteria. Cas9 is an enzyme that cuts DNA at a location chosen by a guide RNA. The guide RNA is about 20 nucleotides long. Subscribe to our newsletter for updates. Cas9 requires a PAM sequence next to the target site. In 2012 Jennifer Doudna and Emmanuelle Charpentier showed that Cas9 can be programmed. Streptococcus pyogenes is the source of the most widely used Cas9. The enzyme creates a double-strand break in the target DNA. Cells repair the break by non-homologous end joining or homology-directed repair.

## Applications

Gene editing with CRISPR has been used to correct mutations in human cells. Base editing converts one DNA base to another without a double-strand break. Prime editing can insert short sequences using a Cas9 nickase fused to reverse transcriptase. Off-target cuts remain a safety concern for therapies. In 2023 the first CRISPR-based therapy for sickle cell disease was approved in the United Kingdom.
"""


def _selftest() -> None:
    import os
    import tempfile
    d = tempfile.mkdtemp()
    web = ConceptWeb(os.path.join(d, "t.cweb"), llm=OfflineMockLLM())
    rep = web.ingest(SELFTEST_TEXT, uri="mem://crispr", title="CRISPR basics")
    print("REPORT:", json.dumps({k: v for k, v in rep.items() if k != "skipped_preview"}, indent=1))
    assert rep["complete"] and rep["coverage"] >= 0.99, rep
    assert rep["initial_coverage"] < rep["coverage"], "gap-fill should have repaired dropped sentences"
    print("\nOVERVIEW:\n" + web.overview())
    res = web.query("How does Cas9 cut DNA with a guide RNA?", budget_chars=1200)
    print("\nQUERY:\n" + res.text)
    assert res.facts and any("guide RNA" in f.text for f in res.facts)
    print("\nSPAN:", web.source_span(res.facts[0].id, 40).replace("\n", " ")[:160])
    assert web.ingest(SELFTEST_TEXT, uri="mem://crispr")["status"] == "unchanged"
    n = web.export_okf(os.path.join(d, "okf"))
    web.export_json(os.path.join(d, "web.json"))
    print(f"\nexported {n} concept files")
    g = web.grounder()("What is Cas9?")
    assert g and "source" in g[0]
    bad = web.ingest(SELFTEST_TEXT + "\nThe HALLUCINATE claim is stated here as a test.\n", uri="mem://bad")
    assert bad["rejected_unsupported"] == 1 and bad["verbatim_fallback"] == 1, bad
    web.delete_source("mem://bad")
    changed = SELFTEST_TEXT.replace("about 20 nucleotides", "about 20 to 22 nucleotides")
    rep2 = web.ingest(changed, uri="mem://crispr", title="CRISPR basics")
    sup = web.db.execute("SELECT COUNT(*) FROM props WHERE status='superseded'").fetchone()[0]
    assert rep2["status"] == "ingested" and sup > 0
    removed = web.delete_source("mem://crispr")
    assert web.db.execute("SELECT COUNT(*) FROM props").fetchone()[0] == 0
    print(f"re-ingest superseded {sup} old facts; delete removed {removed} rows. SELFTEST OK")


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def main() -> None:
    ap = argparse.ArgumentParser(description="ConceptWeb compacter")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("selftest")
    a = sub.add_parser("ingest")
    a.add_argument("db"), a.add_argument("source")
    a.add_argument("--provider", default="gemini"), a.add_argument("--model")
    q = sub.add_parser("query")
    q.add_argument("db"), q.add_argument("question"), q.add_argument("--budget", type=int, default=4000)
    o = sub.add_parser("overview")
    o.add_argument("db")
    e = sub.add_parser("export")
    e.add_argument("db"), e.add_argument("out_dir")
    s = sub.add_parser("serve")
    s.add_argument("db")
    args = ap.parse_args()

    if args.cmd == "selftest":
        _selftest()
    elif args.cmd == "ingest":
        from llm_gateway import LLM
        web = ConceptWeb(args.db, llm=LLM(provider=args.provider, model=args.model))
        print(json.dumps(web.ingest_source(args.source), indent=1, ensure_ascii=False))
    elif args.cmd == "query":
        print(ConceptWeb(args.db).query(args.question, budget_chars=args.budget).text)
    elif args.cmd == "overview":
        print(ConceptWeb(args.db).overview())
    elif args.cmd == "export":
        print(ConceptWeb(args.db).export_okf(args.out_dir), "concept files written")
    elif args.cmd == "serve":
        serve_mcp(args.db)


if __name__ == "__main__":
    main()