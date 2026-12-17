"""
awareness_block.py - one block that wraps the whole awareness module.

    input  ->  [ route -> probe -> decide -> ground -> answer -> verify ]  ->  output

The AI (or any caller) sends ONE input to the block and gets ONE structured output back.
Everything else - deciding whether memory can be trusted, calling search / file / schema
tools, composing the answer from evidence, checking it against the model's own draft,
asking the user, abstaining with a typed reason, recording feedback - happens inside.

Minimal use:

    block = AwarenessBlock(
        llm=my_llm,                                  # object with .generate(prompt, temperature=, n=)
        profile=ModelProfile("my-model", cutoff="2025-06-30"),
        grounders={
            "search":      lambda q: [{"source": "https://...", "text": "..."}],
            "read_files":  lambda q: [...],
            "load_schema": lambda q: [...],
        },
    )
    out = block.handle({"concept": "latest stable version of FastAPI", "stakes": "low"})
    # out["status"], out["answer"], out["evidence"], out["trace"], ...

Status values in the output:
    ANSWERED              answer from memory the module trusts, or from evidence
    ANSWERED_UNVERIFIED   best answer is from memory only; grounding was tried and did not settle it
    NEEDS_USER            the user must supply something (see `ask_user`)
    ABSTAINED             nothing could be established; `missing` and `checked` say why
    ERROR                 only returned by handle(); the exception text is in `error`
"""
from __future__ import annotations

import re
import traceback
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Sequence, Union

from awareness import (
    CAP_LOAD_SCHEMA, CAP_READ_FILES, CAP_SEARCH, Action, AwarenessModule, AwarenessRequest,
    AwarenessVerdict, ContextHit, KnowledgeRouter, KnowledgeType, LLM, ModelProfile,
    ParametricProbe, Stakes, Verdict, abstention_allowed, _normalize,
)


# --------------------------------------------------------------------------- #
# Input / output
# --------------------------------------------------------------------------- #

@dataclass
class Evidence:
    source: str
    text: str
    origin: str                       # which capability produced it: search / read_files / load_schema / context
    score: Optional[float] = None


@dataclass
class BlockInput:
    concept: str                                  # what to resolve (a phrase or a question)
    question: Optional[str] = None                # specific factual question, if you have one
    topic: Optional[str] = None                   # coarse topic key (feeds the per-model profile prior)
    stakes: Stakes = Stakes.LOW
    cheaply_verifiable: bool = False
    popularity: Optional[float] = None            # 0..1 if you can estimate it
    user_available: bool = True                   # can the block hand a question back to a human?
    force_type: Optional[KnowledgeType] = None    # manual router override

    @staticmethod
    def coerce(x: Union[str, dict, "BlockInput"]) -> "BlockInput":
        if isinstance(x, BlockInput):
            return x
        if isinstance(x, str):
            return BlockInput(concept=x)
        if not isinstance(x, dict) or not str(x.get("concept", "")).strip():
            raise ValueError("input must be a string or a dict with a non-empty 'concept'")
        d = dict(x)
        if isinstance(d.get("stakes"), str):
            d["stakes"] = Stakes(d["stakes"].lower())
        if isinstance(d.get("force_type"), str):
            d["force_type"] = KnowledgeType(d["force_type"].upper())
        allowed = {f for f in BlockInput.__dataclass_fields__}
        return BlockInput(**{k: v for k, v in d.items() if k in allowed})


@dataclass
class BlockOutput:
    status: str
    concept: str
    answer: Optional[str] = None
    grounded: bool = False             # answer rests on retrieved / inspected evidence
    verified: bool = False             # evidence answer agrees with the model's own draft (or no draft existed)
    conflict: bool = False             # evidence contradicted a draft from memory
    draft_from_memory: Optional[str] = None
    evidence: list[dict] = field(default_factory=list)
    citations: list[int] = field(default_factory=list)
    verdict: dict = field(default_factory=dict)       # the awareness verdict, serialized
    ask_user: Optional[str] = None
    missing: Optional[str] = None
    checked: list[str] = field(default_factory=list)  # grounding capabilities that were tried
    errors: list[str] = field(default_factory=list)
    trace: list[dict] = field(default_factory=list)
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return {k: getattr(self, k) for k in self.__dataclass_fields__}


Grounder = Callable[[str], Sequence[Any]]


# --------------------------------------------------------------------------- #
# The block
# --------------------------------------------------------------------------- #

class AwarenessBlock:
    # Which grounders may be tried, in order, per knowledge type. Local/private questions are never
    # sent to web search, and live questions are never answered from local files.
    GROUND_ORDER = {
        KnowledgeType.K1_UNIVERSAL: [CAP_SEARCH, CAP_READ_FILES],
        KnowledgeType.K2_MODEL_DEPENDENT: [CAP_SEARCH, CAP_READ_FILES],
        KnowledgeType.K3_LIVE: [CAP_SEARCH],
        KnowledgeType.K4_LOCAL: [CAP_READ_FILES],
        KnowledgeType.K5_SCHEMA: [CAP_LOAD_SCHEMA, CAP_SEARCH],
    }

    def __init__(self, llm: LLM, profile: ModelProfile, *,
                 grounders: Optional[dict[str, Grounder]] = None,
                 router: Optional[KnowledgeRouter] = None,
                 probe: Optional[ParametricProbe] = None,
                 context_lookup: Optional[Callable[[str], Optional[ContextHit]]] = None,
                 on_resolved: Optional[Callable[[BlockOutput], None]] = None,
                 agree: Optional[Callable[[str, str], bool]] = None,
                 max_evidence: int = 6, max_evidence_chars: int = 1200):
        self.llm = llm
        self.module = AwarenessModule(llm, profile, router=router, probe=probe)
        self.grounders = dict(grounders or {})
        self.context_lookup = context_lookup
        self.on_resolved = on_resolved
        self.agree = agree or _default_agree
        self.max_evidence = max_evidence
        self.max_chars = max_evidence_chars

    # ---- public API --------------------------------------------------------- #
    def handle(self, payload: Union[str, dict, BlockInput]) -> dict:
        """Safe entry point for an AI / HTTP layer: never raises, always returns a dict."""
        try:
            return self.run(payload).to_dict()
        except Exception as e:  # noqa: BLE001
            concept = payload if isinstance(payload, str) else (payload or {}).get("concept", "") \
                if isinstance(payload, dict) else getattr(payload, "concept", "")
            return BlockOutput(status="ERROR", concept=str(concept), error=f"{type(e).__name__}: {e}",
                               trace=[{"step": "exception", "detail": traceback.format_exc(limit=3)}]).to_dict()

    def run(self, payload: Union[str, dict, BlockInput]) -> BlockOutput:
        inp = BlockInput.coerce(payload)
        trace: list[dict] = []
        hit_box: dict[str, ContextHit] = {}

        def lookup(q: str) -> Optional[ContextHit]:
            if not self.context_lookup:
                return None
            h = self.context_lookup(q)
            if h:
                hit_box["hit"] = h
            return h

        caps = {c for c in self.grounders if c in (CAP_SEARCH, CAP_READ_FILES, CAP_LOAD_SCHEMA)}
        req = AwarenessRequest(
            concept=inp.concept, claim_question=inp.question, topic=inp.topic, stakes=inp.stakes,
            cheaply_verifiable=inp.cheaply_verifiable, capabilities=caps,
            user_available=inp.user_available, popularity=inp.popularity,
            context_lookup=lookup if self.context_lookup else None, force_type=inp.force_type)

        v = self.module.assess(req)
        trace.append({"step": "assess", "type": v.knowledge_type.value, "verdict": v.verdict.value,
                      "action": v.action.value, "score": v.score, "reason": v.reason.value, "flags": v.flags})
        question = inp.question or inp.concept
        out = self._dispatch(inp, v, question, hit_box.get("hit"), trace)
        out.verdict = v.to_dict()
        out.trace = trace
        if out.status in ("ANSWERED", "ANSWERED_UNVERIFIED") and self.on_resolved:
            self.on_resolved(out)
        return out

    def feedback(self, concept: str, was_correct: bool, topic: Optional[str] = None) -> None:
        """Tell the block whether its memory-based draft turned out right (updates the model profile)."""
        self.module.record_outcome(concept, was_correct, topic)

    def recalibrate(self, **kw):
        return self.module.recalibrate(**kw)

    def save_profile(self, path: str) -> None:
        self.module.profile.save(path)

    # ---- dispatch ------------------------------------------------------------ #
    def _dispatch(self, inp: BlockInput, v: AwarenessVerdict, question: str,
                  hit: Optional[ContextHit], trace: list[dict]) -> BlockOutput:
        act = v.action

        if v.verdict == Verdict.KNOWN_FROM_CONTEXT and hit:
            ev = [Evidence(hit.source, hit.snippet, "context")]
            ans = self._compose(question, inp.concept, ev, trace)
            return self._out("ANSWERED", inp, answer=ans or hit.snippet, grounded=True, verified=True,
                             evidence=ev, citations=[1] if ans else [])

        if act in (Action.ANSWER, Action.ANSWER_THEN_VERIFY):
            return self._answer_from_memory(inp, v, question, trace,
                                            verify=(act == Action.ANSWER_THEN_VERIFY))

        if act in (Action.RETRIEVE, Action.TOOL_INSPECT, Action.LOAD_SCHEMA):
            return self._ground(inp, v, question, trace)

        if act == Action.ASK_USER:
            return self._out("NEEDS_USER", inp, draft=v.draft_answer, missing=v.missing,
                             ask_user=self._ask_text(inp, v), checked=[])

        # Action.ABSTAIN
        return self._out("ABSTAINED", inp, draft=v.draft_answer, missing=v.missing, checked=[])

    # ---- memory answers ------------------------------------------------------ #
    def _answer_from_memory(self, inp, v, question, trace, verify: bool) -> BlockOutput:
        draft = v.draft_answer
        ans = self._memory_answer(question, draft)
        trace.append({"step": "memory_answer", "draft": draft})
        if not verify:
            return self._out("ANSWERED", inp, answer=ans, draft=draft)

        order = self._order(v.knowledge_type)
        if not order:
            return self._out("ANSWERED_UNVERIFIED", inp, answer=ans, draft=draft)

        ev, checked, errors = self._collect(question, order, trace)
        evidence_answer = self._compose(question, inp.concept, ev, trace) if ev else None
        if not evidence_answer:
            return self._out("ANSWERED_UNVERIFIED", inp, answer=ans, draft=draft, evidence=ev,
                             checked=checked, errors=errors)
        agrees = self.agree(draft or ans, evidence_answer)
        trace.append({"step": "verify", "agrees": agrees})
        if agrees:
            return self._out("ANSWERED", inp, answer=ans, draft=draft, grounded=True, verified=True,
                             evidence=ev, checked=checked, errors=errors,
                             citations=_citations(evidence_answer))
        return self._out("ANSWERED", inp, answer=evidence_answer, draft=draft, grounded=True,
                         conflict=True, evidence=ev, checked=checked, errors=errors,
                         citations=_citations(evidence_answer))

    # ---- grounding ----------------------------------------------------------- #
    def _ground(self, inp, v, question, trace) -> BlockOutput:
        order = self._order(v.knowledge_type, prefer=_preferred_cap(v.action))
        draft = v.draft_answer if v.keep_draft_for_conflict_check else None
        ev, checked, errors = self._collect(question, order, trace, stop_when_sufficient=(question, inp.concept))
        answer = self._compose(question, inp.concept, ev, trace) if ev else None

        if answer:
            agrees = self.agree(draft, answer) if draft else True
            return self._out("ANSWERED", inp, answer=answer, draft=draft, grounded=True,
                             verified=agrees, conflict=bool(draft) and not agrees,
                             evidence=ev, checked=checked, errors=errors, citations=_citations(answer))

        # Grounding was tried and did not settle it. Abstention is only legal after every allowed
        # grounding capability was tried (checked below); otherwise something is wrong in the block.
        ok, untried = abstention_allowed(set(order), set(checked))
        trace.append({"step": "abstention_guard", "allowed": ok, "untried": sorted(untried)})

        if draft:
            return self._out("ANSWERED_UNVERIFIED", inp, answer=self._memory_answer(question, draft),
                             draft=draft, evidence=ev, checked=checked, errors=errors,
                             missing="evidence did not confirm the memory-based answer")
        missing = "no evidence found for this concept in: " + (", ".join(checked) or "no tool")
        if inp.user_available:
            return self._out("NEEDS_USER", inp, missing=missing, checked=checked, errors=errors, evidence=ev,
                             ask_user=f"I could not establish '{inp.concept}' from {', '.join(checked) or 'available tools'}. "
                                      f"Can you provide the source, file, or detail that answers: {question}")
        return self._out("ABSTAINED", inp, missing=missing, checked=checked, errors=errors, evidence=ev)

    def _order(self, ktype: KnowledgeType, prefer: Optional[str] = None) -> list[str]:
        allowed = [c for c in self.GROUND_ORDER.get(ktype, [CAP_SEARCH]) if c in self.grounders]
        if prefer in allowed:
            allowed.remove(prefer)
            allowed.insert(0, prefer)
        return allowed

    def _collect(self, question: str, order: list[str], trace: list[dict],
                 stop_when_sufficient: Optional[tuple[str, str]] = None):
        evidence: list[Evidence] = []
        checked: list[str] = []
        errors: list[str] = []
        for cap in order:
            checked.append(cap)
            try:
                raw = self.grounders[cap](question) or []
                items = [_as_evidence(x, cap, i) for i, x in enumerate(list(raw)[: self.max_evidence], 1)]
                items = [e for e in items if e.text.strip()]
                for e in items:
                    e.text = e.text[: self.max_chars]
                trace.append({"step": "ground", "capability": cap, "n_evidence": len(items)})
                evidence.extend(items)
            except Exception as ex:  # noqa: BLE001
                errors.append(f"{cap}: {type(ex).__name__}: {ex}")
                trace.append({"step": "ground_error", "capability": cap, "error": str(ex)})
                continue
            if stop_when_sufficient and evidence:
                q, c = stop_when_sufficient
                if self._compose(q, c, evidence, [], quiet=True):
                    break
        return evidence[: self.max_evidence * 2], checked, errors

    # ---- LLM helpers ---------------------------------------------------------- #
    def _llm(self, prompt: str) -> str:
        out = self.llm.generate(prompt, temperature=0.0, n=1)
        return (out[0].text if out else "").strip()

    def _compose(self, question: str, concept: str, ev: Sequence[Evidence], trace: list[dict],
                 quiet: bool = False) -> Optional[str]:
        if not ev:
            return None
        body = "\n".join(f"[{i}] ({e.source}) {e.text}" for i, e in enumerate(ev, 1))
        text = self._llm(
            "Answer the question using ONLY the evidence below. Cite evidence ids like [1]. "
            "If the evidence does not contain the answer, reply exactly INSUFFICIENT.\n"
            f"Question: {question}\nTopic: {concept}\nEvidence:\n{body}\nAnswer:")
        ok = bool(text) and not text.upper().startswith("INSUFFICIENT")
        if not quiet:
            trace.append({"step": "compose", "sufficient": ok})
        return text if ok else None

    def _memory_answer(self, question: str, draft: Optional[str]) -> str:
        if not draft:
            return self._llm(f"Answer concisely from your own knowledge.\nQuestion: {question}\nAnswer:")
        text = self._llm("Answer concisely and accurately from your own knowledge. Stay consistent with the "
                         f"key fact.\nQuestion: {question}\nKey fact: {draft}\nAnswer:")
        return text or draft

    def _ask_text(self, inp: BlockInput, v: AwarenessVerdict) -> str:
        return (f"I can't reliably answer '{inp.concept}' myself ({v.missing}). "
                f"Can you provide the information or access needed?")

    def _out(self, status: str, inp: BlockInput, *, answer=None, grounded=False, verified=False, conflict=False,
             draft=None, evidence: Sequence[Evidence] = (), citations=(), ask_user=None, missing=None,
             checked=(), errors=()) -> BlockOutput:
        return BlockOutput(
            status=status, concept=inp.concept, answer=answer, grounded=grounded, verified=verified,
            conflict=conflict, draft_from_memory=draft, ask_user=ask_user, missing=missing,
            evidence=[e.__dict__ for e in evidence], citations=list(citations),
            checked=list(checked), errors=list(errors))


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #

def _preferred_cap(action: Action) -> Optional[str]:
    return {Action.RETRIEVE: CAP_SEARCH, Action.TOOL_INSPECT: CAP_READ_FILES,
            Action.LOAD_SCHEMA: CAP_LOAD_SCHEMA}.get(action)


def _as_evidence(item: Any, origin: str, i: int) -> Evidence:
    if isinstance(item, Evidence):
        return item
    if isinstance(item, str):
        return Evidence(source=f"{origin}:{i}", text=item, origin=origin)
    if isinstance(item, dict):
        return Evidence(source=str(item.get("source") or item.get("url") or item.get("path") or f"{origin}:{i}"),
                        text=str(item.get("text") or item.get("content") or item.get("snippet") or ""),
                        origin=origin, score=item.get("score"))
    return Evidence(source=f"{origin}:{i}", text=str(item), origin=origin)


def _citations(text: str) -> list[int]:
    return sorted({int(n) for n in re.findall(r"\[(\d+)\]", text or "")})


def _default_agree(a: Optional[str], b: Optional[str]) -> bool:
    """Does the evidence-based answer `b` contain the memory-based key fact `a`?
    Cheap lexical check. Replace with an LLM / NLI judge via AwarenessBlock(agree=...) for free text."""
    if not a or not b:
        return False
    na, nb = _normalize(a), _normalize(b)
    if not na:
        return False
    if na in nb:
        return True
    ta = set(na.split())
    return len(ta & set(nb.split())) / len(ta) >= 0.8