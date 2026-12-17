"""
awareness.py - Awareness module for a modular reasoning / research agent.

Job: for one concept (a unit from the DFS), decide how far the model's own
memory can be trusted, and what the decider must do next. It never answers the
question itself.

Pipeline (see the design spec):
  Stage 0  context check        - is the answer already in the concept web / sources?
  Stage 1  knowledge router     - deterministic rules: K1..K5. K3/K4/K5 skip introspection.
  Stage 2  parametric probe     - K1/K2 only: consistency, token confidence,
                                  verbalized confidence, per-model profile prior, popularity.
  Stage 3  decision             - calibrated score vs per-model thresholds, adjusted by stakes.
  Stage 4  feedback             - outcomes update the model profile and the calibration log.

Only the standard library is used. Plug in your model through the `LLM` protocol.
"""
from __future__ import annotations

import json
import math
import random
import re
from dataclasses import dataclass, field, asdict
from datetime import date
from enum import Enum
from typing import Callable, Optional, Protocol, Sequence


# --------------------------------------------------------------------------- #
# Types
# --------------------------------------------------------------------------- #

class KnowledgeType(str, Enum):
    K1_UNIVERSAL = "K1"      # stable, heavily documented
    K2_MODEL_DEPENDENT = "K2"  # long tail, niche, model-specific coverage
    K3_LIVE = "K3"           # live / post-cutoff / time-varying
    K4_LOCAL = "K4"          # user's repo, files, private data
    K5_SCHEMA = "K5"         # tool / API / schema contract


class Verdict(str, Enum):
    KNOWN = "KNOWN"
    KNOWN_FROM_CONTEXT = "KNOWN_FROM_CONTEXT"
    PARTIAL = "PARTIAL"
    UNKNOWN = "UNKNOWN"          # model memory not reliable, grounding is possible
    UNKNOWABLE = "UNKNOWABLE"    # cannot be in the weights by nature (K3/K4/K5)


class Action(str, Enum):
    ANSWER = "ANSWER"
    ANSWER_THEN_VERIFY = "ANSWER_THEN_VERIFY"
    RETRIEVE = "RETRIEVE"
    TOOL_INSPECT = "TOOL_INSPECT"
    LOAD_SCHEMA = "LOAD_SCHEMA"
    ASK_USER = "ASK_USER"
    ABSTAIN = "ABSTAIN"


class Reason(str, Enum):
    NONE = "NONE"
    IN_CONTEXT = "IN_CONTEXT"
    TIME_SENSITIVE = "TIME_SENSITIVE"
    POST_CUTOFF = "POST_CUTOFF"
    LOCAL_STATE = "LOCAL_STATE"
    SCHEMA_UNKNOWN = "SCHEMA_UNKNOWN"
    LONG_TAIL = "LONG_TAIL"
    LOW_CONSISTENCY = "LOW_CONSISTENCY"
    FAMILIARITY_MISMATCH = "FAMILIARITY_MISMATCH"
    MODEL_ABSTAINED = "MODEL_ABSTAINED"
    UNCALIBRATED_PROFILE = "UNCALIBRATED_PROFILE"
    NO_GROUNDING_AVAILABLE = "NO_GROUNDING_AVAILABLE"


class Stakes(str, Enum):
    LOW = "low"
    HIGH = "high"


# Capability names the decider / capability notepad should use.
CAP_SEARCH = "search"
CAP_READ_FILES = "read_files"
CAP_LOAD_SCHEMA = "load_schema"
GROUNDING_CAPS = {CAP_SEARCH, CAP_READ_FILES, CAP_LOAD_SCHEMA}


@dataclass
class Completion:
    text: str
    # Per-token log-probabilities of the generated text, if the API exposes them.
    token_logprobs: Optional[list[float]] = None


class LLM(Protocol):
    def generate(self, prompt: str, *, temperature: float = 0.0, n: int = 1) -> list[Completion]:
        """Return n completions. temperature=0 means greedy."""
        ...


@dataclass
class ContextHit:
    source: str            # pointer into concept web / sources notepad
    snippet: str
    sufficient: bool       # does it fully answer the claim?


@dataclass
class AwarenessRequest:
    concept: str
    claim_question: Optional[str] = None   # specific factual question; derived if missing
    topic: Optional[str] = None            # coarse topic key for the profile prior
    stakes: Stakes = Stakes.LOW
    cheaply_verifiable: bool = False
    capabilities: set[str] = field(default_factory=lambda: {CAP_SEARCH})
    user_available: bool = True
    popularity: Optional[float] = None     # 0..1 entity popularity proxy, if you have one
    context_lookup: Optional[Callable[[str], Optional[ContextHit]]] = None
    force_type: Optional[KnowledgeType] = None   # manual override for the router


@dataclass
class AwarenessVerdict:
    concept: str
    knowledge_type: KnowledgeType
    verdict: Verdict
    action: Action
    score: Optional[float]
    reason: Reason
    flags: list[str]
    stakes: Stakes
    features: dict[str, Optional[float]]
    keep_draft_for_conflict_check: bool = False
    draft_answer: Optional[str] = None
    missing: Optional[str] = None            # typed description when asking / abstaining
    context_source: Optional[str] = None
    calibrated: bool = False

    def to_dict(self) -> dict:
        d = asdict(self)
        for k in ("knowledge_type", "verdict", "action", "reason", "stakes"):
            d[k] = d[k].value if hasattr(d[k], "value") else d[k]
        return d


# --------------------------------------------------------------------------- #
# Model profile
# --------------------------------------------------------------------------- #

FEATURES = ["profile_prior", "consistency", "token_confidence",
            "verbalized", "popularity", "non_abstain"]

# Used only while a profile is NOT calibrated. Rough weights, never trusted for KNOWN on K2.
_HEURISTIC_WEIGHTS = {
    "profile_prior": 1.5, "consistency": 2.5, "token_confidence": 1.5,
    "verbalized": 0.8, "popularity": 1.0, "non_abstain": 1.0,
}


@dataclass
class ModelProfile:
    model_id: str
    cutoff: Optional[str] = None               # ISO date, e.g. "2026-06-30"
    has_logprobs: bool = False
    weights: dict[str, float] = field(default_factory=dict)
    bias: float = 0.0
    feature_means: dict[str, float] = field(default_factory=dict)
    tau_low: float = 0.4
    tau_high: float = 0.8
    topic_accuracy: dict[str, list[int]] = field(default_factory=dict)  # topic -> [correct, total]
    calibrated: bool = False

    def cutoff_date(self) -> Optional[date]:
        return date.fromisoformat(self.cutoff) if self.cutoff else None

    def prior_for(self, topic: Optional[str], min_total: int = 5) -> Optional[float]:
        if not topic or topic not in self.topic_accuracy:
            return None
        c, t = self.topic_accuracy[topic]
        if t < min_total:
            return None
        return (c + 1) / (t + 2)  # Laplace smoothing

    def update_topic(self, topic: Optional[str], correct: bool) -> None:
        if not topic:
            return
        c, t = self.topic_accuracy.setdefault(topic, [0, 0])
        self.topic_accuracy[topic] = [c + int(correct), t + 1]

    def save(self, path: str) -> None:
        with open(path, "w") as f:
            json.dump(asdict(self), f, indent=2)

    @staticmethod
    def load(path: str) -> "ModelProfile":
        with open(path) as f:
            return ModelProfile(**json.load(f))


# --------------------------------------------------------------------------- #
# Stage 1: deterministic knowledge router
# --------------------------------------------------------------------------- #

_TIME_RE = re.compile(
    r"\b(latest|currently|current|today|tonight|right now|this (week|month|year)|"
    r"recent(ly)?|breaking|price|prices|stock|weather|news|score|as of|up[- ]to[- ]date|"
    r"newest|just released|release notes|changelog|deprecated in)\b", re.I)
_LOCAL_RE = re.compile(
    r"\b(my|our|this)\s+(repo|repository|codebase|code base|project|file|files|folder|"
    r"directory|database|db|document|docs|notes|config|app|service|branch|pr|ticket)\b", re.I)
_PATH_RE = re.compile(r"(?:[\w.-]+/)+[\w.-]+|\b[\w-]+\.(?:py|ts|tsx|js|json|md|ya?ml|toml|csv|sql|rs|go|java)\b")
_SCHEMA_RE = re.compile(
    r"\b(schema|endpoint|sdk|mcp|tool (call|definition|schema)|parameters?|arguments?|"
    r"function signature|request body|response format|config(uration)? (format|key|option)s?|"
    r"openapi|graphql|api (version|reference|contract))\b", re.I)
_YEAR_RE = re.compile(r"\b(20\d{2})\b")


@dataclass
class RouterResult:
    ktype: KnowledgeType
    flags: list[str]
    reason: Reason


class KnowledgeRouter:
    """Rules about the nature of the question, independent of what the model knows."""

    def __init__(self, stable_terms: Sequence[str] = (), popularity_hi: float = 0.7,
                 popularity_lo: float = 0.3):
        self.stable_terms = {t.lower() for t in stable_terms}
        self.popularity_hi = popularity_hi
        self.popularity_lo = popularity_lo

    def route(self, req: AwarenessRequest, profile: ModelProfile) -> RouterResult:
        if req.force_type is not None:
            return RouterResult(req.force_type, ["forced"], _reason_for_type(req.force_type))

        text = f"{req.concept} {req.claim_question or ''}"
        flags: list[str] = []

        if _LOCAL_RE.search(text) or _PATH_RE.search(text):
            flags.append("local")
        if _SCHEMA_RE.search(text):
            flags.append("schema")
        if _TIME_RE.search(text):
            flags.append("time_sensitive")
        cutoff = profile.cutoff_date()
        if cutoff:
            years = [int(y) for y in _YEAR_RE.findall(text)]
            if any(y >= cutoff.year for y in years):
                flags.append("post_cutoff")

        # Priority: local state > schema contract > live data.
        if "local" in flags:
            return RouterResult(KnowledgeType.K4_LOCAL, flags, Reason.LOCAL_STATE)
        if "schema" in flags and not self._is_stable(text):
            return RouterResult(KnowledgeType.K5_SCHEMA, flags, Reason.SCHEMA_UNKNOWN)
        if "post_cutoff" in flags:
            return RouterResult(KnowledgeType.K3_LIVE, flags, Reason.POST_CUTOFF)
        if "time_sensitive" in flags:
            return RouterResult(KnowledgeType.K3_LIVE, flags, Reason.TIME_SENSITIVE)

        # Static knowledge: universal vs model-dependent.
        if self._is_stable(text):
            return RouterResult(KnowledgeType.K1_UNIVERSAL, flags + ["stable_term"], Reason.NONE)
        if req.popularity is not None and req.popularity >= self.popularity_hi:
            return RouterResult(KnowledgeType.K1_UNIVERSAL, flags + ["popular"], Reason.NONE)
        if req.popularity is not None and req.popularity < self.popularity_lo:
            flags.append("long_tail")
            return RouterResult(KnowledgeType.K2_MODEL_DEPENDENT, flags, Reason.LONG_TAIL)
        return RouterResult(KnowledgeType.K2_MODEL_DEPENDENT, flags, Reason.NONE)

    def _is_stable(self, text: str) -> bool:
        low = text.lower()
        return any(t in low for t in self.stable_terms)


def _reason_for_type(k: KnowledgeType) -> Reason:
    return {KnowledgeType.K3_LIVE: Reason.TIME_SENSITIVE,
            KnowledgeType.K4_LOCAL: Reason.LOCAL_STATE,
            KnowledgeType.K5_SCHEMA: Reason.SCHEMA_UNKNOWN}.get(k, Reason.NONE)


# --------------------------------------------------------------------------- #
# Stage 2: parametric probe
# --------------------------------------------------------------------------- #

_ABSTAIN_RE = re.compile(r"\b(unknown|don'?t know|do not know|not sure|unsure|no idea|cannot say|can'?t say|i'?m not certain)\b", re.I)
_ARTICLES = {"a", "an", "the"}


def _normalize(ans: str) -> str:
    ans = re.sub(r"[^\w\s.\-/]", " ", ans.lower())
    toks = [t for t in ans.split() if t not in _ARTICLES]
    return " ".join(toks).strip(" .")


def _default_same(a: str, b: str) -> bool:
    """Cheap equivalence. Swap in an LLM / NLI judge for free-text answers."""
    if a == b:
        return True
    ta, tb = set(a.split()), set(b.split())
    if not ta or not tb:
        return False
    small, big = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return len(small) <= 4 and small <= big


def _extract_final(text: str) -> str:
    text = text.strip()
    m = list(re.finditer(r"FINAL:\s*(.*)", text, re.I))
    if m:
        return m[-1].group(1).strip()
    lines = [l for l in text.splitlines() if l.strip()]
    return lines[-1].strip() if lines else ""


def _parse_prob(text: str) -> Optional[float]:
    m = re.search(r"(?<![\d.])(\d*\.?\d+)\s*(%?)", text)
    if not m:
        return None
    v = float(m.group(1))
    if m.group(2) == "%" or v > 1.0:
        v = v / 100.0
    return max(0.0, min(1.0, v))


@dataclass
class ProbeResult:
    features: dict[str, Optional[float]]
    draft_answer: Optional[str]
    abstain_rate: float
    topic_familiarity: Optional[float]


class ParametricProbe:
    def __init__(self, llm: LLM, n_samples: int = 2, use_verbalized: bool = True,
                 use_familiarity: bool = True,
                 same: Callable[[str, str], bool] = _default_same):
        self.llm = llm
        self.n_samples = n_samples
        self.use_verbalized = use_verbalized
        self.use_familiarity = use_familiarity
        self.same = same

    # -- prompts ----------------------------------------------------------- #
    @staticmethod
    def _p_claim(concept: str) -> str:
        return ("Rewrite the following as ONE specific factual question whose answer is a short fact. "
                "Reply with the question only.\n\nConcept: " + concept)

    @staticmethod
    def _p_direct(q: str) -> str:
        return f"Answer in a few words. If you do not actually know, answer UNKNOWN.\nQuestion: {q}\nAnswer:"

    @staticmethod
    def _p_stepwise(q: str) -> str:
        return ("Think briefly about what you know, then give the final answer on a line starting with "
                "'FINAL:'. If you do not actually know, write 'FINAL: UNKNOWN'.\nQuestion: " + q)

    @staticmethod
    def _p_recall(q: str) -> str:
        return ("List the specific facts you actually remember about this topic (do not guess), then give the "
                "answer on a line starting with 'FINAL:'. Write 'FINAL: UNKNOWN' if you do not remember.\n"
                "Question: " + q)

    @staticmethod
    def _p_verbal(q: str, a: str) -> str:
        return ("Language models are often overconfident. Consider how this answer could be wrong, then give the "
                "probability (0 to 1) that it is correct. Reply with only the number.\n"
                f"Question: {q}\nProposed answer: {a}\nProbability:")

    @staticmethod
    def _p_familiar(concept: str) -> str:
        return ("How well do you recognize this topic or entity as something you have real knowledge about "
                "(0 = never heard of it, 1 = know it well)? Reply with only the number.\nTopic: " + concept)

    # -- helpers ----------------------------------------------------------- #
    def _first(self, prompt: str, temperature: float = 0.0) -> Completion:
        out = self.llm.generate(prompt, temperature=temperature, n=1)
        return out[0] if out else Completion("")

    def derive_question(self, concept: str) -> str:
        q = self._first(self._p_claim(concept)).text.strip()
        return q if q else concept

    # -- main -------------------------------------------------------------- #
    def run(self, req: AwarenessRequest, profile: ModelProfile) -> ProbeResult:
        q = req.claim_question or self.derive_question(req.concept)

        raw: list[tuple[str, Optional[list[float]]]] = []
        greedy = self._first(self._p_direct(q), 0.0)
        raw.append((_extract_final(greedy.text), greedy.token_logprobs))
        for _ in range(max(0, self.n_samples - 1)):
            raw.append((_extract_final(self._first(self._p_direct(q), 0.8).text), None))
        raw.append((_extract_final(self._first(self._p_stepwise(q), 0.0).text), None))
        raw.append((_extract_final(self._first(self._p_recall(q), 0.0).text), None))

        answers = [a for a, _ in raw]
        abstained = [bool(not a or _ABSTAIN_RE.search(a)) for a in answers]
        abstain_rate = sum(abstained) / len(answers)

        committed = [_normalize(a) for a, ab in zip(answers, abstained) if not ab]
        consistency = 0.0
        draft = None
        if committed:
            clusters: list[list[str]] = []
            for a in committed:
                for c in clusters:
                    if self.same(a, c[0]):
                        c.append(a)
                        break
                else:
                    clusters.append([a])
            best = max(clusters, key=len)
            consistency = len(best) / len(answers)   # abstentions count against agreement
            # Draft = the greedy answer if it is in the modal cluster, else the modal answer.
            g_norm = _normalize(answers[0]) if not abstained[0] else None
            if g_norm and any(self.same(g_norm, b) for b in best[:1]):
                draft = answers[0]
            else:
                draft = next((a for a, ab in zip(answers, abstained)
                              if not ab and self.same(_normalize(a), best[0])), None)

        token_conf = None
        if profile.has_logprobs and raw[0][1]:
            lps = raw[0][1]
            token_conf = max(0.0, min(1.0, math.exp(sum(lps) / len(lps))))

        verbalized = None
        if self.use_verbalized and draft:
            verbalized = _parse_prob(self._first(self._p_verbal(q, draft)).text)

        familiarity = None
        if self.use_familiarity:
            familiarity = _parse_prob(self._first(self._p_familiar(req.concept)).text)

        features: dict[str, Optional[float]] = {
            "profile_prior": profile.prior_for(req.topic),
            "consistency": consistency,
            "token_confidence": token_conf,
            "verbalized": verbalized,
            "popularity": req.popularity,
            "non_abstain": 1.0 - abstain_rate,
        }
        return ProbeResult(features, draft, abstain_rate, familiarity)


# --------------------------------------------------------------------------- #
# Combiner, thresholds, calibration
# --------------------------------------------------------------------------- #

def _sigmoid(z: float) -> float:
    z = max(-30.0, min(30.0, z))
    return 1.0 / (1.0 + math.exp(-z))


def _vectorize(features: dict[str, Optional[float]], means: dict[str, float]) -> list[float]:
    return [features.get(k) if features.get(k) is not None else means.get(k, 0.5) for k in FEATURES]


def heuristic_score(features: dict[str, Optional[float]]) -> float:
    num = den = 0.0
    for k, w in _HEURISTIC_WEIGHTS.items():
        v = features.get(k)
        if v is not None:
            num += w * v
            den += w
    return num / den if den else 0.0


def score_features(features: dict[str, Optional[float]], profile: ModelProfile) -> float:
    if not profile.calibrated:
        return heuristic_score(features)
    x = _vectorize(features, profile.feature_means)
    z = profile.bias + sum(profile.weights.get(k, 0.0) * xi for k, xi in zip(FEATURES, x))
    return _sigmoid(z)


def fit_logistic(X: list[list[float]], y: list[int], l2: float = 1.0,
                 lr: float = 0.5, iters: int = 1500) -> tuple[list[float], float]:
    n, d = len(X), len(X[0])
    w, b = [0.0] * d, 0.0
    for _ in range(iters):
        gw, gb = [0.0] * d, 0.0
        for xi, yi in zip(X, y):
            err = _sigmoid(sum(wj * xj for wj, xj in zip(w, xi)) + b) - yi
            for j in range(d):
                gw[j] += err * xi[j]
            gb += err
        for j in range(d):
            w[j] -= lr * (gw[j] / n + l2 * w[j] / n)
        b -= lr * gb / n
    return w, b


def auroc(scores: Sequence[float], labels: Sequence[int]) -> Optional[float]:
    pos = [s for s, l in zip(scores, labels) if l == 1]
    neg = [s for s, l in zip(scores, labels) if l == 0]
    if not pos or not neg:
        return None
    wins = sum((p > q) + 0.5 * (p == q) for p in pos for q in neg)
    return wins / (len(pos) * len(neg))


def expected_calibration_error(scores: Sequence[float], labels: Sequence[int], bins: int = 10) -> float:
    n = len(scores)
    ece = 0.0
    for i in range(bins):
        lo, hi = i / bins, (i + 1) / bins
        idx = [j for j, s in enumerate(scores) if (lo <= s < hi) or (i == bins - 1 and s == 1.0)]
        if idx:
            conf = sum(scores[j] for j in idx) / len(idx)
            acc = sum(labels[j] for j in idx) / len(idx)
            ece += len(idx) / n * abs(conf - acc)
    return ece


@dataclass
class CalibrationRecord:
    features: dict[str, Optional[float]]
    correct: bool
    topic: Optional[str] = None


@dataclass
class CalibrationReport:
    n_train: int
    n_eval: int
    auroc: Optional[float]
    ece: float
    tau_low: float
    tau_high: float
    wrong_when_known: Optional[float]     # error rate among items scored >= tau_high
    share_known: float                    # share of eval items scored >= tau_high
    share_unknown: float                  # share scored < tau_low
    warning: Optional[str] = None


def calibrate(profile: ModelProfile, records: Sequence[CalibrationRecord], *,
              max_wrong_known: float = 0.05, unknown_max_correct: float = 0.25,
              holdout_frac: float = 0.3, min_records: int = 50, seed: int = 0) -> CalibrationReport:
    """Fit the combiner and choose per-model thresholds. Mutates `profile`.

    Weights are fitted on a train split and thresholds are chosen on a held-out split,
    so the reported error rate is not measured on the data that set the threshold.
    """
    if len(records) < min_records:
        raise ValueError(f"need at least {min_records} records, got {len(records)}")

    rng = random.Random(seed)
    idx = list(range(len(records)))
    rng.shuffle(idx)
    n_eval = int(len(idx) * holdout_frac) if len(idx) >= 100 else 0
    warning = None
    if n_eval == 0:
        warning = "fewer than 100 records: thresholds chosen on training data, expect optimism"
        train_idx, eval_idx = idx, idx
    else:
        eval_idx, train_idx = idx[:n_eval], idx[n_eval:]

    means: dict[str, float] = {}
    for k in FEATURES:
        vals = [records[i].features[k] for i in train_idx if records[i].features.get(k) is not None]
        means[k] = sum(vals) / len(vals) if vals else 0.5

    X = [_vectorize(records[i].features, means) for i in train_idx]
    y = [int(records[i].correct) for i in train_idx]
    w, b = fit_logistic(X, y)

    profile.weights = dict(zip(FEATURES, w))
    profile.bias = b
    profile.feature_means = means
    profile.calibrated = True

    scores = [score_features(records[i].features, profile) for i in eval_idx]
    labels = [int(records[i].correct) for i in eval_idx]

    # tau_high: lowest threshold whose accepted set has error <= max_wrong_known.
    min_support = max(10, int(0.05 * len(scores)))
    tau_high = 1.01
    for t in sorted(set(scores)):
        acc = [l for s, l in zip(scores, labels) if s >= t]
        if len(acc) >= min_support and (1 - sum(acc) / len(acc)) <= max_wrong_known:
            tau_high = t
            break
    # tau_low: highest threshold where the rejected set is mostly wrong anyway.
    tau_low = 0.0
    for t in sorted(set(scores), reverse=True):
        rej = [l for s, l in zip(scores, labels) if s < t]
        if len(rej) >= min_support and sum(rej) / len(rej) <= unknown_max_correct:
            tau_low = t
            break
    tau_low = min(tau_low, tau_high)
    profile.tau_low, profile.tau_high = tau_low, tau_high

    known = [l for s, l in zip(scores, labels) if s >= tau_high]
    return CalibrationReport(
        n_train=len(train_idx), n_eval=len(eval_idx),
        auroc=auroc(scores, labels), ece=expected_calibration_error(scores, labels),
        tau_low=tau_low, tau_high=tau_high,
        wrong_when_known=(1 - sum(known) / len(known)) if known else None,
        share_known=len(known) / len(scores),
        share_unknown=sum(1 for s in scores if s < tau_low) / len(scores),
        warning=warning,
    )


# --------------------------------------------------------------------------- #
# The module
# --------------------------------------------------------------------------- #

class AwarenessModule:
    STAKES_SHIFT = 0.10

    def __init__(self, llm: LLM, profile: ModelProfile,
                 router: Optional[KnowledgeRouter] = None,
                 probe: Optional[ParametricProbe] = None,
                 familiarity_hi: float = 0.7, consistency_lo: float = 0.6):
        self.llm = llm
        self.profile = profile
        self.router = router or KnowledgeRouter()
        self.probe = probe or ParametricProbe(llm)
        self.familiarity_hi = familiarity_hi
        self.consistency_lo = consistency_lo
        self.log: list[CalibrationRecord] = []
        self._pending: dict[str, CalibrationRecord] = {}

    # ---- main entry ------------------------------------------------------- #
    def assess(self, req: AwarenessRequest) -> AwarenessVerdict:
        # Stage 0: context check.
        if req.context_lookup:
            q = req.claim_question or req.concept
            hit = req.context_lookup(q)
            if hit and hit.sufficient:
                return self._verdict(req, KnowledgeType.K2_MODEL_DEPENDENT, Verdict.KNOWN_FROM_CONTEXT,
                                     Action.ANSWER, None, Reason.IN_CONTEXT, [], {}, context_source=hit.source)

        # Stage 1: router.
        routed = self.router.route(req, self.profile)
        if routed.ktype in (KnowledgeType.K3_LIVE, KnowledgeType.K4_LOCAL, KnowledgeType.K5_SCHEMA):
            return self._unknowable(req, routed)

        # Stage 2: probe.
        probe = self.probe.run(req, self.profile)
        score = score_features(probe.features, self.profile)

        # Stage 3: decision.
        shift = self.STAKES_SHIFT if req.stakes == Stakes.HIGH else 0.0
        tau_low = min(self.profile.tau_low + shift, 1.0)
        tau_high = min(self.profile.tau_high + shift, 1.01)
        reason = routed.reason
        capped = (not self.profile.calibrated) and routed.ktype == KnowledgeType.K2_MODEL_DEPENDENT
        if capped:
            tau_high = 1.01   # no calibration: never trust memory outright for long-tail knowledge

        consistency = probe.features["consistency"] or 0.0
        if probe.abstain_rate >= 0.5:
            reason = Reason.MODEL_ABSTAINED
        elif (probe.topic_familiarity is not None and probe.topic_familiarity >= self.familiarity_hi
              and consistency < self.consistency_lo):
            reason = Reason.FAMILIARITY_MISMATCH     # feels familiar, facts do not agree
        elif consistency < self.consistency_lo:
            reason = Reason.LOW_CONSISTENCY

        if reason in (Reason.MODEL_ABSTAINED, Reason.FAMILIARITY_MISMATCH):
            score = min(score, max(tau_low - 1e-9, 0.0))   # force UNKNOWN for these patterns

        if score >= tau_high:
            verdict = Verdict.KNOWN
            verify = req.stakes == Stakes.HIGH or req.cheaply_verifiable
            action = Action.ANSWER_THEN_VERIFY if verify else Action.ANSWER
            v = self._verdict(req, routed.ktype, verdict, action, score, reason, routed.flags,
                              probe.features, draft=probe.draft_answer)
        elif score >= tau_low:
            if capped and score >= min(self.profile.tau_high + shift, 1.0) and reason in (Reason.NONE, Reason.LONG_TAIL):
                reason = Reason.UNCALIBRATED_PROFILE   # would have been KNOWN with a calibrated profile
            v = self._ground(req, routed.ktype, Verdict.PARTIAL, score, reason, routed.flags,
                             probe.features, draft=probe.draft_answer, keep_draft=True)
        else:
            v = self._ground(req, routed.ktype, Verdict.UNKNOWN, score, reason, routed.flags,
                             probe.features, draft=None, keep_draft=False)
        self._pending[req.concept] = CalibrationRecord(probe.features, False, req.topic)
        return v

    # ---- Stage 4: feedback ------------------------------------------------ #
    def record_outcome(self, concept: str, was_correct: bool, topic: Optional[str] = None) -> None:
        """Call once the loop learned whether the memory-based answer was right."""
        rec = self._pending.pop(concept, None)
        self.profile.update_topic(topic or (rec.topic if rec else None), was_correct)
        if rec:
            rec.correct = was_correct
            self.log.append(rec)

    def recalibrate(self, min_records: int = 100, **kw) -> Optional[CalibrationReport]:
        if len(self.log) < min_records:
            return None
        return calibrate(self.profile, self.log, min_records=min_records, **kw)

    # ---- internals -------------------------------------------------------- #
    def _unknowable(self, req: AwarenessRequest, routed: RouterResult) -> AwarenessVerdict:
        k = routed.ktype
        cap, action, what = {
            KnowledgeType.K3_LIVE: (CAP_SEARCH, Action.RETRIEVE, "current/live information"),
            KnowledgeType.K4_LOCAL: (CAP_READ_FILES, Action.TOOL_INSPECT, "local or private state"),
            KnowledgeType.K5_SCHEMA: (CAP_LOAD_SCHEMA, Action.LOAD_SCHEMA, "the tool/API contract"),
        }[k]
        if cap in req.capabilities:
            return self._verdict(req, k, Verdict.UNKNOWABLE, action, None, routed.reason, routed.flags, {})
        # Required grounding capability is missing: ask the user if possible, else typed abstention.
        if req.user_available:
            return self._verdict(req, k, Verdict.UNKNOWABLE, Action.ASK_USER, None,
                                 Reason.NO_GROUNDING_AVAILABLE, routed.flags, {},
                                 missing=f"{what}; no '{cap}' capability available, please provide it")
        return self._verdict(req, k, Verdict.UNKNOWABLE, Action.ABSTAIN, None,
                             Reason.NO_GROUNDING_AVAILABLE, routed.flags, {},
                             missing=f"{what}; no '{cap}' capability and no user available")

    def _ground(self, req, ktype, verdict, score, reason, flags, features, draft, keep_draft):
        if CAP_SEARCH in req.capabilities:
            return self._verdict(req, ktype, verdict, Action.RETRIEVE, score, reason, flags, features,
                                 draft=draft, keep_draft=keep_draft)
        if req.user_available:
            return self._verdict(req, ktype, verdict, Action.ASK_USER, score, Reason.NO_GROUNDING_AVAILABLE,
                                 flags, features, draft=draft, keep_draft=keep_draft,
                                 missing="memory is unreliable for this concept and no search capability exists")
        return self._verdict(req, ktype, verdict, Action.ABSTAIN, score, Reason.NO_GROUNDING_AVAILABLE,
                             flags, features, draft=draft, keep_draft=keep_draft,
                             missing="memory is unreliable for this concept, no search, no user available")

    def _verdict(self, req, ktype, verdict, action, score, reason, flags, features, *,
                 draft=None, keep_draft=False, missing=None, context_source=None) -> AwarenessVerdict:
        return AwarenessVerdict(
            concept=req.concept, knowledge_type=ktype, verdict=verdict, action=action, score=score,
            reason=reason, flags=list(flags), stakes=req.stakes, features=dict(features),
            keep_draft_for_conflict_check=keep_draft, draft_answer=draft, missing=missing,
            context_source=context_source, calibrated=self.profile.calibrated)


# --------------------------------------------------------------------------- #
# Abstention guard for the decider: ground before abstaining
# --------------------------------------------------------------------------- #

def abstention_allowed(capabilities: set[str], attempted: set[str]) -> tuple[bool, set[str]]:
    """Return (allowed, untried_grounding_capabilities).

    Abstention is legitimate only when every grounding capability the agent has was tried.
    """
    untried = (capabilities & GROUNDING_CAPS) - attempted
    return (not untried, untried)