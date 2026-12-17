"""
awareness_with_llm.py (v2) - plugs llm_gateway.LLM into AwarenessBlock WITHOUT touching awareness.py.

Everything adaptive lives here:
  * LLMAdapter learns what the provider supports (temperature / n / logprobs) from its own errors,
    waits out 429s using the server's own retry delay, and never sends duplicate requests.
  * OneCallProbe replaces the 7-request probe: one request returns answer + confidence + familiarity,
    with several samples in the same request when the provider supports `n`.
  * A starter profile (clearly NOT calibrated) so memory can be trusted on obvious cases.
    Put a calibrated profile.json next to this file and it is loaded automatically instead.

Setup:
    pip install litellm pydantic ddgs
    export GEMINI_API_KEY=...        # never hardcode keys

Run:
    python awareness_with_llm.py gemini "what does python len() do"
"""
from __future__ import annotations

import json
import logging
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

from awareness import FEATURES, ModelProfile, ParametricProbe, ProbeResult, _ABSTAIN_RE, _normalize
from awareness_block import AwarenessBlock
from llm_gateway import LLM

logging.getLogger("LiteLLM").setLevel(logging.ERROR)   # silence provider deprecation chatter


# --------------------------------------------------------------------------- #
# 1) Adapter: AwarenessBlock wants  generate(prompt, temperature=, n=) -> [obj with .text/.token_logprobs]
# --------------------------------------------------------------------------- #
@dataclass
class Generation:
    text: str
    token_logprobs: Optional[list[float]] = None


def _logprobs(resp: Any) -> Optional[list[float]]:
    try:
        content = resp.raw.choices[0].logprobs.content
        return [t.logprob for t in content] if content else None
    except Exception:
        return None


def _decide_sampling(model: str, mode: str) -> bool:
    """Should we send temperature? 'send'/'omit' force it; 'auto' omits it for Gemini 3+ (it is deprecated there).
    If a provider rejects it anyway, the adapter learns that at runtime."""
    if mode == "send":
        return True
    if mode == "omit":
        return False
    m = re.search(r"gemini-?(\d+)", (model or "").lower())
    return not (m and int(m.group(1)) >= 3)


def _retry_delay(msg: str) -> Optional[float]:
    m = re.search(r"retry in ([\d.]+)\s*s", msg, re.I) or re.search(r'"retryDelay":\s*"([\d.]+)s"', msg)
    return float(m.group(1)) if m else None


class LLMAdapter:
    def __init__(self, llm: LLM, *, sampling: str = "auto", logprobs: bool = False,
                 max_wait: float = 90.0, max_retries: int = 4, workers: int = 4,
                 on_logprobs: Optional[Callable[[], None]] = None):
        self.llm = llm
        self.max_wait = max_wait
        self.max_retries = max_retries
        self.workers = workers
        self.on_logprobs = on_logprobs
        self.calls = 0                      # requests actually sent (visible cost)
        self._sampling = _decide_sampling(llm.model, sampling)
        self._logprobs = logprobs
        self._n_ok = True

    # one request, with capability learning + reactive rate-limit handling
    def _call(self, prompt: str, temperature: Optional[float], n: int = 1, **kw: Any) -> Any:
        last: Optional[Exception] = None
        for _ in range(self.max_retries + 1):
            params = dict(kw)
            params["temperature"] = temperature if (self._sampling and temperature is not None) else None
            if n > 1 and self._n_ok:
                params["n"] = n
            if self._logprobs:
                params["logprobs"] = True
            self.calls += 1
            try:
                return self.llm.chat(prompt, **params)
            except Exception as e:  # noqa: BLE001
                last = e
                s, low = str(e), str(e).lower()
                is_rate = type(e).__name__ == "RateLimitError" or "429" in s or "resource_exhausted" in low
                if is_rate:
                    if re.search(r"PerDay", s):
                        raise RuntimeError("Daily quota exhausted for this model/key - use another model or key.") from e
                    wait = _retry_delay(s) or 15.0
                    if wait > self.max_wait:
                        raise
                    time.sleep(wait + 1.0)
                    continue
                if "temperature" in low and self._sampling:
                    self._sampling = False
                    continue
                if "logprobs" in low and self._logprobs:
                    self._logprobs = False
                    continue
                if n > 1 and self._n_ok and re.search(r"candidate.?count|\bn\b.*(unsupported|not supported|invalid)", low):
                    self._n_ok = False
                    continue
                raise
        raise last  # type: ignore[misc]

    def generate(self, prompt: str, temperature: float = 0.0, n: int = 1, **kw: Any) -> list[Generation]:
        gens: list[Generation] = []
        remaining = n
        if n > 1 and self._n_ok:
            r = self._call(prompt, temperature, n, **kw)
            choices = getattr(r.raw, "choices", None) or []
            if len(choices) >= n:
                return [Generation(text=c.message.content or "") for c in choices[:n]]
            self._n_ok = False                    # provider ignored n: learned, don't ask again
            gens.append(Generation(text=r.text))
            remaining = n - 1
        if remaining == 1 and not gens:
            r = self._call(prompt, temperature, 1, **kw)
            lps = _logprobs(r) if self._logprobs else None
            if self._logprobs and not lps:
                self._logprobs = False            # provider doesn't return them: stop asking
            elif lps and self.on_logprobs:
                self.on_logprobs()
            return [Generation(text=r.text, token_logprobs=lps)]
        if remaining > 0:
            with ThreadPoolExecutor(max_workers=min(remaining, self.workers)) as pool:
                gens += list(pool.map(lambda _: Generation(text=self._call(prompt, temperature, 1, **kw).text),
                                      range(remaining)))
        return gens


# --------------------------------------------------------------------------- #
# 2) Probe: ONE request -> answer + confidence + familiarity (+ n samples in the same request)
# --------------------------------------------------------------------------- #
ONE_CALL_PROMPT = """Answer from your own memory only.
Question: {q}

Reply with ONLY a JSON object:
{{"answer": "<short answer, max 12 words, or UNKNOWN if you do not actually know>",
  "confidence": <0 to 1: honest probability that your answer is correct; models are often overconfident>,
  "familiarity": <0 to 1: how well you recognize this topic; 0 = never heard of it, 1 = know it well>}}"""


def _clip(x: Any) -> Optional[float]:
    try:
        return max(0.0, min(1.0, float(x)))
    except Exception:
        return None


def _loose_same(a: str, b: str) -> bool:
    ta, tb = set(a.split()), set(b.split())
    if not ta or not tb:
        return False
    small, big = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return small <= big or len(ta & tb) / len(ta | tb) >= 0.5


class OneCallProbe(ParametricProbe):
    def __init__(self, llm: Any, n_samples: int = 3):
        super().__init__(llm, n_samples=n_samples, use_verbalized=False, use_familiarity=False, same=_loose_same)

    def run(self, req: Any, profile: ModelProfile) -> ProbeResult:
        q = req.claim_question or req.concept
        outs = self.llm.generate(ONE_CALL_PROMPT.format(q=q), temperature=0.8, n=self.n_samples)
        parsed = []
        for o in outs:
            try:
                d = json.loads(re.search(r"\{.*\}", o.text, re.S).group(0))
                parsed.append((str(d.get("answer", "")).strip(), _clip(d.get("confidence")), _clip(d.get("familiarity"))))
            except Exception:
                parsed.append(("", None, None))

        answers = [a for a, _, _ in parsed]
        abstained = [bool(not a or _ABSTAIN_RE.search(a)) for a in answers]
        clusters: list[list[tuple[int, str]]] = []
        for i, (a, ab) in enumerate(zip(answers, abstained)):
            if ab:
                continue
            na = _normalize(a)
            for c in clusters:
                if self.same(na, c[0][1]):
                    c.append((i, na))
                    break
            else:
                clusters.append([(i, na)])
        best = max(clusters, key=len) if clusters else []

        confs = [parsed[i][1] for i, _ in best if parsed[i][1] is not None]
        fams = [p[2] for p in parsed if p[2] is not None]
        rate = sum(abstained) / max(1, len(answers))
        feats = {
            "profile_prior": profile.prior_for(req.topic),
            "consistency": len(best) / max(1, len(answers)),   # abstentions count against agreement
            "token_confidence": None,
            "verbalized": sum(confs) / len(confs) if confs else None,
            "popularity": req.popularity,
            "non_abstain": 1 - rate,
        }
        return ProbeResult(feats, answers[best[0][0]] if best else None, rate,
                           sum(fams) / len(fams) if fams else None)


# --------------------------------------------------------------------------- #
# 3) Grounders
# --------------------------------------------------------------------------- #
def make_web_search(backends: tuple[str, ...] = ("duckduckgo", "brave", "google"), k: int = 5):
    from ddgs import DDGS
    order = list(backends)

    def fmt(results: Any) -> list[dict]:
        return [{"source": r.get("href", "") or r.get("url", ""),
                 "text": f"{r.get('title', '')}. {r.get('body', '') or r.get('snippet', '')}"} for r in results]

    def web_search(query: str) -> list[dict]:
        for b in list(order):
            try:
                res = DDGS().text(query, max_results=k, backend=b) or []
                if res:
                    order.remove(b)
                    order.insert(0, b)            # remember the backend that works
                    return fmt(res)
            except Exception:
                continue
        try:
            return fmt(DDGS().text(query, max_results=k) or [])
        except Exception as e:  # noqa: BLE001
            print(f"[search] {type(e).__name__}: {e}")
            return []

    return web_search


_SKIP_DIRS = {".git", ".hg", ".svn", ".venv", "venv", "env", "node_modules", "__pycache__", ".pytest_cache",
              ".mypy_cache", ".ruff_cache", "dist", "build", ".tox", ".idea", ".vscode"}


def make_file_reader(root: str, exts=(".py", ".md", ".txt", ".json", ".yaml", ".yml", ".toml"), k: int = 5):
    base = Path(root)

    def read_files(query: str) -> list[dict]:
        words = [w.lower() for w in query.split() if len(w) > 3]
        if not words:
            return []
        scored: list[tuple[int, str, str]] = []
        for p in base.rglob("*"):
            if any(part in _SKIP_DIRS for part in p.parts):
                continue
            if not p.is_file() or p.suffix.lower() not in exts or p.stat().st_size > 500_000:
                continue
            try:
                txt = p.read_text(errors="ignore")
            except Exception:
                continue
            low = txt.lower()
            score = sum(low.count(w) for w in words)
            if score:
                i = min((low.find(w) for w in words if w in low), default=0)
                scored.append((score, str(p), txt[max(0, i - 300): i + 900]))
        scored.sort(reverse=True)
        return [{"source": s, "text": t, "score": sc} for sc, s, t in scored[:k]]

    return read_files


def make_schema_loader(schema_path: str):
    def load_schema(query: str) -> list[dict]:
        p = Path(schema_path)
        return [{"source": str(p), "text": p.read_text(errors="ignore")}] if p.exists() else []
    return load_schema


# --------------------------------------------------------------------------- #
# 4) Profile
# --------------------------------------------------------------------------- #
def bootstrap_profile(model_id: str, cutoff: str) -> ModelProfile:
    """STARTER profile: hand-set weights/thresholds, NOT measured on your model. It lets obvious cases
    (consistent answers + high self-confidence) be trusted instead of always searching. Replace it by
    calibrating (awareness.calibrate) and saving profile.json - that file is then loaded automatically."""
    return ModelProfile(
        model_id=model_id, cutoff=cutoff, has_logprobs=False,
        weights={"profile_prior": 1.0, "consistency": 4.0, "token_confidence": 1.5,
                 "verbalized": 1.5, "popularity": 0.5, "non_abstain": 1.5},
        bias=-4.5, feature_means={k: 0.5 for k in FEATURES},
        tau_low=0.45, tau_high=0.80, calibrated=True)


# --------------------------------------------------------------------------- #
# 5) Factory
# --------------------------------------------------------------------------- #
def build_block(
    provider: str,
    model: Optional[str] = None,
    api_key: Optional[str] = None,          # None -> read from the provider's env var
    cutoff: str = "2025-06-30",
    project_dir: str = ".",
    schema_path: Optional[str] = None,
    profile_path: str = "profile.json",     # calibrated profile, used if it exists
    trust: str = "bootstrap",               # "bootstrap" = starter profile; "strict" = never trust uncalibrated memory
    probe: str = "one_call",                # "one_call" (fast) | "full" (original 7-request probe)
    n_samples: int = 3,
    sampling: str = "auto",                 # "auto" | "send" | "omit" for temperature
    logprobs: bool = False,                 # request token logprobs; dropped automatically if unsupported
    search_backends: tuple[str, ...] = ("duckduckgo", "brave", "google"),
    fallbacks: Optional[list[LLM]] = None,
) -> AwarenessBlock:
    llm = LLM(provider=provider, model=model, api_key=api_key, max_retries=0, fallbacks=fallbacks)
    model_id = f"{llm.provider}/{llm.model_name}"

    if Path(profile_path).exists():
        profile = ModelProfile.load(profile_path)
    elif trust == "strict":
        profile = ModelProfile(model_id=model_id, cutoff=cutoff, has_logprobs=False)
    else:
        profile = bootstrap_profile(model_id, cutoff)

    adapter = LLMAdapter(llm, sampling=sampling, logprobs=logprobs,
                         on_logprobs=lambda: setattr(profile, "has_logprobs", True))
    grounders: dict[str, Any] = {"search": make_web_search(search_backends),
                                 "read_files": make_file_reader(project_dir)}
    if schema_path:
        grounders["load_schema"] = make_schema_loader(schema_path)

    block = AwarenessBlock(
        llm=adapter, profile=profile, grounders=grounders,
        probe=OneCallProbe(adapter, n_samples=n_samples) if probe == "one_call" else None)
    block.adapter = adapter                 # expose request count
    return block


# --------------------------------------------------------------------------- #
# 6) Demo
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    provider = sys.argv[1] if len(sys.argv) > 1 else "nvidia"
    question = " ".join(sys.argv[2:]) or "what are movies of tomholland"

    block = build_block(provider,api_key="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",model ="nvidia/nemotron-3.5-lightning-30b-a3b")
    t0 = time.time()
    out = block.handle({"concept": question, "stakes": "low"})
    print("status  :", out["status"])
    print("answer  :", out["answer"])
    print("grounded:", out["grounded"], "| verified:", out["verified"], "| conflict:", out["conflict"])
    print("checked :", out["checked"])
    print("verdict :", out["verdict"].get("verdict"), "| action:", out["verdict"].get("action"),
          "| score:", out["verdict"].get("score"), "| reason:", out["verdict"].get("reason"))
    print(f"cost    : {block.adapter.calls} requests, {time.time() - t0:.1f}s")
    if out.get("ask_user"):
        print("ask_user:", out["ask_user"])
    if out.get("error"):
        print("ERROR   :", out["error"])
        for t in out["trace"]:
            print("  ", t)
    if out.get("errors"):
        print("tool err:", out["errors"])