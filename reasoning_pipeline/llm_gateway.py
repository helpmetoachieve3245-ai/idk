"""
llm_gateway.py - one wrapper for every LLM provider.

Built on LiteLLM (handles the per-provider API differences) + Pydantic
(typed config and structured output). You pick a provider, pass an API key,
and always call the same methods.

Install:
    pip install litellm pydantic

Quick use:
    from llm_gateway import LLM

    llm = LLM(provider="gemini", api_key="YOUR_KEY")              # default model
    llm = LLM(provider="openai", model="gpt-4o", api_key="...")   # pick model
    llm = LLM(provider="grok",   api_key="...")
    llm = LLM(provider="nvidia", api_key="...")

    print(llm.chat("Explain recursion in one line").text)

    for chunk in llm.stream("Write a haiku about rain"):
        print(chunk, end="", flush=True)

    # Structured output
    class Person(BaseModel):
        name: str
        age: int
    p = llm.structured("John is 30 years old", Person)

    # Automatic fallback if the primary provider fails
    llm = LLM(provider="openai", api_key="...",
              fallbacks=[LLM(provider="gemini", api_key="...")])
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any, AsyncIterator, Iterator, Optional, Type, TypeVar

import litellm
from pydantic import BaseModel

litellm.drop_params = True  # silently drop params a provider doesn't support

T = TypeVar("T", bound=BaseModel)


# --------------------------------------------------------------------------- #
# Provider registry - add a new provider by adding ONE line here.
# prefix  = LiteLLM routing prefix
# env     = env var used if you don't pass api_key
# model   = default model (change to whatever you use; check provider docs)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class ProviderSpec:
    prefix: str
    env: str
    default_model: str
    base_url: Optional[str] = None


PROVIDERS: dict[str, ProviderSpec] = {
    "openai":     ProviderSpec("openai",      "OPENAI_API_KEY",     "gpt-4o-mini"),
    "gemini":     ProviderSpec("gemini",      "GEMINI_API_KEY",     "gemini-3.5-flash-lite"),
    "grok":       ProviderSpec("xai",         "XAI_API_KEY",        "grok-3-mini"),
    "nvidia":     ProviderSpec("nvidia_nim",  "NVIDIA_NIM_API_KEY", "thinkingmachines/inkling-2-mini"),
    "anthropic":  ProviderSpec("anthropic",   "ANTHROPIC_API_KEY",  "claude-sonnet-4-5"),
    "groq":       ProviderSpec("groq",        "GROQ_API_KEY",       "llama-3.3-70b-versatile"),
    "mistral":    ProviderSpec("mistral",     "MISTRAL_API_KEY",    "mistral-large-latest"),
    "deepseek":   ProviderSpec("deepseek",    "DEEPSEEK_API_KEY",   "deepseek-chat"),
    "openrouter": ProviderSpec("openrouter",  "OPENROUTER_API_KEY", "openai/gpt-4o-mini"),
    "together":   ProviderSpec("together_ai", "TOGETHERAI_API_KEY", "meta-llama/Llama-3.3-70B-Instruct-Turbo"),
    "cohere":     ProviderSpec("cohere",      "COHERE_API_KEY",     "command-r-plus"),
    "perplexity": ProviderSpec("perplexity",  "PERPLEXITYAI_API_KEY", "sonar"),
    "ollama":     ProviderSpec("ollama",      "",                   "llama3.1", "http://localhost:11434"),
}


# --------------------------------------------------------------------------- #
# Unified response object - identical shape for every provider
# --------------------------------------------------------------------------- #
class LLMResponse(BaseModel):
    text: str
    provider: str
    model: str
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    cost_usd: Optional[float] = None
    tool_calls: list[dict[str, Any]] = []
    raw: Any = None  # original LiteLLM response, for anything custom

    model_config = {"arbitrary_types_allowed": True}


Messages = list[dict[str, Any]]


def _to_messages(prompt: str | Messages, system: Optional[str]) -> Messages:
    msgs: Messages = [{"role": "system", "content": system}] if system else []
    if isinstance(prompt, str):
        msgs.append({"role": "user", "content": prompt})
    else:
        msgs.extend(prompt)
    return msgs


# --------------------------------------------------------------------------- #
# The wrapper
# --------------------------------------------------------------------------- #
class LLM:
    def __init__(
        self,
        provider: str,
        model: Optional[str] = None,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        temperature: float = 0.7,
        max_tokens: Optional[int] = None,
        timeout: float = 60.0,
        max_retries: int = 3,
        fallbacks: Optional[list["LLM"]] = None,
        **extra: Any,
    ):
        key = provider.lower()
        if key not in PROVIDERS:
            raise ValueError(
                f"Unknown provider '{provider}'. Available: {', '.join(PROVIDERS)}"
            )
        spec = PROVIDERS[key]

        self.provider = key
        self.model_name = model or spec.default_model
        # LiteLLM wants "prefix/model". Don't double-prefix if user already did.
        self.model = (
            self.model_name
            if self.model_name.startswith(spec.prefix + "/")
            else f"{spec.prefix}/{self.model_name}"
        )
        self.api_key = api_key or (os.getenv(spec.env) if spec.env else None)
        if spec.env and not self.api_key:
            raise ValueError(
                f"No API key for '{provider}'. Pass api_key=... or set {spec.env}."
            )
        self.base_url = base_url or spec.base_url
        self.fallbacks = fallbacks or []
        self.defaults: dict[str, Any] = {
            "temperature": temperature,
            "max_tokens": max_tokens,
            "timeout": timeout,
            "num_retries": max_retries,  # LiteLLM handles retry/backoff
            **extra,
        }

    # ---- internals -------------------------------------------------------- #
    def _kwargs(self, messages: Messages, **overrides: Any) -> dict[str, Any]:
        kw = {**self.defaults, **overrides}
        kw = {k: v for k, v in kw.items() if v is not None}
        kw.update(model=self.model, messages=messages)
        if self.api_key:
            kw["api_key"] = self.api_key
        if self.base_url:
            kw["api_base"] = self.base_url
        return kw

    def _wrap(self, resp: Any) -> LLMResponse:
        msg = resp.choices[0].message
        usage = getattr(resp, "usage", None)
        try:
            cost = litellm.completion_cost(completion_response=resp)
        except Exception:
            cost = None
        tool_calls = [
            {
                "id": tc.id,
                "name": tc.function.name,
                "arguments": json.loads(tc.function.arguments or "{}"),
            }
            for tc in (getattr(msg, "tool_calls", None) or [])
        ]
        return LLMResponse(
            text=msg.content or "",
            provider=self.provider,
            model=self.model_name,
            prompt_tokens=getattr(usage, "prompt_tokens", 0) or 0,
            completion_tokens=getattr(usage, "completion_tokens", 0) or 0,
            total_tokens=getattr(usage, "total_tokens", 0) or 0,
            cost_usd=cost,
            tool_calls=tool_calls,
            raw=resp,
        )

    # ---- sync ------------------------------------------------------------- #
    def chat(
        self, prompt: str | Messages, system: Optional[str] = None, **overrides: Any
    ) -> LLMResponse:
        messages = _to_messages(prompt, system)
        try:
            return self._wrap(litellm.completion(**self._kwargs(messages, **overrides)))
        except Exception:
            for fb in self.fallbacks:
                try:
                    return fb.chat(messages, **overrides)
                except Exception:
                    continue
            raise

    def stream(
        self, prompt: str | Messages, system: Optional[str] = None, **overrides: Any
    ) -> Iterator[str]:
        messages = _to_messages(prompt, system)
        resp = litellm.completion(**self._kwargs(messages, stream=True, **overrides))
        for chunk in resp:
            delta = chunk.choices[0].delta.content if chunk.choices else None
            if delta:
                yield delta

    def structured(
        self,
        prompt: str | Messages,
        schema: Type[T],
        system: Optional[str] = None,
        attempts: int = 2,
        **overrides: Any,
    ) -> T:
        """Return a validated Pydantic object. Retries once with the error fed back."""
        sys_msg = (system + "\n\n" if system else "") + (
            "Respond ONLY with valid JSON matching this schema:\n"
            + json.dumps(schema.model_json_schema())
        )
        messages = _to_messages(prompt, sys_msg)
        last_err: Optional[Exception] = None
        for _ in range(attempts):
            resp = self.chat(
                messages, response_format={"type": "json_object"}, **overrides
            )
            text = resp.text.strip().removeprefix("```json").removesuffix("```").strip()
            try:
                return schema.model_validate_json(text)
            except Exception as e:  # feed the error back and retry
                last_err = e
                messages = messages + [
                    {"role": "assistant", "content": resp.text},
                    {"role": "user", "content": f"Invalid JSON: {e}. Fix it. JSON only."},
                ]
        raise ValueError(f"Could not get valid structured output: {last_err}")

    # ---- async ------------------------------------------------------------ #
    async def achat(
        self, prompt: str | Messages, system: Optional[str] = None, **overrides: Any
    ) -> LLMResponse:
        messages = _to_messages(prompt, system)
        try:
            return self._wrap(
                await litellm.acompletion(**self._kwargs(messages, **overrides))
            )
        except Exception:
            for fb in self.fallbacks:
                try:
                    return await fb.achat(messages, **overrides)
                except Exception:
                    continue
            raise

    async def astream(
        self, prompt: str | Messages, system: Optional[str] = None, **overrides: Any
    ) -> AsyncIterator[str]:
        messages = _to_messages(prompt, system)
        resp = await litellm.acompletion(
            **self._kwargs(messages, stream=True, **overrides)
        )
        async for chunk in resp:
            delta = chunk.choices[0].delta.content if chunk.choices else None
            if delta:
                yield delta

    # ---- embeddings ------------------------------------------------------- #
    def embed(self, texts: list[str], model: Optional[str] = None) -> list[list[float]]:
        spec = PROVIDERS[self.provider]
        m = model or self.model_name
        m = m if m.startswith(spec.prefix + "/") else f"{spec.prefix}/{m}"
        kw: dict[str, Any] = {"model": m, "input": texts}
        if self.api_key:
            kw["api_key"] = self.api_key
        if self.base_url:
            kw["api_base"] = self.base_url
        return [d["embedding"] for d in litellm.embedding(**kw).data]

    # ---- helpers ---------------------------------------------------------- #
    @classmethod
    def available_providers(cls) -> list[str]:
        return list(PROVIDERS)

    def __repr__(self) -> str:
        return f"LLM(provider={self.provider!r}, model={self.model_name!r})"


# --------------------------------------------------------------------------- #
# Demo
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    import sys

    provider = sys.argv[1] if len(sys.argv) > 1 else "openai"
    llm = LLM(provider=provider)  # reads the key from the env var
    r = llm.chat("Say hello in one short sentence.")
    print(r.text, f"\n[{r.provider}/{r.model} | {r.total_tokens} tokens | ${r.cost_usd}]")