"""
Conversational follow-ups grounded in the latest pipeline state.

Every user message goes to the LLM with:
  * the canonical context object (same shape as the analyzer)
  * the last 5 turns of chat history
  * three quick-question shortcuts the dashboard surfaces as buttons

If no API key is present we drop into a pattern-match heuristic — the demo
still answers coherently, just less personally.
"""
from __future__ import annotations

from typing import Optional

from ..common.config import ANTHROPIC_API_KEY, ANTHROPIC_MODEL
from ..common.state_store import latest_run, list_incidents
from .context_builder import build_context, context_as_prompt_block


SYSTEM_PROMPT = """You are an expert data engineer answering questions about a live pipeline.
You have access to a pipeline context JSON object and the user's recent chat history.

Rules:
- Always answer from the context — never invent metrics that aren't in the JSON.
- If the context doesn't contain the answer, say "I don't see that in the current run state, but…" and explain what would be needed.
- Be concise: 4 sentences max for chat replies, unless the user explicitly asks for detail.
- When citing numbers, include the units (rows, %, PSI, days).
- It's fine to suggest a follow-up question the user could ask next.
"""


QUICK_QUESTIONS = [
    "Has this happened before?",
    "Which upstream source is likely responsible?",
    "Is it safe to run downstream models right now?",
]


def _live_chat(record: dict, history: list[dict], message: str) -> dict:
    if not ANTHROPIC_API_KEY or not ANTHROPIC_API_KEY.startswith("sk-ant-"):
        raise RuntimeError("ANTHROPIC_API_KEY missing or malformed")

    from anthropic import Anthropic
    client = Anthropic(api_key=ANTHROPIC_API_KEY)

    context = build_context(record)
    system = SYSTEM_PROMPT + "\n\nPipeline context:\n```json\n" + context_as_prompt_block(context) + "\n```"

    messages: list[dict] = []
    for turn in (history or [])[-5:]:
        role = turn.get("role")
        content = turn.get("content", "")
        if role in {"user", "assistant"} and content:
            messages.append({"role": role, "content": content})
    messages.append({"role": "user", "content": message})

    resp = client.messages.create(
        model=ANTHROPIC_MODEL,
        max_tokens=600,
        system=system,
        messages=messages,
    )
    text = "".join(block.text for block in resp.content if hasattr(block, "text"))
    return {"reply": text, "source": "llm", "model": ANTHROPIC_MODEL}


def _heuristic_chat(record: dict, history: list[dict], message: str) -> dict:
    msg = (message or "").lower()
    findings = [
        f for d in record.get("detector_results", []) for f in d.get("findings", [])
    ]
    blast = record.get("blast_radius", {}) or {}

    if any(k in msg for k in ["happened before", "history", "past", "incident"]):
        incs = list_incidents(limit=20)
        if not incs:
            ans = "No prior incidents are recorded for this pipeline. This run is the first flagged event."
        else:
            ans = (
                f"There are {len(incs)} prior incidents in the history. The most recent was on "
                f"{incs[0].get('resolved_at')} with severity `{incs[0].get('severity')}`."
            )
    elif any(k in msg for k in ["upstream", "source", "responsible", "blame"]):
        cols = sorted({f.get("column") for f in findings if f.get("column")})
        ans = (
            f"The flagged columns are: {', '.join(cols) or 'none'}. The most likely upstream "
            f"source is whatever populates the first column on that list — start by inspecting "
            f"its extraction window for the current batch."
        )
    elif any(k in msg for k in ["safe", "downstream", "run", "pause"]):
        outs = blast.get("affected_outputs") or []
        if outs:
            ans = (
                f"It is NOT safe to refresh downstream models — {len(outs)} output(s) currently "
                f"depend on the affected columns: {', '.join(outs[:5])}. Pause the downstream "
                f"jobs until the upstream issue is resolved."
            )
        else:
            ans = (
                f"No downstream models are affected by the flagged columns according to the "
                f"dependency graph, so it is safe to continue downstream."
            )
    else:
        sev = record.get("summary", {}).get("overall_severity", "info")
        ans = (
            f"Current run health is {record.get('health_score')}/100 with severity `{sev}`. "
            f"{len(findings)} finding(s) across "
            f"{sum(1 for d in record.get('detector_results', []) if d.get('findings'))} detector(s). "
            f"Aggregate blast radius criticality: {blast.get('aggregate_criticality', 'unknown')}."
        )

    return {"reply": ans, "source": "heuristic", "model": None}


def chat(message: str, history: list[dict] | None = None, *, run: dict | None = None) -> dict:
    record = run or latest_run() or {}
    try:
        return _live_chat(record, history or [], message)
    except Exception as e:  # noqa: BLE001
        out = _heuristic_chat(record, history or [], message)
        out["fallback_reason"] = str(e)
        return out
