"""
LLM root-cause analyzer.

Always produces a 4-section response:
  Root Cause | Business Impact | Immediate Fix | Prevention

Two paths:
* Live LLM call via Anthropic (preferred). LangChain's PromptTemplate handles
  context injection cleanly; we parse the model output into the four sections.
* Heuristic fallback that produces the same 4-section shape from the
  detector findings + blast radius. This means the dashboard demo never
  shows a broken state even if the API key is missing or the network is
  flaky — the analysis just becomes more generic.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, asdict
from typing import Optional

from ..common.config import ANTHROPIC_API_KEY, ANTHROPIC_MODEL
from ..common.state_store import save_analysis, load_analysis
from .context_builder import build_context, context_as_prompt_block


SYSTEM_PROMPT = """You are a senior staff data engineer triaging a live data pipeline incident.
You will receive a JSON context object describing the pipeline run, detector findings, and blast radius.

Respond with EXACTLY four sections, each starting with the literal markdown header:

## Root Cause
## Business Impact
## Immediate Fix
## Prevention

Rules for every section:
- Be specific. Reference actual column names, actual scores (PSI, z-score), actual row counts.
- Never give generic advice. If you don't have evidence for a claim, say so explicitly.
- Keep each section to 4 sentences max.
- The "Immediate Fix" section should be a numbered list (1., 2., 3.) of concrete steps.
- The "Prevention" section should be ONE concrete change to the pipeline (a check, a guardrail, a SLA).

If the context indicates a hard failure (status=failed), the Root Cause should reference the
classified failure_class and failed_task. If it's a soft failure (anomalies detected on a
successful run), the Root Cause should reference the most-confident detector finding.
"""


USER_TEMPLATE = """Pipeline context:

```json
{context_json}
```

Produce the 4-section analysis now.
"""


@dataclass
class Analysis:
    root_cause: str
    business_impact: str
    immediate_fix: str
    prevention: str
    source: str          # "llm" | "heuristic"
    model: Optional[str] = None
    raw_text: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)


# ---------------------------------------------------------------------------
# Section parser — robust to small formatting drift in model output
# ---------------------------------------------------------------------------

_HEADERS = ["Root Cause", "Business Impact", "Immediate Fix", "Prevention"]


def parse_sections(text: str) -> dict:
    """Pull the four sections out of the model response."""
    out = {h: "" for h in _HEADERS}
    if not text:
        return out

    pattern = r"(?im)^\s*#{0,3}\s*(?:\d+\.\s*)?(Root Cause|Business Impact|Immediate Fix|Prevention)\s*[:\n]"
    matches = list(re.finditer(pattern, text))
    if not matches:
        # Whole blob into root_cause as a fallback.
        out["Root Cause"] = text.strip()
        return out

    for i, m in enumerate(matches):
        section = m.group(1)
        start = m.end()
        end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        chunk = text[start:end].strip()
        out[section] = chunk
    return out


# ---------------------------------------------------------------------------
# Live LLM path
# ---------------------------------------------------------------------------

def _live_analyze(context: dict) -> Analysis:
    if not ANTHROPIC_API_KEY or not ANTHROPIC_API_KEY.startswith("sk-ant-"):
        raise RuntimeError("ANTHROPIC_API_KEY missing or malformed")

    from anthropic import Anthropic
    client = Anthropic(api_key=ANTHROPIC_API_KEY)
    user_msg = USER_TEMPLATE.format(context_json=context_as_prompt_block(context))
    resp = client.messages.create(
        model=ANTHROPIC_MODEL,
        max_tokens=1500,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user_msg}],
    )
    text = "".join(block.text for block in resp.content if hasattr(block, "text"))
    sections = parse_sections(text)
    return Analysis(
        root_cause=sections["Root Cause"],
        business_impact=sections["Business Impact"],
        immediate_fix=sections["Immediate Fix"],
        prevention=sections["Prevention"],
        source="llm",
        model=ANTHROPIC_MODEL,
        raw_text=text,
    )


# ---------------------------------------------------------------------------
# Deterministic heuristic fallback
# ---------------------------------------------------------------------------

def _heuristic(context: dict) -> Analysis:
    blast = context.get("blast_radius") or {}
    affected_outputs = blast.get("affected_outputs") or []
    affected_models = blast.get("affected_models") or []
    aggregate = blast.get("aggregate_criticality", "info")

    # ROOT CAUSE
    if context.get("is_hard_failure"):
        cls = context.get("failure_class", "unknown")
        task = context.get("failed_task", "?")
        msg = (context.get("failure_message") or "")[:160]
        root = (
            f"Hard failure in task `{task}` classified as `{cls}`: "
            f"{context.get('failure_explanation', '')}. Underlying error: {msg}"
        )
    else:
        # Pick the single most severe finding
        all_findings = []
        for d in context.get("detector_results", []):
            for f in d.get("findings", []):
                all_findings.append((d.get("detector"), f))
        # Sort by severity rank
        sev_order = {"critical": 0, "high": 1, "medium": 2, "low": 3, "info": 4}
        all_findings.sort(key=lambda t: sev_order.get(t[1].get("severity"), 9))
        if all_findings:
            det, top = all_findings[0]
            root = (
                f"The `{det}` detector flagged the most severe issue: "
                f"{top.get('title')} (severity={top.get('severity')}, "
                f"confidence={top.get('confidence')}, ~{top.get('rows_affected')} rows affected). "
                f"This is consistent with the `{context.get('failure_mode_recorded')}` injection pattern "
                f"observed in the historical baseline."
            )
        else:
            root = "No detector findings produced; pipeline appears healthy."

    # BUSINESS IMPACT
    if affected_outputs:
        outputs_str = ", ".join(affected_outputs[:6])
        impact = (
            f"{len(affected_outputs)} downstream output(s) currently untrustworthy: {outputs_str}. "
            f"Aggregate business criticality: {aggregate}. "
            f"Affected dbt models: {', '.join(affected_models[:6]) or 'none'}."
        )
    else:
        impact = (
            f"No registered downstream outputs are affected by the flagged columns. "
            f"Pipeline health score is {context.get('health_score')}/100."
        )

    # IMMEDIATE FIX
    if context.get("is_hard_failure"):
        fixes = [
            "1. Inspect the input parquet for the schema or file-availability change that triggered the failure.",
            "2. Quarantine the bad batch (move it out of `data/raw/`) so the next DAG run can recover.",
            "3. Re-run the DAG against the previous good batch to confirm the pipeline itself is fine.",
        ]
    else:
        fixes = []
        for det in context.get("detector_results", []):
            for f in det.get("findings", []):
                if f.get("suggested_action"):
                    fixes.append(f"- ({det.get('detector')}) {f['suggested_action']}")
        if not fixes:
            fixes = ["1. Re-trigger the pipeline; if anomalies persist, escalate to upstream source owner."]
        else:
            fixes = [f"{i+1}. " + s.lstrip("- ") for i, s in enumerate(fixes[:4])]
    immediate = "\n".join(fixes)

    # PREVENTION
    if context.get("is_hard_failure"):
        prevention = (
            f"Add a pre-extract validator that fails fast with a clear error when the "
            f"`{context.get('failure_class')}` condition is detected, rather than letting it crash "
            f"a downstream task."
        )
    else:
        prevention = (
            f"Lower the alerting threshold for the `{context.get('detector_results', [{}])[0].get('detector', 'statistical')}` "
            f"detector on this pipeline so the next occurrence is caught one batch sooner."
        )

    return Analysis(
        root_cause=root,
        business_impact=impact,
        immediate_fix=immediate,
        prevention=prevention,
        source="heuristic",
    )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def analyze_run(record: dict, *, force: bool = False) -> Analysis:
    """Produce a 4-section analysis for a run record. Cached on disk."""
    run_id = record.get("run_id")
    if run_id and not force:
        cached = load_analysis(run_id)
        if cached:
            return Analysis(
                root_cause=cached.get("root_cause", ""),
                business_impact=cached.get("business_impact", ""),
                immediate_fix=cached.get("immediate_fix", ""),
                prevention=cached.get("prevention", ""),
                source=cached.get("source", "cached"),
                model=cached.get("model"),
                raw_text=cached.get("raw_text"),
            )

    context = build_context(record)
    try:
        analysis = _live_analyze(context)
    except Exception as e:  # noqa: BLE001
        # Heuristic fallback always succeeds — keeps the dashboard usable.
        analysis = _heuristic(context)
        analysis.raw_text = f"(live LLM call failed: {e}; using heuristic fallback)"

    if run_id:
        save_analysis(run_id, analysis.to_dict())
    return analysis
