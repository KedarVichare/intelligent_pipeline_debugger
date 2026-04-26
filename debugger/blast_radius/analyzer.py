"""
Blast radius analyzer.

Given a list of anomalous source columns from the detectors, walk the
dependency graph forward and return:

* directly affected dbt models
* transitively affected downstream outputs (dashboards, ML features)
* aggregate criticality (worst case across affected outputs)
* structured fields for Slack/LLM (no duplicate narrative; consumers use lists + criticality)

Pure function over the JSON graph — no side effects, no data reads.
"""
from __future__ import annotations

from typing import Iterable

from .graph import pipeline_block


CRIT_RANK = {"critical": 0, "high": 1, "medium": 2, "low": 3, "info": 4}


def _worst(criticalities: Iterable[str]) -> str:
    best = "info"
    best_rank = CRIT_RANK[best]
    for c in criticalities:
        r = CRIT_RANK.get(c, 9)
        if r < best_rank:
            best, best_rank = c, r
    return best


def analyze(pipeline_id: str, anomalous_columns: Iterable[str]) -> dict:
    block = pipeline_block(pipeline_id)
    if not block:
        return {
            "pipeline_id": pipeline_id,
            "affected_columns": list(anomalous_columns),
            "affected_models": [],
            "affected_outputs": [],
            "aggregate_criticality": "info",
        }

    cols = [c for c in anomalous_columns if c]
    src_map = block.get("source_columns", {})
    models = block.get("models", {})
    outputs = block.get("outputs", {})

    # Map source columns → which models touch them
    affected_models: set[str] = set()
    for col in cols:
        targets = src_map.get(col, [])
        for t in targets:
            mname = t.split(".", 1)[0]
            if mname in models:
                affected_models.add(mname)

    # Walk forward from those models to outputs
    affected_outputs: set[str] = set()
    for m in list(affected_models):
        for downstream in models.get(m, {}).get("feeds", []):
            if downstream in outputs:
                affected_outputs.add(downstream)
            elif downstream in models:  # transitive model→model edge
                affected_models.add(downstream)
                for further in models.get(downstream, {}).get("feeds", []):
                    if further in outputs:
                        affected_outputs.add(further)

    # Group outputs by owner & criticality
    by_owner: dict[str, list[str]] = {}
    crits: list[str] = []
    for o in affected_outputs:
        meta = outputs.get(o, {})
        owner = meta.get("owner", "Unknown")
        crits.append(meta.get("criticality", "medium"))
        by_owner.setdefault(owner, []).append(o)

    aggregate = _worst(crits) if crits else "info"

    return {
        "pipeline_id": pipeline_id,
        "affected_columns": cols,
        "affected_models": sorted(affected_models),
        "affected_outputs": sorted(affected_outputs),
        "outputs_by_owner": by_owner,
        "aggregate_criticality": aggregate,
    }
