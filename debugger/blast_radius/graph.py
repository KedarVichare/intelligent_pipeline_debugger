"""Load + query the pipeline dependency graph."""
from __future__ import annotations

import json
from functools import lru_cache
from typing import Any

import networkx as nx

from ..common.paths import DEPENDENCY_GRAPH


@lru_cache(maxsize=8)
def load_raw(path: str | None = None) -> dict:
    p = path or str(DEPENDENCY_GRAPH)
    with open(p) as f:
        return json.load(f)


def reload() -> None:
    """Drop the cache so dashboard edits to the JSON take effect."""
    load_raw.cache_clear()


def pipeline_block(pipeline_id: str) -> dict:
    raw = load_raw()
    return raw.get("pipelines", {}).get(pipeline_id, {})


def to_networkx(pipeline_id: str) -> nx.DiGraph:
    """Build a NetworkX DiGraph from the JSON spec for visualisation."""
    g = nx.DiGraph()
    block = pipeline_block(pipeline_id)
    if not block:
        return g

    g.add_node("source", kind="source", label=f"raw_trips ({pipeline_id})", criticality="info")

    for col in block.get("source_columns", {}):
        node = f"src.{col}"
        g.add_node(node, kind="column", label=col, criticality="low")
        g.add_edge("source", node)

    for model_name, info in block.get("models", {}).items():
        g.add_node(model_name, kind=info.get("kind", "model"), label=model_name, criticality="medium")
        # source columns → model
        for col, targets in block.get("source_columns", {}).items():
            for target in targets:
                if target.startswith(f"{model_name}."):
                    g.add_edge(f"src.{col}", model_name)

    for model_name, info in block.get("models", {}).items():
        for downstream in info.get("feeds", []):
            if downstream not in g.nodes:
                outputs = block.get("outputs", {})
                crit = outputs.get(downstream, {}).get("criticality", "medium")
                g.add_node(downstream, kind="output", label=downstream, criticality=crit)
            g.add_edge(model_name, downstream)

    return g
