"""Environment + pipeline configuration loaded from .env (never committed)."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

from .paths import ROOT

load_dotenv(ROOT / ".env")


def env(name: str, default: str | None = None) -> str | None:
    val = os.environ.get(name, default)
    if val is None or val == "":
        return None
    return val


# LLM
ANTHROPIC_API_KEY = env("ANTHROPIC_API_KEY")
ANTHROPIC_MODEL = env("ANTHROPIC_MODEL", "claude-sonnet-4-5")

# Slack
SLACK_BOT_TOKEN = env("SLACK_BOT_TOKEN")
SLACK_CHANNEL = env("SLACK_CHANNEL", "#data-quality-alerts")

# Default pipeline identity
DEFAULT_PIPELINE_ID = env("DEFAULT_PIPELINE_ID", "yellow_taxi_monthly")

# Confidence-tier thresholds (number of completed runs)
LEARNING_RUNS = int(env("LEARNING_RUNS", "3") or 3)         # < this → learning
EARLY_RUNS = int(env("EARLY_RUNS", "8") or 8)               # >= this → full mode

# Anomaly thresholds. The plan suggests PSI bands at 0.10/0.20 (textbook
# financial-risk values). For monthly batches with real-world regulatory and
# seasonal drift, that fires too often, so we use 0.20/0.40 — still well
# below the 0.5+ PSI we get from a 15% statistical-corruption injection.
PSI_WARN = float(env("PSI_WARN", "0.20") or 0.20)
PSI_CRITICAL = float(env("PSI_CRITICAL", "0.40") or 0.40)

# Volume detector — z-score threshold over rolling baseline
VOLUME_WARN_PCT = float(env("VOLUME_WARN_PCT", "0.05") or 0.05)
VOLUME_CRITICAL_PCT = float(env("VOLUME_CRITICAL_PCT", "0.30") or 0.30)

# Duplicate detector
DUPLICATE_WARN_PCT = float(env("DUPLICATE_WARN_PCT", "0.005") or 0.005)
