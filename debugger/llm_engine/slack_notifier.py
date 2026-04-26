"""
Two-tier Slack alerting.

* notify_hard_failure(record)  — fires within seconds of a DAG task failing
* notify_soft_failure(record)  — fires once detectors + LLM finish (~60s)
* notify_run(record)           — convenience: routes by record status

If SLACK_BOT_TOKEN is unset, every function returns {sent: False, reason}.
"""
from __future__ import annotations

import threading
import time
from typing import Any

from ..common.config import SLACK_BOT_TOKEN, SLACK_CHANNEL
from ..common.state_store import is_run_muted

SOFT_ALERT_DEFERRAL_SECONDS = 60


def _client():
    if not SLACK_BOT_TOKEN:
        return None
    try:
        import ssl

        import certifi
        from slack_sdk import WebClient

        # macOS / some Python builds use a trust store that omits intermediates;
        # urllib then fails with CERTIFICATE_VERIFY_FAILED. Use certifi's
        # Mozilla CA bundle explicitly (same bundle httpx/requests use).
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        return WebClient(token=SLACK_BOT_TOKEN, ssl=ssl_context)
    except Exception:  # noqa: BLE001
        return None


def _post(blocks: list[dict], text: str) -> dict:
    client = _client()
    if client is None or not SLACK_CHANNEL:
        return {"sent": False, "reason": "SLACK_BOT_TOKEN or SLACK_CHANNEL unset"}
    try:
        resp = client.chat_postMessage(channel=SLACK_CHANNEL, text=text, blocks=blocks)
        return {"sent": True, "ts": resp.get("ts")}
    except Exception as e:  # noqa: BLE001
        return {"sent": False, "reason": f"slack post failed: {e}"}


def notify_hard_failure(record: dict) -> dict:
    failed_task = record.get("summary", {}).get("failed_task", "?")
    text = (
        f":rotating_light: *Hard failure* — `{record.get('pipeline_id')}` task "
        f"`{failed_task}` failed ({record.get('failure_class')})"
    )
    blast = record.get("blast_radius", {})
    blocks = [
        {"type": "header", "text": {"type": "plain_text", "text": "🚨 Pipeline hard failure"}},
        {"type": "section", "text": {"type": "mrkdwn", "text": text}},
        {"type": "section", "fields": [
            {"type": "mrkdwn", "text": f"*Run:* `{record.get('run_id')}`"},
            {"type": "mrkdwn", "text": f"*Class:* `{record.get('failure_class')}`"},
            {"type": "mrkdwn", "text": f"*Failed task:* `{failed_task}`"},
            {"type": "mrkdwn", "text": f"*Blast radius:* {blast.get('aggregate_criticality', 'unknown')}"},
        ]},
        {"type": "section", "text": {"type": "mrkdwn",
            "text": f"*Error:* `{(record.get('failure_message') or '')[:300]}`"}},
    ]
    return _post(blocks, text)


def notify_soft_failure(record: dict) -> dict:
    health = record.get("health_score", 100)
    blast = record.get("blast_radius", {})
    sev = record.get("summary", {}).get("overall_severity", "info")
    findings_n = sum(len(r.get("findings", [])) for r in record.get("detector_results", []))
    text = (
        f":warning: *Soft anomaly* — `{record.get('pipeline_id')}` health "
        f"score {health}/100 ({sev}, {findings_n} finding(s))"
    )
    blocks = [
        {"type": "header", "text": {"type": "plain_text", "text": "⚠️  Pipeline anomaly detected"}},
        {"type": "section", "text": {"type": "mrkdwn", "text": text}},
        {"type": "section", "fields": [
            {"type": "mrkdwn", "text": f"*Run:* `{record.get('run_id')}`"},
            {"type": "mrkdwn", "text": f"*Health:* {health}"},
            {"type": "mrkdwn", "text": f"*Severity:* {sev}"},
            {"type": "mrkdwn", "text": f"*Blast:* {blast.get('aggregate_criticality', 'unknown')}"},
        ]},
        {"type": "section", "text": {"type": "mrkdwn",
            "text": f"*Affected outputs:* {', '.join(blast.get('affected_outputs', [])) or 'none'}"}},
    ]
    return _post(blocks, text)


def _deferred_soft(record: dict, delay: int) -> None:
    """Background timer — engineer can mute the run during the window."""
    time.sleep(delay)
    run_id = record.get("run_id", "")
    if is_run_muted(run_id):
        return
    notify_soft_failure(record)


def notify_run(record: dict, *, defer_soft: bool = True) -> dict:
    """Two-tier routing:
       hard failure → fire immediately
       soft anomaly → schedule for 60s later, allowing a dashboard dismiss
       healthy      → no alert
    """
    status = record.get("status")
    if status == "failed":
        return notify_hard_failure(record)

    health = record.get("health_score") or 100
    findings = sum(len(r.get("findings", [])) for r in record.get("detector_results", []))
    if health >= 90 and findings == 0:
        return {"sent": False, "reason": "healthy run, no alert needed"}

    if defer_soft and SOFT_ALERT_DEFERRAL_SECONDS > 0:
        t = threading.Thread(
            target=_deferred_soft,
            args=(record, SOFT_ALERT_DEFERRAL_SECONDS),
            daemon=True,
            name=f"soft-alert-{record.get('run_id','?')[-8:]}",
        )
        t.start()
        return {
            "sent": False,
            "scheduled": True,
            "deferral_seconds": SOFT_ALERT_DEFERRAL_SECONDS,
            "reason": "soft alert scheduled; mute via /alerts/mute to cancel",
        }
    return notify_soft_failure(record)
