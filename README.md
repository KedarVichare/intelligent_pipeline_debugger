# Adaptive Pipeline Intelligence Debugger

> Two systems side by side: a **Base Pipeline** (the patient) that moves NYC
> Yellow Taxi data through Airflow + dbt + DuckDB, and an **Intelligent
> Debugger** (the doctor) that watches the patient and explains what is
> wrong using zero hardcoded rules — every threshold is learned from data.

## Project layout

```
pipeline_debugger/
├── base_pipeline/                     # the patient
│   ├── dags/                          # Airflow DAG with 4 tasks + callbacks
│   ├── dbt_project/                   # staging + 3 marts (revenue, zone, hour)
│   └── data/{raw,clean,corrupted}/    # 12 months of 2024 Yellow Taxi parquet
│
├── debugger/                          # the doctor — never sees raw rows
│   ├── classifier/                    # hard-failure categoriser (DAG errors)
│   ├── profiler/                      # fingerprinter + profile store + baseline
│   ├── detectors/                     # statistical / volume / logical / freshness / duplicate
│   ├── blast_radius/                  # dependency graph + impact analyzer
│   ├── llm_engine/                    # context builder + 4-section analyzer + chat
│   ├── api/                           # FastAPI surface (10 endpoints)
│   ├── dashboard/                     # Streamlit (debugger + business)
│   ├── common/                        # shared types, paths, state store, config
│   └── state/                         # runs.json, profiles.duckdb, incidents.jsonl
│
├── docs/                              # demo script, slides, Q&A prep
└── requirements.txt                   # single env, Python 3.12
```

## Quick start

```bash
python3.12 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # add ANTHROPIC_API_KEY (Slack optional)

# 1. prepare clean + corrupted variants once
python -m base_pipeline.prepare_data

# 2. seed the baseline with all 12 clean monthly runs
python -c "
from debugger.common.paths import DATA_CLEAN
from base_pipeline.runner import run_pipeline, FailureMode
for m in ['2024-01','2024-02','2024-03','2024-04','2024-05','2024-06',
          '2024-07','2024-08','2024-09','2024-10','2024-11','2024-12']:
    run_pipeline(failure_mode=FailureMode.CLEAN.value,
                 input_path=DATA_CLEAN / f'yellow_tripdata_{m}.parquet')
"

# 3. start the debugger API
uvicorn debugger.api.server:app --reload --port 8000

# 4. start the debugger dashboard (engineer view)
streamlit run debugger/dashboard/debugger_app.py

# 5. (optional) start the business dashboard in another terminal
streamlit run debugger/dashboard/business_app.py --server.port 8502

# 6. (optional) Airflow demo
AIRFLOW_HOME=$PWD/.airflow airflow standalone   # in a separate venv
airflow dags trigger yellow_taxi_pipeline --conf '{"failure_mode":"schema_drift"}'
```

## Demo flow (5 minutes)

1. Open the **business dashboard** (`:8502`) — looks healthy, executive happy.
2. Open the **debugger dashboard** (`:8501`) — pick any of the 10 failure modes from the **control panel** at the bottom.
3. Watch the run finish in ~10s. Health gauge drops, severity flips to `critical`/`high`.
4. **Detector cards** show which of the 5 detectors fired and what they saw.
5. **Blast radius** lights up the affected source columns → dbt models → business outputs.
6. **LLM root-cause analysis** writes the 4-section incident report referencing actual PSI scores and column names.
7. **Ask follow-up questions** in the chat — "is it safe to refresh?", "has this happened before?".
8. Switch back to the **business dashboard** — it now shows the data-quality alert banner instead of pretending the numbers are fine.

## Architecture in one screen

1. **Profile** — fingerprint every column on every run, store in DuckDB.
2. **Detect** — run 5 detectors in parallel against the rolling baseline.
3. **Classify** — DAG failures get pre-categorised (schema / type / null / …).
4. **Impact** — walk the dependency graph forward to find affected dashboards.
5. **Explain** — LLM produces 4-section analysis grounded in real numbers.
6. **Alert** — Slack: hard failure immediately, soft failure ~60s after.

## Engineering principles

- **Zero hardcoded rules.** Thresholds come from PSI on rolling histograms, z-scores on summary stats, and learned correlations on the baseline.
- **Confidence tiers.** A pipeline with <3 runs is in "learning mode" — the system profiles silently. 3–7 runs → wide thresholds, warnings only. ≥8 runs → full detection.
- **Dataset-agnostic.** The detectors do not know "this is taxi data" — they would work on any tabular pipeline.
- **Privacy by design.** The LLM only ever sees statistical summaries, never raw rows.
- **Self-cleaning baseline.** Runs marked as injected failures are excluded from the rolling baseline so a single bad batch can't poison detection.

## Likely Q&A

**Q: How does the system avoid false positives on a real, gradually-shifting dataset?**
A: Three guards. (1) Detectors require ≥3 baseline samples before any soft alert fires. (2) PSI is skipped on low-cardinality / categorical columns where it's mathematically inappropriate. (3) Z-scores include a coefficient-of-variation gate so they don't fire when the baseline is nearly constant. We verified this by replaying all 12 months of 2024 NYC TLC data — every clean batch scores 100/100, no false positives.

**Q: Why DuckDB and not Postgres / Snowflake?**
A: DuckDB lets the entire demo run on a laptop in ~10s per batch with zero external dependencies — important for a hackathon. The dbt models are vanilla SQL, so swapping the adapter to Postgres or Snowflake is a one-line change in `profiles.yml`.

**Q: What does the LLM actually see?**
A: A trimmed, structured JSON context object — pipeline ID, recent health trend, detector findings (top-5 per detector), blast radius, schema diff. **Never raw rows.** The 4-section response is parsed into discrete fields so the dashboard can render it predictably.

**Q: What if Anthropic is down or unreachable?**
A: A deterministic heuristic fallback emits the same 4-section shape from the detector findings + blast radius. The dashboard never breaks; the analysis is just less personal.

**Q: How does the 60-second soft-alert deferral work?**
A: When a soft anomaly is detected, the runner schedules a Slack post via a daemon thread. The dashboard's "🔕 Mute soft alert for this run" button writes a marker file the deferred post checks before firing — engineer-in-the-loop noise control without losing the audit trail.
