# Agent Telemetry Simulator

Companion clean-room simulation for **"When Agents Call Your API, Every Downstream Metric Lies"** by Rahul Nagurtha.

This script generates 100% synthetic, deterministic event streams using pure Python 3 standard library modules (zero external dependencies, zero proprietary data) to compare legacy single-ledger `COUNT(DISTINCT user_id)` / blended-SLI pipelines against a two-ledger gateway architecture (Ledger 1: Human Access; Ledger 2: Agent Fan-Out).

## Requirements

- Python 3.9+ (standard library only)

## Run

```bash
python3 agent_telemetry_sim.py
```

Optional flags:

- `--seed <int>` — primary random seed (default: `20261202`)
- `--out <path>` — output JSON path (default: `agent_telemetry_sim_output.json`)

## Parametric Model Summary

- **Population:** 10,000 synthetic accounts across four tiers (600 core, 1,800 regular, 2,600 occasional, 5,000 dormant; ~60% empty) plus a paired 2,000-account Day-0 signup cohort for retention checks.
- **Horizon:** 30 simulated days — Days 1–7 direct UI baseline, Days 8–11 connector ramp (25%→100%), Days 11–30 steady state.
- **Traffic classes:** Direct UI visits, deliberate MCP prompts (mean 5.77 RPCs per turn), speculative host prefetch probes, and scheduled background polling, generated with independent Common Random Numbers (CRN) sub-streams.
- **Injected faults (99.9% availability SLO / 0.10% error budget):** Day 17 direct UI regression (3.0% error rate) and Day 24 looping agent retry bug affecting 1.0% of linked accounts.
- **Stability:** Repeated across 10 deterministic seeds (`20261202 + i * 7919`) plus a 4-regime speculative-probe sensitivity sweep.

## Reproduced Headline Results (Seed `20261202`)

| Metric | Direct UI (Ledger 1) | Combined Deliberate (UI + MCP) | Legacy Naive SQL / Blended SLI |
| --- | --- | --- | --- |
| Steady-state DAU (Days 11–30) | 1,088/day | 1,363/day (+275 incremental; 438 total delegating) | 2,418/day (**2.22x** UI, **1.77x** deliberate) |
| 10-seed DAU ratio | 1.00x | — | **2.23x ± 0.02x** UI (**1.78x ± 0.01x** deliberate) |
| Exact Day-28 cohort retention | 6.15% | 7.55% | **19.50%** (**3.2x** inflation) |
| Day 17 UI outage SLI | **2.71%** | — | **0.82%** (**3.3x** masked) |
| Day 24 agent retry storm SLI | **0.04%** | — | **3.91%** (**39x** daily error budget) |
| Sensitivity sweep (deliberate → eager) | 1,088/day (flat) | — | **1.25x → 3.04x** direct UI |
