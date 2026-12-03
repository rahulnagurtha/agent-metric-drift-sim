#!/usr/bin/env python3
"""
Clean-room synthetic telemetry simulator for:
"When Agents Call Your API, Every Downstream Metric Lies"

DISCLAIMER: This script generates 100% synthetic, deterministic event streams
using transparent parametric assumptions. It contains ZERO proprietary data,
ZERO internal product telemetry, ZERO real user counts, and ZERO company-
specific identifiers. Its purpose is solely to illustrate how naive DAU/MAU,
retention, query-volume, source-growth, and SLO queries diverge from tagged
two-ledger measurements under agentic fan-out and speculative tool invocation.

Design notes:
  - Uses independent Common Random Numbers (CRN) sub-streams per traffic class
    so baseline-vs-treatment regimes inside the sensitivity sweep share the
    exact same population and exact same direct human UI traffic stream.
  - Pure Python 3 standard library; zero external dependencies required.

Usage:
  python3 agent_telemetry_sim.py
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import json
import math
import pathlib
import platform
import random
import statistics
import sys
from typing import Dict, List, Set, Tuple


# ---------------------------------------------------------------------------
# Parametric Scenario Definitions (Clean-Room Synthetic Assumptions)
# ---------------------------------------------------------------------------

CANONICAL_SEED = 20261202
MC_SEEDS = [20261202 + i * 7919 for i in range(10)]  # 10 deterministic replicates

DEFAULT_NUM_USERS = 10_000
DEFAULT_NUM_DAYS = 30
CONNECTOR_LAUNCH_DAY = 8      # Days 1..7: full 7-day baseline (human-only, Mon..Sun)
RAMP_DAYS = 4                 # Ramp Days 8..11 (25%, 50%, 75%, 100%)
STEADY_STATE_START_DAY = 11   # Days 11..30: 20 full days at 100% connector rollout
UI_OUTAGE_DAY = 17            # Injected interactive UI regression (3.0% error rate)
RETRY_STORM_DAY = 24          # Injected partner agent retry storm (healthy UI)


@dataclass(frozen=True)
class ArchetypeSpec:
    name: str
    count: int
    p_direct_day: float          # Daily probability of deliberate direct UI visit
    p_delegated_day: float       # Daily prob. of deliberate agent/MCP prompt (if linked)
    p_speculative_day: float     # Daily prob. of unrelated host prompt triggering eager probe
    p_background_day: float      # Daily prob. of scheduled background watcher/poll RPC
    linked_connector_prob: float # Fraction of accounts with an active OAuth connector grant
    avg_workspaces: int          # Representative workspace count scanned on discovery/search


ARCHETYPES: Tuple[ArchetypeSpec, ...] = (
    ArchetypeSpec(
        name="core",
        count=600,
        p_direct_day=0.68,
        p_delegated_day=0.30,
        p_speculative_day=0.32,
        p_background_day=0.14,
        linked_connector_prob=0.80,
        avg_workspaces=4,
    ),
    ArchetypeSpec(
        name="regular",
        count=1_800,
        p_direct_day=0.28,
        p_delegated_day=0.16,
        p_speculative_day=0.24,
        p_background_day=0.09,
        linked_connector_prob=0.70,
        avg_workspaces=3,
    ),
    ArchetypeSpec(
        name="occasional",
        count=2_600,
        p_direct_day=0.06,
        p_delegated_day=0.05,
        p_speculative_day=0.18,
        p_background_day=0.05,
        linked_connector_prob=0.60,
        avg_workspaces=2,
    ),
    ArchetypeSpec(
        name="dormant",
        count=5_000,
        p_direct_day=0.005,
        p_delegated_day=0.004,
        p_speculative_day=0.16,
        p_background_day=0.04,
        linked_connector_prob=0.50,
        avg_workspaces=1,
    ),
)

# Baseline RPC failure rates and incident parameters (target 99.9% SLO -> 0.10% error budget)
UI_BASE_ERROR_RATE = 0.0005      # 0.05% steady error rate (99.95% interactive availability)
AGENT_BASE_ERROR_RATE = 0.0008   # 0.08% steady error rate on healthy agent calls
UI_OUTAGE_ERROR_RATE = 0.0300    # 3.00% interactive UI regression on Day 17
RETRY_STORM_SHARE = 0.010        # 1.0% of linked accounts hit looping agent bug on Day 24
RETRY_STORM_CALLS_PER_USER = 16  # Looping retries emitted per affected account
RETRY_STORM_FAIL_RATE = 0.55     # Fraction of looping retries returning 429/500

# Write-time artifact creation probabilities
HUMAN_SOURCE_UPLOAD_PROB = 0.22
AGENT_DERIVED_NOTE_PROB = 0.35


def day_factor(day: int) -> float:
    """Balanced 7-day cadence (day 1 = Mon): exact mean (5*1.05 + 2*0.875)/7 = 1.000."""
    dow = (day - 1) % 7
    return 0.875 if dow in (5, 6) else 1.05


def rollout_fraction(
    day: int,
    launch_day: int = CONNECTOR_LAUNCH_DAY,
    ramp_days: int = RAMP_DAYS,
) -> float:
    """Fraction of connector-linked accounts activated on a given day (1-indexed)."""
    if day < launch_day:
        return 0.0
    elapsed = day - launch_day + 1
    if elapsed >= ramp_days:
        return 1.0
    return elapsed / float(ramp_days)


def build_population(seed: int) -> List[Tuple[int, str, bool, int, float]]:
    """
    Create deterministic synthetic accounts using an isolated RNG stream so all
    regimes inside a sensitivity sweep evaluate the exact same population.
    """
    prng = random.Random(seed ^ 0x101010)
    users: List[Tuple[int, str, bool, int, float]] = []
    uid = 0
    for spec in ARCHETYPES:
        for _ in range(spec.count):
            linked = prng.random() < spec.linked_connector_prob
            activation_draw = prng.random()
            if spec.name == "dormant":
                ws_count = 0 if prng.random() < 0.60 else 1  # 60% of dormant accounts are empty
            else:
                ws_count = max(1, spec.avg_workspaces + prng.choice([-1, 0, 0, 1]))
            users.append((uid, spec.name, linked, ws_count, activation_draw))
            uid += 1
    assert uid == DEFAULT_NUM_USERS, f"Expected {DEFAULT_NUM_USERS} users, got {uid}"
    return users


def simulate_retention_cohort(
    seed: int,
    speculative_scale: float,
    background_scale: float,
    delegated_scale: float,
    cohort_size: int = 2_000,
) -> Dict:
    """
    Track a fresh 2,000-account Day-0 signup cohort across offsets d = 0..28
    using Common Random Numbers (CRN) per traffic channel so true direct
    retention stays strictly identical across all regimes.
    """
    rng_pop = random.Random(seed ^ 0x5A01)
    rng_ui = random.Random(seed ^ 0x5A02)
    rng_del = random.Random(seed ^ 0x5A03)
    rng_spec = random.Random(seed ^ 0x5A04)
    rng_bg = random.Random(seed ^ 0x5A05)

    linked = [rng_pop.random() < 0.62 for _ in range(cohort_size)]
    # 20% sticky, 30% decaying, 50% one-and-done
    tiers = [
        "sticky" if x < 0.20 else ("decaying" if x < 0.50 else "churned")
        for x in (rng_pop.random() for _ in range(cohort_size))
    ]
    direct_hits: Dict[int, Set[int]] = {u: {0} for u in range(cohort_size)}
    delib_hits: Dict[int, Set[int]] = {u: {0} for u in range(cohort_size)}
    legacy_hits: Dict[int, Set[int]] = {u: {0} for u in range(cohort_size)}

    daily_curve: List[Dict[str, float]] = [
        {"day_offset": 0, "true_direct_pct": 100.0, "deliberate_pct": 100.0, "legacy_naive_pct": 100.0}
    ]
    for offset in range(1, 29):
        n_dir = n_delib = n_leg = 0
        for u in range(cohort_size):
            tier = tiers[u]
            if tier == "sticky":
                p_ui = 0.42 * math.exp(-0.015 * offset)
                p_del = min(0.95, 0.14 * delegated_scale) if linked[u] else 0.0
            elif tier == "decaying":
                p_ui = 0.26 * math.exp(-0.08 * offset)
                p_del = min(0.95, 0.06 * math.exp(-0.04 * offset) * delegated_scale) if linked[u] else 0.0
            else:
                p_ui = 0.03 * math.exp(-0.22 * offset)
                p_del = min(0.95, 0.004 * delegated_scale) if linked[u] else 0.0

            p_spec = min(0.95, 0.18 * speculative_scale) if linked[u] else 0.0
            p_bg = min(0.95, 0.05 * background_scale) if linked[u] else 0.0

            # Draw one uniform per channel unconditionally (CRN pairing)
            hit_ui = rng_ui.random() < p_ui
            hit_del = rng_del.random() < p_del
            hit_spec = rng_spec.random() < p_spec
            hit_bg = rng_bg.random() < p_bg
            if hit_ui:
                direct_hits[u].add(offset)
                n_dir += 1
            if hit_ui or hit_del:
                delib_hits[u].add(offset)
                n_delib += 1
            if hit_ui or hit_del or hit_spec or hit_bg:
                legacy_hits[u].add(offset)
                n_leg += 1
        assert n_dir <= n_delib <= n_leg <= cohort_size
        daily_curve.append({
            "day_offset": offset,
            "true_direct_pct": round(100.0 * n_dir / cohort_size, 2),
            "deliberate_pct": round(100.0 * n_delib / cohort_size, 2),
            "legacy_naive_pct": round(100.0 * n_leg / cohort_size, 2),
        })

    by_day = {}
    for d in (1, 3, 7, 14, 21, 28):
        pt = daily_curve[d]
        by_day[f"d{d}"] = {
            "true_direct_pct": pt["true_direct_pct"],
            "deliberate_pct": pt["deliberate_pct"],
            "legacy_naive_pct": pt["legacy_naive_pct"],
            "false_boost_pp": round(pt["legacy_naive_pct"] - pt["true_direct_pct"], 2),
            "multiplier_vs_direct": round(pt["legacy_naive_pct"] / max(0.01, pt["true_direct_pct"]), 2),
        }

    # Week-4 active retention (active at least once during Days 22..28)
    w4_true = 100.0 * sum(1 for u in range(cohort_size) if any(d in direct_hits[u] for d in range(22, 29))) / cohort_size
    w4_delib = 100.0 * sum(1 for u in range(cohort_size) if any(d in delib_hits[u] for d in range(22, 29))) / cohort_size
    w4_leg = 100.0 * sum(1 for u in range(cohort_size) if any(d in legacy_hits[u] for d in range(22, 29))) / cohort_size

    return {
        "cohort_size": cohort_size,
        "by_day": by_day,
        "week4_any_day_pct": {
            "true_direct_pct": round(w4_true, 2),
            "deliberate_pct": round(w4_delib, 2),
            "legacy_naive_pct": round(w4_leg, 2),
            "false_boost_pp": round(w4_leg - w4_true, 2),
        },
        "daily_curve": daily_curve,
    }


def simulate_window(
    seed: int,
    speculative_scale: float = 1.0,
    background_scale: float = 1.0,
    delegated_scale: float = 1.0,
    fanout_scale: float = 1.0,
    launch_day: int = CONNECTOR_LAUNCH_DAY,
    ramp_days: int = RAMP_DAYS,
    num_days: int = DEFAULT_NUM_DAYS,
    inject_ui_outage: bool = True,
    inject_retry_storm: bool = True,
) -> Dict:
    """
    Run a 30-day synthetic event-stream simulation for 10,000 accounts with
    separate RNG sub-streams per channel (CRN parity across regimes).
    """
    rng_dir = random.Random(seed ^ 0x20001)
    rng_del = random.Random(seed ^ 0x30002)
    rng_del_err = random.Random(seed ^ 0x30099)
    rng_spec = random.Random(seed ^ 0x40003)
    rng_bg = random.Random(seed ^ 0x50004)
    rng_storm = random.Random(seed ^ 0x60005)

    arch_by_name = {a.name: a for a in ARCHETYPES}
    users = build_population(seed)

    # 30-day active account sets (MAU)
    mau_direct: Set[int] = set()
    mau_delegated: Set[int] = set()
    mau_deliberate: Set[int] = set()
    mau_speculative: Set[int] = set()
    mau_background: Set[int] = set()
    mau_any_agent: Set[int] = set()
    mau_legacy: Set[int] = set()

    # Dormant cohort resurrection across steady-state Days 11..30 (20 days)
    dormant_ids = {u[0] for u in users if u[1] == "dormant"}
    dormant_empty_ids = {u[0] for u in users if u[1] == "dormant" and u[3] == 0}
    dormant_linked_ids = {u[0] for u in users if u[1] == "dormant" and u[2]}
    dormant_ever_direct_post: Set[int] = set()
    dormant_ever_delib_post: Set[int] = set()
    dormant_ever_legacy_post: Set[int] = set()
    dormant_empty_ever_legacy_post: Set[int] = set()

    daily_rows: List[Dict] = []

    totals = {
        "human_turns": 0,
        "delegated_prompts": 0,
        "speculative_probes": 0,
        "background_polls": 0,
        "rpc_human_ok": 0,
        "rpc_human_err": 0,
        "rpc_delegated_ok": 0,
        "rpc_delegated_err": 0,
        "rpc_speculative_ok": 0,
        "rpc_speculative_err": 0,
        "rpc_background_ok": 0,
        "rpc_background_err": 0,
        "rpc_retry_storm_ok": 0,
        "rpc_retry_storm_err": 0,
        "read_events_human": 0,
        "read_events_agent": 0,
        "sources_human_uploaded": 0,
        "sources_agent_derived": 0,
        "ws_active_pairs_direct_sum": 0,
        "ws_active_pairs_legacy_sum": 0,
    }

    for day in range(1, num_days + 1):
        cadence = day_factor(day)
        ramp = rollout_fraction(day, launch_day=launch_day, ramp_days=ramp_days)
        ui_err_p = UI_OUTAGE_ERROR_RATE if (inject_ui_outage and day == UI_OUTAGE_DAY) else UI_BASE_ERROR_RATE

        dau_direct: Set[int] = set()
        dau_delegated: Set[int] = set()
        dau_speculative: Set[int] = set()
        dau_background: Set[int] = set()
        dau_legacy_ok: Set[int] = set()

        ws_pairs_direct: Set[Tuple[int, int]] = set()
        ws_pairs_legacy: Set[Tuple[int, int]] = set()

        d_human_turns = 0
        d_del_prompts = 0
        d_spec_probes = 0
        d_bg_polls = 0
        d_ui_ok = d_ui_err = 0
        d_del_ok = d_del_err = 0
        d_spec_ok = d_spec_err = 0
        d_bg_ok = d_bg_err = 0
        d_storm_ok = d_storm_err = 0
        d_reads_human = 0
        d_reads_agent = 0
        d_src_human = 0
        d_src_agent = 0

        for uid, aname, linked, ws_count, act_draw in users:
            spec = arch_by_name[aname]
            connector_active = linked and (act_draw < ramp)

            # 1) Direct human UI session (isolated RNG stream -> invariant across sweeps)
            p_dir = min(0.98, spec.p_direct_day * cadence)
            if rng_dir.random() < p_dir:
                n_turns = (
                    1
                    + (1 if rng_dir.random() < 0.45 else 0)
                    + (1 if aname == "core" and rng_dir.random() < 0.35 else 0)
                )
                d_human_turns += n_turns
                had_ok = False
                for _ in range(n_turns):
                    calls = 2 if rng_dir.random() < 0.55 else 1
                    for _c in range(calls):
                        if rng_dir.random() < ui_err_p:
                            d_ui_err += 1
                        else:
                            d_ui_ok += 1
                            had_ok = True
                    d_reads_human += 1
                    if rng_dir.random() < HUMAN_SOURCE_UPLOAD_PROB:
                        d_src_human += 1
                if had_ok:
                    dau_direct.add(uid)
                    dau_legacy_ok.add(uid)
                    if ws_count > 0:
                        ws_id = rng_dir.randrange(ws_count)
                        ws_pairs_direct.add((uid, ws_id))
                        ws_pairs_legacy.add((uid, ws_id))

            # 2) Deliberate delegated agent/MCP prompt (Ledger 2a)
            if connector_active and delegated_scale > 0.0:
                p_del = min(0.95, spec.p_delegated_day * delegated_scale * cadence)
                if rng_del.random() < p_del:
                    n_prompts = 1 + (1 if aname == "core" and rng_del.random() < 0.40 else 0)
                    d_del_prompts += n_prompts
                    had_ok = False
                    for _ in range(n_prompts):
                        # Mirror Figure 1 fan-out (~6-7 calls/prompt):
                        # list_workspaces + n_search search_docs + read_note + retry(0..2) + optional note write
                        n_search = max(1, min(4, round((2 + (1 if ws_count >= 3 else 0)) * fanout_scale)))
                        has_note_read = 1 if rng_del.random() < 0.85 else 0
                        r_draw = rng_del.random()
                        n_retry = 2 if r_draw < 0.15 else (1 if r_draw < 0.65 else 0)
                        has_derived_write = 1 if rng_del.random() < AGENT_DERIVED_NOTE_PROB else 0
                        total_calls = 1 + n_search + has_note_read + n_retry + has_derived_write
                        reads_here = n_search + has_note_read + n_retry
                        prompt_ok = 0
                        for _c in range(total_calls):
                            if rng_del_err.random() < AGENT_BASE_ERROR_RATE:
                                d_del_err += 1
                            else:
                                d_del_ok += 1
                                prompt_ok += 1
                                had_ok = True
                        d_reads_agent += reads_here
                        if has_derived_write:
                            d_src_agent += 1
                        if prompt_ok > 0 and ws_count > 0:
                            touched_k = min(ws_count, n_search)
                            for ws_id in range(touched_k):
                                ws_pairs_legacy.add((uid, ws_id))
                    if had_ok:
                        dau_delegated.add(uid)
                        dau_legacy_ok.add(uid)

            # 3) Speculative / eager host-assistant probes (Ledger 2b)
            if connector_active and speculative_scale > 0.0:
                p_spec = min(0.95, spec.p_speculative_day * speculative_scale * cadence)
                if rng_spec.random() < p_spec:
                    n_probes = 1 + (1 if rng_spec.random() < 0.35 else 0)
                    d_spec_probes += n_probes
                    had_ok = False
                    for _ in range(n_probes):
                        # Empty accounts still receive a 200 OK list_workspaces() probe
                        base_calls = 1 if ws_count == 0 else (2 + (1 if rng_spec.random() < 0.45 else 0))
                        calls = max(1, round(base_calls * fanout_scale))
                        for _c in range(calls):
                            if rng_spec.random() < AGENT_BASE_ERROR_RATE:
                                d_spec_err += 1
                            else:
                                d_spec_ok += 1
                                had_ok = True
                        if ws_count > 0:
                            d_reads_agent += max(1, calls - 1)
                    if had_ok:
                        dau_speculative.add(uid)
                        dau_legacy_ok.add(uid)
                        for ws_id in range(ws_count):
                            ws_pairs_legacy.add((uid, ws_id))

            # 4) Autonomous background refresh / watcher polling (Ledger 2b)
            if connector_active and background_scale > 0.0:
                p_bg = min(0.95, spec.p_background_day * background_scale)
                if rng_bg.random() < p_bg:
                    d_bg_polls += 1
                    poll_calls = rng_bg.randint(2, 5)
                    had_ok = False
                    for _c in range(poll_calls):
                        if rng_bg.random() < AGENT_BASE_ERROR_RATE:
                            d_bg_err += 1
                        else:
                            d_bg_ok += 1
                            had_ok = True
                    if had_ok:
                        dau_background.add(uid)
                        dau_legacy_ok.add(uid)

            # 5) Injected partner retry storm on Day 24 (looping retries on agent endpoint)
            if (
                connector_active
                and inject_retry_storm
                and background_scale > 0.0
                and day == RETRY_STORM_DAY
                and rng_storm.random() < RETRY_STORM_SHARE
            ):
                had_storm_ok = False
                for _c in range(RETRY_STORM_CALLS_PER_USER):
                    if rng_storm.random() < RETRY_STORM_FAIL_RATE:
                        d_storm_err += 1
                    else:
                        d_storm_ok += 1
                        had_storm_ok = True
                if had_storm_ok:
                    dau_background.add(uid)
                    dau_legacy_ok.add(uid)

        # Exact set-identity invariants
        dau_deliberate = dau_direct | dau_delegated
        dau_any_agent = dau_delegated | dau_speculative | dau_background
        assert dau_legacy_ok == (dau_direct | dau_any_agent), f"Day {day}: set union mismatch"

        only_delegated = dau_delegated - dau_direct
        only_noise = (dau_speculative | dau_background) - dau_deliberate
        assert len(dau_direct) + len(only_delegated) + len(only_noise) == len(dau_legacy_ok)

        mau_direct |= dau_direct
        mau_delegated |= dau_delegated
        mau_deliberate |= dau_deliberate
        mau_speculative |= dau_speculative
        mau_background |= dau_background
        mau_any_agent |= dau_any_agent
        mau_legacy |= dau_legacy_ok

        if day >= STEADY_STATE_START_DAY:
            dormant_ever_direct_post |= (dau_direct & dormant_ids)
            dormant_ever_delib_post |= (dau_deliberate & dormant_ids)
            dormant_ever_legacy_post |= (dau_legacy_ok & dormant_ids)
            dormant_empty_ever_legacy_post |= (dau_legacy_ok & dormant_empty_ids)

        totals["human_turns"] += d_human_turns
        totals["delegated_prompts"] += d_del_prompts
        totals["speculative_probes"] += d_spec_probes
        totals["background_polls"] += d_bg_polls
        totals["rpc_human_ok"] += d_ui_ok
        totals["rpc_human_err"] += d_ui_err
        totals["rpc_delegated_ok"] += d_del_ok
        totals["rpc_delegated_err"] += d_del_err
        totals["rpc_speculative_ok"] += d_spec_ok
        totals["rpc_speculative_err"] += d_spec_err
        totals["rpc_background_ok"] += d_bg_ok
        totals["rpc_background_err"] += d_bg_err
        totals["rpc_retry_storm_ok"] += d_storm_ok
        totals["rpc_retry_storm_err"] += d_storm_err
        totals["read_events_human"] += d_reads_human
        totals["read_events_agent"] += d_reads_agent
        totals["sources_human_uploaded"] += d_src_human
        totals["sources_agent_derived"] += d_src_agent
        totals["ws_active_pairs_direct_sum"] += len(ws_pairs_direct)
        totals["ws_active_pairs_legacy_sum"] += len(ws_pairs_legacy)

        ui_total = d_ui_ok + d_ui_err
        agent_ok = d_del_ok + d_spec_ok + d_bg_ok + d_storm_ok
        agent_err = d_del_err + d_spec_err + d_bg_err + d_storm_err
        agent_total = agent_ok + agent_err
        blended_total = ui_total + agent_total
        blended_err = d_ui_err + agent_err

        daily_rows.append({
            "day": day,
            "rollout_fraction": round(ramp, 3),
            "cadence_factor": cadence,
            "dau_direct": len(dau_direct),
            "dau_delegated_total": len(dau_delegated),
            "dau_delegated_incremental": len(only_delegated),
            "dau_deliberate_dedup": len(dau_deliberate),
            "dau_speculative_total": len(dau_speculative),
            "dau_background_total": len(dau_background),
            "dau_any_agent_total": len(dau_any_agent),
            "dau_noise_only_incremental": len(only_noise),
            "dau_dormant_ghost": len(only_noise & dormant_ids),
            "dau_legacy_naive": len(dau_legacy_ok),
            "inflation_vs_direct": round(len(dau_legacy_ok) / max(1, len(dau_direct)), 4),
            "inflation_vs_deliberate": round(len(dau_legacy_ok) / max(1, len(dau_deliberate)), 4),
            "ws_pairs_direct": len(ws_pairs_direct),
            "ws_pairs_legacy": len(ws_pairs_legacy),
            "human_turns": d_human_turns,
            "delegated_prompts": d_del_prompts,
            "speculative_probes": d_spec_probes,
            "rpc_human_total": ui_total,
            "rpc_human_err": d_ui_err,
            "rpc_agent_total": agent_total,
            "rpc_agent_err": agent_err,
            "rpc_blended_total": blended_total,
            "rpc_blended_err": blended_err,
            "sli_err_pct_human": round(100.0 * d_ui_err / max(1, ui_total), 4),
            "sli_err_pct_agent": round(100.0 * agent_err / max(1, agent_total), 4) if agent_total else 0.0,
            "sli_err_pct_blended": round(100.0 * blended_err / max(1, blended_total), 4),
            "reads_human": d_reads_human,
            "reads_agent": d_reads_agent,
            "sources_human": d_src_human,
            "sources_agent_derived": d_src_agent,
        })

    pre_rows = [r for r in daily_rows if r["day"] < launch_day]
    post_rows = [r for r in daily_rows if r["day"] >= STEADY_STATE_START_DAY]
    post_clean_rows = [r for r in post_rows if r["day"] not in (UI_OUTAGE_DAY, RETRY_STORM_DAY)]

    avg_pre_direct = statistics.mean(r["dau_direct"] for r in pre_rows) if pre_rows else 0.0
    avg_post_direct = statistics.mean(r["dau_direct"] for r in post_rows)
    avg_post_delegated_total = statistics.mean(r["dau_delegated_total"] for r in post_rows)
    avg_post_delegated_inc = statistics.mean(r["dau_delegated_incremental"] for r in post_rows)
    avg_post_deliberate = statistics.mean(r["dau_deliberate_dedup"] for r in post_rows)
    avg_post_any_agent_total = statistics.mean(r["dau_any_agent_total"] for r in post_rows)
    avg_post_noise_inc = statistics.mean(r["dau_noise_only_incremental"] for r in post_rows)
    avg_post_legacy = statistics.mean(r["dau_legacy_naive"] for r in post_rows)
    avg_post_ghost_dormant = statistics.mean(r["dau_dormant_ghost"] for r in post_rows)

    post_human_turns = sum(r["human_turns"] for r in post_rows)
    post_del_prompts = sum(r["delegated_prompts"] for r in post_rows)
    post_reads_h = sum(r["reads_human"] for r in post_rows)
    post_reads_a = sum(r["reads_agent"] for r in post_rows)
    post_src_h = sum(r["sources_human"] for r in post_rows)
    post_src_a = sum(r["sources_agent_derived"] for r in post_rows)
    post_rpc_h = sum(r["rpc_human_total"] for r in post_rows)
    post_rpc_a = sum(r["rpc_agent_total"] for r in post_rows)
    post_ws_dir = statistics.mean(r["ws_pairs_direct"] for r in post_rows)
    post_ws_leg = statistics.mean(r["ws_pairs_legacy"] for r in post_rows)

    clean_rpc_h = sum(r["rpc_human_total"] for r in post_clean_rows)
    clean_rpc_a = sum(r["rpc_agent_total"] for r in post_clean_rows)

    day_ui = daily_rows[UI_OUTAGE_DAY - 1]
    day_storm = daily_rows[RETRY_STORM_DAY - 1]
    slo_budget = 0.001  # 99.9% availability target -> 0.10% error budget

    post_ui_err_total = sum(r["rpc_human_err"] for r in post_rows)
    post_ag_err_total = sum(r["rpc_agent_err"] for r in post_rows)
    post_blend_err_total = post_ui_err_total + post_ag_err_total
    post_blend_rpc_total = post_rpc_h + post_rpc_a

    cohort_ret = simulate_retention_cohort(
        seed=seed,
        speculative_scale=speculative_scale,
        background_scale=background_scale,
        delegated_scale=delegated_scale,
    )

    del_calls_per_prompt = (
        (totals["rpc_delegated_ok"] + totals["rpc_delegated_err"]) / max(1, totals["delegated_prompts"])
        if totals["delegated_prompts"] > 0
        else 0.0
    )

    pipelines = {
        "legacy_naive_all_200": {
            "label": "Legacy naive SQL (all 200 OK)",
            "avg_daily_active_users": round(avg_post_legacy, 1),
            "avg_daily_ws_pairs": round(post_ws_leg, 1),
            "mau_30d": len(mau_legacy),
            "stickiness_dau_over_mau_pct": round(100.0 * avg_post_legacy / max(1, len(mau_legacy)), 2),
            "read_events_logged_20d": post_reads_h + post_reads_a,
            "sources_logged_20d": post_src_h + post_src_a,
            "outage_day_err_pct": day_ui["sli_err_pct_blended"],
            "storm_day_err_pct": day_storm["sli_err_pct_blended"],
        },
        "dedup_only_no_origin": {
            "label": "Deduped (user_id, date) only",
            "avg_daily_active_users": round(avg_post_legacy, 1),
            "mau_30d": len(mau_legacy),
            "note": "Removes cross-workspace duplication, but cannot drop speculative probes or polls.",
        },
        "origin_only_no_intent": {
            "label": "Origin tag only (UI vs. any Agent)",
            "ledger1_human_dau": round(avg_post_direct, 1),
            "ledger2_all_agent_dau_total": round(avg_post_any_agent_total, 1),
            "ledger2_all_agent_mau_30d": len(mau_any_agent),
            "note": "Protects direct UI DAU, but blends deliberate MCP users with speculative probes on Ledger 2.",
        },
        "two_ledger_with_intent": {
            "label": "Two-ledger + invocation-intent + turn_id",
            "ledger1_human_dau": round(avg_post_direct, 1),
            "ledger1_human_mau_30d": len(mau_direct),
            "ledger1_stickiness_pct": round(100.0 * avg_post_direct / max(1, len(mau_direct)), 2),
            "ledger2a_delegated_dau_total": round(avg_post_delegated_total, 1),
            "ledger2a_delegated_incremental_not_in_ui": round(avg_post_delegated_inc, 1),
            "combined_deliberate_dau": round(avg_post_deliberate, 1),
            "combined_deliberate_mau_30d": len(mau_deliberate),
            "excluded_machine_only_dau": round(avg_post_noise_inc, 1),
            "true_human_turns_20d": post_human_turns,
            "true_deliberate_prompts_20d": post_del_prompts,
            "true_human_sources_20d": post_src_h,
            "excluded_derived_agent_notes_20d": post_src_a,
            "outage_day_ui_sli_err_pct": day_ui["sli_err_pct_human"],
            "storm_day_ui_sli_err_pct": day_storm["sli_err_pct_human"],
            "storm_day_agent_sli_err_pct": day_storm["sli_err_pct_agent"],
        },
    }

    return {
        "seed": seed,
        "params": {
            "num_users": DEFAULT_NUM_USERS,
            "num_days": num_days,
            "launch_day": launch_day,
            "ramp_days": ramp_days,
            "steady_state_window": f"Days {STEADY_STATE_START_DAY}..{num_days}",
            "speculative_scale": speculative_scale,
            "background_scale": background_scale,
            "delegated_scale": delegated_scale,
            "fanout_scale": fanout_scale,
            "dormant_total": len(dormant_ids),
            "dormant_linked": len(dormant_linked_ids),
            "dormant_empty_workspaces": len(dormant_empty_ids),
        },
        "headline": {
            "pre_rollout_avg_direct_dau": round(avg_pre_direct, 1),
            "post_rollout_avg_direct_dau": round(avg_post_direct, 1),
            "post_rollout_avg_delegated_dau_total": round(avg_post_delegated_total, 1),
            "post_rollout_avg_delegated_incremental": round(avg_post_delegated_inc, 1),
            "post_rollout_avg_deliberate_dau": round(avg_post_deliberate, 1),
            "post_rollout_avg_any_agent_total": round(avg_post_any_agent_total, 1),
            "post_rollout_avg_noise_only_dau": round(avg_post_noise_inc, 1),
            "post_rollout_avg_dormant_ghost_dau": round(avg_post_ghost_dormant, 1),
            "post_rollout_avg_legacy_dau": round(avg_post_legacy, 1),
            "dau_inflation_multiplier_vs_direct": round(avg_post_legacy / max(1.0, avg_post_direct), 3),
            "dau_inflation_multiplier_vs_deliberate": round(avg_post_legacy / max(1.0, avg_post_deliberate), 3),
            "direct_mau_30d": len(mau_direct),
            "deliberate_mau_30d": len(mau_deliberate),
            "legacy_mau_30d": len(mau_legacy),
            "mau_inflation_multiplier_vs_direct": round(len(mau_legacy) / max(1, len(mau_direct)), 3),
            "direct_stickiness_pct": round(100.0 * avg_post_direct / max(1, len(mau_direct)), 2),
            "legacy_stickiness_pct": round(100.0 * avg_post_legacy / max(1, len(mau_legacy)), 2),
            "dormant_direct_active_20d": len(dormant_ever_direct_post),
            "dormant_direct_active_20d_pct": round(100.0 * len(dormant_ever_direct_post) / len(dormant_ids), 2),
            "dormant_deliberate_active_20d": len(dormant_ever_delib_post),
            "dormant_deliberate_active_20d_pct": round(100.0 * len(dormant_ever_delib_post) / len(dormant_ids), 2),
            "dormant_legacy_active_20d": len(dormant_ever_legacy_post),
            "dormant_legacy_active_20d_pct": round(100.0 * len(dormant_ever_legacy_post) / len(dormant_ids), 2),
            "dormant_empty_legacy_active_20d": len(dormant_empty_ever_legacy_post),
            "dormant_empty_legacy_active_20d_pct": round(
                100.0 * len(dormant_empty_ever_legacy_post) / max(1, len(dormant_empty_ids)), 2
            ),
            "delegated_mean_rpcs_per_prompt": round(del_calls_per_prompt, 2),
            "clean_post_rpc_ratio_total_over_human": round(
                (clean_rpc_h + clean_rpc_a) / max(1, clean_rpc_h), 2
            ),
            "read_event_inflation_multiplier": round(
                (post_reads_h + post_reads_a) / max(1, post_reads_h), 2
            ),
            "source_upload_inflation_pct": round(100.0 * post_src_a / max(1, post_src_h), 2),
            "ws_pair_avg_direct": round(post_ws_dir, 1),
            "ws_pair_avg_legacy": round(post_ws_leg, 1),
            "ws_pair_inflation_multiplier": round(post_ws_leg / max(1.0, post_ws_dir), 2),
            "outage_day": UI_OUTAGE_DAY,
            "outage_day_ui_err_pct": day_ui["sli_err_pct_human"],
            "outage_day_blended_err_pct": day_ui["sli_err_pct_blended"],
            "outage_day_dilution_factor": round(
                day_ui["sli_err_pct_human"] / max(1e-6, day_ui["sli_err_pct_blended"]), 2
            ),
            "storm_day": RETRY_STORM_DAY,
            "storm_day_ui_err_pct": day_storm["sli_err_pct_human"],
            "storm_day_agent_err_pct": day_storm["sli_err_pct_agent"],
            "storm_day_blended_err_pct": day_storm["sli_err_pct_blended"],
            "storm_day_ui_budget_burn_x": round((day_storm["sli_err_pct_human"] / 100.0) / slo_budget, 2),
            "storm_day_blended_budget_burn_x": round((day_storm["sli_err_pct_blended"] / 100.0) / slo_budget, 2),
            "post_20d_ui_err_pct": round(100.0 * post_ui_err_total / max(1, post_rpc_h), 4),
            "post_20d_agent_err_pct": round(100.0 * post_ag_err_total / max(1, post_rpc_a), 4) if post_rpc_a else 0.0,
            "post_20d_blended_err_pct": round(100.0 * post_blend_err_total / max(1, post_blend_rpc_total), 4),
        },
        "cohort_retention": cohort_ret,
        "pipelines": pipelines,
        "totals_30d": totals,
        "daily": daily_rows,
    }


def run_monte_carlo(seeds: List[int]) -> Dict:
    """Run 10 independent seeded replicates for variance and noise-bound checks."""
    keys = [
        "pre_rollout_avg_direct_dau",
        "post_rollout_avg_direct_dau",
        "post_rollout_avg_deliberate_dau",
        "post_rollout_avg_legacy_dau",
        "dau_inflation_multiplier_vs_direct",
        "dau_inflation_multiplier_vs_deliberate",
        "direct_mau_30d",
        "legacy_mau_30d",
        "dormant_direct_active_20d_pct",
        "dormant_legacy_active_20d_pct",
        "dormant_empty_legacy_active_20d_pct",
        "clean_post_rpc_ratio_total_over_human",
        "read_event_inflation_multiplier",
        "source_upload_inflation_pct",
        "ws_pair_inflation_multiplier",
        "outage_day_ui_err_pct",
        "outage_day_blended_err_pct",
        "outage_day_dilution_factor",
        "storm_day_ui_err_pct",
        "storm_day_agent_err_pct",
        "storm_day_blended_err_pct",
    ]
    samples: Dict[str, List[float]] = {k: [] for k in keys}
    d7_t, d7_l, d28_t, d28_l, w4_t, w4_l = [], [], [], [], [], []
    for s in seeds:
        r = simulate_window(s)
        for k in keys:
            samples[k].append(float(r["headline"][k]))
        d7_t.append(r["cohort_retention"]["by_day"]["d7"]["true_direct_pct"])
        d7_l.append(r["cohort_retention"]["by_day"]["d7"]["legacy_naive_pct"])
        d28_t.append(r["cohort_retention"]["by_day"]["d28"]["true_direct_pct"])
        d28_l.append(r["cohort_retention"]["by_day"]["d28"]["legacy_naive_pct"])
        w4_t.append(r["cohort_retention"]["week4_any_day_pct"]["true_direct_pct"])
        w4_l.append(r["cohort_retention"]["week4_any_day_pct"]["legacy_naive_pct"])

    def summarize(vals: List[float]) -> Dict[str, float]:
        return {
            "mean": round(statistics.mean(vals), 3),
            "stdev": round(statistics.stdev(vals), 3) if len(vals) > 1 else 0.0,
            "min": round(min(vals), 3),
            "max": round(max(vals), 3),
        }

    out = {k: summarize(v) for k, v in samples.items()}
    out["cohort_d7_true_pct"] = summarize(d7_t)
    out["cohort_d7_legacy_pct"] = summarize(d7_l)
    out["cohort_d28_true_pct"] = summarize(d28_t)
    out["cohort_d28_legacy_pct"] = summarize(d28_l)
    out["cohort_week4_true_pct"] = summarize(w4_t)
    out["cohort_week4_legacy_pct"] = summarize(w4_l)
    return {"num_replicates": len(seeds), "seeds": seeds, "metrics": out}


def run_sensitivity_sweep(seed: int) -> List[Dict]:
    """Sweep speculative/background aggressiveness across 5 clean-room regimes (CRN-paired)."""
    regimes = [
        ("baseline_no_agent", "No connector (direct UI only)", 0.0, 0.0, 0.0, 1.0),
        ("deliberate_only", "Intentional MCP only (no eager probe)", 0.0, 0.0, 1.0, 1.0),
        ("conservative_probe", "Conservative host (0.5x speculative)", 0.5, 0.5, 1.0, 1.0),
        ("base_connector", "Default rollout (1.0x speculative)", 1.0, 1.0, 1.0, 1.0),
        ("eager_host_probe", "Eager host (2.0x speculative, 1.5x poll)", 2.0, 1.5, 1.0, 1.25),
    ]
    rows = []
    for code, label, spec_s, bg_s, del_s, fan_s in regimes:
        r = simulate_window(
            seed=seed,
            speculative_scale=spec_s,
            background_scale=bg_s,
            delegated_scale=del_s,
            fanout_scale=fan_s,
            inject_ui_outage=True,
            inject_retry_storm=(bg_s > 0.0),
        )
        h = r["headline"]
        ret = r["cohort_retention"]
        rows.append({
            "regime": code,
            "label": label,
            "speculative_scale": spec_s,
            "background_scale": bg_s,
            "delegated_scale": del_s,
            "fanout_scale": fan_s,
            "direct_dau": h["post_rollout_avg_direct_dau"],
            "deliberate_dau": h["post_rollout_avg_deliberate_dau"],
            "legacy_dau": h["post_rollout_avg_legacy_dau"],
            "dau_inflation_vs_direct": h["dau_inflation_multiplier_vs_direct"],
            "dau_inflation_vs_deliberate": h["dau_inflation_multiplier_vs_deliberate"],
            "legacy_mau_30d": h["legacy_mau_30d"],
            "dormant_legacy_active_20d_pct": h["dormant_legacy_active_20d_pct"],
            "clean_rpc_ratio": h["clean_post_rpc_ratio_total_over_human"],
            "read_event_multiplier": h["read_event_inflation_multiplier"],
            "d28_true_pct": ret["by_day"]["d28"]["true_direct_pct"],
            "d28_legacy_pct": ret["by_day"]["d28"]["legacy_naive_pct"],
            "week4_true_pct": ret["week4_any_day_pct"]["true_direct_pct"],
            "week4_legacy_pct": ret["week4_any_day_pct"]["legacy_naive_pct"],
            "outage_day_blended_err_pct": h["outage_day_blended_err_pct"],
        })
    return rows


def verify_invariants(canonical: Dict, sweep: List[Dict]) -> Dict[str, object]:
    """Self-checks confirming mathematical consistency, CRN parity, and determinism."""
    rerun = simulate_window(canonical["seed"])
    h1 = hashlib.sha256(json.dumps(canonical, sort_keys=True).encode()).hexdigest()
    h2 = hashlib.sha256(json.dumps(rerun, sort_keys=True).encode()).hexdigest()
    assert h1 == h2, "Non-deterministic simulator output detected!"

    for row in canonical["daily"]:
        if row["day"] < CONNECTOR_LAUNCH_DAY:
            assert row["dau_legacy_naive"] == row["dau_direct"], f"Day {row['day']} leak before rollout"
            assert row["rpc_agent_total"] == 0, f"Day {row['day']} non-zero agent RPC before rollout"
            assert row["inflation_vs_direct"] == 1.0
        s = row["dau_direct"] + row["dau_delegated_incremental"] + row["dau_noise_only_incremental"]
        assert s == row["dau_legacy_naive"], f"Day {row['day']} stacking mismatch"
        assert row["dau_direct"] <= row["dau_deliberate_dedup"] <= row["dau_legacy_naive"]
        assert row["dau_legacy_naive"] <= DEFAULT_NUM_USERS

    # CRN parity: direct UI DAU and cohort direct D28 must be identical across all 5 regimes!
    direct_daus = {r["direct_dau"] for r in sweep}
    assert len(direct_daus) == 1, f"CRN violation: direct_dau varied across sweep: {direct_daus}"
    d28_trues = {r["d28_true_pct"] for r in sweep}
    delib_daus = {r["deliberate_dau"] for r in sweep if r["delegated_scale"] == 1.0}
    assert len(delib_daus) == 1, f"CRN violation: deliberate_dau varied across sweep: {delib_daus}"
    assert len(d28_trues) == 1, f"CRN violation: cohort d28 varied across sweep: {d28_trues}"

    b0 = next(r for r in sweep if r["regime"] == "baseline_no_agent")
    assert b0["dau_inflation_vs_direct"] == 1.0
    assert b0["read_event_multiplier"] == 1.0

    del_only = next(r for r in sweep if r["regime"] == "deliberate_only")
    assert del_only["dau_inflation_vs_deliberate"] == 1.0, (
        f"Expected 1.0x vs deliberate for deliberate_only, got {del_only['dau_inflation_vs_deliberate']}"
    )

    scales = [r["dau_inflation_vs_direct"] for r in sweep]
    assert scales == sorted(scales), f"Inflation not monotone across regimes: {scales}"

    return {
        "deterministic_replay_match": True,
        "canonical_sha256_prefix": h1[:16],
        "crn_direct_dau_exact_parity": True,
        "pre_rollout_exact_parity": True,
        "daily_disjoint_decomposition": True,
        "baseline_no_agent_unity": True,
        "deliberate_only_zero_noise": True,
        "monotonic_regime_inflation": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Clean-room synthetic telemetry simulator for two-ledger agent analytics."
    )
    default_out = pathlib.Path(__file__).resolve().parent / "agent_telemetry_sim_output.json"
    parser.add_argument("--out", type=pathlib.Path, default=default_out, help="Path for JSON output.")
    parser.add_argument("--seed", type=int, default=CANONICAL_SEED, help="Primary random seed.")
    args = parser.parse_args()

    canonical = simulate_window(args.seed)
    mc = run_monte_carlo(MC_SEEDS)
    sweep = run_sensitivity_sweep(args.seed)
    checks = verify_invariants(canonical, sweep)

    payload = {
        "metadata": {
            "article": "When Agents Call Your API, Every Downstream Metric Lies",
            "type": "clean_room_synthetic_simulation",
            "disclaimer": (
                "100% synthetic parametric simulation using seeded Python random draws. "
                "Zero real production traffic, user counts, or proprietary telemetry."
            ),
            "python_version": sys.version.split()[0],
            "platform": platform.system(),
            "canonical_seed": args.seed,
            "num_accounts": DEFAULT_NUM_USERS,
            "num_days": DEFAULT_NUM_DAYS,
            "archetypes": [
                {
                    "name": a.name,
                    "count": a.count,
                    "p_direct_day": a.p_direct_day,
                    "p_delegated_day": a.p_delegated_day,
                    "p_speculative_day": a.p_speculative_day,
                    "p_background_day": a.p_background_day,
                    "linked_connector_prob": a.linked_connector_prob,
                }
                for a in ARCHETYPES
            ],
            "injected_incidents": {
                "baseline_window": f"Days 1..{CONNECTOR_LAUNCH_DAY - 1}",
                "connector_launch_day": CONNECTOR_LAUNCH_DAY,
                "rollout_ramp_days": RAMP_DAYS,
                "steady_state_window": f"Days {STEADY_STATE_START_DAY}..{DEFAULT_NUM_DAYS}",
                "ui_outage_day": UI_OUTAGE_DAY,
                "ui_outage_error_rate_pct": UI_OUTAGE_ERROR_RATE * 100.0,
                "retry_storm_day": RETRY_STORM_DAY,
                "retry_storm_linked_share_pct": RETRY_STORM_SHARE * 100.0,
                "retry_storm_calls_per_user": RETRY_STORM_CALLS_PER_USER,
                "retry_storm_fail_rate_pct": RETRY_STORM_FAIL_RATE * 100.0,
            },
        },
        "verification_checks": checks,
        "canonical_run": canonical,
        "monte_carlo_10_seeds": mc,
        "sensitivity_sweep": sweep,
    }

    args.out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    h = canonical["headline"]
    ret = canonical["cohort_retention"]
    print(f"Wrote {args.out}")
    print(f"All 7 invariants PASS | deterministic sha256 prefix: {checks['canonical_sha256_prefix']}")
    print()
    print("=== CANONICAL 30-DAY RUN (N=10,000 synthetic accounts, steady-state Days 11-30) ===")
    print(f"Pre-rollout avg direct DAU (Days 1-7):      {h['pre_rollout_avg_direct_dau']:>8.1f}")
    print(f"Post-rollout avg direct UI DAU (Ledger 1):  {h['post_rollout_avg_direct_dau']:>8.1f}")
    print(f"Post-rollout avg delegated DAU (total):     {h['post_rollout_avg_delegated_dau_total']:>8.1f}  (inc. not in UI: +{h['post_rollout_avg_delegated_incremental']:.1f})")
    print(f"Post-rollout avg deliberate DAU (deduped):  {h['post_rollout_avg_deliberate_dau']:>8.1f}")
    print(f"Post-rollout avg any-agent DAU (total):     {h['post_rollout_avg_any_agent_total']:>8.1f}")
    print(f"Post-rollout avg noise-only DAU (spec/bg):  {h['post_rollout_avg_noise_only_dau']:>8.1f}  (dormant ghost: {h['post_rollout_avg_dormant_ghost_dau']:.1f})")
    print(f"Post-rollout avg LEGACY naive DAU:          {h['post_rollout_avg_legacy_dau']:>8.1f}")
    print(f"Inflation vs. direct UI DAU:                {h['dau_inflation_multiplier_vs_direct']:>8.2f}x")
    print(f"Inflation vs. deliberate DAU (UI+MCP):      {h['dau_inflation_multiplier_vs_deliberate']:>8.2f}x")
    print(f"30-day MAU (direct / delib / legacy):       {h['direct_mau_30d']} / {h['deliberate_mau_30d']} / {h['legacy_mau_30d']} ({h['mau_inflation_multiplier_vs_direct']:.2f}x)")
    print(f"Stickiness DAU/MAU (direct -> legacy):      {h['direct_stickiness_pct']:.1f}% -> {h['legacy_stickiness_pct']:.1f}%")
    print(f"Dormant (5,000) active 20d direct:          {h['dormant_direct_active_20d']} ({h['dormant_direct_active_20d_pct']:.1f}%)")
    print(f"Dormant (5,000) active 20d deliberate:      {h['dormant_deliberate_active_20d']} ({h['dormant_deliberate_active_20d_pct']:.1f}%)")
    print(f"Dormant (5,000) active 20d legacy:          {h['dormant_legacy_active_20d']} ({h['dormant_legacy_active_20d_pct']:.1f}%)")
    print(f"Empty dormant ({canonical['params']['dormant_empty_workspaces']}) active 20d legacy:      {h['dormant_empty_legacy_active_20d']} ({h['dormant_empty_legacy_active_20d_pct']:.1f}%)")
    print(f"Mean delegated RPCs per MCP prompt:         {h['delegated_mean_rpcs_per_prompt']:.2f}")
    print(f"Clean-day RPC ratio (total / direct UI):    {h['clean_post_rpc_ratio_total_over_human']:.2f}x")
    print(f"Read-event 'query' inflation multiplier:    {h['read_event_inflation_multiplier']:.2f}x")
    print(f"Workspace (user,ws) pair avg (dir->leg):    {h['ws_pair_avg_direct']:.1f} -> {h['ws_pair_avg_legacy']:.1f} ({h['ws_pair_inflation_multiplier']:.2f}x)")
    print(f"Derived agent notes vs. human uploads:      +{h['source_upload_inflation_pct']:.1f}%")
    print(f"Cohort Day-7  ret. (direct -> legacy):      {ret['by_day']['d7']['true_direct_pct']:.1f}% -> {ret['by_day']['d7']['legacy_naive_pct']:.1f}% (+{ret['by_day']['d7']['false_boost_pp']:.1f} pp)")
    print(f"Cohort Day-28 ret. (direct -> legacy):      {ret['by_day']['d28']['true_direct_pct']:.1f}% -> {ret['by_day']['d28']['legacy_naive_pct']:.1f}% (+{ret['by_day']['d28']['false_boost_pp']:.1f} pp)")
    print(f"Cohort Week-4 ret. (direct -> legacy):      {ret['week4_any_day_pct']['true_direct_pct']:.1f}% -> {ret['week4_any_day_pct']['legacy_naive_pct']:.1f}% (+{ret['week4_any_day_pct']['false_boost_pp']:.1f} pp)")
    print(f"Day {UI_OUTAGE_DAY} UI outage (3.0% err injected):       UI={h['outage_day_ui_err_pct']:.2f}%  blended={h['outage_day_blended_err_pct']:.2f}%  (diluted {h['outage_day_dilution_factor']:.2f}x)")
    print(f"Day {RETRY_STORM_DAY} retry storm (agent outage):          UI={h['storm_day_ui_err_pct']:.2f}%  agent={h['storm_day_agent_err_pct']:.2f}%  blended={h['storm_day_blended_err_pct']:.2f}% ({h['storm_day_blended_budget_burn_x']:.1f}x daily budget)")
    print()
    print("=== CRN-PAIRED SENSITIVITY SWEEP (Days 11-30 avg) ===")
    for row in sweep:
        print(
            f"  {row['label']:<42} dir={row['direct_dau']:>6.1f}  delib={row['deliberate_dau']:>6.1f}  "
            f"leg={row['legacy_dau']:>6.1f} ({row['dau_inflation_vs_direct']:.2f}x / {row['dau_inflation_vs_deliberate']:.2f}x)  "
            f"rpc={row['clean_rpc_ratio']:.2f}x  d28={row['d28_true_pct']:.1f}%->{row['d28_legacy_pct']:.1f}%  "
            f"w4={row['week4_true_pct']:.1f}%->{row['week4_legacy_pct']:.1f}%  out_err={row['outage_day_blended_err_pct']:.2f}%"
        )
    print()
    print("=== 10-SEED MONTE CARLO (mean +/- sd [min, max]) ===")
    for k in (
        "pre_rollout_avg_direct_dau",
        "post_rollout_avg_direct_dau",
        "post_rollout_avg_deliberate_dau",
        "post_rollout_avg_legacy_dau",
        "dau_inflation_multiplier_vs_direct",
        "dau_inflation_multiplier_vs_deliberate",
        "dormant_legacy_active_20d_pct",
        "clean_post_rpc_ratio_total_over_human",
        "read_event_inflation_multiplier",
        "source_upload_inflation_pct",
        "outage_day_ui_err_pct",
        "outage_day_blended_err_pct",
        "outage_day_dilution_factor",
        "storm_day_ui_err_pct",
        "storm_day_agent_err_pct",
        "storm_day_blended_err_pct",
        "cohort_d7_true_pct",
        "cohort_d7_legacy_pct",
        "cohort_d28_true_pct",
        "cohort_d28_legacy_pct",
        "cohort_week4_true_pct",
        "cohort_week4_legacy_pct",
    ):
        m = mc["metrics"][k]
        print(f"  {k:<40} {m['mean']:>8.2f} +/- {m['stdev']:<6.2f} [{m['min']:.2f}, {m['max']:.2f}]")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
