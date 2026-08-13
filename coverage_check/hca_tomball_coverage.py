#!/usr/bin/env python3
"""Estimate whether HCA Houston Healthcare Tomball is likely covered for an
inpatient behavioral-health (Alzheimer's) stay under a Cigna / HealthSpring
Medicare Advantage plan in Texas.

This is a decision-support estimator, NOT an eligibility determination. It
encodes evidence gathered from public web sources (Aug 2026) into a weighted
model and prints a likelihood plus the reasoning and the exact steps that give
a binding answer. It can optionally attempt a live provider-directory lookup;
when the network blocks that, it falls back to the encoded evidence.

Run:
    python coverage_check/hca_tomball_coverage.py
    python coverage_check/hca_tomball_coverage.py --json
"""
from __future__ import annotations

import argparse
import json
from dataclasses import dataclass, field, asdict
from typing import Optional


# ---------------------------------------------------------------------------
# The scenario being evaluated
# ---------------------------------------------------------------------------
@dataclass
class Scenario:
    facility: str = "HCA Houston Healthcare Tomball"
    facility_address: str = "605 Holderrieth Blvd, Tomball, TX 77375"
    state: str = "TX"
    plan_family: str = "Cigna / HealthSpring Medicare Advantage (HealthSpring Advantage)"
    service: str = "Inpatient behavioral-health (psychiatric) stay for Alzheimer's / dementia"
    plan_type_known: bool = False  # HMO vs PPO vs SNP not specified by the user


# ---------------------------------------------------------------------------
# Evidence signals. weight = how much this moves the network-likelihood.
# value in [-1, 1]: +1 strongly supports coverage, -1 strongly against.
# ---------------------------------------------------------------------------
@dataclass
class Signal:
    name: str
    value: float          # -1..1
    weight: float         # relative importance
    note: str
    source: str


# Evidence collected 2026-08-13 from public sources (see SOURCES below).
SIGNALS = [
    Signal(
        name="HCA is a preferred/contracted Houston MA hospital system",
        value=0.85,
        weight=3.0,
        note="Houston-market Cigna-HealthSpring Medicare Advantage materials list HCA "
             "among preferred hospital systems (with Memorial Hermann, Methodist, "
             "CHI St. Luke's, Christus, Tenet). Strong signal the system is contracted.",
        source="Harris Health Cigna-HealthSpring Houston MA plan doc",
    ),
    Signal(
        name="Plan family matches the network that contracts with HCA",
        value=0.7,
        weight=2.0,
        note="Cigna's Medicare Advantage business now operates under the HealthSpring "
             "brand (HCSC acquisition, 2025->2026). 'HealthSpring Advantage Cigna "
             "Medicare' is that same Medicare Advantage network, so HCA's Cigna-"
             "HealthSpring MA contract is the relevant one.",
        source="HealthSpring / Cigna MA rebrand notices (2025-2026)",
    ),
    Signal(
        name="Facility publicly accepts Medicare + major managed-care networks",
        value=0.6,
        weight=1.5,
        note="HCA Tomball's insurance page states it accepts Medicare, Medicaid, and "
             "major commercial/managed-care networks, but warns the list changes and "
             "to verify per plan before a visit.",
        source="HCA Houston Healthcare Tomball insurance-information page",
    ),
    Signal(
        name="Facility actually operates the needed inpatient service",
        value=0.9,
        weight=2.0,
        note="Tomball opened a Senior Care Behavioral Health unit in Apr 2024: a "
             "21-bed inpatient psychiatric unit for adults 65+ led by board-certified "
             "psychiatrists. An Alzheimer's inpatient behavioral stay is squarely the "
             "population this unit serves, so the service exists and is in-scope.",
        source="Community Impact (Apr 2024) + HCA Tomball Senior Mental Health page",
    ),
    Signal(
        name="MA inpatient behavioral care requires prior authorization",
        value=-0.45,
        weight=2.0,
        note="GAO found 8 of 9 MA organizations require prior authorization for "
             "inpatient behavioral health. In-network status does NOT by itself "
             "guarantee payment: the stay must be prior-authorized as medically "
             "necessary, or the claim can be denied even at an in-network hospital.",
        source="GAO-25-107342 (Medicare Advantage behavioral-health prior auth)",
    ),
    Signal(
        name="Unknown plan type (HMO vs PPO vs SNP) adds network risk",
        value=-0.3,
        weight=1.5,
        note="Cigna-HealthSpring Texas MA plans are largely HMO, which require an "
             "in-network facility AND (often) PCP direction; a wrong-county HMO "
             "product or a narrow-network plan could exclude Tomball. Confirm the "
             "exact plan/product and its service area.",
        source="Cigna-HealthSpring TX HMO PCP requirement notes",
    ),
]


# ---------------------------------------------------------------------------
# Optional live directory probe (best-effort; network is usually blocked here)
# ---------------------------------------------------------------------------
def try_live_directory_lookup() -> Optional[dict]:
    """Attempt a live check against the Cigna/HealthSpring provider directory.

    Returns a dict describing the outcome, or None if it could not run. This is
    intentionally best-effort: in most sandboxed environments the insurer
    directory host is not reachable, so we fall back to the encoded evidence.
    """
    url = (
        "https://hcpdirectory.cigna.com/hcp-directory-router/pages/crpProviders"
        "?searchLocation=77375"
    )
    try:
        import urllib.request

        req = urllib.request.Request(url, headers={"User-Agent": "coverage-check/1.0"})
        with urllib.request.urlopen(req, timeout=8) as resp:  # noqa: S310
            body = resp.read(200_000).decode("utf-8", "ignore").lower()
        hit = "tomball" in body and "hca" in body
        return {
            "reachable": True,
            "url": url,
            "facility_mentioned": hit,
            "note": "Live directory reachable; parse the plan filter for a binding answer."
            if hit else "Live directory reachable but facility not confirmed on this page.",
        }
    except Exception as exc:  # network blocked / offline -> fall back
        return {"reachable": False, "url": url, "error": str(exc)}


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------
@dataclass
class Result:
    scenario: Scenario
    network_likelihood: float          # 0..1 that Tomball is in-network for the plan
    verdict: str
    confidence: str
    signals: list = field(default_factory=list)
    live_lookup: Optional[dict] = None
    caveats: list = field(default_factory=list)
    next_steps: list = field(default_factory=list)


def score(signals: list[Signal]) -> float:
    """Weighted mean of signal values mapped from [-1,1] to a [0,1] probability."""
    total_w = sum(s.weight for s in signals)
    weighted = sum(s.value * s.weight for s in signals) / total_w  # -1..1
    return round((weighted + 1) / 2, 3)  # -> 0..1


def evaluate(scenario: Scenario, do_live: bool = True) -> Result:
    live = try_live_directory_lookup() if do_live else None

    signals = list(SIGNALS)
    # If a live lookup positively confirms the facility, add a decisive signal.
    if live and live.get("reachable") and live.get("facility_mentioned"):
        signals = signals + [
            Signal(
                name="Live provider-directory confirms facility for ZIP 77375",
                value=0.95, weight=4.0,
                note="Cigna/HealthSpring directory returned the facility for the plan area.",
                source=live["url"],
            )
        ]

    likelihood = score(signals)

    if likelihood >= 0.72:
        verdict = ("LIKELY COVERED (in-network) — but the inpatient behavioral stay "
                   "must still be prior-authorized as medically necessary.")
        confidence = "moderate-high"
    elif likelihood >= 0.55:
        verdict = ("PROBABLY IN-NETWORK, NOT CERTAIN — verify the exact plan/product "
                   "and get prior authorization before the stay.")
        confidence = "moderate"
    else:
        verdict = ("UNCERTAIN / POSSIBLE GAP — confirm network status directly before "
                   "relying on coverage.")
        confidence = "low"

    caveats = [
        "In-network status != guaranteed payment. Cigna/HealthSpring MA almost "
        "always requires PRIOR AUTHORIZATION for an inpatient psychiatric/behavioral "
        "admission; get it before or at admission or the claim can be denied.",
        "Answer depends on the SPECIFIC plan/product (HMO vs PPO vs a dementia "
        "Special-Needs Plan) and its Texas service area. HMO plans generally pay "
        "in-network only (except emergencies) and may need PCP direction.",
        "Behavioral admissions for Alzheimer's are covered when driven by acute "
        "psychiatric/behavioral symptoms (agitation, aggression, danger to self/"
        "others) — custodial dementia care alone is generally NOT covered.",
        "Provider networks change frequently; a public-web estimate is not binding.",
    ]

    next_steps = [
        "Call the member-services number on the back of the insurance card and ask: "
        "'Is HCA Houston Healthcare Tomball (NPI/TIN on file) in-network for THIS plan "
        "for an inpatient behavioral-health admission, and what prior authorization is "
        "required?' Get a reference number.",
        "Ask HCA Tomball Senior Care Behavioral Health (281-401-7264) to run insurance "
        "verification and initiate prior authorization for the admission.",
        "Search the plan's own directory at hcpdirectory.cigna.com / healthspring.com "
        "filtered to the exact plan name and ZIP 77375.",
        "Confirm whether the plan is HMO/PPO/SNP and its service-area county; if HMO, "
        "confirm no PCP referral is needed for the admission.",
    ]

    return Result(
        scenario=scenario,
        network_likelihood=likelihood,
        verdict=verdict,
        confidence=confidence,
        signals=[asdict(s) for s in signals],
        live_lookup=live,
        caveats=caveats,
        next_steps=next_steps,
    )


SOURCES = [
    "https://www.hcahoustonhealthcare.com/locations/tomball/for-patients/insurance-information",
    "https://communityimpact.com/houston/tomball-magnolia/health-care/2024/04/15/"
    "hca-houston-healthcare-tomball-opens-first-mental-health-treatment-facility/",
    "https://www.hcahoustonhealthcare.com/locations/tomball/specialties/"
    "mental-health-and-wellness/senior-mental-health",
    "https://www.harrishealth.org/SiteCollectionDocuments/retirees/medicare-advantage-Cigna.pdf",
    "https://blog.enrollinsurance.com/2025/07/cigna-healthcare-medicare-is-now-healthspring/",
    "https://www.gao.gov/products/gao-25-107342",
    "https://hcpdirectory.cigna.com/",
]


def render_text(r: Result) -> str:
    lines = []
    lines.append("=" * 74)
    lines.append("COVERAGE LIKELIHOOD ESTIMATE (decision support, not a determination)")
    lines.append("=" * 74)
    lines.append(f"Facility : {r.scenario.facility}")
    lines.append(f"           {r.scenario.facility_address}")
    lines.append(f"Plan     : {r.scenario.plan_family}")
    lines.append(f"Service  : {r.scenario.service}")
    lines.append("")
    pct = int(round(r.network_likelihood * 100))
    lines.append(f"In-network likelihood : {pct}%   (confidence: {r.confidence})")
    lines.append(f"VERDICT : {r.verdict}")
    lines.append("")
    lines.append("Evidence weighed:")
    for s in r.signals:
        arrow = "＋" if s["value"] >= 0 else "－"
        lines.append(f"  [{arrow}] {s['name']}  (v={s['value']:+.2f}, w={s['weight']})")
        lines.append(f"        {s['note']}")
        lines.append(f"        source: {s['source']}")
    lines.append("")
    if r.live_lookup is not None:
        if r.live_lookup.get("reachable"):
            lines.append(f"Live directory probe: reachable — {r.live_lookup.get('note','')}")
        else:
            lines.append("Live directory probe: not reachable from this environment "
                         "(fell back to encoded evidence).")
        lines.append("")
    lines.append("Important caveats:")
    for c in r.caveats:
        lines.append(f"  - {c}")
    lines.append("")
    lines.append("Steps that produce a BINDING answer:")
    for i, n in enumerate(r.next_steps, 1):
        lines.append(f"  {i}. {n}")
    lines.append("")
    lines.append("Sources:")
    for u in SOURCES:
        lines.append(f"  - {u}")
    lines.append("=" * 74)
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--json", action="store_true", help="emit JSON instead of text")
    ap.add_argument("--no-live", action="store_true", help="skip the live directory probe")
    args = ap.parse_args()

    result = evaluate(Scenario(), do_live=not args.no_live)

    if args.json:
        payload = asdict(result)
        payload["sources"] = SOURCES
        print(json.dumps(payload, indent=2))
    else:
        print(render_text(result))


if __name__ == "__main__":
    main()
