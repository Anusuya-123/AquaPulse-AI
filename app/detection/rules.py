"""Engineering rules: transparent, threshold-driven checks that explain *why* a reading is unusual."""
from dataclasses import dataclass, field
from typing import List

from app.config import Thresholds


@dataclass
class RuleResult:
    points: int = 0
    reasons: List[str] = field(default_factory=list)
    leak_pattern: bool = False
    critical: bool = False


def evaluate_rules(r: dict, t: Thresholds) -> RuleResult:
    out = RuleResult()
    p, f = r["pressure"], r["flow_rate"]
    ph, temp, tank = r["ph"], r["temperature"], r["tank_level"]

    if p < t.pressure_critical:
        out.points += 40
        out.reasons.append(f"Pressure critically low ({p:.1f} PSI, limit {t.pressure_critical:.0f})")
    elif p < t.pressure_leak:
        out.points += 30
        out.reasons.append(f"Sudden pressure drop ({p:.1f} PSI, expected above {t.pressure_leak:.0f})")
    elif p < t.pressure_warn:
        out.points += 20
        out.reasons.append(f"Pressure below normal band ({p:.1f} PSI < {t.pressure_warn:.0f})")
    elif p > t.pressure_high:
        out.points += 25
        out.reasons.append(f"Over-pressure ({p:.1f} PSI > {t.pressure_high:.0f}) - burst/valve risk")
    if p < 8:
        out.critical = True
        out.reasons.append("Near-zero pressure: possible main break or supply loss")

    if f >= t.flow_surge:
        out.points += 20
        out.reasons.append(f"Unusual flow-rate increase ({f:.1f} L/min >= {t.flow_surge:.0f})")
    elif f >= t.flow_warn:
        out.points += 10
        out.reasons.append(f"Elevated flow rate ({f:.1f} L/min >= {t.flow_warn:.0f})")

    if (p < t.pressure_leak and f >= t.flow_warn) or (p < t.pressure_warn and f >= t.flow_surge):
        out.leak_pattern = True
        out.points += 25
        out.reasons.append("Abnormal pressure and flow-rate pattern (low pressure with high flow)")
    elif p < t.pressure_leak and f < t.flow_low:
        out.points += 15
        out.reasons.append("Low pressure with low flow: possible blockage or supply interruption")

    if ph < t.ph_crit_low or ph > t.ph_crit_high:
        out.points += 40
        out.critical = True
        out.reasons.append(f"pH {ph:.2f} is dangerously outside the safe range")
    elif ph < t.ph_warn_low or ph > t.ph_warn_high:
        out.points += 20
        out.reasons.append(f"pH {ph:.2f} outside {t.ph_warn_low}-{t.ph_warn_high}")

    if temp < t.temp_low or temp > t.temp_high:
        out.points += 15
        out.reasons.append(f"Temperature {temp:.1f} C outside {t.temp_low:.0f}-{t.temp_high:.0f} C")

    if tank < t.tank_critical:
        out.points += 35
        out.critical = True
        out.reasons.append(f"Tank level critically low ({tank:.1f}%)")
    elif tank < t.tank_warn:
        out.points += 15
        out.reasons.append(f"Tank level low ({tank:.1f}%)")

    if out.leak_pattern and tank < 20:
        out.critical = True
        out.reasons.append("Leak pattern combined with a falling tank level")
    out.points = min(100, out.points)
    return out
