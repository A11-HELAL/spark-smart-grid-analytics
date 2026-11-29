"""Synthetic mini-dataset (same messy quirks as the real one) for fast code testing.

NOT real results: use it only to check that the code runs. The numbers it produces
must never be reported as findings.
"""

import math
import os
import random
from datetime import datetime, timedelta
from typing import Dict


def write_sample_csvs(out_dir: str, n_households: int = 30, days: int = 7, seed: int = 7) -> Dict[str, str]:
    rnd = random.Random(seed)
    os.makedirs(out_dir, exist_ok=True)
    start = datetime(2013, 1, 1)

    # ---- households (messy Acorn labels on purpose) ----
    acorn_pool = [
        ("ACORN-A", "Affluent"), ("ACORN-B", "Affluent"), ("ACORN-F", "Comfortable"),
        ("ACORN-J", "Comfortable"), ("ACORN-N", "Adversity"), ("ACORN-P", "Adversity"),
        ("ACORN-U", "ACORN-U"), ("ACORN-", "ACORN-U"), (" acorn-b ", "Affluent"),
    ]
    households = []
    hh_lines = ["LCLid,stdorToU,Acorn,Acorn_grouped,file"]
    for i in range(n_households):
        lcl = f"MAC{i + 1:06d}"
        tariff = "ToU" if i % 2 else "Std"
        acorn, group = rnd.choice(acorn_pool)
        households.append((lcl, tariff))
        hh_lines.append(f"{lcl},{tariff},{acorn},{group},block_0")

    # ---- weather (extra columns + different order, some missing values) ----
    w_lines = ["visibility,windBearing,temperature,time,dewPoint,pressure,apparentTemperature,windSpeed,precipType,icon,humidity,summary"]
    temps = {}
    for h in range(days * 24):
        t = start + timedelta(hours=h)
        temp = 6 + 5 * math.sin((h % 24 - 9) / 24 * 2 * math.pi) + 4 * math.sin(h / 60) + rnd.gauss(0, 0.7)
        temps[t] = temp
        temp_s = "" if rnd.random() < 0.03 else f"{temp:.2f}"
        hum_s = "" if rnd.random() < 0.03 else f"{rnd.uniform(0.5, 0.95):.2f}"
        w_lines.append(f"10.0,200,{temp_s},{t:%Y-%m-%d %H:%M:%S},3.0,1010,5.0,{rnd.uniform(1, 8):.2f},rain,cloudy,{hum_s},Mostly Cloudy")

    # ---- half-hourly meters (3-column format used in Phase 1) ----
    m_lines = ["LCLid,day,energy(kWh/hh)"]
    for lcl, tariff in households:
        base = rnd.uniform(0.08, 0.35)
        for k in range(days * 48):
            t = start + timedelta(minutes=30 * (k + 1))
            hod = t.hour + t.minute / 60
            evening = math.exp(-((hod - 18.5) ** 2) / 3.0) * (0.35 if tariff == "ToU" else 0.6)
            cold = max(0.0, 8 - temps.get(t.replace(minute=0), 8)) * 0.012
            kwh = base + evening * base * 2 + cold + rnd.gauss(0, 0.02)
            r = rnd.random()
            if r < 0.02:
                val = "Null"
            elif r < 0.025:
                val = "-0.150"
            elif r < 0.03:
                val = f"{kwh * 40:.3f}"  # meter spike
            else:
                val = f"{max(kwh, 0.005):.3f}"
            m_lines.append(f"{lcl},{t:%Y-%m-%d %H:%M:%S}.0000000,{val}")

    paths = {
        "meters": os.path.join(out_dir, "meters.csv"),
        "households": os.path.join(out_dir, "households.csv"),
        "weather": os.path.join(out_dir, "weather.csv"),
    }
    for key, lines in (("meters", m_lines), ("households", hh_lines), ("weather", w_lines)):
        with open(paths[key], "w") as f:
            f.write("\n".join(lines) + "\n")
    return paths
