"""Rebuild data/daily.csv, monthly.csv and annual.csv from the Federal Reserve's H.10 release.

The series used to come from FRED's CSV download, which now answers 403 (blocked by its CDN). FRED's daily
DEX series are copies of the Fed's H.10 noon buying rates, and its monthly and annual series are averages of
those daily rates, so this script downloads the whole H.10 release (one zip of SDMX XML, no key), takes each
country's daily series and averages it by complete month and year (an average is rounded to 4 decimals
before any inversion, as FRED's are). Rows already in the files are kept as published (FRED's values,
including euro-area currencies replaced by the euro in 1999-2002); each run recomputes the last 31 days, the
last three complete months and the last complete year from H.10, and adds new dates.
New monthly averages can differ from FRED's in the fourth decimal. Daily values keep H.10's own text; values in
US dollars per unit (country in `inverse`) are inverted.
"""
import collections
import csv
import datetime
import io
import re
import tempfile
import zipfile
from pathlib import Path

import requests

from country_codes import country_codes, h10_series, inverse

ROOT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT_DIR / "data"
H10_URL = "https://www.federalreserve.gov/datadownload/Output.aspx?rel=H10&filetype=zip"
UA = "datahub-commons-refresh/1.0 (+https://github.com/datasets; hello@datahub.io)"
HEADER = ["Date", "Country", "Exchange rate"]


def load_h10():
    response = requests.get(H10_URL, headers={"User-Agent": UA}, timeout=120)
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as z:
        xml = z.read("H10_data.xml").decode("utf-8")
    series = {}
    for m in re.finditer(r'<kf:Series [^>]*SERIES_NAME="([^"]+)"[^>]*>(.*?)</kf:Series>', xml, re.S):
        obs = re.findall(r'OBS_STATUS="([^"]*)" OBS_VALUE="([^"]*)" TIME_PERIOD="([^"]*)"', m.group(2))
        series[m.group(1)] = [(date, value if status == "A" else None) for status, value, date in obs]
    missing = [c for c, s in h10_series.items() if s not in series]
    if missing:
        raise RuntimeError(f"H.10 release has no series for {missing}")
    return series


def fmt(country, value):
    """value: H.10's text for a daily rate, or a rounded average (float); None for no rate."""
    if value is None:
        return ""
    if country in inverse:
        return str(round(1 / float(value), 4))
    return value if isinstance(value, str) else f"{value:.4f}"


def averages(obs, length, current):
    """Average of the daily rates by period (date prefix of `length`), complete periods only."""
    groups = collections.defaultdict(list)
    for date, value in obs:
        if value is not None and date[:length] < current:
            groups[date[:length]].append(float(value))
    return {k: round(sum(v) / len(v), 4) for k, v in sorted(groups.items())}


def read(name):
    with open(DATA_DIR / name, newline="", encoding="utf-8") as f:
        return [r for r in csv.reader(f)][1:]


def merged(new_rows, old_rows, since):
    """Existing rows as published up to `since`; from `since` on, H.10's rows replace them (recent figures get
    revised, and a monthly average fetched mid-month is replaced by the full month). Countries' series are not
    extended backwards: new rows start after a country's first existing row."""
    first = {}
    for r in old_rows:
        first[r[1]] = min(first.get(r[1], "9999"), r[0])
    new_keys = {(r[0], r[1]) for r in new_rows if r[0] >= since and r[0] >= first.get(r[1], "")}
    rows = [r for r in old_rows if (r[0], r[1]) not in new_keys] + [r for r in new_rows if (r[0], r[1]) in new_keys]
    order = {c: i for i, c in enumerate(country_codes)}
    return sorted(rows, key=lambda r: (order.get(r[1], len(order)), r[0]))


def print_to_csv(output, location):
    destination = Path(location)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", newline="", delete=False, dir=destination.parent, encoding="utf-8"
    ) as tmp_file:
        writer = csv.writer(tmp_file)
        writer.writerow(HEADER)
        writer.writerows(output)
        temp_path = Path(tmp_file.name)

    temp_path.replace(destination)


series = load_h10()
today = datetime.date.today()
# A period is complete once H.10 has data past it (H.10 comes out weekly, so the calendar alone is not enough).
latest = max(d for obs in series.values() for d, _ in obs)
this_month, this_year = min(today.strftime("%Y-%m"), latest[:7]), min(str(today.year), latest[:4])
three_months_ago = (today.replace(day=1) - datetime.timedelta(days=80)).replace(day=1)
# Periods recomputed from H.10 on each run; older rows stay as published.
SINCE = {"daily": str(today - datetime.timedelta(days=31)), "monthly": str(three_months_ago),
         "annual": f"{today.year - 1}-01-01"}
daily, monthly, annual = [], [], []
for country, (d_code, m_code, a_code) in country_codes.items():
    if country not in h10_series:
        continue
    obs = series[h10_series[country]]
    if d_code:
        daily += [[date, country, fmt(country, value)] for date, value in obs]
    if m_code:
        monthly += [[f"{k}-01", country, fmt(country, v)] for k, v in averages(obs, 7, this_month).items()]
    if a_code:
        annual += [[f"{k}-01-01", country, fmt(country, v)] for k, v in averages(obs, 4, this_year).items()]
for name, rows in (("daily", daily), ("monthly", monthly), ("annual", annual)):
    if not rows:
        raise RuntimeError(f"No rows for {name} exchange rates")
    print_to_csv(merged(rows, read(f"{name}.csv"), SINCE[name]), str(DATA_DIR / f"{name}.csv"))
