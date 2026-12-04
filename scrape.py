"""
Scrape planned outages from Victoria's five electricity networks, match them
to watched client sites, and rebuild docs/.

Where each network's data comes from (traced Nov 2026 by reading what each
distributor's own public outage pages load):

    Jemena       UPCOMING: jemena.com.au planned-outages table (suburb, street,
                 date, time), up to ~3 weeks ahead. TODAY: the outage-map feed,
                 which adds the real boundary polygon once an outage starts.
    AusNet       outagetracker combined list + per-incident boundary, checked
                 against AusNet's town list and street search (verify.py).
    CitiPower,   live map feeds only. They carry an outage from the minute it
    Powercor,    starts, never before, so they sharpen the map on the day but
    United En.   cannot produce a lead in advance. No public forward feed exists.

Where each watched site is comes from the State's address register (Vicmap,
see geocode.py), with OpenStreetMap as the fallback. Every pin carries how
well it is known (address / street / suburb) and the matcher only trusts a
boundary test as far as the pin deserves: see match_clients_to_outages.

Outputs:
    docs/index.html          - interactive map (suburbs + shaded streets + clients)
    docs/affected.html       - sortable table of affected clients
    docs/affected.csv        - same data as CSV
    docs/address_check.csv   - watched sites whose address could not be pinned
    docs/data.json           - raw payload (also embedded in index.html)
    docs/_last_scrape.*      - debug snapshots, always written

Inputs:
    the Nexy CRM watch list  - /api/intake/monitored-sites (cached in .cache/nexy_sites.csv)
    .cache/chains.json       - pulled-from-OSM chains, refreshed weekly
    .cache/suburbs.json      - geocoded suburb centroids
    .cache/clients.json      - where each watched site is, and how well we know it
    .cache/vicmap_areas.json - suburb and postcode extents (refreshed twice a year)
"""
from __future__ import annotations

import csv
import io
import json
import math
import os
import re
import sys
import time
import traceback
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

import geocode as geo
from addressing import street_for_matching, strip_locality_tail


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
ROOT = Path(__file__).parent
DOCS = ROOT / "docs"
CACHE = ROOT / ".cache"
TEMPLATE = ROOT / "template.html"
AFFECTED_TEMPLATE = ROOT / "affected_template.html"
CLIENTS_CSV = ROOT / "clients.csv"  # legacy fallback only — the watch list now lives in the Nexy CRM
NEXY_SITES_URL = os.environ.get(
    "NEXY_SITES_URL",
    os.environ.get("CRM_BASE_URL", "https://crm.nexusenergy.au").rstrip("/") + "/api/intake/monitored-sites",
)
DOCS.mkdir(exist_ok=True)
CACHE.mkdir(exist_ok=True)

# Jemena removed the suburb/street table from their website (Jul 2026): the
# planned-outages page now just links to poweroutages.jemena.com.au, a map app
# fed by public JSON. That feed is geo-restricted to Australia, so from GitHub's
# overseas runners we read it via an AU-egress relay on the Nexy CRM (Vercel
# Sydney); the direct URL is kept as a fallback for local runs from AU.
JEMENA_FEED_URLS = [
    os.environ.get("JEMENA_FEED_URL", "https://crm.nexusenergy.au/api/jemena-feed"),
    "https://poweroutages.jemena.com.au/data/all-outages.json",
]

# The table came back (found Nov 2026). Jemena's planned-outages page renders
# an "ElectricityPlannedOutagesBlock" from this JSON: one row per suburb +
# street with Date ("03-Dec"), Time ("1030-1500") and Status. It is the ONLY
# place Jemena publishes outages before the day itself: the map feed above
# lists an event once it is under way and never earlier, which is why this map
# showed no upcoming Jemena outages from Jul to Nov 2026 while the table was
# quietly publishing ~170 of them. Not geo-restricted, so no relay needed.
JEMENA_PLANNED_URL = os.environ.get(
    "JEMENA_PLANNED_URL", "https://www.jemena.com.au/api/ElectricityOutage/electricity-outage"
)

OVERPASS_ENDPOINTS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
    "https://overpass.private.coffee/api/interpreter",
    "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
    "https://overpass.openstreetmap.ru/api/interpreter",
]
OVERPASS_ATTEMPTS_PER_ENDPOINT = 2
OVERPASS_BACKOFF_SECONDS = 8
OVERPASS_TIMEOUT = (30, 180)  # (connect, read) seconds for Overpass requests

NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
NOMINATIM_REVERSE_URL = "https://nominatim.openstreetmap.org/reverse"
REPO_URL = os.environ.get("REPO_URL", "https://github.com/Nexus-Energy393/jemena-outages")
USER_AGENT = f"jemena-outage-map/2.0 (+{REPO_URL})"
MELBOURNE_TZ = timezone(timedelta(hours=10))


def melbourne_now() -> datetime:
    """Melbourne wall-clock time as a naive datetime, daylight saving included.
    (MELBOURNE_TZ above is a fixed +10:00, an hour slow from October to April;
    it is kept only because feed timestamps are serialised with it and the CRM
    reads them as the wall-clock times they are.)"""
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Australia/Melbourne")).replace(tzinfo=None)
    except Exception:
        return datetime.now(MELBOURNE_TZ).replace(tzinfo=None)


# Chains to pull from OSM. Each entry is an Overpass tag filter and a label.
# Refreshed weekly; cached the rest of the time.
CHAINS = [
    # ---------- Fast food ----------
    ("McDonald's", '["amenity"="fast_food"]["brand"~"McDonald",i]'),
    ("Hungry Jack's", '["amenity"="fast_food"]["brand"~"Hungry",i]'),
    ("KFC", '["amenity"="fast_food"]["brand"~"^KFC$",i]'),
    ("Subway", '["amenity"="fast_food"]["brand"~"Subway",i]'),
    ("Domino's", '["amenity"="fast_food"]["brand"~"Domino",i]'),
    ("Pizza Hut", '["amenity"="fast_food"]["brand"~"Pizza Hut",i]'),
    ("Red Rooster", '["amenity"="fast_food"]["brand"~"Red Rooster",i]'),
    ("Oporto", '["amenity"="fast_food"]["brand"~"Oporto",i]'),
    ("Nando's", '["amenity"="fast_food"]["brand"~"Nando",i]'),
    ("Grill'd", '["amenity"="fast_food"]["brand"~"Grill",i]'),
    ("Guzman y Gomez", '["amenity"="fast_food"]["brand"~"Guzman",i]'),
    ("Mad Mex", '["amenity"="fast_food"]["brand"~"Mad Mex",i]'),
    ("Zambrero", '["amenity"="fast_food"]["brand"~"Zambrero",i]'),
    ("Schnitz", '["amenity"="fast_food"]["brand"~"Schnitz",i]'),
    ("Sushi Hub", '["amenity"="fast_food"]["brand"~"Sushi Hub",i]'),
    ("Sushi Sushi", '["amenity"="fast_food"]["brand"~"Sushi Sushi",i]'),
    ("Boost Juice", '["amenity"="fast_food"]["brand"~"Boost",i]'),
    ("Muffin Break", '["amenity"="cafe"]["brand"~"Muffin Break",i]'),
    ("Michel's Patisserie", '["amenity"="cafe"]["brand"~"Michel",i]'),
    ("Donut King", '["amenity"="cafe"]["brand"~"Donut King",i]'),

    # ---------- Supermarkets ----------
    ("Aldi", '["shop"="supermarket"]["brand"~"^ALDI$",i]'),
    ("Coles", '["shop"="supermarket"]["brand"~"^Coles$",i]'),
    ("Woolworths", '["shop"="supermarket"]["brand"~"Woolworths",i]'),
    ("IGA", '["shop"="supermarket"]["brand"~"^IGA$",i]'),
    ("FoodWorks", '["shop"="supermarket"]["brand"~"FoodWorks",i]'),
    ("Foodland", '["shop"="supermarket"]["brand"~"Foodland",i]'),
    ("Costco", '["shop"~"supermarket|wholesale"]["brand"~"Costco",i]'),

    # ---------- Big-box / department / large retail ----------
    ("Kmart", '["shop"="department_store"]["brand"~"^Kmart$",i]'),
    ("Target", '["shop"="department_store"]["brand"~"^Target$",i]'),
    ("Big W", '["shop"="department_store"]["brand"~"Big W",i]'),
    ("IKEA", '["shop"~"furniture|department_store"]["brand"~"IKEA",i]'),
    ("Harvey Norman", '["shop"~"furniture|electronics|department_store"]["brand"~"Harvey Norman",i]'),
    ("The Good Guys", '["shop"~"electronics|appliance"]["brand"~"Good Guys",i]'),
    ("JB Hi-Fi", '["shop"~"electronics"]["brand"~"JB Hi",i]'),
    ("Spotlight", '["shop"]["brand"~"Spotlight",i]'),
    ("Anaconda", '["shop"]["brand"~"Anaconda",i]'),
    ("BCF", '["shop"]["brand"~"BCF",i]'),
    ("Rebel Sport", '["shop"="sports"]["brand"~"Rebel",i]'),
    ("Fantastic Furniture", '["shop"="furniture"]["brand"~"Fantastic",i]'),
    ("Snooze", '["shop"="furniture"]["brand"~"Snooze",i]'),
    ("Forty Winks", '["shop"="furniture"]["brand"~"Forty Winks",i]'),
    ("Domayne", '["shop"]["brand"~"Domayne",i]'),
    ("Freedom", '["shop"="furniture"]["brand"~"Freedom",i]'),
    ("Bing Lee", '["shop"]["brand"~"Bing Lee",i]'),

    # ---------- Hardware / auto ----------
    ("Bunnings", '["shop"~"hardware|doityourself"]["brand"~"Bunnings",i]'),
    ("Mitre 10", '["shop"~"hardware|doityourself"]["brand"~"Mitre 10",i]'),
    ("Total Tools", '["shop"~"hardware|doityourself|trade"]["brand"~"Total Tools",i]'),
    ("Sydney Tools", '["shop"~"hardware|doityourself|trade"]["brand"~"Sydney Tools",i]'),
    ("Officeworks", '["shop"]["brand"~"Officeworks",i]'),
    ("Autobarn", '["shop"~"car_parts"]["brand"~"Autobarn",i]'),
    ("Repco", '["shop"~"car_parts"]["brand"~"Repco",i]'),
    ("Supercheap Auto", '["shop"~"car_parts"]["brand"~"Supercheap",i]'),

    # ---------- Liquor (refrigerated) ----------
    ("BWS", '["shop"~"alcohol|wine"]["brand"~"BWS",i]'),
    ("Dan Murphy's", '["shop"~"alcohol|wine"]["brand"~"Dan Murphy",i]'),
    ("First Choice Liquor", '["shop"~"alcohol|wine"]["brand"~"First Choice",i]'),
    ("Liquorland", '["shop"~"alcohol|wine"]["brand"~"Liquorland",i]'),
    ("Vintage Cellars", '["shop"~"alcohol|wine"]["brand"~"Vintage Cellars",i]'),

    # ---------- Pharmacies ----------
    ("Chemist Warehouse", '["amenity"="pharmacy"]["brand"~"Chemist Warehouse",i]'),
    ("Priceline Pharmacy", '["amenity"="pharmacy"]["brand"~"Priceline",i]'),
    ("TerryWhite Chemmart", '["amenity"="pharmacy"]["brand"~"TerryWhite",i]'),
    ("Amcal", '["amenity"="pharmacy"]["brand"~"Amcal",i]'),
    ("My Chemist", '["amenity"="pharmacy"]["brand"~"My Chemist",i]'),

    # ---------- Pet supplies ----------
    ("Petbarn", '["shop"="pet"]["brand"~"Petbarn",i]'),
    ("Petstock", '["shop"="pet"]["brand"~"Petstock",i]'),

    # ---------- Petrol stations ----------
    ("7-Eleven", '["amenity"="fuel"]["brand"~"7-Eleven",i]'),
    ("BP", '["amenity"="fuel"]["brand"~"^BP$",i]'),
    ("Shell", '["amenity"="fuel"]["brand"~"Shell",i]'),
    ("Caltex", '["amenity"="fuel"]["brand"~"Caltex",i]'),
    ("Ampol", '["amenity"="fuel"]["brand"~"Ampol",i]'),
    ("Mobil", '["amenity"="fuel"]["brand"~"Mobil",i]'),
    ("United Petroleum", '["amenity"="fuel"]["brand"~"United",i]'),
    ("Liberty", '["amenity"="fuel"]["brand"~"Liberty",i]'),
    ("Puma Energy", '["amenity"="fuel"]["brand"~"Puma",i]'),

    # ---------- Gyms (24-hour / large) ----------
    ("Anytime Fitness", '["leisure"="fitness_centre"]["brand"~"Anytime Fitness",i]'),
    ("Snap Fitness", '["leisure"="fitness_centre"]["brand"~"Snap Fitness",i]'),
    ("Plus Fitness", '["leisure"="fitness_centre"]["brand"~"Plus Fitness",i]'),
    ("Fitness First", '["leisure"="fitness_centre"]["brand"~"Fitness First",i]'),
    ("Goodlife Health Clubs", '["leisure"="fitness_centre"]["brand"~"Goodlife",i]'),

    # ---------- Aged care (life-safety) ----------
    ("Aged care", '["amenity"="social_facility"]["social_facility:for"~"senior",i]'),
    ("Aged care", '["amenity"="nursing_home"]'),

    # ---------- Industrial: cold storage / food / glass / kilns ----------
    # These tag patterns capture facilities tagged in OSM by industrial type.
    # Coverage varies — OSM is patchy on industrial tagging — but what's there
    # is real. Note: we deliberately don't catch the ultra-broad
    # ["man_made"="works"] without a product filter, because that would return
    # thousands of irrelevant works (mines, scrap yards, etc.) AND tends to
    # cause Overpass to timeout.
    ("Cold storage facility", '["industrial"="cold_storage"]'),
    ("Cold storage facility", '["building"="warehouse"]["industrial"="cold_storage"]'),
    ("Food manufacturing", '["industrial"~"food|dairy|meat|brewery|bakery|abattoir",i]'),
    ("Food manufacturing", '["man_made"="works"]["product"~"food|dairy|meat|beverage",i]'),
    ("Glass manufacturing", '["industrial"~"glass",i]'),
    ("Glass manufacturing", '["man_made"="works"]["product"~"glass",i]'),
    ("Kiln / ceramics", '["man_made"="kiln"]'),
    ("Kiln / ceramics", '["industrial"~"ceramic|pottery|brick",i]'),

    # ---------- Shopping centre containers ----------
    ("Shopping centre", '["shop"="mall"]'),
]

# Bounding box covering Jemena's electricity service area
# (Melbourne north and west). Tightened a bit beyond the suburb spread
# we've seen, so a new outlier suburb still falls inside.
# Bounding box for the OSM chain pull. Sized to cover roughly 200km from
# Carrum Downs — matches Ausnet's MAX_DISTANCE_KM filter so chain stores
# in eastern/northern Victoria are also captured.
JEMENA_BBOX = (-39.9, 142.6, -36.3, 147.8)  # south, west, north, east

CHAINS_REFRESH_DAYS = 7
BUFFER_METRES = 100  # "possibly affected" radius around shaded streets
# A lead raised from a pin that has since been corrected is not closed while
# the corrected pin is still this close to the AusNet boundary and AusNet's
# own street search lists the site's street: boundaries are drawn loosely
# (measured Dec 2026: the street is listed for 43% of sites 100 to 200 m
# outside one, 16% beyond 500 m). verify.py makes the call.
KEEP_LEAD_METRES = 250

# Default minimum outage duration (hours) to consider a client a generator-hire
# opportunity. Per-client values in clients.csv override this. Set to 0 to
# include every affected client regardless of outage length.
DEFAULT_MIN_HOURS = 6.0


# ---------------------------------------------------------------------------
# Street-name normalisation
# ---------------------------------------------------------------------------
ABBR = {
    "ST": "Street", "RD": "Road", "AVE": "Avenue", "DR": "Drive",
    "CT": "Court", "CRES": "Crescent", "CCT": "Circuit", "WAY": "Way",
    "PL": "Place", "PDE": "Parade", "HWY": "Highway", "BVD": "Boulevard",
    "GR": "Grove", "CL": "Close", "LANE": "Lane", "LOOP": "Loop",
    # Short forms used by the poweroutages.jemena.com.au feed
    "AV": "Avenue", "TCE": "Terrace", "ESP": "Esplanade", "GDNS": "Gardens",
    "BLVD": "Boulevard", "CIR": "Circle", "CRT": "Court",
}


def normalise_street(raw: str) -> str:
    s = raw.strip().upper()
    s = re.sub(r"\bSTREET ST\b", "ST", s)
    s = re.sub(r"\bST ST\b", "ST", s)
    parts = s.split()
    if not parts:
        return ""
    out = [
        ABBR[p] if i == len(parts) - 1 and p in ABBR else p.title()
        for i, p in enumerate(parts)
    ]
    return "-".join(w[:1].upper() + w[1:] for w in " ".join(out).split("-"))


def norm_key(s: str) -> str:
    # "MT ALEXANDER RD" (Jemena) and "Mount Alexander Road" (OSM, the CRM) are
    # the same street; without this the busiest roads never matched.
    k = re.sub(r"\s+", " ", s.strip().lower())
    return re.sub(r"^mt\.? ", "mount ", k)


def extract_street_from_address(address: str, suburb: str = "", postcode: str = "") -> str:
    """'123 Sydney Rd' -> 'Sydney Road'. Best-effort.

    The address parser goes first: it reads 'Retail 1 45 to 49 Main Road' and
    '292-298 Sydney Road, BRUNSWICK, 3056', which the plain strip below left
    as 'Retail 1 45 To 49 Main Road' and 'Sydney Road, Brunswick, 3056', so
    neither ever matched a street an outage named."""
    if not address:
        return ""
    parsed = street_for_matching(address, suburb, postcode)
    if parsed:
        return parsed
    s = address.strip()
    # Strip leading number/range like '123' or '123-125' or 'Shop 4, 123'
    s = re.sub(r"^(shop|unit|suite)\s*\w+\s*,?\s*", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^\d+[a-z]?(\s*[-/]\s*\d+[a-z]?)?\s*", "", s)
    return normalise_street(s)


def _format_outage_display(dt) -> str:
    return dt.strftime("%a %d %b, %I:%M %p").replace(" 0", " ")


def _format_outage_end_display(dt) -> str:
    return dt.strftime("%I:%M %p").lstrip("0")


# ---------------------------------------------------------------------------
# Date / time
# ---------------------------------------------------------------------------
MONTHS = {m: i for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}


def parse_date_str(s: str) -> datetime | None:
    m = re.match(r"(\d{1,2})[- ]([A-Za-z]+)", s.strip())
    if not m:
        return None
    day = int(m.group(1))
    month_name = m.group(2)[:3].title()
    if month_name not in MONTHS:
        return None
    month = MONTHS[month_name]
    today = datetime.now(MELBOURNE_TZ).date()
    for year in [today.year, today.year + 1, today.year - 1]:
        try:
            dt = datetime(year, month, day, tzinfo=MELBOURNE_TZ)
        except ValueError:
            continue
        days_ahead = (dt.date() - today).days
        if -30 <= days_ahead <= 200:
            return dt
    try:
        return datetime(today.year, month, day, tzinfo=MELBOURNE_TZ)
    except ValueError:
        return None


def parse_time_range(s: str):
    m = re.match(r"(\d{3,4})\s*[-–]\s*(\d{3,4})", s.strip())
    if not m:
        return None, None

    def hm(chunk: str):
        chunk = chunk.zfill(4)
        return int(chunk[:2]), int(chunk[2:])

    return hm(m.group(1)), hm(m.group(2))


# ---------------------------------------------------------------------------
# Geometry helpers
# ---------------------------------------------------------------------------
def haversine_m(lat1, lng1, lat2, lng2):
    R = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))


def point_to_segment_m(plat, plng, alat, alng, blat, blng):
    """Approx distance from point to segment in metres (small-area flat projection)."""
    # Project to local metres using equirectangular at midpoint latitude
    lat_mid = (alat + blat) / 2.0
    cos_mid = math.cos(math.radians(lat_mid))
    mx = (plng - alng) * 111320.0 * cos_mid
    my = (plat - alat) * 110540.0
    bx = (blng - alng) * 111320.0 * cos_mid
    by = (blat - alat) * 110540.0
    bb = bx * bx + by * by
    if bb < 1e-9:
        return math.hypot(mx, my)
    t = max(0.0, min(1.0, (mx * bx + my * by) / bb))
    dx, dy = mx - t * bx, my - t * by
    return math.hypot(dx, dy)


def point_to_polyline_m(plat, plng, coords):
    """Min distance from point (plat, plng) to a polyline given as [[lat,lng],...]."""
    best = math.inf
    for (a, b) in zip(coords, coords[1:]):
        d = point_to_segment_m(plat, plng, a[0], a[1], b[0], b[1])
        if d < best:
            best = d
    return best


def polyline_bbox(coords):
    lats = [c[0] for c in coords]
    lngs = [c[1] for c in coords]
    return min(lats), min(lngs), max(lats), max(lngs)


def bbox_expand(bbox, margin_m):
    s, w, n, e = bbox
    dlat = margin_m / 110540.0
    dlng = margin_m / (111320.0 * math.cos(math.radians((s + n) / 2)))
    return s - dlat, w - dlng, n + dlat, e + dlng


def point_in_bbox(plat, plng, bbox):
    s, w, n, e = bbox
    return s <= plat <= n and w <= plng <= e


# ---------------------------------------------------------------------------
# Scraping — v2: Jemena's outage-map JSON feed (the website table is gone)
# ---------------------------------------------------------------------------
SOURCE_HEALTH: dict[str, dict] = {}


def _note_health(source: str, ok: bool, count: int, detail: str = "") -> None:
    """Per-source result for docs/health.json and the run's annotations."""
    SOURCE_HEALTH[source] = {"ok": ok, "count": count, "detail": detail}


def _fetch_live_feed():
    """Jemena's outage-map feed: events under way or just finished, with the
    real boundary polygon. Returns the raw event list, or raises."""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-AU,en;q=0.9",
        "Referer": "https://poweroutages.jemena.com.au/",
    }
    data = None
    last_err = None
    for url in JEMENA_FEED_URLS:
        print(f"[scrape] fetching {url}", flush=True)
        try:
            resp = requests.get(url, headers=headers, timeout=60)
            if not resp.ok:
                # Surface WHY we were refused (a CloudFront geo-restriction
                # names itself in the body) so failed runs diagnose themselves.
                body = (resp.text or "")[:300].replace("\n", " ")
                print(f"[scrape] HTTP {resp.status_code}; x-cache={resp.headers.get('x-cache')}; body: {body}", flush=True)
            resp.raise_for_status()
            data = resp.json()
            break
        except Exception as e:
            last_err = e
            print(f"[scrape] source failed ({e}); trying next", flush=True)
    if data is None:
        raise RuntimeError(f"All Jemena feed sources failed: {last_err}")
    try:
        (DOCS / "_last_scrape_raw.json").write_text(json.dumps(data, indent=2), encoding="utf-8")
    except Exception:
        pass
    if not isinstance(data, list):
        raise RuntimeError("Unexpected Jemena feed shape (expected a JSON list of events).")
    if data and not any(isinstance(ev, dict) and "Type" in ev for ev in data):
        raise RuntimeError("Jemena feed schema changed: events no longer carry a Type field.")
    return data


def _fetch_planned_table():
    """Jemena's upcoming planned-outages table. Returns the row list, or raises."""
    print(f"[scrape] fetching {JEMENA_PLANNED_URL}", flush=True)
    resp = requests.get(
        JEMENA_PLANNED_URL, timeout=60,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
            "Referer": "https://www.jemena.com.au/outages/electricity-outages/planned-outages",
        },
    )
    resp.raise_for_status()
    data = resp.json()
    rows = (data.get("Outages") or data.get("outages")) if isinstance(data, dict) else None
    if not isinstance(rows, list):
        raise RuntimeError("Jemena planned-outages table changed shape (no Outages list).")
    if rows and not all(k in rows[0] for k in ("Suburb", "Street", "Date", "Time")):
        raise RuntimeError(f"Jemena planned-outages table changed columns: {sorted(rows[0])}")
    try:
        (DOCS / "_last_planned_table.json").write_text(json.dumps(data, indent=2), encoding="utf-8")
    except Exception:
        pass
    return rows


def _parse_planned_table(rows, now=None):
    """Table rows -> the suburb+street entries the pipeline uses. Rows carry no
    event id or polygon, so matching falls back to street name + suburb (and
    street geometry for near misses). Cancelled rows are kept: that is how a
    cancellation reaches the CRM and closes the lead."""
    now = now or melbourne_now()
    out = []
    skipped_past = skipped_bad = 0
    for row in rows:
        if not isinstance(row, dict):
            continue
        suburb = (row.get("Suburb") or "").strip()
        street = (row.get("Street") or "").strip()
        date_dt = parse_date_str(row.get("Date") or "")
        sh, eh = parse_time_range(row.get("Time") or "")
        if not suburb or not street or date_dt is None or sh is None or eh is None:
            skipped_bad += 1
            continue
        day = date_dt.replace(tzinfo=None)
        start_dt = day.replace(hour=sh[0], minute=sh[1])
        end_dt = day.replace(hour=eh[0], minute=eh[1])
        if end_dt <= start_dt:
            end_dt = end_dt + timedelta(days=1)
        if end_dt < now:
            skipped_past += 1
            continue  # already over: nothing to sell, nothing to warn about
        out.append({
            "suburb": suburb.upper(),
            "street_raw": street,
            "street": normalise_street(street),
            "start_dt": start_dt,
            "end_dt": end_dt,
            "start_display": start_dt.strftime("%a %d %b, %I:%M %p").replace(" 0", " "),
            "end_display": end_dt.strftime("%I:%M %p").lstrip("0"),
            "status": (row.get("Status") or "Scheduled").strip() or "Scheduled",
            "event_id": None,
            "polygon": [],
            "customers": None,
        })
    print(f"[scrape] planned table: {len(rows)} rows, {len(out)} upcoming "
          f"({skipped_past} already over, {skipped_bad} unreadable)", flush=True)
    return out


def scrape_outages():
    """Jemena planned outages from both of its public sources.

    The planned-outages table is the forward view (weeks ahead, no polygon);
    the outage-map feed is the today view (polygon, customers, event id). An
    outage that is in both is taken from the feed, which is the richer record.
    Either source can fail without sinking the run; both failing raises.
    """
    live, table = [], []
    live_err = table_err = None
    try:
        data = _fetch_live_feed()
        live = _parse_feed(data)
        planned = sum(1 for ev in data if isinstance(ev, dict) and ev.get("Type") == "Planned")
        print(f"[scrape] map feed: {len(data)} events, {planned} planned, "
              f"{len(live)} suburb/street entries", flush=True)
        _note_health("jemena-map-feed", True, len(live))
    except Exception as e:
        live_err = e
        print(f"::warning::Jemena outage-map feed failed: {e}", flush=True)
        _note_health("jemena-map-feed", False, 0, str(e))
    try:
        table = _parse_planned_table(_fetch_planned_table())
        _note_health("jemena-planned-table", True, len(table),
                     "" if table else "table returned no upcoming outages")
        if not table:
            # Jemena always has work booked. An empty table is how the last
            # silent failure looked (Jul 2026), so say so where it is seen.
            print("::warning::Jemena planned-outages table returned no upcoming outages", flush=True)
    except Exception as e:
        table_err = e
        print(f"::warning::Jemena planned-outages table failed: {e}", flush=True)
        _note_health("jemena-planned-table", False, 0, str(e))
    if live_err and table_err:
        raise RuntimeError(f"Both Jemena sources failed: feed: {live_err}; table: {table_err}")

    covered = {(o["suburb"], norm_key(o["street"]), o["start_dt"].date()) for o in live}
    fresh = [o for o in table if (o["suburb"], norm_key(o["street"]), o["start_dt"].date()) not in covered]
    if len(fresh) != len(table):
        print(f"[scrape] {len(table) - len(fresh)} table rows already in the map feed (kept the feed's polygon)", flush=True)
    return live + fresh


def _parse_feed_time(s):
    """'2026-07-08T07:30:00' (naive, Melbourne local) -> datetime, else None."""
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).replace(tzinfo=None)
    except Exception:
        return None


def _extract_polygon(ev):
    """Pull the de-energisation boundary as [[lat, lng], ...] from a feed event.

    Jemena publishes the actual outage boundary (a tight ~15-20 point polygon,
    not a loose octagon) in two mirrored forms — ImpactedArea (list of
    {Latitude, Longitude}) and ImpactedAreaGeoJson (GeoJSON [lng, lat]). We
    prefer ImpactedArea; on live events without it, the current-state GeoJSON is
    the fallback. Returns [] when the event carries no geometry.
    """
    ia = ev.get("ImpactedArea")
    if isinstance(ia, list) and ia:
        ring = ia[0] if (ia and isinstance(ia[0], list)) else ia
        pts = []
        for p in ring:
            if isinstance(p, dict) and "Latitude" in p and "Longitude" in p:
                try:
                    pts.append([float(p["Latitude"]), float(p["Longitude"])])
                except (TypeError, ValueError):
                    pass
        if len(pts) >= 3:
            return pts
    gj = ev.get("ImpactedAreaGeoJson")
    if isinstance(gj, dict):
        geom = gj.get("geometry") or {}
        coords = geom.get("coordinates")
        if geom.get("type") == "Polygon" and coords:
            ring = coords[0]
        elif geom.get("type") == "MultiPolygon" and coords and coords[0]:
            ring = coords[0][0]
        else:
            ring = None
        if ring:
            pts = []
            for p in ring:
                if isinstance(p, (list, tuple)) and len(p) >= 2:
                    try:
                        pts.append([float(p[1]), float(p[0])])  # GeoJSON is [lng, lat]
                    except (TypeError, ValueError):
                        pass
            if len(pts) >= 3:
                return pts
    return []


def _parse_feed(events):
    """Map feed events to the shape the rest of the pipeline expects — one
    entry per suburb+street. Each entry now also carries the event's actual
    de-energisation polygon (when published) and a shared event id, so client
    matching can test true point-in-zone containment instead of shading whole
    named streets across a suburb."""
    out = []
    for idx, ev in enumerate(events):
        if not isinstance(ev, dict) or ev.get("Type") != "Planned":
            continue
        status = (ev.get("Status") or "Scheduled").strip()
        if status.lower() in {"complete", "completed", "cancelled"}:
            continue
        start_dt = _parse_feed_time(ev.get("PlannedStartTime"))
        end_dt = _parse_feed_time(ev.get("PlannedEndTime"))
        if start_dt is None:
            continue
        if end_dt is None:
            end_dt = start_dt + timedelta(hours=8)
        if end_dt <= start_dt:
            end_dt = end_dt + timedelta(days=1)
        event_id = str(ev.get("EventId") or f"idx{idx}")
        polygon = _extract_polygon(ev)
        for sub in ev.get("ImpactedSuburbs") or []:
            if not isinstance(sub, dict):
                continue
            name = (sub.get("SuburbName") or "").strip()
            if not name:
                continue
            for street in sub.get("Streets") or []:
                street = (street or "").strip()
                if not street:
                    continue
                out.append({
                    "suburb": name.upper(),
                    "street_raw": street,
                    "street": normalise_street(street),
                    "start_dt": start_dt,
                    "end_dt": end_dt,
                    "start_display": start_dt.strftime("%a %d %b, %I:%M %p").replace(" 0", " "),
                    "end_display": end_dt.strftime("%I:%M %p").lstrip("0"),
                    "status": status,
                    "event_id": event_id,
                    "polygon": polygon,
                    "customers": ev.get("ImpactedCustomers"),
                })
    return out


def _parse_table(rows):
    out = []
    for row in rows:
        if len(row) < 6:
            continue
        cells = [c["text"] for c in row[:6]]
        suburb_text, street, date_str, day_str, time_str, status = cells
        if not suburb_text or suburb_text.strip().lower() in {"suburb", "location"}:
            continue
        date_dt = parse_date_str(date_str)
        if date_dt is None:
            continue
        sh, eh = parse_time_range(time_str)
        if sh is None or eh is None:
            continue
        start_dt = date_dt.replace(hour=sh[0], minute=sh[1])
        end_dt = date_dt.replace(hour=eh[0], minute=eh[1])
        if end_dt <= start_dt:
            end_dt = end_dt + timedelta(days=1)
        out.append({
            "suburb": suburb_text.strip().upper(),
            "street_raw": street.strip(),
            "street": normalise_street(street),
            "start_dt": start_dt,
            "end_dt": end_dt,
            "start_display": start_dt.strftime("%a %d %b, %I:%M %p").replace(" 0", " "),
            "end_display": end_dt.strftime("%I:%M %p").lstrip("0"),
            "status": (status.strip() or "Scheduled"),
        })
    return out


# ---------------------------------------------------------------------------
# Caches
# ---------------------------------------------------------------------------
def load_cache(name):
    f = CACHE / name
    if f.exists():
        try:
            return json.loads(f.read_text())
        except Exception:
            pass
    return {}


def save_cache(name, data):
    (CACHE / name).write_text(json.dumps(data, indent=2, sort_keys=True))


# ---------------------------------------------------------------------------
# Geocoding
# ---------------------------------------------------------------------------
# Plausibility guards: Nominatim happily returns the Victoria *state* centroid
# (a paddock near Serpentine) for junk queries, and interstate suburbs like
# "Victoria Point" QLD for others. 21 clients once sat stacked on that paddock.
VIC_LAT_RANGE = (-39.3, -33.8)
VIC_LNG_RANGE = (140.5, 150.5)
_STATE_CENTROID = (-36.5986, 144.678)


def _valid_vic_loc(lat, lng):
    if not (VIC_LAT_RANGE[0] <= lat <= VIC_LAT_RANGE[1] and VIC_LNG_RANGE[0] <= lng <= VIC_LNG_RANGE[1]):
        return False
    if abs(lat - _STATE_CENTROID[0]) < 0.01 and abs(lng - _STATE_CENTROID[1]) < 0.01:
        return False  # generic "Victoria, Australia" match — useless
    return True


class OsmUnavailable(RuntimeError):
    """The OpenStreetMap search did not answer. Not the same as "no match"."""


def nominatim(query: str, retries=2, details: bool = False, strict: bool = False, limit: int = 1):
    """One search. Returns the top hit or None (with limit > 1: the list of
    hits, possibly empty). With strict=True a search that could not be made
    raises OsmUnavailable, so the caller can tell "nothing there" from "could
    not ask" and not write a site off on a network blip."""
    params = {"q": query, "format": "json", "limit": max(1, int(limit)), "countrycodes": "au"}
    if details:
        params["addressdetails"] = 1
    for attempt in range(retries + 1):
        try:
            r = requests.get(
                NOMINATIM_URL,
                params=params,
                headers={"User-Agent": USER_AGENT, "Accept-Language": "en-AU"},
                timeout=30,
            )
            r.raise_for_status()
            j = r.json()
            time.sleep(1.2)
            if limit > 1:
                return list(j or [])
            return j[0] if j else None
        except Exception as e:
            print(f"[nominatim] {query!r} attempt {attempt+1} failed: {e}", flush=True)
            time.sleep(2)
    if strict:
        raise OsmUnavailable(query)
    return [] if limit > 1 else None


UNLOCATED_RETRY_DAYS = 7


def _unlocated_stamp() -> dict:
    return {"unlocated": True, "at": melbourne_now().date().isoformat()}


def _unlocated_fresh(entry) -> bool:
    """True while a remembered 'could not locate' is still young enough to
    trust. ~170 watched sites sit interstate or carry an address Nominatim
    cannot place; re-asking for every one of them on every run was 8 of each
    run's 13 minutes. Fixing the address in the CRM changes the cache key, so
    a corrected site is retried on the very next run regardless."""
    if not isinstance(entry, dict) or not entry.get("unlocated"):
        return False
    try:
        age = (melbourne_now().date() - datetime.strptime(entry.get("at", ""), "%Y-%m-%d").date()).days
    except ValueError:
        return False
    return age < UNLOCATED_RETRY_DAYS


def geocode_suburb(name):
    name = (name or "").strip()
    if not name:
        return None  # empty query would match "Victoria, Australia" = state centroid
    cache = load_cache("suburbs.json")
    if name.upper() in cache:
        loc = cache[name.upper()]
        if _valid_vic_loc(loc.get("lat", 0), loc.get("lng", 0)):
            return loc
        if _unlocated_fresh(loc):
            return None
    print(f"[geocode-suburb] {name}", flush=True)
    r = nominatim(f"{name}, Victoria, Australia")
    if not r:
        return None  # lookup failed (network): not a verdict, ask again next run
    loc = {"lat": float(r["lat"]), "lng": float(r["lon"])}
    if not _valid_vic_loc(loc["lat"], loc["lng"]):
        print(f"[geo-quality] suburb {name!r} geocoded outside Victoria — rejected", flush=True)
        cache[name.upper()] = _unlocated_stamp()
        save_cache("suburbs.json", cache)
        return None
    cache[name.upper()] = loc
    save_cache("suburbs.json", cache)
    return loc


# ---------------------------------------------------------------------------
# Where a watched site is
# ---------------------------------------------------------------------------
# geocode.py does the real work (the State's address register). This section
# is the fallback ladder around it and the bookkeeping in .cache/clients.json:
#
#   address          the building. Vicmap address point, a corner, or an
#                    OpenStreetMap match on the premises itself.
#   street           the right road, position along it unknown.
#   suburb-fallback  only the suburb is known; the pin is the middle of it.
#   unlocated        nothing usable. The site is left off the map.
#
# Anything short of "address" is looked up again every APPROX_RETRY_DAYS, in
# case the address has been fixed in the register or OpenStreetMap; fixing it
# in the CRM changes the cache key and is picked up on the very next run.
APPROX_RETRY_DAYS = 30
MOVED_PIN_MIN_M = 100          # a pin that moved further than this remembers where it was
MOVED_PIN_KEEP_DAYS = 30       # ...for this long (see match_clients_to_outages)
_NOMINATIM_AREA = {"suburb", "locality", "town", "city", "village", "hamlet", "postcode", "administrative",
                   "neighbourhood", "quarter", "state", "county", "municipality", "region", "city_district",
                   "borough", "district", "province", "country", "isolated_dwelling", "square"}


def _client_cache_key(c) -> str:
    return f"{c.get('address','')}|{c.get('suburb','')}|{c.get('postcode','')}|{c.get('name','')}".upper()


def _days_since(stamp) -> int:
    try:
        return (melbourne_now().date() - datetime.strptime(stamp or "", "%Y-%m-%d").date()).days
    except ValueError:
        return 10 ** 6


def _pin_located(entry) -> bool:
    return (isinstance(entry, dict) and not entry.get("unlocated")
            and _valid_vic_loc(entry.get("lat", 0), entry.get("lng", 0)))


def _pin_needs_lookup(entry) -> bool:
    """True when a site should go (back) to the geocoder this run."""
    if not isinstance(entry, dict):
        return True
    if entry.get("v") != geo.GEOCODER_VERSION or entry.get("pending"):
        return True                                   # placed by the old free-text search, or half done
    if entry.get("unlocated"):
        return not _unlocated_fresh(entry)
    if not _valid_vic_loc(entry.get("lat", 0), entry.get("lng", 0)):
        return True
    if entry.get("geocoded") != "address":
        return _days_since(entry.get("at")) >= APPROX_RETRY_DAYS
    return False


_COMPASS = frozenset({"NORTH", "SOUTH", "EAST", "WEST"})


def _same_road(site, osm_road: str) -> bool:
    """Is the road OpenStreetMap gives a hit the road the site's address names?"""
    from addressing import parse_address as _parse, types_compatible
    theirs = _parse(osm_road or "").road
    ours = [r for r in (site.parsed.road, site.parsed.cross) if r]
    squash = lambda n: re.sub(r"[^A-Z0-9]", "", n.upper())  # noqa: E731
    if ours and osm_road and not theirs:
        # "Lakeside Link" on its own does not read as a road; next to ours it does.
        return any(squash(osm_road) == squash(f"{v} {r.type}") for r in ours for v in r.name_variants())
    if not theirs or not ours:
        return False
    # "Geelong St" may be Geelong Road; Lakeside Link is not Lakeside Boulevard.
    ours = [r for r in ours if not r.type or not theirs.type or types_compatible(r.type, theirs.type)]
    names = {squash(v) for v in theirs.name_variants()}
    if any(names & {squash(v) for v in r.name_variants()} for r in ours):
        return True
    # "3895 Gippsland Highway" is on the South Gippsland Highway.
    bare = lambda n: frozenset(n.split()) - _COMPASS  # noqa: E731
    return any(bare(theirs.name) and bare(theirs.name) == bare(r.name) for r in ours)


# Words that say what kind of place something is, not which one.
_PLACE_WORDS = {"SHOPPING", "CENTRE", "CENTER", "THE", "SC", "MALL", "PLAZA", "WESTFIELD", "STOCKLAND", "CITY",
                "CENTRAL", "VILLAGE", "TOWN", "SQUARE", "MARKETPLACE", "AND"}
_CENTRE_WORDS = {"SHOPPING", "CENTRE", "CENTER", "SC", "MALL", "PLAZA", "WESTFIELD", "STOCKLAND", "VILLAGE",
                 "MARKETPLACE", "ARCADE"}
_BRAND_WORDS = {"THE", "AND", "PTY", "LTD", "AUSTRALIA", "GROUP", "STORE", "STORES"}
# Words that are never the name of a place on their own.
_NOT_A_PLACE = _COMPASS | {"CENTRAL", "VIC", "VICTORIA", "NSW", "QLD", "SA", "WA", "TAS", "NT", "ACT", "AUSTRALIA",
                           "SHOP", "UNIT", "LEVEL", "GROUND", "FLOOR", "LOT", "TENANCY", "SUITE"}
_NOT_A_PLACE = _NOT_A_PLACE - {"CENTRAL"}             # "Box Hill Central" is a place
_OSM_LOCALITY_KEYS = ("suburb", "town", "village", "hamlet", "city_district", "neighbourhood", "quarter",
                      "locality", "city", "municipality")


def _name_tokens(text: str, drop=frozenset()) -> set:
    """'McDonald's (24 hr)' -> {'MCDONALDS'}."""
    text = re.sub(r"\(.*?\)", " ", text or "")
    text = re.sub(r"\bS/C\b\.?", " SHOPPING CENTRE ", text, flags=re.IGNORECASE)
    text = re.sub("['\u2019`]", "", text.upper())
    return {t for t in re.split(r"[^A-Z0-9]+", text) if t} - set(drop)


def _is_the_place(asked: str, found: str) -> bool:
    """Is the thing OpenStreetMap found the place that was asked for, and not
    something more particular? 'Westfield Knox' is 'Knox City Shopping
    Centre'; 'BP Warrnambool' is not 'BP One Stop - Warrnambool'."""
    a_all, f_all = _name_tokens(asked), _name_tokens(found)
    if "SC" in a_all:
        a_all = (a_all - {"SC"}) | {"SHOPPING", "CENTRE"}
    a, f = a_all - _PLACE_WORDS, f_all - _PLACE_WORDS
    if not f_all:
        return False
    if a and f:
        return f <= a
    return not a and not f and (f_all <= a_all or a_all <= f_all)   # "Central Square" and nothing else


def _osm_hit_name(r) -> str:
    addr = r.get("address") or {}
    return r.get("name") or addr.get(r.get("type") or "") or addr.get(r.get("class") or "") or ""


def _osm_house_numbers(text) -> tuple | None:
    """'58-82' -> (58, 82), '25' -> (25, 25), 'LOT 3' -> None."""
    nums = [int(n) for n in re.findall(r"\d+", str(text or ""))][:2]
    if not nums or not re.match(r"\s*\d", str(text)):
        return None
    return (min(nums), max(nums))


def _classify_nominatim(r, site, mode: str = "address") -> dict | None:
    """Turn an OpenStreetMap search hit into a pin, or None when the hit is
    only an area (the suburb itself), is in the wrong place, or is not the
    thing that was asked for. The search returns its best guess for anything,
    so every hit has to earn its place (measured on the first 252 hits, Dec
    2026: one in twenty was somewhere else entirely, e.g. a Toronto head
    office address pinned in West Melbourne, "Bayswater North" answered with
    the primary school).

    mode says what was searched for, which decides how the hit is checked:
      address  house number and road. The hit must be on that road, and only
               a hit at that number is the building; any other is the street.
      street   the road alone. Only ever the street.
      name     the business by name. A town can have three 7-Elevens, so the
               hit must carry the brand, be in the stated suburb or postcode,
               and stand on the road the address names (when it names one).
      place    a centre or building by name ("Westfield Knox"). The hit must
               be that place and nothing more particular ("BP Warrnambool" is
               not "BP One Stop - Warrnambool"), whatever road it is filed on.

    A site with no suburb or postcode at all gives nothing to check a hit
    against, so only a place whose name also says where it is ("Aldi Seville",
    "Northland Shopping Centre") can be pinned.
    """
    try:
        lat, lng = float(r["lat"]), float(r["lon"])
    except (KeyError, TypeError, ValueError):
        return None
    if not _valid_vic_loc(lat, lng):
        return None
    cls, typ = r.get("class") or "", r.get("type") or ""
    kind = r.get("addresstype") or typ
    if cls in ("boundary", "place") and (typ in _NOMINATIM_AREA or kind in _NOMINATIM_AREA):
        return None
    addr = r.get("address") or {}
    hit_name = _osm_hit_name(r)
    hit_places = [_name_tokens(addr.get(k)) for k in _OSM_LOCALITY_KEYS if addr.get(k)]
    site_places = [t for t in (_name_tokens(x) for x in [site.suburb, *site.localities] if x) if t]
    same_postcode = bool(site.postcode and str(addr.get("postcode") or "") == site.postcode)
    same_suburb = any(t in hit_places for t in site_places)

    # Where: every hit has to be tied to where the CRM says the site is.
    anchored = bool(site.wide_box or site.postcode or site_places)
    if site.wide_box:
        s_, w_, n_, e_ = site.wide_box
        if not (s_ <= lat <= n_ and w_ <= lng <= e_):
            return None                               # right name, wrong part of the State
    elif anchored and not (same_postcode or same_suburb):
        return None
    if not anchored and mode != "place":
        return None                                   # a bare street address could be anywhere

    # What: is the hit the thing that was searched for?
    names_road = bool(site.parsed.road or site.parsed.cross)
    brand = _name_tokens(_site_brand(site), _BRAND_WORDS)
    found = _name_tokens(hit_name, _BRAND_WORDS)
    shared = brand & found
    is_brand = bool(shared) and (shared == brand or shared == found or len(shared) >= 2)
    theirs = _osm_house_numbers(addr.get("house_number"))
    note = ""
    if mode in ("address", "street"):
        if names_road and addr.get("road") and not _same_road(site, addr.get("road")):
            # A road with two names ("Dandenong-Hastings Road" is the Western
            # Port Highway) still passes when the number AND the business agree.
            if not (mode == "address" and is_brand and theirs and theirs == tuple(site.parsed.number or ())):
                return None
    elif mode == "name":
        if not is_brand:
            return None
        if not (same_postcode or same_suburb):
            return None                               # the same brand in the next town along
        if names_road and not _same_road(site, addr.get("road")):
            return None
        if site.parsed.kind == "empty" and re.search(r"\d", strip_locality_tail(site.address, site.suburb, site.postcode)):
            note = " (the same business in this suburb; the address in the CRM could not be read)"
    elif mode == "place":
        if not _is_the_place(site.parsed.place, hit_name):
            return None
        if not anchored:
            # Nothing says where the site is except the name itself. "Aldi
            # Seville" does; so does a shopping centre, there being one of it.
            # "Benetas" alone is not one particular Benetas.
            unsaid = _name_tokens(site.parsed.place, _PLACE_WORDS) - _name_tokens(hit_name)
            says_where = bool(unsaid) and any(unsaid <= t for t in hit_places)
            one_of_a_kind = not unsaid and bool(_name_tokens(site.parsed.place) & _CENTRE_WORDS)
            if not (says_where or one_of_a_kind):
                return None

    precision = "street" if cls == "highway" or mode == "street" or note else "address"
    if mode == "address" and precision == "address":
        first, last = site.parsed.number or (0, 0)
        if not theirs or theirs[1] < first - 2 or theirs[0] > last + 2:
            precision = "street"                      # right road, somebody else's building
    label = ", ".join(x for x in (
        " ".join(y for y in (addr.get("house_number"), addr.get("road")) if y),
        addr.get("suburb") or addr.get("town") or addr.get("village") or addr.get("city") or "",
        addr.get("postcode") or "") if x) or (r.get("display_name") or "")[:80]
    matched = f"OpenStreetMap: {hit_name + ', ' if hit_name and hit_name not in label else ''}{label}"
    if precision == "street":
        matched += note or (" (road only, no house number)" if cls == "highway" else " (same road, a different building)")
    return geo.make_result(lat, lng, precision, "osm" if precision == "address" else "osm-street", matched)


def _site_brand(site) -> str:
    """'Chemist Warehouse - Lower Plenty' -> 'Chemist Warehouse'."""
    name = site.name
    if site.suburb:
        name = re.sub(re.escape(site.suburb), "", name, flags=re.IGNORECASE)
    name = re.sub(r"\s+[-–—|]\s*$", "", name.strip())
    return re.sub(r"\s+", " ", name).strip(" -,")


NAME_SEARCH_HITS = 6           # enough to see whether a business has a second store nearby
SAME_STORE_M = 150             # two hits closer than this are the same premises, mapped twice


def _one_of_several(hits: list, site) -> dict | None:
    """A business searched for by name. One store that fits is the store. Two
    that fit (Ringwood has two Liquorlands, and the CRM address just says
    "Ringwood") is a suburb with a choice in it: the first is kept as an
    approximate pin, flagged, and the CRM address is what needs fixing."""
    hits = [hits] if isinstance(hits, dict) else list(hits or [])
    good = [r for r in (_classify_nominatim(h, site, "name") for h in hits) if r]
    firm = [r for r in good if r["geocoded"] == "address"]
    if not firm:
        return good[0] if good else None
    first = firm[0]
    others = [r for r in firm[1:] if haversine_m(first["lat"], first["lng"], r["lat"], r["lng"]) > SAME_STORE_M]
    if not others:
        return first
    road = " on that road" if (site.parsed.road or site.parsed.cross) else ""
    return geo.make_result(first["lat"], first["lng"], "street", "osm-street",
                           f"{first['matched']} (one of {len(others) + 1} in the suburb{road}; the address in the CRM does not say which)")


def _osm_queries(site) -> list:
    """The searches worth making for one site: [(text, mode)], best first."""
    p = site.parsed
    tail = ", ".join(x for x in (site.suburb, site.postcode, "Victoria" if site.in_victoria else "", "Australia") if x)
    anchored = bool(site.wide_box or site.suburb or site.postcode)
    queries = []
    if p.kind == "address" and p.road and anchored:
        queries.append((f"{p.number[0]} {p.road.label()}, {tail}", "address"))
    place = re.sub(r"\(.*?\)", " ", p.place or "")
    place = re.sub(r"\s+", " ", re.sub(r"\bS/?C\b\.?", "Shopping Centre", place, flags=re.IGNORECASE)).strip(" ,")
    # "Bayswater North, Canterbury Rd": the suburb written first is not a place,
    # and neither is "NSW" on the end of a head office address.
    said = set().union(*[_name_tokens(x) for x in [site.suburb, *site.localities] if x]) if (site.suburb or site.localities) else set()
    words = _name_tokens(place) - said - _NOT_A_PLACE
    if any(len(w) >= 3 and w.isalpha() for w in words) and (anchored or p.kind == "place"):
        queries.append((f"{place}, {tail}", "place"))
    brand = _site_brand(site)
    if brand and site.suburb:
        queries.append((f"{brand}, {tail}", "name"))
    if p.kind in ("street", "corner") and p.road and not brand and anchored:
        queries.append((f"{p.road.label()}, {tail}", "street"))
    return queries[:3]


def nominatim_locate(site, budget: list) -> dict | None:
    """OpenStreetMap as the second opinion: for addresses the register does
    not hold and premises known only by name ("Shop 12, Westfield Knox").
    budget is a one-item list counting the lookups left. Raises
    OsmUnavailable when a search could not be made."""
    best = None
    for q, mode in _osm_queries(site):
        if budget[0] <= 0:
            break
        budget[0] -= 1
        print(f"[geocode-osm] {site.name}: {q}", flush=True)
        if mode == "name":
            res = _one_of_several(nominatim(q, retries=1, details=True, strict=True, limit=NAME_SEARCH_HITS) or [], site)
        else:
            res = _classify_nominatim(nominatim(q, retries=1, details=True, strict=True) or {}, site, mode)
        if res and res["geocoded"] == "address":
            return res
        best = best or res
    return best


def _suburb_pin(site, areas) -> dict | None:
    """The middle of the site's suburb. A last resort, and labelled as one."""
    _, box = areas.locate(geo.locality_variants(site.suburb), site.postcode) if (areas and site.in_victoria) else ([], None)
    if box:
        lat, lng = (box[0] + box[2]) / 2, (box[1] + box[3]) / 2
    else:
        loc = geocode_suburb(site.suburb)
        if not loc:
            return None
        lat, lng = loc["lat"], loc["lng"]
    where = site.suburb.title() or site.postcode
    return geo.make_result(lat, lng, "suburb-fallback", "suburb",
                           f"address not found; pinned on the centre of {where}")


def _remember_move(entry: dict, old) -> None:
    """A site whose pin has moved keeps its old position for a month. Leads
    were raised from the old position; once the site is pinned on its
    building the matcher uses it to find the leads the corrected pin no
    longer supports, and closes them. Kept through every step on the way
    there (register says "street", OpenStreetMap finds the shop two runs
    later): what matters is where the pin was when leads were last raised
    from it, not where it paused in between."""
    if not _pin_located(old):
        return
    if isinstance(old.get("was"), dict) and _days_since(old["was"].get("at")) < MOVED_PIN_KEEP_DAYS:
        entry["was"] = old["was"]                     # still inside the month from an earlier move
        return
    if haversine_m(old["lat"], old["lng"], entry["lat"], entry["lng"]) > MOVED_PIN_MIN_M:
        entry["was"] = {"lat": old["lat"], "lng": old["lng"], "at": melbourne_now().date().isoformat(),
                        "pin": old.get("geocoded") or "address"}


def locate_sites(pending: list, cache: dict, areas=None, vicmap=None, time_budget_s: float = 420.0,
                 osm_budget: int = 200, osm_time_s: float = 480.0) -> dict:
    """pending: [(client, cache_key)]. Writes each decided site into `cache`
    and returns counts for the run log. A site that could not be asked about
    this run (out of time, service down) is left exactly as it was."""
    stats = {"asked": len(pending), "address": 0, "street": 0, "suburb": 0, "unlocated": 0, "deferred": 0, "moved": 0}
    if not pending:
        return stats
    today = melbourne_now().date().isoformat()
    sites = {key: geo.Site.build(key, c.get("name", ""), c.get("address", ""), c.get("suburb", ""),
                                 c.get("postcode", ""), areas) for c, key in pending}
    # Sites already answered by the register and only waiting on OpenStreetMap
    # (lookup budget ran out last run) do not go back to the register.
    waiting = {key for _, key in pending if isinstance(cache.get(key), dict) and cache[key].get("pending") == "osm"}
    vic_results, vic_asked = {}, set()
    try:
        vicmap = vicmap or geo.VicmapGeocoder(deadline=time.time() + time_budget_s)
        vic_results, vic_asked = vicmap.resolve([s for k, s in sites.items() if k not in waiting])
        _note_health("vicmap", vicmap.errors == 0 or bool(vic_results), len(vic_results),
                     f"{vicmap.queries} queries, {vicmap.errors} failed")
    except Exception as e:  # noqa: BLE001
        print(f"::warning::Vicmap lookup failed, falling back to OpenStreetMap for this run: {e}", flush=True)
        _note_health("vicmap", False, 0, str(e))
    budget = [osm_budget]
    osm_until = time.time() + osm_time_s               # a slow search must not eat the run either
    osm_misses = 0                                     # searches in a row that could not be made
    for client, key in pending:
        site, old = sites[key], cache.get(key)
        askable = site.in_victoria and site.box and site.parsed.kind in ("address", "corner", "street")
        entry = vic_results.get(key)
        if key in waiting:
            # What the register said last run (street level), or nothing: a site
            # parked on the pin it already had is still looking for its first answer.
            entry = ({k: v for k, v in old.items() if k not in ("pending", "was")}
                     if old.get("geocoded") == "street" and str(old.get("via", "")).startswith("vicmap") else None)
        elif askable and key not in vic_asked and not entry:
            stats["deferred"] += 1                     # never (fully) asked: try again next run
            continue
        if not entry or entry["geocoded"] != "address":
            osm, asked_osm = None, False
            if budget[0] > 0 and osm_misses < 3 and time.time() < osm_until:
                try:
                    osm = nominatim_locate(site, budget)
                    asked_osm, osm_misses = True, 0
                except OsmUnavailable:
                    osm_misses += 1
                    if osm_misses == 3:
                        print("::warning::OpenStreetMap search is not answering; the remaining sites keep "
                              "the pin they have and are tried again next run", flush=True)
                except Exception as e:  # noqa: BLE001
                    # One answer we could not make sense of must not take the map
                    # down. The site keeps the pin it has and is asked about again.
                    print(f"::warning::OpenStreetMap lookup for {client.get('name')!r} could not be read ({type(e).__name__}: {e}); "
                          "the site keeps its pin and is tried again next run", flush=True)
            if not asked_osm:
                # Out of lookups, or the search is down. Park what we have: a
                # site is never written off as "not found" without being asked about.
                parked = dict(entry) if entry else (dict(old) if _pin_located(old) else {"unlocated": True})
                parked.update({"v": geo.GEOCODER_VERSION, "pending": "osm", "at": today})
                if entry:
                    _remember_move(parked, old)
                cache[key] = parked
                stats["deferred"] += 1
                continue
            if osm and (not entry or osm["geocoded"] == "address"):
                entry = osm
        if not entry:
            entry = _suburb_pin(site, areas)
        if not entry:
            print(f"[geo-quality] UNLOCATED: {client.get('name')!r}: fix the address/suburb on this record in the CRM", flush=True)
            cache[key] = {**_unlocated_stamp(), "v": geo.GEOCODER_VERSION}
            stats["unlocated"] += 1
            continue
        entry = dict(entry)
        entry["at"] = today
        _remember_move(entry, old)
        if "was" in entry and entry["geocoded"] == "address":
            stats["moved"] += 1
        cache[key] = entry
        stats[{"address": "address", "street": "street"}.get(entry["geocoded"], "suburb")] += 1
    return stats


def _apply_pin(client: dict, entry: dict) -> dict:
    """Copy a cache entry onto a client row for this run."""
    c = dict(client)
    for k in ("lat", "lng", "geocoded", "via", "matched", "road", "locality"):
        if entry.get(k) not in (None, ""):
            c[k] = entry[k]
    if entry.get("postcode"):
        c["reg_postcode"] = entry["postcode"]
    c.setdefault("geocoded", "address")
    was = entry.get("was")
    if isinstance(was, dict) and _days_since(was.get("at")) < MOVED_PIN_KEEP_DAYS:
        c["was"] = was
    # The CRM leaves the suburb blank on some rows; the register knows it.
    if not c.get("suburb") and entry.get("locality"):
        c["suburb"] = re.sub(r"\s*\(.*\)$", "", entry["locality"]).title()
    if not c.get("postcode") and entry.get("postcode"):
        c["postcode"] = entry["postcode"]
    return c


# ---------------------------------------------------------------------------
# Overpass
# ---------------------------------------------------------------------------
def regex_escape_minimal(s):
    return re.sub(r"([.^$*+?()\[\]{}|\\])", r"\\\1", s)


def fetch_overpass(query: str, endpoints=OVERPASS_ENDPOINTS, attempts=OVERPASS_ATTEMPTS_PER_ENDPOINT, timeout=OVERPASS_TIMEOUT):
    last_err = None
    for ep in endpoints:
        for attempt in range(1, attempts + 1):
            try:
                print(f"[overpass] trying {ep} (attempt {attempt})", flush=True)
                r = requests.post(
                    ep,
                    data={"data": query},
                    headers={"User-Agent": USER_AGENT},
                    timeout=timeout,
                )
                r.raise_for_status()
                return r.json()
            except Exception as e:
                print(f"[overpass] {ep} attempt {attempt} failed: {e}", flush=True)
                last_err = e
                if attempt < attempts:
                    time.sleep(OVERPASS_BACKOFF_SECONDS)
    raise RuntimeError(f"Overpass failed: {last_err}")


def build_streets_query(suburb_streets, suburb_geo):
    lines = ["[out:json][timeout:180];", "("]
    for suburb in sorted(suburb_streets):
        g = suburb_geo.get(suburb)
        if not g:
            continue
        variants = set()
        for st in suburb_streets[suburb]:
            variants.add(st)
            if re.match(r"^Mt\.? ", st):  # OSM spells it out
                variants.add(re.sub(r"^Mt\.? ", "Mount ", st))
        names = "|".join(regex_escape_minimal(v) for v in sorted(variants))
        lines.append(f'  way["name"~"^({names})$",i]["highway"](around:3500,{g["lat"]},{g["lng"]});')
    lines += [");", "out geom;"]
    return "\n".join(lines)


def build_chains_query(bbox):
    s, w, n, e = bbox
    parts = []
    for label, filt in CHAINS:
        parts.append(f'  node{filt}({s},{w},{n},{e});')
        parts.append(f'  way{filt}({s},{w},{n},{e});')
    return "[out:json][timeout:300];\n(\n" + "\n".join(parts) + "\n);\nout center tags;"


def fetch_chains():
    """Pull chain stores from OSM, with weekly cache."""
    meta = load_cache("chains_meta.json")
    last = meta.get("last_fetch")
    if last:
        try:
            last_dt = datetime.fromisoformat(last)
            if (datetime.now(timezone.utc) - last_dt) < timedelta(days=CHAINS_REFRESH_DAYS):
                cached = load_cache("chains.json")
                if cached.get("clients"):
                    print(f"[chains] using cache from {last}", flush=True)
                    return cached["clients"]
        except Exception:
            pass

    # The state-wide chains query has timed out on every run since mid Nov
    # 2026, costing ~3 minutes of waiting each time before falling back to the
    # cache anyway. After a failed refresh, wait a day before trying again.
    last_try = meta.get("last_attempt")
    if last_try:
        try:
            if (datetime.now(timezone.utc) - datetime.fromisoformat(last_try)) < timedelta(hours=24):
                cached = load_cache("chains.json")
                if cached.get("clients"):
                    print(f"[chains] refresh failed at {last_try}; using cache until a day has passed", flush=True)
                    return cached["clients"]
        except Exception:
            pass

    print("[chains] fetching from OSM (weekly refresh)", flush=True)
    query = build_chains_query(JEMENA_BBOX)
    try:
        result = fetch_overpass(query, endpoints=OVERPASS_ENDPOINTS[:3], attempts=1, timeout=(15, 60))
    except Exception as e:
        print(f"[chains] fetch failed, using stale cache if any: {e}", flush=True)
        save_cache("chains_meta.json", {**meta, "last_attempt": datetime.now(timezone.utc).isoformat()})
        cached = load_cache("chains.json")
        return cached.get("clients", [])

    clients = []
    seen = set()
    for el in result.get("elements", []):
        tags = el.get("tags") or {}
        # Pick a label
        label = None
        brand = (tags.get("brand") or "").lower()
        name_l = (tags.get("name") or "").lower()
        # 1) Try brand/name string match for retail chains
        for ll, _ in CHAINS:
            # Skip categorical tags - those are matched in step 2
            if ll in ("Cold storage facility", "Food manufacturing", "Glass manufacturing",
                      "Kiln / ceramics", "Aged care", "Shopping centre"):
                continue
            if ll.lower().rstrip("'s").rstrip("s") in brand or ll.lower().rstrip("'s").rstrip("s") in name_l:
                label = ll
                break
        # 2) Tag-based labelling for non-branded categories
        if not label:
            industrial = (tags.get("industrial") or "").lower()
            man_made = (tags.get("man_made") or "").lower()
            product = (tags.get("product") or "").lower()
            shop = (tags.get("shop") or "").lower()
            amenity = (tags.get("amenity") or "").lower()
            social_for = (tags.get("social_facility:for") or "").lower()

            if shop == "mall":
                label = "Shopping centre"
            elif amenity == "nursing_home" or "senior" in social_for:
                label = "Aged care"
            elif industrial == "cold_storage":
                label = "Cold storage facility"
            elif industrial in ("glass",) or "glass" in product:
                label = "Glass manufacturing"
            elif industrial in ("food", "dairy", "meat", "brewery", "bakery", "abattoir") \
                    or any(x in product for x in ("food", "dairy", "meat", "beverage")):
                label = "Food manufacturing"
            elif man_made == "kiln" or industrial in ("ceramic", "pottery", "brick"):
                label = "Kiln / ceramics"
        if not label:
            continue

        if el.get("type") == "node":
            lat, lng = el.get("lat"), el.get("lon")
        else:
            c = el.get("center") or {}
            lat, lng = c.get("lat"), c.get("lon")
        if lat is None or lng is None:
            continue

        addr = " ".join(filter(None, [
            tags.get("addr:housenumber"),
            tags.get("addr:street"),
        ]))
        suburb = (tags.get("addr:suburb") or tags.get("addr:city") or "").upper()
        postcode = tags.get("addr:postcode") or ""
        name = tags.get("name") or label

        # Dedupe by rounded coords
        k = (round(lat, 5), round(lng, 5), name)
        if k in seen:
            continue
        seen.add(k)

        clients.append({
            "source": "osm",
            "name": name,
            "category": label,
            "address": addr,
            "suburb": suburb,
            "postcode": postcode,
            "contact_name": "",
            "contact_phone": "",
            "contact_email": "",
            "notes": "",
            "lat": lat,
            "lng": lng,
        })

    if not clients:
        # Suspicious - chains query returned nothing. Don't overwrite the cache;
        # fall back to whatever was there before.
        prior = load_cache("chains.json").get("clients", [])
        print(f"[chains] WARNING: query returned 0 chains. Keeping previous cache "
              f"({len(prior)} entries) and NOT updating.", flush=True)
        return prior

    save_cache("chains.json", {"clients": clients})
    save_cache("chains_meta.json", {"last_fetch": datetime.now(timezone.utc).isoformat()})
    print(f"[chains] {len(clients)} chain locations cached", flush=True)
    return clients


def match_streets(overpass, outages_by_pair, pairs_by_street, max_dist_deg=0.04):
    max_sq = max_dist_deg * max_dist_deg
    kept = []
    for el in overpass.get("elements", []):
        if el.get("type") != "way":
            continue
        geom = el.get("geometry") or []
        if len(geom) < 2:
            continue
        name = (el.get("tags") or {}).get("name")
        if not name:
            continue
        coords = [[round(p["lat"], 6), round(p["lon"], 6)] for p in geom]
        mid_lat = sum(c[0] for c in coords) / len(coords)
        mid_lng = sum(c[1] for c in coords) / len(coords)
        candidates = pairs_by_street.get(norm_key(name), [])
        if not candidates:
            continue
        best, best_sq = None, math.inf
        for sub_name, slat, slng in candidates:
            d = (slat - mid_lat) ** 2 + (slng - mid_lng) ** 2
            if d < best_sq:
                best_sq = d
                best = sub_name
        if best is None or best_sq > max_sq:
            continue
        outs = outages_by_pair[(best.lower(), norm_key(name))]
        kept.append({
            "name": name,
            "suburb": best,
            "coords": coords,
            "outages": outs,
            "cancelled": all(o["status"].lower() == "cancelled" for o in outs),
        })
    return kept


# ---------------------------------------------------------------------------
# Client list assembly
# ---------------------------------------------------------------------------
def load_user_clients():
    """Tracked-client watch list, straight from the Nexy CRM.

    Organisations flagged "Outage watch" in the CRM contribute their Sites
    (and their own head-office address) via /api/intake/monitored-sites —
    same columns as the old clients.csv plus crm_org_id. Flag an org in the
    CRM and its sites are watched on the next run; no CSV to maintain.

    Resilient by design: the last good response is cached, so a CRM blip
    reuses yesterday's list rather than emptying the map. A leftover
    clients.csv (if present) is only a final fallback.
    """
    secret = os.environ.get("NEXY_INTAKE_SECRET", "").strip()
    text = None
    if secret:
        try:
            r = requests.get(NEXY_SITES_URL, headers={"x-nexy-intake-secret": secret}, timeout=30)
            r.raise_for_status()
            if not (r.text or "").lstrip().lower().startswith("name,"):
                raise ValueError(f"unexpected response (not CSV): {r.text[:120]!r}")
            text = r.text
            (CACHE / "nexy_sites.csv").write_text(text, encoding="utf-8")
            print(f"[clients] watch list fetched from Nexy CRM ({NEXY_SITES_URL})", flush=True)
        except Exception as e:
            print(f"[clients] CRM watch-list fetch failed: {e}", flush=True)
    else:
        print("[clients] NEXY_INTAKE_SECRET not set — cannot fetch the CRM watch list", flush=True)
    if text is None:
        cached = CACHE / "nexy_sites.csv"
        if cached.exists():
            text = cached.read_text(encoding="utf-8")
            print("[clients] using cached CRM watch list (.cache/nexy_sites.csv)", flush=True)
    if text is None:
        if CLIENTS_CSV.exists():
            print("[clients] falling back to legacy clients.csv", flush=True)
            text = CLIENTS_CSV.read_text(encoding="utf-8-sig")
        else:
            print("[clients] WARNING: no CRM watch list, no cache, no clients.csv — 0 tracked clients", flush=True)
            return []
    out = []
    reader = csv.DictReader(io.StringIO(text))
    # Normalise headers to lowercase so "Name" matches "name", etc.
    if reader.fieldnames:
        reader.fieldnames = [(h or "").strip().lower() for h in reader.fieldnames]
    for row in reader:
        row = {(k or "").strip().lower(): (v or "").strip() for k, v in row.items()}
        if not row.get("name"):
            continue  # need a name at minimum; suburb is helpful but not strictly required
        row["source"] = "user"
        out.append(row)
    return out


_STORE_FILLER = {"THE", "AND", "PTY", "LTD", "AUSTRALIA", "GROUP", "STORE", "STORES", "SERVICE", "SHOPPING",
                 "CENTRE", "CENTER", "SC"}
_CENTRE_PHRASE = r"(?:SHOPPING\s+CENT(?:RE|ER)|SHOPPING\s+TOWN|HOMEMAKER\s+CENT(?:RE|ER)|PLAZA|MALL|MARKETPLACE|S/C)"


def _store_name(c) -> str:
    """The name as the CRM gives it, upper case, with a leading centre name
    taken off a tenant: 'Northland Shopping Centre - Coles' -> 'COLES'."""
    name = re.sub(r"\(.*?\)", " ", str(c.get("brand") or c.get("name") or "").upper())
    name = re.sub("['’`]", "", name)
    m = re.match(rf"^.*?{_CENTRE_PHRASE}\s*[-–—:]\s*(\S.*)$", name)
    return m.group(1) if m else name


def _store_words(c) -> list:
    """The words that say which business a site is, in order, without its
    own suburb: 'ALDI Stores - Brunswick' -> ['ALDI']."""
    drop = _STORE_FILLER | {w for w in re.split(r"[^A-Z0-9]+", str(c.get("suburb") or "").upper()) if w}
    return [w for w in re.split(r"[^A-Z0-9]+", _store_name(c)) if w and w not in drop]


def _is_centre(c) -> bool:
    """The shopping centre itself, as opposed to a shop in it."""
    cat = str(c.get("category") or "").lower()
    if cat:
        return cat == "shopping centre"
    name = re.sub(r"\(.*?\)", " ", str(c.get("brand") or c.get("name") or "").upper()).strip()
    return bool(re.search(rf"{_CENTRE_PHRASE}\s*$", name)) and not re.search(r"\s(?:IN|AT)\s|\s[-–—:]\s", name)


def _names_match(a, b, exact: bool = False) -> bool:
    """Do two names say the same business? They start with the same word and
    one is inside the other, or they share two words ("McDonald's Barkly
    Square" and "McDonalds Brunswick II"). exact: every word must agree."""
    wa, wb = _store_words(a), _store_words(b)
    if not wa or not wb or wa[0] != wb[0]:
        return False
    if exact:
        return set(wa) == set(wb)
    common = set(wa) & set(wb)
    return common == set(wa) or common == set(wb) or len(common) >= 2


# A CRM site is pinned on its address point; the OpenStreetMap row for the same
# shop sits on the shop. On a big site (Bunnings, a McDonald's with a car park,
# a Coles inside a centre) those are more than 50 m apart, so a row whose name
# matches is still the same store out to here (129 rows, sample checked by eye).
BRAND_FOLD_M = 120
# ...unless one of the two names adds a word that makes it a different business
# of the same brand: the Coles Express in the car park is not the Coles.
_OTHER_BUSINESS = {"COLES": {"EXPRESS", "LOCAL"}, "WOOLWORTHS": {"METRO", "PETROL"}, "KMART": {"TYRE", "AUTO"},
                   "COSTCO": {"FUEL"}}


def _same_brand_nearby(a, b) -> bool:
    """A CRM site and an OpenStreetMap row a little further apart than 50 m."""
    if not _names_match(a, b):
        return False
    wa, wb = set(_store_words(a)), set(_store_words(b))
    return not ((wa ^ wb) & _OTHER_BUSINESS.get(_store_words(a)[0], set()))


def _same_store(a, b) -> bool:
    """Are two CRM records the same shop entered twice? Both must be pinned on
    their building, at one address (the caller checks the distance), be the
    same kind of business, and have names that start with the same word with
    one name inside the other or two words in common.

    Not the same store: "Northland Shopping Centre - Coles" and "... - Aldi"
    (one address, different tenants), the centre itself and its medical
    centre, "McDonalds Eastlink Northbound" and "Southbound" (two restaurants
    whose pins are only known to the street)."""
    if a.get("geocoded", "address") != "address" or b.get("geocoded", "address") != "address":
        return False
    ca, cb = str(a.get("category") or "").lower(), str(b.get("category") or "").lower()
    if ca and cb and ca != cb:
        return False
    return _names_match(a, b, exact=_is_centre(a) != _is_centre(b))


LEAD_ALIASES_FILE = "lead_aliases.json"


def load_lead_aliases() -> dict:
    """{client_id: [ids the same store's leads were raised under before]}.

    Written once, when the pins were corrected (Dec 2026). Until then a CRM
    site on a wrong pin and the OpenStreetMap row for the same shop (on the
    right spot) were two pins, and the lead was raised under the OpenStreetMap
    row's name. With the CRM site on its real address the two fold into one
    and the lead belongs to the CRM record: this table is how the leads
    already open are found again under their old ids. It expires on its own
    once those outages have passed."""
    data = load_cache(LEAD_ALIASES_FILE)
    until = str(data.get("until") or "")
    if not data or (until and melbourne_now().date().isoformat() > until):
        return {}
    return {str(k): [str(x) for x in v] for k, v in (data.get("ids") or {}).items() if isinstance(v, list)}


def dedupe_clients(clients, location_tolerance_m=50):
    """Collapse duplicates that refer to the same physical site.

    Two entries are considered duplicates if they're within
    `location_tolerance_m` of each other AND share the same brand or name
    (case-insensitive). User-provided rows always win over OSM-pulled chains
    because they typically have richer contact info.

    Two CRM organisations are folded only when they are one store entered
    twice ("ALDI Stores - Brunswick" and "Aldi Brunswick (service)" at the same
    address, see _same_store), never on category alone. Now that sites are
    pinned on their real address, every tenant of a shopping centre shares one
    point, and "same category within 50 m" would fold Chemist Warehouse into
    Priceline next door and silently stop watching one of them (132 sites,
    measured Dec 2026). The record kept is the older one (smaller id), every
    run, and it remembers the ids it stands in for (`also_ids`) so a lead
    raised under the other record is carried on, not raised a second time
    (see nexy_leads.py). Which record to keep in the CRM is still the CRM's call.
    """
    # Sort so user clients are considered first, the older CRM record before its twin
    sorted_clients = sorted(clients, key=lambda c: (c.get("source") != "user", str(c.get("crm_org_id") or "")))

    kept = []
    for c in sorted_clients:
        clat, clng = c.get("lat"), c.get("lng")
        if clat is None or clng is None:
            continue
        cname = (c.get("name") or "").lower()
        cbrand = (c.get("brand") or c.get("name") or "").lower()
        ccat = (c.get("category") or "").lower()
        is_dup = False
        for k in kept:
            d = haversine_m(clat, clng, k["lat"], k["lng"])
            # A CRM site and an OpenStreetMap row of the very same name, a little further apart.
            if (location_tolerance_m < d <= BRAND_FOLD_M and bool(c.get("crm_org_id")) != bool(k.get("crm_org_id"))
                    and k.get("geocoded", "address") == "address" and c.get("geocoded", "address") == "address"
                    and _same_brand_nearby(c, k)):
                is_dup = True
                break
            if d <= location_tolerance_m:
                kname = (k.get("name") or "").lower()
                kbrand = (k.get("brand") or k.get("name") or "").lower()
                kcat = (k.get("category") or "").lower()
                # Same site if brands match, or names overlap, or categories match
                same_brand = cbrand and kbrand and cbrand == kbrand
                names_overlap = cname and kname and (cname in kname or kname in cname)
                same_cat = ccat and ccat == kcat
                both_crm = bool(c.get("crm_org_id") and k.get("crm_org_id") and c["crm_org_id"] != k["crm_org_id"])
                # A CRM site and an OpenStreetMap row: the names are compared word by
                # word too ("McDonalds Preston II" is "McDonald's Preston").
                mixed = bool(c.get("crm_org_id")) != bool(k.get("crm_org_id"))
                if _same_store(c, k) if both_crm else (same_brand or names_overlap or same_cat
                                                         or (mixed and _names_match(c, k))):
                    is_dup = True
                    if both_crm:
                        k["also_ids"] = sorted(set(k.get("also_ids") or []) | {c["crm_org_id"]} | set(c.get("also_ids") or []))
                    # Merge any contact info from the duplicate into the kept one
                    for field in ("contact_name", "contact_phone", "contact_email", "address"):
                        if not k.get(field) and c.get(field):
                            k[field] = c[field]
                    break
        if not is_dup:
            kept.append(c)
    return kept


def _name_already_includes(name, suburb):
    """Return True if `name` already mentions `suburb` (case-insensitive)."""
    if not name or not suburb:
        return False
    return suburb.lower() in name.lower()


def _format_client_name(base_name, suburb=None, mall=None):
    """Build display name like 'McDonald's Hillside' or
    'McDonald's Highpoint Shopping Centre'."""
    if not base_name:
        return base_name
    # Strip excess spaces
    base = re.sub(r"\s+", " ", base_name).strip()
    # If a mall is known and we're inside it, prefer that
    if mall and not _name_already_includes(base, mall):
        return f"{base} {mall}"
    if suburb and not _name_already_includes(base, suburb):
        # Title-case the suburb if it's all-caps
        sub = suburb if not suburb.isupper() else suburb.title()
        return f"{base} {sub}"
    return base


def find_containing_mall(lat, lng, malls, max_distance_m=150):
    """Return the mall name if `lat`,`lng` is within `max_distance_m` of one."""
    best = None
    best_d = max_distance_m
    for m in malls:
        d = haversine_m(lat, lng, m["lat"], m["lng"])
        if d <= best_d:
            best_d = d
            best = m["name"]
    return best


def enrich_client_names(clients):
    """Apply 'NAME Suburb' / 'NAME Shopping Centre' formatting to all clients.

    Stores the original brand name in 'brand' for later (so we don't double-up
    when matching by brand for chain-level fallbacks).
    """
    # Identify shopping centres in the list to use as containers
    malls = [
        {"name": c.get("name"), "lat": c.get("lat"), "lng": c.get("lng")}
        for c in clients
        if (c.get("category") == "Shopping centre"
            and c.get("name")
            and c.get("lat") is not None and c.get("lng") is not None)
    ]
    print(f"[enrich] {len(malls)} shopping centres identified for fallback", flush=True)

    for c in clients:
        # Don't reformat shopping-centre rows themselves
        if c.get("category") == "Shopping centre":
            c["brand"] = c.get("name")
            continue
        brand = c.get("name", "")
        c["brand"] = brand
        suburb = c.get("suburb") or ""
        mall = None
        # CRM rows keep the name the CRM gives them. Appending the nearest
        # shopping centre was for anonymous OSM chain stores ("McDonald's" ->
        # "McDonald's Highpoint"); on a CRM site it only made the name depend
        # on where the pin happened to fall.
        if c.get("source") != "user" and c.get("lat") is not None and c.get("lng") is not None:
            mall = find_containing_mall(c["lat"], c["lng"], malls)
        c["name"] = _format_client_name(brand, suburb=suburb, mall=mall)
        if mall:
            c["mall"] = mall  # remember for later in case we want to expose it
    return clients


GEOCODE_SUMMARY: dict = {}


def _loose_pin(matched) -> bool:
    """A "street" pin that is really "somewhere in the suburb": the business
    was found by name, and either it has more than one store there or the CRM
    address could not be read. Treated like a street pin, described honestly."""
    return bool(re.search(r"in the suburb|could not be read", str(matched or "")))


def write_address_check(user_clients, client_cache, path=None) -> int:
    """docs/address_check.csv: every watched site whose pin is not on its
    building, with why. These are the records to fix in the CRM; the map
    cannot tell whether an outage reaches a site it cannot find."""
    path = path or (DOCS / "address_check.csv")
    rows, seen = [], set()
    for c in user_clients:
        key = _client_cache_key(c)
        hit = client_cache.get(key)
        if key in seen or not isinstance(hit, dict):
            continue
        seen.add(key)
        if hit.get("unlocated"):
            level, why = "Not on the map", "No usable address, suburb or postcode"
        elif hit.get("geocoded") == "address":
            continue
        else:
            level = "Street only" if hit.get("geocoded") == "street" else "Suburb only"
            why = hit.get("matched") or "address not found; pinned on the centre of the suburb"
            if level == "Street only" and _loose_pin(why):
                level = "Approximate"                  # found by business name; may be the wrong store
        rows.append([level, c.get("name", ""), c.get("address", ""), c.get("suburb", ""), c.get("postcode", ""),
                     why, c.get("notes", ""), (c.get("crm_org_id") or "").strip()])
    order = {"Not on the map": 0, "Suburb only": 1, "Approximate": 2, "Street only": 3}
    rows.sort(key=lambda r: (order.get(r[0], 9), r[3].upper(), r[1].upper()))
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Pin", "Site", "Address in the CRM", "Suburb", "Postcode", "What the lookup found", "Notes", "CRM record id"])
        w.writerows(rows)
    return len(rows)


def assemble_clients():
    user_clients = load_user_clients()
    print(f"[clients] {len(user_clients)} from the Nexy CRM watch list", flush=True)

    chain_clients = fetch_chains()
    print(f"[clients] {len(chain_clients)} chains from OSM", flush=True)

    # Lookup budgets. A cancelled run commits nothing, so a bulk addition to the
    # watch list must never be able to push a run past the workflow timeout
    # (that death spiral took the map down for 3 days in Jul 2026). The address
    # register is asked for at most VICMAP_TIME_BUDGET seconds, OpenStreetMap
    # for at most GEOCODE_BUDGET lookups (it allows about one a second); what
    # is left over keeps the pin it had and is picked up on the following runs.
    osm_budget = int(os.environ.get("GEOCODE_BUDGET", "200"))
    osm_seconds = float(os.environ.get("GEOCODE_TIME_BUDGET", "480"))
    vicmap_seconds = float(os.environ.get("VICMAP_TIME_BUDGET", "420"))
    client_cache = load_cache("clients.json")

    # One-off hygiene: drop cached locations that fail plausibility (state
    # centroid / outside VIC) so those clients re-geocode under validation.
    junk = [k for k, v in client_cache.items()
            if not v.get("unlocated") and not _valid_vic_loc(v.get("lat", 0), v.get("lng", 0))]
    if junk:
        for k in junk:
            client_cache.pop(k, None)
        print(f"[geo-quality] purged {len(junk)} implausible cached locations: re-geocoding under validation", flush=True)

    pending = [(c, _client_cache_key(c)) for c in user_clients
               if _pin_needs_lookup(client_cache.get(_client_cache_key(c)))]
    # The same address listed twice is one question.
    seen_keys = set()
    pending = [(c, k) for c, k in pending if not (k in seen_keys or seen_keys.add(k))]
    if pending or junk:
        areas = geo.Areas.load()
        if areas.stale():
            try:
                print("[vicmap] refreshing suburb and postcode extents", flush=True)
                areas = geo.Areas.download()
            except Exception as e:  # noqa: BLE001
                print(f"::warning::Could not refresh suburb extents (using the saved copy): {e}", flush=True)
        stats = locate_sites(pending, client_cache, areas, time_budget_s=vicmap_seconds, osm_budget=osm_budget,
                             osm_time_s=osm_seconds)
        save_cache("clients.json", client_cache)
        print(f"[geocode] {stats['asked']} site(s) looked up: {stats['address']} at their address, "
              f"{stats['street']} street level, {stats['suburb']} suburb only, {stats['unlocated']} not found, "
              f"{stats['deferred']} left for the next run; {stats['moved']} pin(s) corrected", flush=True)

    geocoded = []
    for c in user_clients:
        hit = client_cache.get(_client_cache_key(c))
        if _pin_located(hit):
            geocoded.append(_apply_pin(c, hit))
    by_pin = {}
    for c in geocoded:
        by_pin[c.get("geocoded", "address")] = by_pin.get(c.get("geocoded", "address"), 0) + 1
    print(f"[geocode] watched sites on the map: {len(geocoded)} of {len(user_clients)} "
          f"({by_pin.get('address', 0)} address, {by_pin.get('street', 0)} street, "
          f"{by_pin.get('suburb-fallback', 0)} suburb only)", flush=True)
    GEOCODE_SUMMARY.update({"watched": len(user_clients), "onMap": len(geocoded), "address": by_pin.get("address", 0),
                            "street": by_pin.get("street", 0), "suburb": by_pin.get("suburb-fallback", 0)})
    write_address_check(user_clients, client_cache)
    # Chain clients are already geocoded
    geocoded.extend(chain_clients)

    # Apply name decoration BEFORE dedupe so similarly named sites in different
    # suburbs don't get collapsed.
    geocoded = enrich_client_names(geocoded)

    deduped = dedupe_clients(geocoded)
    if len(deduped) < len(geocoded):
        print(f"[clients] deduped {len(geocoded) - len(deduped)} duplicate sites "
              f"({len(deduped)} unique remaining)", flush=True)
    return deduped


# ---------------------------------------------------------------------------
# Affected-clients matching
# ---------------------------------------------------------------------------
def match_clients_to_outages(clients, streets, raw_outages, ausnet_outages=None):
    """For each client, return:
       definite: outage that matches the client by exact (suburb,street)
                 OR contains the client's lat/lng inside an Ausnet polygon.
       possible: client lies within BUFFER_METRES of a Jemena shaded street
                 OR within BUFFER_METRES of an Ausnet polygon edge.

    Jemena outages are matched by street geometry (the existing logic).
    Ausnet outages are matched by polygon containment / proximity.

    A boundary test is only as good as the pin. Each client carries how well
    its position is known (`geocoded`: address / street / suburb-fallback):

      address   tested as above.
      street    the pin is on the right road but could be anywhere along it,
                so "inside the boundary" becomes a possible, and "near the
                boundary" is dropped. A match by street NAME still stands.
      suburb    the pin is the middle of the suburb and says nothing about the
                building. "Inside the boundary" is kept as a possible that is
                shown on the map and never raises or closes a lead (`_soft`).

    A client whose pin was corrected in the last month also carries `was`,
    its old position. Outages the old position matched and the corrected one
    does not are returned as `_rejected` records, which is what closes the
    lead an earlier run opened from the wrong pin (see nexy_leads.py). One
    exception: an AusNet outage the corrected pin is still within
    KEEP_LEAD_METRES of is handed to verify.py as `_needs_street` instead,
    and survives (as a possible) only if AusNet lists the site's street.
    """
    from nexy_leads import _incident_key
    ausnet_outages = ausnet_outages or []
    # Index Jemena outages by (suburb_l, street_n). Convert to display shape
    # (start/end as strings, etc.) so the same outage objects can be used
    # for both the definite-match path and the possible-match dedupe.
    outages_by_pair = {}
    for o in raw_outages:
        # If the outage is already display-shaped (has 'start' string), use as-is.
        # Otherwise, derive the display fields from start_dt/end_dt.
        if "start" in o and "end" in o:
            disp = o
        else:
            duration_h = (o["end_dt"] - o["start_dt"]).total_seconds() / 3600.0
            disp = {
                "suburb": o["suburb"].title(),
                "street": o["street"],
                "start": o.get("start_display") or o["start_dt"].strftime("%a %d %b, %I:%M %p").replace(" 0", " "),
                "end": o.get("end_display") or o["end_dt"].strftime("%I:%M %p").lstrip("0"),
                "start_iso": o["start_dt"].isoformat(),
                "end_iso": o["end_dt"].isoformat(),
                "status": o.get("status", "Scheduled"),
                "duration_hours": round(duration_h, 2),
                "event_id": o.get("event_id"),
            }
        outages_by_pair.setdefault((o["suburb"].lower(), norm_key(o["street"])), []).append(disp)

    # Build one Jemena polygon zone per event (the real de-energisation
    # boundary). Containment against this is FAR tighter than shading every
    # named street across a suburb, so it becomes the primary Jemena signal;
    # events without a published polygon fall back to the street geometry below.
    jemena_zones = {}
    for o in raw_outages:
        poly = o.get("polygon")
        eid = o.get("event_id")
        if not poly or len(poly) < 3 or eid is None:
            continue
        z = jemena_zones.get(eid)
        if z is None:
            duration_h = (o["end_dt"] - o["start_dt"]).total_seconds() / 3600.0
            z = jemena_zones[eid] = {
                "polygon": poly,
                "streets": set(),
                "suburbs": set(),
                "start_iso": o["start_dt"].isoformat(),
                "end_iso": o["end_dt"].isoformat(),
                "start": o.get("start_display"),
                "end": o.get("end_display"),
                "status": o.get("status", "Scheduled"),
                "duration_hours": round(duration_h, 2),
                "customers": o.get("customers"),
            }
        z["streets"].add(o["street"])
        z["suburbs"].add(o["suburb"].title())
    events_with_polygon = set(jemena_zones.keys())
    from ausnet import polygon_bbox as _poly_bbox, point_in_polygon as _pip, polygon_distance_m as _pdist
    jemena_zone_list = []
    for eid, z in jemena_zones.items():
        jemena_zone_list.append((bbox_expand(_poly_bbox(z["polygon"]), BUFFER_METRES), eid, z))

    # Pre-compute bboxes for each Jemena street (with buffer expansion)
    bboxes = []
    for s in streets:
        bbox = polyline_bbox(s["coords"])
        bboxes.append(bbox_expand(bbox, BUFFER_METRES))

    # Pre-compute bboxes for every polygon network (Ausnet + CitiPower +
    # Powercor + United Energy). They all share the ausnet-style record shape,
    # so one containment loop covers them all.
    from ausnet import polygon_bbox as _ausnet_polygon_bbox, point_in_polygon, polygon_distance_m
    polygon_outages = [o for o in (ausnet_outages or []) if o.get("polygon")]
    ausnet_polygons = {o["incident_id"]: o["polygon"] for o in polygon_outages
                       if o.get("network", "Ausnet") == "Ausnet" and not o.get("polygon_degenerate") and not o.get("polygon_synthetic")}
    polygon_bboxes = []
    for ao in polygon_outages:
        ab = _ausnet_polygon_bbox(ao["polygon"])
        polygon_bboxes.append(bbox_expand(ab, BUFFER_METRES))

    def match_point(plat, plng, client_street, client_suburb_l):
        """What the outage boundaries and listed streets say about one point."""
        definite_outages = []
        possible_outages = []
        nearest_distance = math.inf
        nearest_street_name = None
        nearest_street_suburb = None

        # Jemena: PRIMARY signal — is the client inside (or beside) the actual
        # de-energisation polygon? This is the accuracy win: it replaces
        # "somewhere on a street of this name" with "inside the real outage
        # boundary". A listed-street corroboration promotes a near-edge point.
        for zbbox, eid, z in jemena_zone_list:
            if not point_in_bbox(plat, plng, zbbox):
                continue
            dist = _pdist(plat, plng, z["polygon"])
            on_listed_street = bool(
                client_street and norm_key(client_street) in {norm_key(s) for s in z["streets"]}
            )
            street_label = client_street or ", ".join(sorted(z["streets"])[:3])
            zrec = {
                "suburb": ", ".join(sorted(z["suburbs"])[:2]),
                "street": street_label,
                "start": z["start"], "end": z["end"],
                "start_iso": z["start_iso"], "end_iso": z["end_iso"],
                "status": z["status"], "duration_hours": z["duration_hours"],
                "network": "Jemena", "event_id": eid, "customers": z.get("customers"),
            }
            if dist == 0.0:
                zrec["_match"] = "in-zone"
                definite_outages.append(zrec)
            elif on_listed_street and dist <= BUFFER_METRES:
                zrec["_match"] = "listed-street-edge"
                definite_outages.append(zrec)
            elif dist <= BUFFER_METRES:
                zrec["_match"] = "near-zone"
                possible_outages.append({**zrec, "_distance_m": int(dist)})

        # Jemena: definite via exact street + suburb match — but ONLY for events
        # with no published polygon. When a polygon exists it is authoritative:
        # a client on a same-named street far from the de-energised block (the
        # classic false positive) is correctly excluded by the polygon pass, so
        # we must not re-add them here on name alone.
        if client_street and client_suburb_l:
            key = (client_suburb_l, norm_key(client_street))
            for disp in outages_by_pair.get(key, []):
                if disp.get("event_id") in events_with_polygon:
                    continue
                definite_outages.append(disp)

        # Jemena FALLBACK: whole-street proximity, but ONLY for events with no
        # published polygon. When a polygon exists it already answers precisely,
        # so shading the entire named street (the old false-positive source) is
        # skipped for those events.
        for bbox, s in zip(bboxes, streets):
            if not point_in_bbox(plat, plng, bbox):
                continue
            d = point_to_polyline_m(plat, plng, s["coords"])
            if d < nearest_distance:
                nearest_distance = d
                nearest_street_name = s["name"]
                nearest_street_suburb = s["suburb"]
            if d <= BUFFER_METRES:
                for raw_o in s["outages"]:
                    if raw_o.get("event_id") in events_with_polygon:
                        continue  # polygon pass already handled this event precisely
                    # Display-format if needed (mirrors the conversion above)
                    if "start" in raw_o and "end" in raw_o:
                        o = raw_o
                    else:
                        duration_h = (raw_o["end_dt"] - raw_o["start_dt"]).total_seconds() / 3600.0
                        o = {
                            "suburb": raw_o["suburb"].title(),
                            "street": raw_o["street"],
                            "start": raw_o.get("start_display") or raw_o["start_dt"].strftime("%a %d %b, %I:%M %p").replace(" 0", " "),
                            "end": raw_o.get("end_display") or raw_o["end_dt"].strftime("%I:%M %p").lstrip("0"),
                            "start_iso": raw_o["start_dt"].isoformat(),
                            "end_iso": raw_o["end_dt"].isoformat(),
                            "status": raw_o.get("status", "Scheduled"),
                            "duration_hours": round(duration_h, 2),
                        }
                    sig = (o["suburb"], o["street"], o["start"], o["end"])
                    if sig not in {(d2.get("suburb"), d2.get("street"), d2.get("start"), d2.get("end")) for d2 in definite_outages}:
                        possible_outages.append({**o, "_distance_m": int(d)})

        # Other polygon networks (Ausnet, CitiPower, Powercor, United Energy):
        # definite if the client is INSIDE the de-energisation polygon, possible
        # if within the buffer of its edge. CPPC/UE polygons are tight (metro
        # ones ~150m); Ausnet's are looser but the best geometry they publish.
        for bbox, ao in zip(polygon_bboxes, polygon_outages):
            if not point_in_bbox(plat, plng, bbox):
                continue
            d = polygon_distance_m(plat, plng, ao["polygon"])
            net = ao.get("network", "Network")
            ao_record = {
                "suburb": ao.get("suburb", "") or "",
                "street": ao.get("street") or f"Outage zone ({net})",
                "start": ao.get("start_display") or _format_outage_display(ao["start_dt"]) if ao.get("start_dt") else (ao.get("start_display") or "Scheduled"),
                "end": ao.get("end_display") or (_format_outage_end_display(ao["end_dt"]) if ao.get("end_dt") else ""),
                # Derive ISO from start_dt/end_dt when the record doesn't carry
                # it (Ausnet records only have datetimes). A null start_iso made
                # the map's date filter drop these clients' diamond markers even
                # though the zone popup listed them as affected.
                "start_iso": ao.get("start_iso") or (ao["start_dt"].isoformat() if ao.get("start_dt") else None),
                "end_iso": ao.get("end_iso") or (ao["end_dt"].isoformat() if ao.get("end_dt") else None),
                "status": ao["status"],
                "duration_hours": ao["duration_hours"],
                "network": net,
                "incident_id": ao["incident_id"],
                "customers": ao["customers"],
            }
            if d == 0.0:
                ao_record["_match"] = "in-zone"
                definite_outages.append(ao_record)
            elif d <= BUFFER_METRES:
                ao_record["_match"] = "near-zone"
                possible_outages.append({**ao_record, "_distance_m": int(d)})
        return definite_outages, possible_outages, nearest_distance, nearest_street_name, nearest_street_suburb

    def temper(pin, definite, possible):
        """Hold a geometric match to what the pin can actually support."""
        if pin == "address":
            return definite, possible
        keep_def, keep_pos = [], []
        for o in definite:
            m = o.get("_match")
            if m is None or (m == "listed-street-edge" and pin == "street"):
                keep_def.append(o)                     # matched by street name, not by where the pin fell
            else:
                rec = {**o, "_match": "near-zone", "_distance_m": 0, "_approx": "street" if pin == "street" else "suburb"}
                if pin != "street":
                    rec["_soft"] = True                # a suburb-centre pin never opens or closes a lead
                keep_pos.append(rec)
        return keep_def, keep_pos                      # "near the boundary" means nothing for a loose pin

    affected = []
    for c in clients:
        # The road the address register confirmed, else the road the address names.
        client_street = c.get("road") or extract_street_from_address(
            c.get("address", ""), c.get("suburb", ""), c.get("postcode", ""))
        client_suburb_l = (c.get("suburb") or "").lower()
        definite_outages, possible_outages, nearest_distance, nearest_street_name, nearest_street_suburb = \
            match_point(c["lat"], c["lng"], client_street, client_suburb_l)
        pin = c.get("geocoded") or "address"
        definite_outages, possible_outages = temper(pin, definite_outages, possible_outages)

        # Pin corrected in the last month: what did the old position match that
        # the corrected one does not? Those matches are withdrawn.
        withdrawn = []
        was = c.get("was")
        if isinstance(was, dict) and pin == "address":
            old_def, old_pos, *_ = match_point(was["lat"], was["lng"], client_street, client_suburb_l)
            standing = {_incident_key(o) for o in definite_outages + possible_outages}
            for o in old_def + old_pos:
                k = _incident_key(o)
                if k in standing:
                    continue
                standing.add(k)
                rec = {**o, "_match": "near-zone", "_moved": True}
                zone = ausnet_polygons.get(o.get("incident_id")) if o.get("network") == "Ausnet" else None
                gap = polygon_distance_m(c["lat"], c["lng"], zone) if zone else None
                if gap is not None and gap <= KEEP_LEAD_METRES:
                    # Close, and AusNet's boundaries are loose: let its street search decide.
                    rec.update({"_distance_m": int(gap), "_needs_street": True})
                else:
                    rec.update({"_distance_m": int(gap) if gap is not None else o.get("_distance_m", 0),
                                "_rejected": "the site's pin was corrected and its address is outside this outage"})
                withdrawn.append(rec)

        if not definite_outages and not possible_outages and not withdrawn:
            continue

        # Dedupe definite outages: the polygon pass and the exact-street pass
        # can both fire for one event. Prefer the polygon ("in-zone") record.
        unique_definite = {}
        for o in definite_outages:
            sig = (o.get("event_id") or "", o.get("incident_id") or "",
                   o.get("suburb"), o.get("street"), o.get("start"), o.get("end"))
            existing = unique_definite.get(sig)
            if existing is None or (o.get("_match") == "in-zone" and existing.get("_match") != "in-zone"):
                unique_definite[sig] = o
        definite_final = list(unique_definite.values())

        # Dedupe possible outages by signature; keep min distance. Drop any that
        # are already a definite match for this client.
        def_events = {(o.get("event_id"), o.get("incident_id")) for o in definite_final}
        unique_possible = {}
        for o in possible_outages:
            if (o.get("event_id"), o.get("incident_id")) in def_events:
                continue
            sig = (o.get("suburb"), o.get("street"), o.get("start"), o.get("end"),
                   o.get("incident_id", ""), o.get("event_id", ""))
            if sig not in unique_possible or o["_distance_m"] < unique_possible[sig]["_distance_m"]:
                unique_possible[sig] = o

        affected.append({
            "client": c,
            "definite": definite_final,
            "possible": list(unique_possible.values()) + withdrawn,
            "nearest_distance_m": int(nearest_distance) if nearest_distance < math.inf else None,
            "nearest_street": (
                f"{nearest_street_name}, {nearest_street_suburb}"
                if nearest_street_name else None
            ),
        })
    return affected


# ---------------------------------------------------------------------------
# Output rendering
# ---------------------------------------------------------------------------
def render_main_html(payload):
    template = TEMPLATE.read_text(encoding="utf-8")
    return template.replace("__DATA__", json.dumps(payload, separators=(",", ":")))


def render_affected_html(payload):
    template = AFFECTED_TEMPLATE.read_text(encoding="utf-8")
    return template.replace("__DATA__", json.dumps(payload, separators=(",", ":")))


def write_affected_csv(affected, path, default_min_hours):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "Match", "Match Basis", "Client", "Category", "Source", "Address", "Suburb",
            "Postcode", "Contact Name", "Contact Phone", "Contact Email",
            "Network", "Outage Suburb", "Outage Street", "Start", "End", "Duration (hrs)",
            "Status", "Distance (m)",
            "Client Total Hours", "Client Longest Outage (hrs)",
            "Min Hours Threshold", "Generator Opportunity", "Notes",
            "Pin", "Pin Located By",
        ])
        for a in affected:
            c = a["client"]
            client_min = c.get("min_outage_hours")
            try:
                threshold = float(client_min) if client_min not in (None, "") else default_min_hours
            except (ValueError, TypeError):
                threshold = default_min_hours
            longest = 0.0
            total = 0.0
            for o in a.get("definite", []) + a.get("possible", []):
                if o.get("status", "").lower() == "cancelled":
                    continue
                d = float(o.get("duration_hours") or 0)
                longest = max(longest, d)
                total += d
            opportunity = "Yes" if longest >= threshold else "No"

            for outages, label in (
                (a.get("definite", []), "Definite"),
                (a.get("possible", []), "Possible"),
            ):
                for o in outages:
                    basis = {
                        "in-zone": "In outage zone",
                        "listed-street-edge": "Listed street, zone edge",
                        "near-zone": "Near outage zone",
                    }.get(o.get("_match"), "Street/suburb match" if label == "Definite" else "Near affected street")
                    if o.get("_verified") == "street":
                        basis = "Street confirmed by AusNet"
                    elif o.get("_verified") == "street-not-listed":
                        basis = "In zone, street not listed by AusNet"
                    elif o.get("_verified") == "street-shared":
                        basis = "On the outage's street, fewer customers affected than sites"
                    elif o.get("_approx") == "street" and _loose_pin(c.get("matched")):
                        basis = "Approximate pin is in the zone (the CRM address does not identify the store, check before acting)"
                    elif o.get("_approx") == "street":
                        basis = "Site's street runs through the zone (house number not located)"
                    elif o.get("_approx") == "suburb":
                        basis = "Suburb centre is in the zone (address not located, check before acting)"
                    w.writerow([
                        label, basis, c.get("name", ""), c.get("category", ""), c.get("source", ""),
                        c.get("address", ""), c.get("suburb", ""), c.get("postcode", ""),
                        c.get("contact_name", ""), c.get("contact_phone", ""), c.get("contact_email", ""),
                        o.get("network", "Jemena"),
                        o["suburb"], o["street"], o["start"], o["end"],
                        o.get("duration_hours", ""), o["status"],
                        o.get("_distance_m", "") if label == "Possible" else "",
                        round(total, 2), round(longest, 2),
                        threshold, opportunity, c.get("notes", ""),
                        ("Approximate" if c.get("geocoded") == "street" and _loose_pin(c.get("matched")) else
                         {"street": "Street only", "suburb-fallback": "Suburb only"}.get(c.get("geocoded"), "Address")),
                        c.get("matched", ""),
                    ])


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    # Jemena failing no longer sinks the run: AusNet (most of the leads) and
    # the other networks still publish. The run is marked failed at the end so
    # the workflow's 15-minute retry and the red cross still happen.
    jemena_failed = False
    try:
        raw_outages = scrape_outages()
    except Exception as e:
        print(f"::error::Jemena scrape failed, continuing with the other networks: {e}", flush=True)
        traceback.print_exc()
        raw_outages = []
        jemena_failed = True

    print(f"[scrape] got {len(raw_outages)} outages", flush=True)

    suburb_streets = {}
    for o in raw_outages:
        suburb_streets.setdefault(o["suburb"], set()).add(o["street"])
    suburb_streets = {k: sorted(v) for k, v in suburb_streets.items()}

    suburb_geo = {}
    for sub in sorted(suburb_streets):
        loc = geocode_suburb(sub)
        if loc:
            suburb_geo[sub] = loc

    if not suburb_geo:
        if raw_outages:
            # Real geocoding failure — Jemena published outages we can't place.
            print("[fatal] no suburbs geocoded", flush=True)
            return 1
        # Quiet Jemena feed (nothing scheduled right now, or street detail not
        # yet attached to upcoming events). scrape_outages() deliberately
        # tolerates this — carry that through: keep building the map and
        # pushing leads from the polygon networks (Ausnet/CitiPower/Powercor/
        # United Energy) instead of failing the whole run.
        print("[scrape] Jemena feed quiet — continuing with polygon networks only", flush=True)

    overpass = None
    if suburb_streets:
        # Street geometry does not change; the question only changes when the
        # list of affected streets does. Ask Overpass again only then (its
        # public mirrors cost minutes in timeouts on a bad day).
        import hashlib
        streets_query = build_streets_query(suburb_streets, suburb_geo)
        query_hash = hashlib.sha1(streets_query.encode("utf-8")).hexdigest()
        cached_streets = load_cache("streets.json")
        if load_cache("streets_meta.json").get("hash") == query_hash and cached_streets.get("elements"):
            print(f"[overpass] affected streets unchanged; reusing {len(cached_streets['elements'])} cached segments", flush=True)
            overpass = cached_streets
    if suburb_streets and overpass is None:
        try:
            # The mirror that has been answering goes first; one try each and a
            # shorter wait, so a dead mirror costs a minute, not six.
            overpass = fetch_overpass(
                streets_query,
                endpoints=[OVERPASS_ENDPOINTS[2], OVERPASS_ENDPOINTS[1], OVERPASS_ENDPOINTS[0]] + OVERPASS_ENDPOINTS[3:],
                attempts=1, timeout=(15, 90),
            )
            save_cache("streets.json", overpass)
            save_cache("streets_meta.json", {"hash": query_hash})
        except Exception as e:
            print(f"[warn] overpass streets failed: {e}", flush=True)
            cached_streets = load_cache("streets.json")
            if cached_streets and cached_streets.get("elements"):
                print(
                    f"[warn] reusing cached streets ({len(cached_streets.get('elements', []))} elements) so the map can still rebuild",
                    flush=True,
                )
                overpass = cached_streets
            else:
                # Street geometry only draws the shaded streets and finds near
                # misses. Sites ON a listed street match by name + suburb with
                # no geometry at all, so carry on rather than lose the run.
                print("::warning::Overpass unavailable and no cached streets: Jemena near-miss matching skipped this run", flush=True)
                overpass = None

    outages_by_pair = {}
    for o in raw_outages:
        duration_h = (o["end_dt"] - o["start_dt"]).total_seconds() / 3600.0
        outages_by_pair.setdefault((o["suburb"].lower(), norm_key(o["street"])), []).append({
            "suburb": o["suburb"].title(),
            "street": o["street"],
            "start": o["start_display"],
            "end": o["end_display"],
            "start_iso": o["start_dt"].isoformat(),
            "end_iso": o["end_dt"].isoformat(),
            "status": o["status"],
            "duration_hours": round(duration_h, 2),
        })

    pairs_by_street = {}
    for (suburb_l, street_n), outs in outages_by_pair.items():
        g = suburb_geo.get(suburb_l.upper())
        if g:
            pairs_by_street.setdefault(street_n, []).append((suburb_l.title(), g["lat"], g["lng"]))

    streets = match_streets(overpass, outages_by_pair, pairs_by_street) if overpass else []
    print(f"[match] {len(streets)} street segments matched", flush=True)

    # Scrape the parallel polygon networks (Ausnet + CitiPower/Powercor +
    # United Energy). Each is non-fatal — a Jemena-only map still builds if any
    # of them fail. All share the same polygon-outage record shape.
    ausnet_outages = []
    try:
        from ausnet import scrape_ausnet
        ausnet_outages = scrape_ausnet()
        _note_health("ausnet", True, len(ausnet_outages), "" if ausnet_outages else "no upcoming outages returned")
        if not ausnet_outages:
            print("::warning::AusNet returned no upcoming planned outages", flush=True)
    except Exception as e:
        print(f"::warning::AusNet scrape failed (continuing without AusNet): {e}", flush=True)
        traceback.print_exc()
        _note_health("ausnet", False, 0, str(e))
    try:
        from vic_networks import scrape_vic_networks
        vic = scrape_vic_networks()
        print(f"[vic] {len(vic)} CitiPower/Powercor/United Energy outages", flush=True)
        _note_health("citipower-powercor-united-energy", True, len(vic), "live outages only, none in advance")
        ausnet_outages = list(ausnet_outages) + vic
    except Exception as e:
        print(f"[vic] scrape failed (continuing without CPPC/UE): {e}", flush=True)
        traceback.print_exc()

    # Clients
    try:
        clients = assemble_clients()
    except Exception as e:
        print(f"[warn] client assembly failed: {e}", flush=True)
        clients = []
    print(f"[clients] {len(clients)} total geocoded", flush=True)

    affected = match_clients_to_outages(clients, streets, raw_outages, ausnet_outages)
    n_def = sum(1 for a in affected if a["definite"])
    n_pos = sum(1 for a in affected if a["possible"] and not a["definite"])
    print(f"[affected] by geometry: {n_def} definite, {n_pos} possible-only", flush=True)
    moved = [(a["client"].get("name"), r) for a in affected for r in a["possible"] if r.get("_moved")]
    if moved:
        gone = sorted({n for n, r in moved if r.get("_rejected")})
        near = sorted({n for n, r in moved if r.get("_needs_street")})
        print(f"[geocode] pins corrected in the last month: {len(gone)} site(s) no longer match an outage their old pin did "
              f"(real address is outside it): {', '.join(gone[:12])}{' +' + str(len(gone) - 12) + ' more' if len(gone) > 12 else ''}", flush=True)
        if near:
            print(f"[geocode] {len(near)} more are within {KEEP_LEAD_METRES} m of an AusNet boundary and kept only if "
                  f"AusNet lists their street: {', '.join(near[:12])}", flush=True)

    # Reverse-geocode any affected client without a suburb. This catches
    # OSM-pulled chains that lack addr:suburb tags but are inside an Ausnet
    # polygon. Result is cached to avoid hammering Nominatim across runs.
    reverse_cache = load_cache("reverse_geo.json")
    rg_lookups = 0
    for a in affected:
        client = a["client"]
        if client.get("suburb"):
            continue
        lat, lng = client.get("lat"), client.get("lng")
        if lat is None or lng is None:
            continue
        cache_key = f"{round(lat,4)},{round(lng,4)}"
        cached = reverse_cache.get(cache_key)
        if cached is not None:
            client["suburb"] = cached.get("suburb", "")
            client["postcode"] = client.get("postcode") or cached.get("postcode", "")
            client["address"] = client.get("address") or cached.get("street", "")
            continue
        # Hit Nominatim reverse-geocode endpoint
        try:
            r = requests.get(
                NOMINATIM_REVERSE_URL,
                params={
                    "format": "json", "lat": lat, "lon": lng, "zoom": 18,
                    "addressdetails": 1,
                },
                headers={"User-Agent": USER_AGENT, "Accept-Language": "en-AU"},
                timeout=20,
            )
            r.raise_for_status()
            j = r.json() or {}
            addr = j.get("address") or {}
            suburb = (addr.get("suburb") or addr.get("town")
                      or addr.get("city") or addr.get("village") or "").upper()
            postcode = addr.get("postcode") or ""
            # Build a street string from house number + road if available
            street = " ".join(filter(None, [addr.get("house_number"), addr.get("road")])).strip()
            reverse_cache[cache_key] = {
                "suburb": suburb, "postcode": postcode, "street": street,
            }
            client["suburb"] = suburb
            client["postcode"] = client.get("postcode") or postcode
            client["address"] = client.get("address") or street
            rg_lookups += 1
            time.sleep(1.1)  # respect Nominatim rate limit
        except Exception as e:
            # Not cached: a rate-limit blip used to pin a site to "no suburb" for good.
            print(f"[reverse-geo] failed for {client.get('name')}: {e}", flush=True)
    if rg_lookups > 0:
        save_cache("reverse_geo.json", reverse_cache)
        print(f"[reverse-geo] resolved {rg_lookups} new client locations "
              f"({len(reverse_cache)} cached total)", flush=True)

    # Second opinion from AusNet's own town list and street search. Runs after
    # the reverse-geocode above so OSM-sourced sites have a suburb to check. Rejected
    # records stay on the list (tagged) until the CRM sync has closed any lead
    # an earlier run opened for them; they are stripped just after it.
    verify_stats = {}
    try:
        from verify import verify_ausnet_matches
        verify_stats = verify_ausnet_matches(affected, ausnet_outages)
        print(f"[verify] AusNet matches: {verify_stats}", flush=True)
    except Exception as e:
        print(f"::warning::AusNet verification failed, using boundary matches unchecked: {e}", flush=True)
        traceback.print_exc()

    # Outage-suburb fallback: if an affected client's name still has no suburb
    # or mall, append the outage's suburb. (User CSV rows always have suburb,
    # so this mostly applies to OSM chains in OSM-without-addr:suburb regions.)
    # Done BEFORE the Nexy sync so leads carry the decorated names.
    for a in affected:
        client = a["client"]
        if client.get("category") == "Shopping centre":
            continue
        # Determine if name already has location info
        brand = client.get("brand") or client.get("name", "")
        current = client.get("name", "")
        if current.lower() != brand.lower():
            # Already enriched (suburb or mall present)
            continue
        # Pick the outage suburb from the closest outage. Records verify.py
        # ruled out are no guide to where the site is. AusNet records are left
        # out as well: their "suburb" is now a list of towns ("Seaspray, The
        # Honeysuckles +8 more"), and a site's name is also its id (the slug
        # below), so decorating from it renamed 50 sites and moved their ids
        # on the first run. AusNet sites keep the name they have always had.
        definite = [o for o in a.get("definite", []) if not o.get("_rejected") and o.get("network") != "Ausnet"]
        possible = [o for o in a.get("possible", []) if not o.get("_rejected") and o.get("network") != "Ausnet"]
        if not definite and not possible:
            continue
        # Prefer definite; otherwise use closest possible
        if definite:
            outage_suburb = definite[0]["suburb"]
        else:
            sorted_possible = sorted(
                possible,
                key=lambda o: o.get("_distance_m") if o.get("_distance_m") is not None else float("inf"),
            )
            outage_suburb = sorted_possible[0]["suburb"]
        if outage_suburb and "," not in outage_suburb and not _name_already_includes(current, outage_suburb):
            sub = outage_suburb if not outage_suburb.isupper() else outage_suburb.title()
            client["name"] = f"{brand} {sub}"

    # Generate stable client_id slugs for cross-page linking and Map Link URLs
    def make_client_id(client):
        name = (client.get("name") or "client").lower()
        # Replace anything non-alphanumeric with hyphen, collapse repeats
        slug = re.sub(r"[^a-z0-9]+", "-", name).strip("-")
        return slug[:80]  # cap length

    seen_ids = {}
    for a in affected:
        # CRM-sourced sites use their organisation id — stable forever, and the
        # CRM intake links "<orgId>::<incident>" leads straight to the right org.
        preset = (a["client"].get("crm_org_id") or "").strip()
        cid = preset or make_client_id(a["client"])
        # Disambiguate collisions (slug ids only; org ids are unique already)
        n = seen_ids.get(cid, 0) + 1
        seen_ids[cid] = n
        a["client"]["client_id"] = cid if n == 1 else f"{cid}-{n}"

    # Other ids the same store has had leads under: the CRM record it was
    # folded with (dedupe_clients) and the ids from before the pins were corrected.
    lead_aliases = load_lead_aliases()
    for a in affected:
        c = a["client"]
        also = [x for x in dict.fromkeys(list(c.get("also_ids") or []) + lead_aliases.get(c["client_id"], []))
                if x and x != c["client_id"]]
        if also:
            c["also_ids"] = also
        else:
            c.pop("also_ids", None)

    # Push to the Nexy CRM leads inbox (no-op if NEXY_INTAKE_SECRET not set)
    try:
        from nexy_leads import sync_to_nexy
        lead_summary = sync_to_nexy(affected)
    except Exception as e:
        print(f"[nexy] sync failed but continuing: {e}", flush=True)
        traceback.print_exc()
        lead_summary = {"created": 0, "updated": 0, "cancelled": 0, "skipped": 0, "configured": False}

    # Verification rejects have done their job (closing stale CRM leads).
    from verify import strip_rejected
    before = len(affected)
    affected = strip_rejected(affected)
    if before != len(affected):
        print(f"[verify] {before - len(affected)} site(s) removed: not in the outage per the network's own data", flush=True)
    n_def = sum(1 for a in affected if a["definite"])
    n_pos = sum(1 for a in affected if a["possible"] and not a["definite"])
    print(f"[affected] after verification: {n_def} definite, {n_pos} possible-only", flush=True)

    # Apply dismissed-client exclusions to the affected list shown on the map
    # (clients the rep marked "Hide / not affected" in the CRM or on the table)
    not_affected_ids = set(lead_summary.get("not_affected_client_ids", []) or [])
    if not_affected_ids:
        before = len(affected)
        affected = [a for a in affected if a["client"].get("client_id") not in not_affected_ids]
        excluded = before - len(affected)
        if excluded:
            print(f"[map] excluded {excluded} client(s) dismissed in the Nexy CRM", flush=True)
        # Recompute counts
        n_def = sum(1 for a in affected if a["definite"])
        n_pos = sum(1 for a in affected if a["possible"] and not a["definite"])

    # Attach Nexy lead IDs to clients so the map and table can deep-link
    client_lead_ids = lead_summary.get("client_lead_ids") or {}
    if client_lead_ids:
        for a in affected:
            cid = a["client"].get("client_id")
            if cid and cid in client_lead_ids:
                a["client"]["lead_id"] = client_lead_ids[cid]
        print(f"[map] attached {len(client_lead_ids)} lead IDs to affected clients", flush=True)

    # Suburb summaries
    by_suburb = {}
    for o in raw_outages:
        b = by_suburb.setdefault(o["suburb"], {"name": o["suburb"].title(), "planned": 0, "cancelled": 0, "streets": set()})
        b["streets"].add(o["street"])
        if o["status"].lower() == "cancelled":
            b["cancelled"] += 1
        else:
            b["planned"] += 1
    suburbs = []
    for name, v in by_suburb.items():
        g = suburb_geo.get(name)
        if not g:
            continue
        suburbs.append({
            "name": v["name"], "lat": g["lat"], "lng": g["lng"],
            "planned": v["planned"], "cancelled": v["cancelled"],
            "streets": sorted(v["streets"]),
        })

    matched_pairs = sorted({(s["suburb"].lower(), norm_key(s["name"])) for s in streets})

    now = melbourne_now().strftime("%a %d %b %Y, %I:%M %p") + " Melbourne time"

    # Slim down clients for embedding (drop heavy/unused fields)
    def slim_client(c):
        out = {}
        for k in ("client_id", "crm_org_id", "name", "category", "source", "address", "suburb", "postcode",
                  "contact_name", "contact_phone", "contact_email", "notes",
                  "lat", "lng", "lead_id"):
            if c.get(k) not in (None, ""):
                out[k] = c.get(k)
        if c.get("also_ids"):
            out["also_ids"] = list(c["also_ids"])      # so a map link made under an old id still lands here
        # How well the pin is known. Only said when it is NOT the building, so
        # the payload stays small: "street" or "suburb", plus what was found.
        if c.get("geocoded") in ("street", "suburb-fallback"):
            out["pin"] = "street" if c["geocoded"] == "street" else "suburb"
        if c.get("matched"):
            out["pin_note"] = c["matched"]
        # Carry per-client minimum-hours threshold if set
        mh = c.get("min_outage_hours")
        if mh:
            try:
                out["min_outage_hours"] = float(mh)
            except (ValueError, TypeError):
                pass
        return out

    def opportunity_summary(definite, possible):
        """Return (longest_hours, total_hours) for non-cancelled outages only."""
        active = [o for o in (definite + possible) if o.get("status", "").lower() != "cancelled"]
        if not active:
            return 0.0, 0.0
        durations = [float(o.get("duration_hours") or 0) for o in active]
        return max(durations) if durations else 0.0, sum(durations)

    affected_payload = []
    for a in affected:
        longest, total = opportunity_summary(a["definite"], a["possible"])
        affected_payload.append({
            "client": slim_client(a["client"]),
            "definite": a["definite"],
            "possible": a["possible"],
            "nearest_street": a["nearest_street"],
            "nearest_distance_m": a["nearest_distance_m"],
            "longest_hours": round(longest, 2),
            "total_hours": round(total, 2),
        })

    # All clients for "show all clients" toggle on the map
    clients_payload = [slim_client(c) for c in clients]

    # Slim Ausnet outages for embedding (drop the start_dt/end_dt datetime objects;
    # keep displayable strings + polygon). Also: attach the list of clients
    # matched within or near each polygon for popup display.
    # Polygons with NO matched clients are dropped — they're noise for our
    # generator-hire use case.
    # Which clients belong to which zone comes from the verified records, not
    # from re-testing geometry: a site can sit inside a boundary and still have
    # been ruled out of that outage by the network's own data.
    zone_clients: dict[str, list[dict]] = {}
    for a in affected:
        c = a["client"]
        for bucket, label in (("definite", "definite"), ("possible", "possible")):
            for rec in a.get(bucket, []):
                zid = rec.get("incident_id") or rec.get("event_id")
                if not zid:
                    continue
                zone_clients.setdefault(str(zid), []).append({
                    "client_id": c.get("client_id"),
                    "name": c.get("name"),
                    "category": c.get("category"),
                    "address": c.get("address", ""),
                    "suburb": c.get("suburb", ""),
                    "match": label,
                    "distance_m": 0 if label == "definite" else int(rec.get("_distance_m") or 0),
                    "verified": rec.get("_verified", ""),
                    "approx": rec.get("_approx", ""),
                })

    ausnet_payload = []
    ausnet_skipped_no_clients = 0
    for ao in ausnet_outages:
        matched_clients = zone_clients.get(str(ao["incident_id"]), [])

        # Every planned outage zone is kept — even with no tracked client — so
        # the map can double as a prospecting tool (planned outages near sites
        # we don't yet service). The template renders client-bearing zones
        # prominently and no-client zones as a faint, toggleable prospect layer.
        if not matched_clients:
            ausnet_skipped_no_clients += 1

        ausnet_payload.append({
            "incident_id": ao["incident_id"],
            "network": ao.get("network", "Ausnet"),
            "suburb": ao.get("suburb", ""),
            "street": ao.get("street", ""),
            "start": ao.get("start_display") or (_format_outage_display(ao["start_dt"]) if ao.get("start_dt") else "Scheduled"),
            "end": ao.get("end_display") or (_format_outage_end_display(ao["end_dt"]) if ao.get("end_dt") else ""),
            "start_iso": ao.get("start_iso") or (ao["start_dt"].isoformat() if ao.get("start_dt") else None),
            "end_iso": ao.get("end_iso") or (ao["end_dt"].isoformat() if ao.get("end_dt") else None),
            "duration_hours": ao["duration_hours"],
            "status": ao["status"],
            "customers": ao["customers"],
            # Draw the cleaned boundary; the raw one was only for finding candidates.
            "polygon": ao.get("polygon_display") or ao["polygon"],
            "point_only": bool(ao.get("polygon_synthetic")),
            "centroid": list(ao["polygon_centroid"]),
            "affected_clients": matched_clients,
            "has_clients": bool(matched_clients),
        })
    if ausnet_skipped_no_clients:
        print(f"[polygons] {ausnet_skipped_no_clients} zones with no tracked client (kept as prospects)", flush=True)

    # Jemena outage zones as tight polygons for the map — the real
    # de-energisation boundary the feed publishes, drawn instead of relying on
    # the loose whole-street shading. Dedupe raw_outages by event, keep only
    # events that carry a polygon, and attach the clients inside each.
    jemena_zone_payload = {}
    for o in raw_outages:
        poly = o.get("polygon")
        eid = o.get("event_id")
        if not poly or len(poly) < 3 or eid is None:
            continue
        z = jemena_zone_payload.get(eid)
        if z is None:
            duration_h = (o["end_dt"] - o["start_dt"]).total_seconds() / 3600.0
            z = jemena_zone_payload[eid] = {
                "incident_id": eid, "network": "Jemena",
                "polygon": poly,
                "centroid": [sum(p[0] for p in poly) / len(poly), sum(p[1] for p in poly) / len(poly)],
                "streets": set(), "suburbs": set(),
                "start": o.get("start_display"), "end": o.get("end_display"),
                "start_iso": o["start_dt"].isoformat(), "end_iso": o["end_dt"].isoformat(),
                "status": o.get("status", "Scheduled"),
                "duration_hours": round(duration_h, 2), "customers": o.get("customers"),
            }
        z["streets"].add(o["street"])
        z["suburbs"].add(o["suburb"].title())
    for eid, z in jemena_zone_payload.items():
        matched_clients = zone_clients.get(str(eid), [])
        # Kept whether or not a client is inside (prospecting layer).
        ausnet_payload.append({
            "incident_id": eid, "network": "Jemena",
            "suburb": ", ".join(sorted(z["suburbs"])[:2]),
            "street": ", ".join(sorted(z["streets"])[:3]),
            "start": z["start"], "end": z["end"],
            "start_iso": z["start_iso"], "end_iso": z["end_iso"],
            "duration_hours": z["duration_hours"], "status": z["status"],
            "customers": z["customers"], "polygon": z["polygon"],
            "centroid": z["centroid"], "affected_clients": matched_clients,
            "has_clients": bool(matched_clients),
        })

    main_payload = {
        "suburbs": suburbs,
        "outages": [o for outs in outages_by_pair.values() for o in outs],
        "streets": streets,
        "matchedPairs": [f"{sub}||{st}" for sub, st in matched_pairs],
        "clients": clients_payload,
        "affected": affected_payload,
        "ausnet": ausnet_payload,
        "meta": {
            "source": "Jemena + Ausnet + CitiPower/Powercor + United Energy planned outages · auto-updated",
            "health": SOURCE_HEALTH,
            "verify": verify_stats,
            "extracted": now,
            "totalOutages": len(raw_outages),
            "totalAusnet": len(ausnet_outages),
            "totalClients": len(clients),
            "definiteCount": n_def,
            "possibleCount": n_pos,
            # Possibles that rest on a pin we could not place on the building.
            "approxCount": sum(1 for a in affected if not a["definite"] and a["possible"]
                               and all(r.get("_approx") for r in a["possible"])),
            "pins": GEOCODE_SUMMARY,
            "bufferMetres": BUFFER_METRES,
            "defaultMinHours": DEFAULT_MIN_HOURS,
            "crmBaseUrl": os.environ.get("CRM_BASE_URL", "https://crm.nexusenergy.au"),
            "intakeUrl": os.environ.get("NEXY_INTAKE_URL", "https://crm.nexusenergy.au/api/intake/outage-lead"),
            "repoOwner": os.environ.get("GITHUB_REPOSITORY_OWNER", "Nexus-Energy393"),
            "repoName": (os.environ.get("GITHUB_REPOSITORY", "").split("/")[-1] or "jemena-outages"),
        },
    }

    affected_payload_full = {
        "affected": affected_payload,
        "meta": main_payload["meta"],
    }

    (DOCS / "index.html").write_text(render_main_html(main_payload), encoding="utf-8")
    (DOCS / "affected.html").write_text(render_affected_html(affected_payload_full), encoding="utf-8")
    (DOCS / "data.json").write_text(json.dumps(main_payload, separators=(",", ":")), encoding="utf-8")
    write_affected_csv(affected, DOCS / "affected.csv", DEFAULT_MIN_HOURS)
    # Keep the GitHub Pages custom domain pinned on every rebuild so it can't
    # be lost when docs/ is regenerated. Overridable via PAGES_CNAME.
    (DOCS / "CNAME").write_text(
        os.environ.get("PAGES_CNAME", "outages.nexusenergy.au").strip() + "\n",
        encoding="utf-8",
    )

    (DOCS / "health.json").write_text(
        json.dumps({"extracted": now, "sources": SOURCE_HEALTH, "verify": verify_stats, "pins": GEOCODE_SUMMARY,
                    "leads": {k: v for k, v in lead_summary.items() if isinstance(v, (int, bool))}}, indent=2),
        encoding="utf-8",
    )
    size = (DOCS / "index.html").stat().st_size
    print(f"[done] wrote docs/index.html ({size:,}B), affected.html, affected.csv, address_check.csv, health.json", flush=True)
    return 1 if jemena_failed else 0


if __name__ == "__main__":
    sys.exit(main())
