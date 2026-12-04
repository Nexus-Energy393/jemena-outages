"""
Where a watched site actually is.

Until Dec 2026 a site's pin came from one free-text OpenStreetMap search of
whatever the CRM held. A third of the time that search found nothing and the
site was pinned on the centre of its suburb, and the pin was then tested
against outage boundaries as if it were the building. Chemist Warehouse Lower
Plenty (45-49 Main Road) sat in a paddock 1.2 km from the shop, inside an
AusNet outage zone the shop itself is 770 m clear of, and a lead was raised.

This module places a site from the State's own address register instead:

  1. Vicmap Address (every addressed property in Victoria, one point each):
     the exact house number, or a point interpolated between its numbered
     neighbours on the same road.
  2. Vicmap Transport (the road network) for the cases with no house number:
     a corner ("Cnr Fulham & Stud Rd") is the node the two roads share; a road
     with no number is pinned on the road, and marked as street level.
  3. Road names that are nearly right ("Wasonia Rd", "Pascoevale Rd") are
     matched against the roads the area really has.

Every result says how good it is, because the matcher treats them differently:

  address   the building, within a property or two    -> full boundary test
  street    the right road, but not where along it    -> at most "possible"
  suburb    only the suburb is known (not from here)  -> shown, never a lead

Both services are public ArcGIS feature services published by the Victorian
Government (DEECA): no key, no login. Their only index is spatial, so every
question is asked inside the box of the site's suburb (or postcode), a suburb
at a time: 2 to 30 s depending on how built-up the suburb is, and the service
is happy to answer several at once. What the suburb's own box does not place
is asked again a little wider, which finds the address when the CRM has the
neighbouring suburb (120 Bell St "Heidelberg" is in Heidelberg Heights). A
site is looked up once and remembered in .cache/clients.json.
"""
from __future__ import annotations

import copy
import difflib
import json
import math
import os
import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime

import requests

from addressing import (ParsedAddress, Road, locality_from_address, locality_variants, parse_address,
                        types_compatible)

VICMAP_BASE = os.environ.get(
    "VICMAP_BASE", "https://services-ap1.arcgis.com/P744lA0wf4LlBZ84/arcgis/rest/services").rstrip("/")
ADDRESS_URL = f"{VICMAP_BASE}/Vicmap_Address/FeatureServer/0/query"
ROAD_URL = f"{VICMAP_BASE}/Vicmap_Transport/FeatureServer/1/query"
LOCALITY_URL = f"{VICMAP_BASE}/Vicmap_Admin/FeatureServer/11/query"
POSTCODE_URL = f"{VICMAP_BASE}/Vicmap_Admin/FeatureServer/14/query"
USER_AGENT = "nexus-outage-map/3.0 (+https://github.com/Nexus-Energy393/jemena-outages)"
AREAS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".cache", "vicmap_areas.json")
AREAS_MAX_AGE_DAYS = 180

GEOCODER_VERSION = 2          # bump to have every site looked up again
ADDRESS_BATCH = 12            # sites per address query (all in one suburb)
ROAD_BATCH = 20               # sites per road-network query
EDGE_M = 300.0                # first look: the suburb's box plus this much
NEIGHBOUR_M = 1500.0          # second look, for what the first did not place: this far past the edge
BRACKET_MAX_M = 400.0         # neighbours further apart than this: street level only
SPREAD_MAX_M = 600.0          # a numbered range whose points spread wider: street level
CORNER_JOIN_M = 80.0          # two roads this close with no shared node still make a corner
NEAR_NUMBER_GAP = 4           # one-sided match within this many numbers counts as the address
RETRY_NUMBER_WINDOW = 40      # house numbers either side asked for when a whole-road query fails
HTTP_TIMEOUT = (15, 90)
MAX_PAGES = 6


# ---------------------------------------------------------------------------
# Small geometry
# ---------------------------------------------------------------------------
def haversine_m(lat1, lng1, lat2, lng2) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lng2 - lng1) / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _mean(points):
    return sum(p[0] for p in points) / len(points), sum(p[1] for p in points) / len(points)


def _spread_m(points) -> float:
    if len(points) < 2:
        return 0.0
    c = _mean(points)
    return max(haversine_m(c[0], c[1], p[0], p[1]) for p in points) * 2


def _grow(bbox, metres):
    s, w, n, e = bbox
    dlat = metres / 111_320.0
    dlng = metres / (111_320.0 * max(0.2, math.cos(math.radians((s + n) / 2))))
    return [s - dlat, w - dlng, n + dlat, e + dlng]


def _overlap(a, b) -> bool:
    return not (a[2] < b[0] or b[2] < a[0] or a[3] < b[1] or b[3] < a[1])


# ---------------------------------------------------------------------------
# ArcGIS plumbing
# ---------------------------------------------------------------------------
class VicmapError(RuntimeError):
    pass


def _q(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _in(values) -> str:
    return "(" + ",".join(_q(v) for v in values) + ")"


def arcgis_query(url: str, where: str, out_fields: str, geometry: bool = True, distinct: bool = False,
                 session=None, box: list | None = None, extra: dict | None = None) -> list[dict]:
    """All rows for a where clause (paged), optionally inside box [S, W, N, E].
    Raises VicmapError on failure."""
    http = session or requests
    rows: list[dict] = []
    offset = 0
    for _ in range(MAX_PAGES):
        data = {"where": where, "outFields": out_fields, "outSR": 4326, "f": "json",
                "returnGeometry": "true" if geometry else "false", "geometryPrecision": 6,
                "resultOffset": offset, "resultRecordCount": 2000}
        if box:
            data.update({"geometry": f"{box[1]},{box[0]},{box[3]},{box[2]}", "geometryType": "esriGeometryEnvelope",
                         "inSR": 4326, "spatialRel": "esriSpatialRelIntersects"})
        if distinct:
            data["returnDistinctValues"] = "true"
            data["orderByFields"] = out_fields
        else:
            data["orderByFields"] = "OBJECTID"
        if extra:
            data.update(extra)
        last = None
        for attempt in (1, 2, 3):
            try:
                r = http.post(url, data=data, headers={"User-Agent": USER_AGENT}, timeout=HTTP_TIMEOUT)
                r.raise_for_status()
                body = r.json()
                if "error" in body:
                    raise VicmapError(str(body["error"])[:200])
                break
            except Exception as e:  # noqa: BLE001
                last = e
                time.sleep(2 * attempt)
        else:
            raise VicmapError(f"Vicmap query failed: {last}")
        feats = body.get("features") or []
        rows.extend(feats)
        if not body.get("exceededTransferLimit") or not feats:
            return rows
        offset += len(feats)
    # Still more to come after MAX_PAGES: a partial answer would quietly lose
    # addresses (the row that matters is as likely in the part not fetched).
    raise VicmapError(f"more than {len(rows)} rows; the question has to be narrower")


# ---------------------------------------------------------------------------
# Suburb and postcode extents (so every question can be asked inside a box)
# ---------------------------------------------------------------------------
class Areas:
    """Bounding boxes of every Victorian locality and postcode, [S, W, N, E]."""

    def __init__(self, localities: dict | None = None, postcodes: dict | None = None, fetched: str = ""):
        self.localities = localities or {}
        self.postcodes = postcodes or {}
        self.fetched = fetched
        # 'BELLFIELD' -> ['BELLFIELD (GREATER MELBOURNE)', 'BELLFIELD (GRAMPIANS)']
        self._by_base: dict[str, list[str]] = {}
        for name in self.localities:
            self._by_base.setdefault(re.sub(r"\s*\(.*\)$", "", name), []).append(name)

    @classmethod
    def load(cls, path: str = AREAS_FILE) -> "Areas":
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            return cls(d.get("localities"), d.get("postcodes"), d.get("fetched", ""))
        except Exception:  # noqa: BLE001
            return cls()

    def stale(self) -> bool:
        if not self.localities:
            return True
        try:
            return (date.today() - datetime.strptime(self.fetched, "%Y-%m-%d").date()).days > AREAS_MAX_AGE_DAYS
        except ValueError:
            return True

    @staticmethod
    def download(path: str = AREAS_FILE, session=None) -> "Areas":
        """Fetch both layers (generalised) and keep one box per name. About 2 minutes."""
        def boxes(url, name_field):
            out: dict[str, list] = {}
            for f in arcgis_query(url, "1=1", name_field, session=session,
                                  extra={"maxAllowableOffset": 0.003, "geometryPrecision": 4}):
                name = (f.get("attributes") or {}).get(name_field)
                pts = [p for ring in (f.get("geometry") or {}).get("rings") or [] for p in ring]
                if not name or not pts:
                    continue
                b = [round(min(p[1] for p in pts), 4), round(min(p[0] for p in pts), 4),
                     round(max(p[1] for p in pts), 4), round(max(p[0] for p in pts), 4)]
                if name in out:
                    o = out[name]
                    b = [min(o[0], b[0]), min(o[1], b[1]), max(o[2], b[2]), max(o[3], b[3])]
                out[name] = b
            return out
        data = {"fetched": date.today().isoformat(),
                "source": "Vicmap Admin LOCALITY_POLYGON + POSTCODE_POLYGON (DEECA), bbox [south, west, north, east]",
                "localities": boxes(LOCALITY_URL, "locality_name"), "postcodes": boxes(POSTCODE_URL, "postcode")}
        if len(data["localities"]) < 2000 or len(data["postcodes"]) < 500:
            raise VicmapError("locality / postcode download came back short; keeping the old file")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, separators=(",", ":"), sort_keys=True)
        return Areas(data["localities"], data["postcodes"], data["fetched"])

    def locate(self, names: list[str], postcode: str = "") -> tuple[list[str], list | None]:
        """(official locality names for this site, box to search). The box is
        the suburb's when the suburb is a real locality, else the postcode's."""
        pc_box = self.postcodes.get(postcode) if postcode else None
        official: list[str] = []
        for n in names:
            cands = self._by_base.get(n) or ([n] if n in self.localities else [])
            if pc_box:
                # "MELBOURNE, 3337" is Melton with the city written in the suburb
                # box: a suburb nowhere near its postcode is a label, so the
                # postcode decides. It also picks between two same-named localities.
                cands = [c for c in cands if _overlap(self.localities[c], _grow(pc_box, 2000))]
            if len(cands) == 1 and cands[0] not in official:
                official.append(cands[0])
        if not official and names and not pc_box:
            # No postcode to fall back on: allow for a typo in the suburb.
            close = difflib.get_close_matches(names[0], list(self._by_base), n=2, cutoff=0.9)
            if len(close) == 1 and len(self._by_base[close[0]]) == 1:
                official.append(self._by_base[close[0]][0])
        if official:
            return official, self.localities[official[0]]
        return [], pc_box


# ---------------------------------------------------------------------------
# What we ask about, and what comes back
# ---------------------------------------------------------------------------
@dataclass
class Site:
    key: str                    # the caller's handle (cache key)
    name: str
    address: str
    suburb: str
    postcode: str
    parsed: ParsedAddress = field(default_factory=ParsedAddress)
    localities: list[str] = field(default_factory=list)   # official locality names, best first
    box: list | None = None                               # [S, W, N, E] to search inside
    wide_box: list | None = None                          # the second, wider look
    strict_local: bool = False                            # only believe matches in the stated suburb / postcode
    notes: list[str] = field(default_factory=list)

    @classmethod
    def build(cls, key, name, address, suburb, postcode, areas: Areas | None = None) -> "Site":
        suburb = (suburb or "").strip()
        postcode = re.sub(r"\D", "", str(postcode or ""))[:4]
        if not suburb or not postcode:
            s2, p2 = locality_from_address(address or "")
            suburb, postcode = suburb or s2, postcode or p2
        site = cls(key=key, name=name or "", address=address or "", suburb=suburb, postcode=postcode)
        site.parsed = parse_address(site.address, suburb, postcode)
        names = locality_variants(suburb)
        if areas is not None and site.in_victoria:
            site.localities, box = areas.locate(names, postcode)
            site.box = _grow(box, EDGE_M) if box else None
            site.wide_box = _grow(box, NEIGHBOUR_M) if box else None
        else:
            site.localities = names
        return site

    @property
    def in_victoria(self) -> bool:
        """Vicmap only knows Victoria. A blank postcode is given the benefit of the doubt."""
        return not self.postcode or self.postcode[0] in "38"

    @property
    def area_key(self) -> str:
        return self.localities[0] if self.localities else f"pc:{self.postcode}"


def make_result(lat, lng, precision, via, matched, road: str = "", locality: str = "", postcode: str = "") -> dict:
    """A cache entry. geocoded: address | street | suburb-fallback. road: the
    one road the site fronts ('Main Road'), when the register confirms it."""
    out = {"lat": round(float(lat), 6), "lng": round(float(lng), 6), "geocoded": precision, "via": via,
           "matched": matched, "v": GEOCODER_VERSION}
    if road:
        out["road"] = road
    if locality:
        out["locality"] = locality
    if postcode:
        out["postcode"] = postcode
    return out


def _road_label(name: str, rtype: str = "", suffix: str = "") -> str:
    return Road(name or "", rtype or "", suffix or "").label()


# ---------------------------------------------------------------------------
# Pass A: address points
# ---------------------------------------------------------------------------
_ADDRESS_FIELDS = "house_number_1,house_number_2,road_name,road_type,road_suffix,locality_name,postcode"


def _site_targets(site: Site) -> list[tuple[tuple[int, int], Road]]:
    """Every (number, road) worth asking for: the address, its slash reading, any second address."""
    p = site.parsed
    if p.kind != "address" or not p.road or not p.number:
        return []
    return [(p.number, p.road)] + [(n, p.road) for n in p.alt_numbers] + list(p.alt)


def address_where(sites: list[Site], window: int = 0) -> str:
    """Every property address (not the shops and units inside one) on the
    sites' roads. The house numbers are normally sorted out on our side:
    asking the service for number ranges makes it slower. `window` asks only
    for numbers that close to each site's, for the few suburbs (the CBD) where
    a whole road is more than the service will return."""
    if window:
        clauses = []
        for s in sites:
            for (first, last), road in _site_targets(s):
                lo, hi = max(0, first - window), last + window
                # house_number_2 too: "180-250" starts below the window and still covers number 230
                c = (f"(road_name IN {_in(road.name_variants())} AND house_number_1<={hi} "
                     f"AND (house_number_1>={lo} OR house_number_2>={lo}))")
                if c not in clauses:
                    clauses.append(c)
        return f"blg_unit_id_1 IS NULL AND ({' OR '.join(clauses)})" if clauses else ""
    names = sorted({v for s in sites for _, road in _site_targets(s) for v in road.name_variants()})
    if not names:
        return ""
    return f"blg_unit_id_1 IS NULL AND road_name IN {_in(names)}"


def _address_label(h1: int, h2: int, key: tuple) -> str:
    """'45 MAIN ROAD LOWER PLENTY 3093', the way the register prints it."""
    number = f"{h1}-{h2}" if h2 and h2 != h1 else str(h1)
    return " ".join(x for x in (number, key[0], key[1], key[2], key[3], key[4]) if x)


NEIGHBOUR_RANK = 3            # from here down a match is in a suburb the CRM did not name


def _locality_rank(site: Site, locality: str, postcode: str) -> int:
    """How well a register locality fits what the CRM says. Lower is better:
    0 the stated suburb, 1 its other spelling, 2 the stated postcode,
    3 a neighbour of the same family ("Bayswater" for Bayswater North,
    "Heidelberg" for Heidelberg Heights), 4 any other neighbour."""
    if site.localities and locality == site.localities[0]:
        return 0
    if locality in site.localities:
        return 1
    if site.postcode and postcode == site.postcode:
        return 2
    base = re.sub(r"\s*\(.*\)$", "", locality or "")
    for stated in locality_variants(site.suburb):
        if base.startswith(stated + " ") or stated.startswith(base + " "):
            return 3
    return 4


def resolve_from_address_rows(site: Site, rows: list[dict]) -> dict | None:
    """Pick the site's point out of address rows around its suburb. None when
    the rows hold nothing usable for the site's road."""
    best = None
    for number, road in _site_targets(site):
        variants = set(road.name_variants())
        groups: dict[tuple, list] = {}
        for f in rows:
            a, g = f.get("attributes") or {}, f.get("geometry") or {}
            if a.get("road_name") not in variants or a.get("house_number_1") is None or "y" not in g:
                continue
            key = (a.get("road_name"), a.get("road_type") or "", a.get("road_suffix") or "",
                   a.get("locality_name") or "", a.get("postcode") or "")
            h1 = int(a["house_number_1"])
            h2 = int(a["house_number_2"]) if a.get("house_number_2") else h1
            groups.setdefault(key, []).append((h1, max(h1, h2), g["y"], g["x"], _address_label(h1, h2, key)))
        for key, pts in groups.items():
            res = _place_on_road(number, pts)
            if not res:
                continue
            lat, lng, precision, via, matched = res
            if not (types_compatible(road.type, key[1]) or (not key[1] and key[0] == road.name)):
                continue                                # Nepean PLAZA is not Nepean Road ("Broadway St" is Broadway)
            loc_rank = _locality_rank(site, key[3], key[4])
            if loc_rank >= NEIGHBOUR_RANK and site.strict_local:
                continue
            type_rank = 0 if (not road.type or key[1] == road.type) else 1
            suffix_rank = (0 if key[2] == road.suffix else 2) if road.suffix else (0 if not key[2] else 1)
            if loc_rank >= NEIGHBOUR_RANK:
                # Over the boundary only the exact number is believed.
                if via != "vicmap-address":
                    precision = "street"
                matched += f" (the register has this in {key[3].title()}, not {site.suburb.title() or 'the stated suburb'})"
            if type_rank:
                matched += f" (CRM says {road.label()})"
            # Last resort between two equally good fits: the one nearer the stated suburb.
            away = round(haversine_m(lat, lng, (site.box[0] + site.box[2]) / 2, (site.box[1] + site.box[3]) / 2)) if site.box else 0
            res = make_result(lat, lng, precision, via, matched, _road_label(key[0], key[1]), key[3], key[4])
            res["_rank"] = loc_rank
            cand = (0 if precision == "address" else 1, loc_rank, type_rank, suffix_rank,
                    0 if via == "vicmap-address" else 1, away, res)
            if best is None or cand[:6] < best[:6]:
                best = cand
        if best and best[0] == 0 and best[1] < NEIGHBOUR_RANK:
            break
    return best[6] if best else None


def _better(new: dict | None, old: dict | None) -> bool:
    """Is `new` a better placement than `old`? The building beats the street;
    between two buildings, the one in the suburb the CRM named."""
    if not new:
        return False
    if not old:
        return True
    score = lambda r: (0 if r["geocoded"] == "address" else 1, r.get("_rank", 0))  # noqa: E731
    return score(new) < score(old)


def _place_on_road(number: tuple[int, int], pts: list[tuple]) -> tuple | None:
    """pts: (h1, h2, lat, lng, label) for ONE road in one locality."""
    first, last = number
    parity = first % 2
    exact = [p for p in pts if p[0] <= last and p[1] >= first]
    if exact:
        # The register often holds several points for one property (a centre's
        # buildings all carry its street number). Take the tightest reading:
        # the same number or range, else the same first number, else whatever
        # overlaps, kept to the site's side of the road (odd faces even).
        same = [p for p in exact if (p[0], p[1]) == (first, last)]
        starts = [p for p in exact if p[0] == first]
        side = [p for p in exact if p[0] % 2 == parity]
        exact = same or starts or side or exact
        coords = [(p[2], p[3]) for p in exact]
        lat, lng = _mean(coords)
        head = min(exact, key=lambda p: (abs(p[0] - first), p[1] - p[0]))
        label = head[4] if len(set(coords)) == 1 else f"{head[4]} (+{len(exact) - 1} more points at this address)"
        # One property is one place however far apart its buildings are; a
        # loose overlap of several properties is only as good as its spread.
        precision = "address" if (same or _spread_m(coords) <= SPREAD_MAX_M) else "street"
        return lat, lng, precision, "vicmap-address", label
    below = [p for p in pts if p[1] < first]
    above = [p for p in pts if p[0] > last]

    def pick(cands, chooser):
        if not cands:
            return None
        return chooser([p for p in cands if p[0] % 2 == parity] or cands)

    lo = pick(below, lambda c: max(c, key=lambda p: p[1]))
    hi = pick(above, lambda c: min(c, key=lambda p: p[0]))
    if lo and hi and haversine_m(lo[2], lo[3], hi[2], hi[3]) > BRACKET_MAX_M:
        # Too far apart to interpolate, but next door to one of them is next door.
        if first - lo[1] <= NEAR_NUMBER_GAP:
            return lo[2], lo[3], "address", "vicmap-near", f"next to {lo[4]}"
        if hi[0] - last <= NEAR_NUMBER_GAP:
            return hi[2], hi[3], "address", "vicmap-near", f"next to {hi[4]}"
    if lo and hi:
        span = hi[0] - lo[1]
        t = (first - lo[1]) / span if span else 0.5
        lat, lng = lo[2] + (hi[2] - lo[2]) * t, lo[3] + (hi[3] - lo[3]) * t
        precision = "address" if haversine_m(lo[2], lo[3], hi[2], hi[3]) <= BRACKET_MAX_M else "street"
        road = lo[4].split(" ", 1)[1] if " " in lo[4] else lo[4]
        return lat, lng, precision, "vicmap-interpolated", f"between {lo[1]} and {hi[0]} {road}"
    one = lo or hi
    if one:
        gap = (first - one[1]) if lo else (one[0] - last)
        precision = "address" if gap <= NEAR_NUMBER_GAP else "street"
        return one[2], one[3], precision, "vicmap-near", f"nearest numbered address: {one[4]}"
    return None


# ---------------------------------------------------------------------------
# Pass B: the road network (corners, roads with no number)
# ---------------------------------------------------------------------------
_ROAD_FIELDS = ("road_name,road_type,road_suffix,road_name_1,road_type_1,road_name_2,road_type_2,"
                "left_locality,right_locality,from_ufi,to_ufi")


def _site_roads(site: Site) -> list[Road]:
    p = site.parsed
    return [r for r in (p.road, p.cross) if r]


def road_where(sites: list[Site]) -> str:
    names = sorted({v for s in sites for r in _site_roads(s) for v in r.name_variants()})
    if not names:
        return ""
    return f"road_name IN {_in(names)} OR road_name_1 IN {_in(names)} OR road_name_2 IN {_in(names)}"


def _segments_for(site: Site, road: Road | None, rows: list[dict]) -> list[dict]:
    """Segments of `road` near the site, each tagged with whether it lies in
    the stated suburb. The road type and suffix narrow the pick when they can."""
    if not road:
        return []
    variants = set(road.name_variants())
    segs = []
    for f in rows:
        a = f.get("attributes") or {}
        paths = (f.get("geometry") or {}).get("paths") or []
        if not paths:
            continue
        names = [(a.get("road_name"), a.get("road_type") or "", a.get("road_suffix") or ""),
                 (a.get("road_name_1"), a.get("road_type_1") or "", ""),
                 (a.get("road_name_2"), a.get("road_type_2") or "", "")]
        hit = [n for n in names if n[0] in variants]
        if not hit:
            continue
        local = bool({a.get("left_locality"), a.get("right_locality")} & set(site.localities))
        locality = next((x for x in (a.get("left_locality"), a.get("right_locality")) if x in site.localities),
                        a.get("left_locality") or a.get("right_locality") or "")
        if not any(types_compatible(road.type, n[1]) or (not n[1] and n[0] == road.name) for n in hit):
            continue                                    # Britannia MALL is not Britannia Street
        segs.append({"from": a.get("from_ufi"), "to": a.get("to_ufi"),
                     "pts": [(y, x) for path in paths for x, y in path],
                     "type_ok": not road.type or any(n[1] == road.type for n in hit),
                     "suffix_ok": not road.suffix or any(n[2] == road.suffix for n in hit),
                     "label": _road_label(*hit[0]), "road": _road_label(hit[0][0], hit[0][1]),
                     "local": local, "locality": locality})
    # The CRM gets a road's type or suffix wrong more often than its name, so
    # each filter is dropped when it would leave nothing.
    for test in ("type_ok", "suffix_ok"):
        segs = [s for s in segs if s[test]] or segs
    return segs


def colisted_names(site: Site, road: Road | None, rows: list[dict]) -> list[tuple[str, str]]:
    """Other names the road network gives the stated road through the stated
    suburb, most used first: Hume Highway is Sydney Road through Campbellfield,
    Cranbourne's High Street is South Gippsland Highway. Only a name carried by
    at least half of the road's segments here counts. A highway's segments
    also list every slip lane and side street that touches it, and those
    (one segment each) must never be taken for the road itself."""
    if not road:
        return []
    variants = set(road.name_variants())
    total, others = 0, Counter()
    for f in rows:
        a = f.get("attributes") or {}
        # (A site known only by postcode has no suburb to hold the road to: its whole search box counts.)
        if site.localities and not ({a.get("left_locality"), a.get("right_locality")} & set(site.localities)):
            continue
        names = [(a.get("road_name"), a.get("road_type") or ""), (a.get("road_name_1"), a.get("road_type_1") or ""),
                 (a.get("road_name_2"), a.get("road_type_2") or "")]
        names = [n for n in names if n[0]]
        if not any(n[0] in variants and (types_compatible(road.type, n[1]) or (not n[1] and n[0] == road.name)) for n in names):
            continue
        total += 1
        for n in names:
            if n[0] not in variants:
                others[n] += 1
    return [n for n, c in others.most_common(2) if c >= 2 and c * 2 >= total]


def _road_midpoint(segs: list[dict]) -> tuple[float, float]:
    """A point that is on the road: the vertex nearest the middle of it."""
    pts = [p for s in segs for p in s["pts"]]
    c = _mean(pts)
    return min(pts, key=lambda p: haversine_m(c[0], c[1], p[0], p[1]))


def resolve_from_road_rows(site: Site, rows: list[dict]) -> dict | None:
    p = site.parsed
    a_segs = _segments_for(site, p.road, rows)
    b_segs = _segments_for(site, p.cross, rows)
    centre = ((site.box[0] + site.box[2]) / 2, (site.box[1] + site.box[3]) / 2) if site.box else None
    if a_segs and b_segs:
        label = f"corner of {a_segs[0]['label']} and {b_segs[0]['label']}"
        # Where the two roads meet: a network node they share...
        nodes = []
        for sa in a_segs:
            for sb in b_segs:
                for end, pt in ((sa["from"], sa["pts"][0]), (sa["to"], sa["pts"][-1])):
                    if end is not None and end in (sb["from"], sb["to"]):
                        nodes.append((pt, sa["locality"], sa["local"] or sb["local"]))
        if not nodes:
            # ...or, on divided roads and roundabouts, where they pass closest.
            best = None
            for sa in a_segs:
                for pa in sa["pts"]:
                    for sb in b_segs:
                        for pb in sb["pts"]:
                            d = haversine_m(pa[0], pa[1], pb[0], pb[1])
                            if best is None or d < best[0]:
                                best = (d, pa, pb, sa, sb)
            if best and best[0] <= CORNER_JOIN_M:
                nodes.append((_mean([best[1], best[2]]), best[3]["locality"], best[3]["local"] or best[4]["local"]))
        if nodes:
            # Two roads can cross twice; take the crossing in (or nearest) the stated suburb.
            nodes.sort(key=lambda n: (not n[2], haversine_m(centre[0], centre[1], n[0][0], n[0][1]) if centre else 0))
            anchor, locality, _ = nodes[0]
            close = [n[0] for n in nodes if haversine_m(anchor[0], anchor[1], n[0][0], n[0][1]) <= 150]
            lat, lng = _mean(close)
            return make_result(lat, lng, "address", "vicmap-corner", f"{label}, {locality}",
                               "", locality, site.postcode)
    segs = a_segs or b_segs
    if not segs:
        return None
    segs = [s for s in segs if s["local"]] or segs
    lat, lng = _road_midpoint(segs)
    if p.cross and a_segs and b_segs:
        why = "the two roads do not meet near here"
    elif p.cross:
        why = "cross street not found"
    elif p.kind == "address":
        why = "house number not found on this road"
    else:
        why = "no house number given"
    # `road` (used to match the site against a street an outage names) is only
    # recorded when the address named one road, not a corner of two.
    return make_result(lat, lng, "street", "vicmap-street", f"on {segs[0]['label']}, {segs[0]['locality']} ({why})",
                       "" if p.cross else segs[0]["road"], segs[0]["locality"], site.postcode)


# ---------------------------------------------------------------------------
# Pass C: road names that are nearly right
# ---------------------------------------------------------------------------
def _squash(name: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", (name or "").upper())


def correct_road(road: Road, known: list[tuple[str, str]]) -> Road | None:
    """known: (road_name, road_type) pairs the area really has. Returns the
    road the CRM most likely means, or None when nothing is close enough.
    Roads of the stated type are tried first, then roads of a type it is
    commonly mistaken for."""
    target = _squash(road.name)
    if len(target) < 4 or not known:
        return None
    same_type = [k for k in known if not road.type or not k[1] or k[1] == road.type]
    other_type = [k for k in known if k not in same_type and types_compatible(road.type, k[1])]
    for pool in (same_type, other_type):
        by_squash: dict[str, tuple[str, str]] = {}
        for name, rtype in pool:
            by_squash.setdefault(_squash(name), (name, rtype))
        if target in by_squash:                               # only spacing / hyphens differ
            name, rtype = by_squash[target]
            if name == road.name and (not road.type or rtype == road.type):
                return None
            return Road(name, rtype or road.type, road.suffix)
        close = difflib.get_close_matches(target, list(by_squash), n=2, cutoff=0.82)
        if not close or close[0][0] != target[0]:
            continue
        if len(close) > 1:
            r0 = difflib.SequenceMatcher(None, target, close[0]).ratio()
            r1 = difflib.SequenceMatcher(None, target, close[1]).ratio()
            if r1 >= r0 - 0.04:
                continue                                      # two roads about as close: do not guess
        name, rtype = by_squash[close[0]]
        return Road(name, rtype or road.type, road.suffix)
    return None


# ---------------------------------------------------------------------------
# The geocoder
# ---------------------------------------------------------------------------
class VicmapGeocoder:
    """Resolves a list of Sites. `fetch` is the only thing that touches the
    network, so tests swap it for canned rows."""

    def __init__(self, fetch=None, workers: int = 6, deadline: float | None = None, log=print):
        self.fetch = fetch or self._fetch
        self.workers = max(1, workers)
        self.deadline = deadline          # time.time() after which no new query starts
        self.log = log
        self.queries = 0
        self.errors = 0
        self.failed: set[str] = set()     # sites a query failed for: never "asked and not found"
        self._other_names: dict[str, list] = {}           # site -> other names its road goes by locally
        self._session = requests.Session()

    def _fetch(self, layer: str, where: str, fields: str, box: list, geometry: bool = True, distinct: bool = False):
        url = ADDRESS_URL if layer == "address" else ROAD_URL
        return arcgis_query(url, where, fields, geometry, distinct, self._session, box)

    def _expired(self) -> bool:
        return self.deadline is not None and time.time() >= self.deadline

    def _batches(self, sites: list[Site], size: int) -> list[list[Site]]:
        """One suburb (one search box) per batch."""
        groups: dict[str, list[Site]] = {}
        for s in sites:
            groups.setdefault(s.area_key, []).append(s)
        out = []
        for key in sorted(groups):
            g = groups[key]
            out.extend(g[i:i + size] for i in range(0, len(g), size))
        return out

    def _run(self, batches: list[list[Site]], build_where, layer: str, fields: str, **kw):
        """[(batch, rows or None)]. None = not asked (out of time) or the query failed."""
        def one(batch):
            where = build_where(batch)
            if not where:
                return batch, []
            if self._expired():
                return batch, None
            self.queries += 1
            try:
                return batch, self.fetch(layer, where, fields, batch[0].box, **kw)
            except Exception as e:  # noqa: BLE001
                self.errors += 1
                self.failed.update(s.key for s in batch)
                self.log(f"[vicmap] {layer} query failed for {batch[0].area_key} ({len(batch)} site(s)): {e}")
                return batch, None
        if self.workers == 1 or len(batches) < 2:
            return [one(b) for b in batches]
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            return list(pool.map(one, batches))

    @staticmethod
    def _open(sites, results):
        return [s for s in sites if results.get(s.key, {}).get("geocoded") != "address"]

    def _address_pass(self, sites: list[Site], results: dict, asked: set, recheck: bool = False) -> None:
        """recheck: also ask again about sites placed in a neighbouring suburb
        (the wider look may find the same number in the suburb that was meant)."""
        todo = [s for s in (sites if recheck else self._open(sites, results)) if _site_targets(s)]
        if todo:
            self.log(f"[vicmap] address points: {len(todo)} site(s) in {len({s.area_key for s in todo})} suburb(s)")
        outcome = self._run(self._batches(todo, ADDRESS_BATCH), address_where, "address", _ADDRESS_FIELDS)
        # A suburb too dense to answer for whole roads (the CBD) is asked again
        # one site at a time, for just the house numbers around the site's own.
        retry = [s for batch, rows in outcome if rows is None for s in batch]
        if retry and not self._expired():
            self.failed.difference_update(s.key for s in retry)
            outcome += self._run([[s] for s in retry], lambda b: address_where(b, RETRY_NUMBER_WINDOW),
                                 "address", _ADDRESS_FIELDS)
        for batch, rows in outcome:
            if rows is None:
                continue
            for s in batch:
                asked.add(s.key)
                res = resolve_from_address_rows(s, rows)
                if _better(res, results.get(s.key)):
                    results[s.key] = res

    def _road_pass(self, sites: list[Site], results: dict, asked: set) -> None:
        todo = [s for s in self._open(sites, results) if _site_roads(s)]
        if todo:
            self.log(f"[vicmap] road network: {len(todo)} site(s) in {len({s.area_key for s in todo})} suburb(s)")
        for batch, rows in self._run(self._batches(todo, ROAD_BATCH), road_where, "road", _ROAD_FIELDS):
            if rows is None:
                continue
            for s in batch:
                asked.add(s.key)
                if s.parsed.kind == "address" and s.key not in self._other_names:
                    self._other_names[s.key] = colisted_names(s, s.parsed.road, rows)
                res = resolve_from_road_rows(s, rows)
                if not res:
                    continue
                have = results.get(s.key)
                # A corner beats a street-level guess; a point on the road never
                # replaces one placed from house numbers.
                if have is None or (res["geocoded"] == "address" and have["geocoded"] != "address"):
                    results[s.key] = res

    def _other_name_pass(self, sites: list[Site], results: dict) -> None:
        """A numbered address on a road the address register files under
        another name. Cranbourne Park is "125 High St", and the register has
        125 South Gippsland Highway; the Mitcham Hotel is "556 Maroondah Hwy",
        and the register has 556-572 Whitehorse Road. The road network knows
        both names (colisted_names), so the number is asked for under the
        other one, and believed only in the stated suburb."""
        for attempt in (0, 1):
            todo = []
            for s in self._open(sites, results):
                names = self._other_names.get(s.key) or []
                if len(names) <= attempt or not _site_targets(s):
                    continue
                clone = copy.copy(s)
                clone.parsed = copy.copy(s.parsed)
                clone.parsed.road = Road(names[attempt][0], names[attempt][1], "")
                clone.parsed.alt, clone.strict_local, clone.notes = [], True, []
                todo.append((s, clone))
            if not todo:
                return
            found: dict[str, dict] = {}
            self._address_pass([c for _, c in todo], found, set())
            for s, clone in todo:
                res = found.get(s.key)
                if res and res["geocoded"] == "address":
                    res["matched"] += f" ({s.parsed.road.label()} is {clone.parsed.road.label()} in the address register)"
                    results[s.key] = res

    def _fuzzy_pass(self, sites: list[Site], results: dict) -> list[Site]:
        """Sites still not placed at their address: check each road name against
        the roads the area really has. Returns the sites whose address was corrected."""
        todo = [s for s in self._open(sites, results) if _site_roads(s)
                and (s.key not in results or "not found" in results[s.key]["matched"])]
        if not todo:
            return []
        known: dict[str, list[tuple[str, str]]] = {}
        for batch, rows in self._run(self._batches(todo, 10_000), lambda b: "road_name IS NOT NULL", "address",
                                     "road_name,road_type", geometry=False, distinct=True):
            if rows is None:
                continue
            known[batch[0].area_key] = [((f.get("attributes") or {}).get("road_name"),
                                         (f.get("attributes") or {}).get("road_type") or "") for f in rows]
        fixed = []
        for s in todo:
            names = [k for k in known.get(s.area_key, []) if k[0]]
            have = {n for n, _ in names}
            p, changed = s.parsed, False
            for attr in ("road", "cross"):
                road = getattr(p, attr)
                if road and names and not (set(road.name_variants()) & have):
                    better = correct_road(road, names)
                    if better:
                        s.notes.append(f"read {road.label()} as {better.label()}")
                        setattr(p, attr, better)
                        changed = True
            if changed:
                fixed.append(s)
        return fixed

    def _round(self, sites: list[Site], results: dict, asked: set, recheck: bool = False) -> None:
        self._address_pass(sites, results, asked, recheck)
        self._road_pass(sites, results, asked)
        self._other_name_pass(sites, results)
        fixed = self._fuzzy_pass(sites, results)
        if fixed:
            self._address_pass(fixed, results, asked)
            self._road_pass(fixed, results, asked)
            self._other_name_pass(fixed, results)

    def resolve(self, sites: list[Site]) -> tuple[dict, set]:
        """Returns ({site.key: result}, asked). `asked` holds the keys Vicmap
        actually answered for, found or not. A site missing from `asked` was
        never checked (out of time, service down, nothing to ask) and must not
        be remembered as "Vicmap does not have it"."""
        results: dict[str, dict] = {}
        asked: set[str] = set()
        sites = [s for s in sites if s.in_victoria and s.box and s.parsed.kind in ("address", "corner", "street")]
        if not sites:
            return results, asked
        self._round(sites, results, asked)
        # Second look, wider, for whatever the suburb's own box did not place,
        # and for what it placed in a neighbouring suburb: Canterbury Road has
        # a number 191 in Heathmont and another in Bayswater North, and a shop
        # the CRM files under "Bayswater 3153" is the second one.
        wider = [s for s in sites if s.wide_box and s.wide_box != s.box
                 and (results.get(s.key, {}).get("geocoded") != "address"
                      or results[s.key].get("_rank", 0) >= NEIGHBOUR_RANK)]
        for s in wider:
            s.box = s.wide_box
        if wider and not self._expired():
            self._round(wider, results, asked, recheck=True)
        for s in sites:
            if s.notes and s.key in results:
                results[s.key]["matched"] += " (" + "; ".join(s.notes) + ")"
        # A site one of whose questions failed has not been fully asked about:
        # keep an address if we got one, otherwise say nothing and try again.
        asked -= self.failed
        for key in self.failed:
            if results.get(key, {}).get("geocoded") != "address":
                results.pop(key, None)
        for r in results.values():
            r.pop("_rank", None)
        return results, asked


def dump_site(site: Site) -> str:
    """One line for a run log."""
    p = site.parsed
    return json.dumps({"kind": p.kind, "number": p.number, "road": p.road.label() if p.road else "",
                       "cross": p.cross.label() if p.cross else "", "place": p.place,
                       "localities": site.localities, "postcode": site.postcode})
