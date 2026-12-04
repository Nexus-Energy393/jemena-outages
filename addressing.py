"""
Reading a street address the way a person would.

The watch list comes out of the CRM as free text, and it is written every way
a shop address can be written:

    Retail 1 45 to 49 Main Road              unit label, "to" range
    Shop 3, 5 & 6 338-390 Racecourse Rd      several units before the number
    387 Keilor Road, NIDDRIE, 3042           suburb and postcode repeated
    Rowville, Cnr Fulham And Stud Rd         place name first, then a corner
    Summerhill SC, 850 Plenty Rd             centre name first
    15 Enterprise Ave (85 Hallam Road)       two addresses for one site

Until Dec 2026 every one of those went to the geocoder as typed, came back
empty, and the site was pinned on the centre of its suburb: 1,331 of 3,503
watched sites. `parse_address` pulls out what a geocoder can use: the house
number (or range), the road, and the cross street when the address is a
corner. No network, no state; everything here is unit tested.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

# Road types as Vicmap spells them (reference table ADDRESS.ROAD_TYPE), keyed
# by the spellings people actually type. Only types that are safe to read as
# the LAST word of a road are listed: "Park", "Point", "Glen", "Plaza",
# "Centre" and friends are far more often part of a place name.
_TYPE_WORDS = {
    "STREET": ("ST", "STR", "STREET", "STREE", "SREET", "STRET", "STEET"),
    "ROAD": ("RD", "ROAD", "ROA", "RO"),
    "AVENUE": ("AV", "AVE", "AVENUE"),
    "HIGHWAY": ("HWY", "HWAY", "HIGHWAY", "HIGHWA"),
    "DRIVE": ("DR", "DRV", "DVE", "DRIVE"),
    "COURT": ("CT", "CRT", "COURT"),
    "CRESCENT": ("CR", "CRES", "CRS", "CRESCENT"),
    "PARADE": ("PDE", "PARADE"),
    "PLACE": ("PL", "PLACE"),
    "BOULEVARD": ("BVD", "BLVD", "BLV", "BOULEVARD", "BOULEVARDE"),
    "WAY": ("WY", "WAY"),
    "LANE": ("LN", "LA", "LANE"),
    "GROVE": ("GR", "GV", "GVE", "GROVE"),
    "CLOSE": ("CL", "CLOSE"),
    "TERRACE": ("TCE", "TER", "TERRACE"),
    "ESPLANADE": ("ESP", "ESPLANADE"),
    "CIRCUIT": ("CCT", "CIRCUIT"),
    "CIRCLE": ("CIR", "CIRCLE"),
    "SQUARE": ("SQ", "SQUARE"),
    "WALK": ("WK", "WALK"),
    "RISE": ("RISE",),
    "FREEWAY": ("FWY", "FREEWAY"),
    "PARKWAY": ("PWY", "PKWY", "PARKWAY"),
    "PROMENADE": ("PROM", "PROMENADE"),
    "MEWS": ("MEWS",),
    "LOOP": ("LOOP",),
    "LINK": ("LINK",),
    "ROW": ("ROW",),
    "QUAY": ("QY", "QUAY"),
    "TRACK": ("TRK", "TRACK"),
    "TRAIL": ("TRL", "TRAIL"),
    "BYPASS": ("BYPASS",),
    "CHASE": ("CHASE",),
    "VISTA": ("VISTA",),
    "GLADE": ("GLADE",),
    "RETREAT": ("RETREAT",),
    "CREST": ("CREST",),
    "CONCOURSE": ("CONCOURSE",),
    "GARDENS": ("GDNS", "GARDENS"),
    "WYND": ("WYND",),
    "ALLEY": ("ALLEY",),
    "GATEWAY": ("GATEWAY",),
    "APPROACH": ("APPROACH",),
    "DEVIATION": ("DEVIATION",),
    "HEIGHTS": ("HTS", "HEIGHTS"),
    "RIDGE": ("RIDGE",),
    "GRANGE": ("GRANGE",),
    "COVE": ("COVE",),
    "BEND": ("BEND",),
    "CIRCUS": ("CIRCUS",),
    "HUB": ("HUB",),
}
ROAD_TYPES: dict[str, str] = {w: full for full, words in _TYPE_WORDS.items() for w in words}
# With no house number in front, only everyday road types are believed:
# "Victoria Gardens" and "Barkly Square" are shopping centres, not roads.
_CORE_TYPES = {"STREET", "ROAD", "AVENUE", "HIGHWAY", "DRIVE", "COURT", "CRESCENT", "PARADE", "PLACE",
               "BOULEVARD", "WAY", "LANE", "GROVE", "CLOSE", "TERRACE", "ESPLANADE", "CIRCUIT",
               "FREEWAY", "PARKWAY", "PROMENADE"}
# "Floriston & Chandler Rds": one type shared by both roads of a corner.
_PLURAL_TYPES = {"STS": "STREET", "STREETS": "STREET", "RDS": "ROAD", "ROADS": "ROAD", "AVES": "AVENUE",
                 "AVENUES": "AVENUE", "HWYS": "HIGHWAY", "HIGHWAYS": "HIGHWAY", "DRS": "DRIVE", "DRIVES": "DRIVE"}
ROAD_TYPES_ALL = {**ROAD_TYPES, **_PLURAL_TYPES}

# The CRM gets the type of a through road wrong often enough ("Geelong St" for
# Geelong Road) that these are accepted for one another when nothing better
# matches. A Plaza, Mall, Court or Lane of the same name is a different place.
THROUGH_ROAD_TYPES = {"ROAD", "STREET", "HIGHWAY", "AVENUE", "DRIVE", "PARADE", "BOULEVARD", "FREEWAY"}


def types_compatible(stated: str, actual: str) -> bool:
    """May a road the CRM calls `stated` be the register's `actual`?"""
    stated, actual = (stated or "").upper(), (actual or "").upper()
    return not stated or stated == actual or (stated in THROUGH_ROAD_TYPES and actual in THROUGH_ROAD_TYPES)


# Vicmap road_suffix codes (reference table ADDRESS.ROAD_SUFFIX).
ROAD_SUFFIXES = {
    "N": "N", "NTH": "N", "NORTH": "N", "S": "S", "STH": "S", "SOUTH": "S",
    "E": "E", "EAST": "E", "W": "W", "WEST": "W",
    "UPPER": "UP", "LOWER": "LR", "EXTENSION": "EX", "EXT": "EX", "CENTRAL": "CN",
}
_SUFFIX_NAMES = {"N": "North", "S": "South", "E": "East", "W": "West", "UP": "Upper",
                 "LR": "Lower", "EX": "Extension", "CN": "Central"}

# A number straight after one of these is a tenancy, not a street number.
_UNIT_WORDS = {
    "SHOP", "SHOPS", "UNIT", "UNITS", "SUITE", "SUITES", "LEVEL", "LVL", "LOT", "TENANCY", "KIOSK",
    "RETAIL", "SHOWROOM", "FACTORY", "OFFICE", "FLOOR", "BAY", "SITE", "STORE", "WAREHOUSE",
    "BUILDING", "BLDG", "PAD", "STAGE", "ROOM", "TOWER", "APARTMENT", "APT", "FLAT", "VILLA",
}
_FLOOR_WORDS = {"GROUND", "FIRST", "SECOND", "THIRD", "UPPER", "LOWER", "TOP", "BASEMENT", "MEZZANINE"}
# Roads with no type at all ("32 Broadway"). "The Esplanade" style names are
# handled separately: Vicmap files them as road_name "THE ESPLANADE", no type.
_TYPELESS = {"BROADWAY", "KINGSWAY", "ESPLANADE", "PARADE", "BOULEVARD", "QUEENSWAY", "FAIRWAY", "MIDWAY",
             "SPRINGWAY", "GREENWAY", "NORTHWAY", "SOUTHWAY", "EASTWAY", "WESTWAY", "CENTREWAY"}

_STATES = r"(?:AUSTRALIA|VICTORIA|VIC|NSW|QLD|TAS|ACT|NT|SA|WA)"
_NUM = r"\d+[A-Za-z]?"
_RANGE = rf"{_NUM}(?:\s*(?:-|/|\bto\b)\s*{_NUM})*"
_WORD = r"[A-Za-z][A-Za-z'\-]*"
_NAME = rf"{_WORD}(?:\s+{_WORD}){{0,4}}"
_TYPE = "(?:" + "|".join(sorted(ROAD_TYPES_ALL, key=len, reverse=True)) + ")"
_SUFFIX = "(?:" + "|".join(sorted(ROAD_SUFFIXES, key=len, reverse=True)) + ")"
_TAIL = rf"(?:\s+(?P<suffix>{_SUFFIX}))?"
_BEFORE_NUM = r"(?<![A-Za-z0-9/\-])"

# "45 to 49 Main Road", the road ending the piece (so the LAST type word wins:
# "12 St Georges Rd" is St Georges Road, not "12 St").
_RE_NUMBERED_END = re.compile(
    rf"{_BEFORE_NUM}(?P<num>{_RANGE})\s+(?P<name>{_NAME})\s+(?P<type>{_TYPE})\b\.?{_TAIL}\s*$", re.IGNORECASE)
# Same, but with something trailing ("123 High St Cranbourne Park"): first type word wins.
_RE_NUMBERED_ANY = re.compile(
    rf"{_BEFORE_NUM}(?P<num>{_RANGE})\s+(?P<name>{_WORD}(?:\s+{_WORD}){{0,4}}?)\s+(?P<type>{_TYPE})\b", re.IGNORECASE)
_RE_ROAD_ONLY = re.compile(rf"^(?P<name>{_NAME})\s+(?P<type>{_TYPE})\b\.?{_TAIL}\s*$", re.IGNORECASE)
_RE_NUMBERED_TYPELESS = re.compile(
    rf"{_BEFORE_NUM}(?P<num>{_RANGE})\s+(?P<name>the\s+{_WORD}|{_WORD})\s*$", re.IGNORECASE)
_RE_CORNER_WORD = re.compile(r"\b(?:cnr|crn|corner)\b\.?(?:\s+of\b)?", re.IGNORECASE)
_RE_JOIN = re.compile(r"\s*(?:&|\band\b|\bat\b|\+)\s*", re.IGNORECASE)
_RE_PO_BOX = re.compile(r"\b(?:p\.?\s*o\.?\s*box|gpo box|locked bag|private bag)\b", re.IGNORECASE)


@dataclass(frozen=True)
class Road:
    """A road the way Vicmap stores one: name, type, suffix, all upper case."""
    name: str
    type: str = ""      # "" = not stated (match any type)
    suffix: str = ""    # Vicmap code: N, S, E, W, UP, LR, EX, CN

    def label(self) -> str:
        """'Main Road', 'Bridge Street East': for display and name matching."""
        def cap(part: str) -> str:
            if part.startswith("MC") and len(part) > 3:
                return "Mc" + part[2:].capitalize()
            return part.capitalize()
        name = " ".join("-".join(cap(p) for p in w.split("-")) for w in self.name.split())
        parts = [name]
        if self.type:
            parts.append(self.type.capitalize())
        if self.suffix:
            parts.append(_SUFFIX_NAMES.get(self.suffix, self.suffix))
        return " ".join(parts)

    def name_variants(self) -> list[str]:
        """Spellings of the name worth asking a register for."""
        return road_name_variants(self.name)


@dataclass
class ParsedAddress:
    kind: str = "empty"                       # address | corner | street | place | empty
    number: tuple[int, int] | None = None     # house number, or range (first, last)
    alt_numbers: list[tuple[int, int]] = field(default_factory=list)
    road: Road | None = None
    cross: Road | None = None                 # the other road of a corner
    alt: list[tuple[tuple[int, int], Road]] = field(default_factory=list)  # second addresses
    place: str = ""                           # centre / building name, if any

    def street_label(self) -> str:
        return self.road.label() if self.road else ""


def _tidy(s: str) -> str:
    s = (s or "").replace("’", "'").replace("‘", "'").replace("`", "'")
    s = re.sub(r"[–—]", "-", s)
    # "Frankston - Dandenong Road", "Frankston/Dandenong Road" are one hyphenated name.
    s = re.sub(r"(?<=[A-Za-z])\s+-\s+(?=[A-Za-z])", "-", s)
    s = re.sub(r"(?<=[a-z])/(?=[A-Za-z]{3})", "-", s)
    s = re.sub(r"(?<=\d)\s*/\s+(?=[A-Za-z])", " ", s)          # "27 - 29 / Nepean Highway"
    s = re.sub(r"\b(?:in|out|north|south|east|west)bound\b", "", s, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", s).strip(" ,.;")


def road_name_variants(name: str) -> list[str]:
    """Every way the register might file a road the CRM names one way:

        MT ALEXANDER / MOUNT ALEXANDER      ST KILDA / SAINT KILDA
        PT NEPEAN / POINT NEPEAN            LT MALOP / LITTLE MALOP
        S GIPPSLAND / SOUTH GIPPSLAND       MCKENZIE / MC KENZIE
        HIGH ST (as in High St Rd) / HIGH STREET
        KINGSWAY / KINGS (the register files it as Kings Way)
        THE ESPLANADE / ESPLANADE
    """
    n = re.sub(r"\s+", " ", name.upper().replace("'", "").replace(".", "")).strip()
    out = [n]
    for a, b in (("MT ", "MOUNT "), ("MOUNT ", "MT "), ("ST ", "SAINT "), ("SAINT ", "ST "),
                 ("PT ", "POINT "), ("POINT ", "PT "), ("LT ", "LITTLE "), ("LITTLE ", "LT "),
                 ("N ", "NORTH "), ("S ", "SOUTH "), ("E ", "EAST "), ("W ", "WEST "),
                 ("NTH ", "NORTH "), ("STH ", "SOUTH "), ("THE ", "")):
        if n.startswith(a) and len(n) > len(a) + 1:
            out.append(b + n[len(a):])
    if re.match(r"^[NSEW] ", n):
        out.append(n[2:])                              # "1 S Linsell Boulevard": the S is noise
    if n.endswith(" ST"):
        out.append(n[:-3] + " STREET")                 # "High St Rd" is High Street Road
    if " " not in n and n.endswith("WAY") and len(n) > 6:
        out.append(n[:-3])                             # "Kingsway" is filed as Kings Way
    if " " not in n and not n.startswith("THE"):
        out.append("THE " + n)                         # "Esplanade" / "The Esplanade"
    m = re.match(r"^MC\s?([A-Z]+)(.*)$", n)
    if m:
        out += [f"MC{m.group(1)}{m.group(2)}", f"MC {m.group(1)}{m.group(2)}"]
    seen: list[str] = []
    for v in out:
        if v not in seen:
            seen.append(v)
    return seen


def _make_road(name: str, rtype: str = "", suffix: str = "") -> Road | None:
    words = [w for w in re.sub(r"[.']", "", name.upper()).split() if w not in ("CNR", "CRN", "CORNER")]
    # Labels that ran into the name: "Shop Main Street", "Rear Smith St".
    # ("Pt" is left alone: after a number it is Point, as in Pt Nepean Rd.)
    while len(words) > 1 and (words[0] in _UNIT_WORDS or words[0] in ("PART", "REAR", "FRONT", "NEAR", "OPP", "OPPOSITE", "OFF")):
        words = words[1:]
    if not words:
        return None
    rtype = ROAD_TYPES_ALL.get(rtype.upper().strip("."), "") if rtype else ""
    suffix = ROAD_SUFFIXES.get(suffix.upper(), "") if suffix else ""
    if words == ["THE"] and rtype:
        return Road("THE " + rtype, "", suffix)      # "The Esplanade": typeless in Vicmap
    if len(words) == 1 and len(words[0]) < 2:
        return None
    return Road(" ".join(words), rtype, suffix)


def _parse_number(raw: str) -> tuple[tuple[int, int] | None, list[tuple[int, int]]]:
    """'45 to 49' -> (45, 49); '2/658' -> (658, 658) (unit 2); '94/72-82' -> (72, 82)."""
    alts: list[tuple[int, int]] = []
    parts = [p.strip() for p in raw.split("/")]
    core = parts[-1]
    nums = [int(n) for n in re.findall(r"\d+", core)]
    if not nums:
        return None, alts
    first, last = nums[0], nums[-1]
    if last < first or last - first > 400:
        last = first                                  # "1009-101": a typo, trust the first
    if len(parts) > 1:
        # "523/531 High St" might be a range written with a slash.
        lead = [int(n) for n in re.findall(r"\d+", parts[0])]
        if lead and lead[-1] < first and first - lead[-1] <= 40 and lead[-1] >= 10:
            alts.append((lead[-1], first))
    return (first, last), alts


def strip_locality_tail(address: str, suburb: str = "", postcode: str = "") -> str:
    """'387 Keilor Road, NIDDRIE, 3042' -> '387 Keilor Road'."""
    s = _tidy(address)
    sub = _tidy(suburb)
    for _ in range(6):
        before = s
        s = re.sub(rf"[,\s]+{_STATES}\.?$", "", s, flags=re.IGNORECASE)
        s = re.sub(r"[,\s]+\d{4}$", "", s)
        if sub and len(s) > len(sub) and s.upper().endswith(sub.upper()) and s[-len(sub) - 1] in ", ":
            head = s[: -len(sub)].rstrip(" ,")
            # "12 Mount Road, Mount" is not a thing, but "Watsonia Road, WATSONIA" is:
            # only drop the suburb when a street still stands without it.
            if head:
                s = head
        s = s.strip(" ,.;")
        if s == before:
            break
    return s


def _drop_service_road(piece: str) -> str:
    """'Victoria Street Service Road' is Victoria Street."""
    return re.sub(r"\s+service\s+(?:road|rd|lane|ln)\b\.?", "", piece, flags=re.IGNORECASE)


_RE_LOCALITY_TAIL = re.compile(
    r",\s*(?P<suburb>[A-Za-z][A-Za-z .'\-]+?),?\s+(?:VIC|VICTORIA)\b\.?,?\s*(?P<postcode>\d{4})?(?:,?\s*AUSTRALIA)?\s*$",
    re.IGNORECASE)


def locality_from_address(address: str) -> tuple[str, str]:
    """('Docklands', '3008') from '440 Docklands Dr, Docklands VIC 3008, Australia'.
    For CRM rows whose suburb column is blank. ('', '') when the address does
    not spell a Victorian locality out."""
    s = _tidy(address)
    m = _RE_LOCALITY_TAIL.search(s)
    if m:
        return m.group("suburb").strip(" ,"), m.group("postcode") or ""
    m = re.search(r"\b(3\d{3}|8\d{3})(?:,?\s*AUSTRALIA)?$", s, re.IGNORECASE)
    return "", (m.group(1) if m else "")


def locality_variants(suburb: str) -> list[str]:
    """Names to try against the locality register: 'MT ELIZA' is filed as
    MOUNT ELIZA, and 'Keysborough South' is part of KEYSBOROUGH."""
    n = re.sub(r"\s+", " ", (suburb or "").upper().replace("'", "").replace(".", "")).strip(" ,")
    if not n:
        return []
    out = [n]
    if "-" in n:
        out.append(re.sub(r"\s+", " ", n.replace("-", " ")).strip())   # "Narre-Warren South"
    if n.startswith("MT "):
        out.append("MOUNT " + n[3:])
    if n.startswith("MOUNT "):
        out.append("MT " + n[6:])
    for tail in (" NORTH", " SOUTH", " EAST", " WEST", " CENTRAL"):
        if n.endswith(tail) and len(n) > len(tail) + 2:
            out.append(n[: -len(tail)])
    return out


def _numbered(piece: str, share_type: str = ""):
    """Find 'number + road' in a piece of text. Returns (number, alts, road) or None.
    share_type: a plural type used elsewhere in the address ("... Streets")."""
    # "T4/249 Middleborough Road": a tenancy code in front of the street number is not part of it.
    piece = re.sub(r"^\s*[A-Za-z]{1,3}-?\d+[A-Za-z]?\s*/\s*(?=\d)", "", _drop_service_road(piece))
    m = _RE_NUMBERED_END.search(piece) or _RE_NUMBERED_ANY.search(piece)
    typeless = False
    assumed_type = ""
    if not m:
        m = _RE_NUMBERED_TYPELESS.search(piece)
        if not m:
            return None
        nm = re.sub(r"\s+", " ", m.group("name").upper())
        if "-" in nm and not nm.startswith("THE "):
            assumed_type = "ROAD"       # "1089 Frankston-Flinders": town-to-town names are roads
        elif share_type:
            assumed_type = share_type   # "1181 Hoddle (Cnr Gipps Streets)"
        elif not (nm.startswith("THE ") or nm in _TYPELESS):
            return None
        typeless = True
    raw = m.group("num")
    # "Shop 4 Main Street": the 4 is the shop. "Level 1/670 Chapel St": 670 is the number.
    lead = [w.upper().strip(".") for w in piece[: m.start()].rstrip(" ,.-").split()]
    if lead and lead[-1] in _UNIT_WORDS and "/" not in raw:
        # ...but "Ground Floor 125-127 Lower Plenty Rd" names the floor in words.
        if not (len(lead) > 1 and lead[-2] in _FLOOR_WORDS):
            return None
    number, alts = _parse_number(raw)
    if not number:
        return None
    if typeless:
        road = _make_road(m.group("name"), assumed_type, "") if assumed_type else Road(re.sub(r"\s+", " ", m.group("name").upper()))
    else:
        gd = m.groupdict()
        road = _make_road(m.group("name"), m.group("type"), gd.get("suffix") or "")
    return (number, alts, road) if road else None


def _road_only(piece: str) -> Road | None:
    """A road named with no house number: 'Mount Alexander Road'."""
    piece = _drop_service_road(piece).strip(" ,.;-")
    # Tenancy label before the road: "Shop 4 Main Street".
    piece = re.sub(rf"^(?:{'|'.join(sorted(_UNIT_WORDS))})\s*[\w&]+\s+", "", piece, flags=re.IGNORECASE)
    m = _RE_ROAD_ONLY.match(piece)
    if m:
        road = _make_road(m.group("name"), m.group("type"), m.group("suffix") or "")
        if road and (road.type in _CORE_TYPES or road.name.startswith("THE ")):
            return road
        return None
    up = re.sub(r"\s+", " ", piece.upper())
    if up in _TYPELESS:
        return Road(up)
    return None


def _bare_name(piece: str) -> bool:
    """'Floriston' in 'Floriston & Chandler Rds': a road name with no type."""
    return bool(re.fullmatch(rf"{_WORD}(?:\s+{_WORD}){{0,2}}", piece)) and piece.upper() not in _UNIT_WORDS


def parse_address(address: str, suburb: str = "", postcode: str = "") -> ParsedAddress:
    out = ParsedAddress()
    text = strip_locality_tail(address, suburb, postcode)
    if not text or _RE_PO_BOX.search(text):
        return out
    has_corner_word = bool(_RE_CORNER_WORD.search(text))
    suburb_up = _tidy(suburb).upper()

    numbered: list[tuple[tuple[int, int], list, Road]] = []
    roads: list[Road] = []          # roads named without a number, in the order given
    places: list[str] = []
    any_plural = re.search(rf"\b({'|'.join(_PLURAL_TYPES)})\b", text, re.IGNORECASE)
    share_type = any_plural.group(1) if any_plural else ""
    for seg in re.split(r"[,()\[\];]", text):
        seg = seg.strip()
        if not seg:
            continue
        pieces = [p.strip() for p in _RE_JOIN.split(_RE_CORNER_WORD.sub(" & ", seg)) if p.strip()]
        found: list[tuple[str, object]] = []
        for piece in pieces:
            hit = _numbered(piece, share_type)
            if hit:
                found.append(("numbered", hit))
                continue
            road = _road_only(piece)
            found.append(("road", road) if road else ("text", piece))
        typed = [v for k, v in found if k == "road"]
        anchored = bool(typed) or any(k == "numbered" for k, _ in found)
        # "Floriston & Chandler Rds", "Corner Church and Bridge Rd": a bare name
        # joined to a typed road is a road too.
        plural = re.search(rf"\b({'|'.join(_PLURAL_TYPES)})\b", seg, re.IGNORECASE)
        for kind, value in found:
            if kind == "numbered":
                numbered.append(value)
            elif kind == "road":
                roads.append(value)
            elif typed and len(pieces) > 1 and _bare_name(value):
                bare = _make_road(value, plural.group(1) if plural else "", "")
                if bare:
                    roads.append(bare)
            elif not anchored:
                label = re.sub(rf"^(?:{'|'.join(sorted(_UNIT_WORDS))})\s*[\w&/\-]+\s*", "", value, flags=re.IGNORECASE).strip()
                if re.search(r"[A-Za-z]{3,}", label) and not re.search(r"\d", label) and label.upper() != suburb_up:
                    places.append(label)

    out.place = places[0] if places else ""
    if numbered:
        number, alts, road = numbered[0]
        out.kind, out.number, out.alt_numbers, out.road = "address", number, alts, road
        out.alt = [(n, r) for n, _, r in numbered[1:]]
        others = [r for r in roads if r.name != road.name]
        if others:
            out.cross = others[0]
        return out
    distinct: list[Road] = []
    for r in roads:
        if all(r.name != d.name for d in distinct):
            distinct.append(r)
    if len(distinct) >= 2:
        # With three roads named, the corner is the pair the address ends on.
        out.kind, out.road, out.cross = "corner", distinct[-2], distinct[-1]
        if len(distinct) == 2 or not has_corner_word:
            out.road, out.cross = distinct[0], distinct[1]
    elif distinct:
        out.kind, out.road = "street", distinct[0]
    elif out.place:
        out.kind = "place"
    return out


def street_for_matching(address: str, suburb: str = "", postcode: str = "") -> str:
    """The road a site fronts, as 'Main Road', or '' when the address does not
    plainly say. Corners return '' on purpose: the site fronts one of two roads
    and a name match on the wrong one is a false positive."""
    p = parse_address(address, suburb, postcode)
    if p.kind in ("address", "street") and p.road and p.road.type:
        return p.road.label()
    return ""
