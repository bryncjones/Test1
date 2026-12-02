#!/usr/bin/env python3
"""Fetch every tagged animal the Ocean Tracking Network (OTN) publishes without a login.

    python3 tools/fetch_otn.py [--workers 2] [--max-age-h 24] [--fetch-only]

Output: data/src/otn.json (see tools/SOURCE_SCHEMA.md). Standard library only.

Two public services on members.oceantrack.org are read (all behaviour below was confirmed by
live probes on 2026-12-02):

  GeoServer WFS  /geoserver/wfs
    otn:animals                 one feature per tagged animal: catalognumber, collectioncode,
                                scientificname, vernacularname, sex, life_stage, the release
                                time (datecollected, UTC) and the release point (the_geom).
                                The whole layer comes back in one GetFeature request.
    otn:otn_resources_metadata  one row per collection (project): names, citation, website.

  ERDDAP tabledap  /erddap/tabledap   (ERDDAP 2.31)
    otn_aat_animals             species of the animals of the OTN data centre
    otn_aat_tag_releases        tag releases (on ANIMALs, and sentinel tags on STATIONs), each
                                with the release time and the tag's expected_enddate
    otn_aat_project_attributes  project names, citations, licence text
    otn_aat_receivers           receiver model and serial number of each deployment record (OTN's
                                own data centre only)
    otn_aat_detections          detections of tags at receivers. Too large to read whole (the
                                server answers 413, out of memory), and its `time` variable has a
                                stale actual_range (2008-05-18 to 2016-11-16): a `time>=` later
                                than the range, or a `time<=` earlier than it, is refused although
                                rows exist. It is read per tag-owner project (tracker_reference)
                                with server-side functions:
                                  orderByCount("animal,deployment")            number of detections
                                  orderByDescending("animal,deployment,time")
                                    + orderByLimit("animal,deployment,10")     the 10 newest rows
                                for every (animal, receiver deployment). The second one sorts in
                                the server's memory and fails (413 or 503) above roughly 4 million
                                detections, so large projects are asked for in ranges of animal id.
                                For the few hundred animals whose newest rows fall after their
                                tag's expected end date, one more request per animal asks for the
                                newest row at or before that date at every deployment
                                (time<=... with orderByMax("deployment,time")).

One output record per animal. Its position is the newest of
  * the newest detection OTN publishes for it (method "acoustic": the position is the receiver
    deployment that heard the tag), and
  * the tagging / release event (method "release": the position the tagging team recorded).

OTN publishes no validity flag for a detection. A record is set aside where OTN's own data
contradict it (every case is counted in the notes of the output, and the receivers and animals
concerned are listed there):
  1. a detection dated before the animal's earliest release, or after the expected end date of
     every tag OTN lists for the animal (otn_aat_tag_releases.expected_enddate), unless it lies within
     AFTER_END_KM of a place where the animal is confirmed before that date (set_anchors) and a
     second detection of the animal there within an hour confirms it;
  2. a receiver deployment for which OTN states a positional uncertainty of 0.01 or more (the
     columns have no unit; the values equal the difference, in degrees, between two positions
     OTN holds for the deployment);
  3. receiver deployments whose position or clock the detections themselves contradict: two or
     more animals recorded at two deployments more than 5 km apart in the same second, or one
     after the other faster than 20 km/h (see find_contradictions for how it is decided which
     of the two is set aside);
  4. release coordinates that are a spreadsheet fill-down (latitude and longitude both stepping
     by exactly one degree from record to record).
One judgement is made that OTN's data do not state (the tables RANGE_KM, IMPOSSIBLE_WATERS,
INLAND_FAR, CROSSINGS and the Pacific salmon basins below): a detection where the species cannot have
been is set aside. Then, because OTN matches detections to animals by code alone:
  5. a detection nearer the release of another animal to which otn_aat_tag_releases gives the same
     transmitter code, while that animal's tag was live (set_rivals, row_reason);
  6. a receiver site where such a false match (or a species-impossible one) of an animal was found,
     for every animal of the same collection released within COHORT_KM of it; and every detection
     of an animal when at least half of its receiver sites (at least two) hold only false matches
     (set_suspects);
  7. a single detection (no second one of the animal within an hour within 5 km) away from every
     place where the animal is confirmed (isolated, set_anchors, judge);
  8. for an animal without an expected end date, detections after more than SILENCE_DAYS without
     any usable record (drop_after_silence; such animals are read whole when rows not read could
     fill the silence, fetch_all).
Of the records left, detections in steps that would need more than 20 km/h are set aside
(drop_impossible_steps). The animal is shown at its newest remaining record; when OTN holds a newer
detection row that is not used, its time is given as tHeardLater.
Nothing is modelled, averaged or interpolated. Every HTTP response is cached on disk, so a run
that is interrupted resumes where it stopped.
"""
import argparse
import json
import math
import re
import threading
import time
import urllib.parse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from common import Http, HttpError, now_iso, now_ms, write_source

HOST = "https://members.oceantrack.org"
ERDDAP = HOST + "/erddap/"
WFS = HOST + "/geoserver/wfs"
HOMEPAGE = "https://members.oceantrack.org/"
TRACK_MAX = 40
NEWEST_K = 10                       # newest detection rows asked for per (animal, receiver deployment)
PART_MAX = 2_000_000                # detections per newest-rows request: 3.5 million worked, 4.8 million did not
SAME_SECOND_KM = 5                  # one transmission cannot be heard by receivers farther apart than this
UNCERTAINTY_MAX = 0.01              # OTN's unlabelled positional uncertainty (evidently degrees): 0.01 is about 1 km
FAR_KM = 2000                       # detections farther than this from the release site are counted in the notes
AFTER_END_KM = 5                    # a detection after the expected end date is kept within this of a place the animal was confirmed at
NEAR_KM = 10                        # "close to the position shown", used only for a count in the notes

TOP_VARS = "detection_reference_id,deployment_id,time,latitude,longitude,detection_reference_type,detection_quality"
UNC_VARS = "deployment_id,latitude,longitude,uncertainty_in_latitude,uncertainty_in_longitude"
RECEIVER_VARS = "deployment_id,receiver_model,receiver_serial_number"
GROUP = "detection_reference_id,deployment_id"
PROJECT_VARS = ("project_reference,datacenter_reference,project_name,project_citation,project_infourl,"
                "project_doi,project_license,project_distribution_statement")

TRACK_KMH = 20                      # no animal tagged here keeps this up over more than SAME_SECOND_KM
NEIGHBOUR_KM = 200                  # beyond this an impossible step says nothing about the receivers (it is a false tag match)

# The one judgement this fetcher makes that OTN's data do not state: where a species cannot be.
# OTN matches detections to animals by transmitter code alone, and codes are not unique worldwide,
# so a tag of another study can be listed under an animal: on 2026-12-02 the public table put snow
# crabs from the Gulf of St. Lawrence in the Gulf of Mexico, in Norway and in the Red Sea, and a
# tomcod 541 km from its release 6.7 hours after it. OTN publishes no flag for this. The tables
# below were written on 2026-12-02 after listing, species by species, every detection row read by
# its distance from the animal's release site and by place. A detection the tables rule out is set
# aside, at whatever distance; the animal is then shown at its newest remaining record, and the
# time of the newest record set aside is given as tHeardLater.
# 1. Species that stay near where they were released: no detection farther than this from the release.
RANGE_KM = {
    # scientific name as OTN writes it: (limit in km, why)
    "Chionoecetes opilio": (200, "snow crab walk on the seabed"),
    "Homarus americanus": (300, "American lobster walk on the seabed"),
    "Microgadus tomcod": (100, "Atlantic tomcod is a small resident fish of estuaries"),
    "Coregonus huntsmani": (200, "Atlantic whitefish lives only in a few lakes and rivers of Nova Scotia"),
    "Anarhichas lupus": (300, "Atlantic wolffish is a sedentary bottom fish"),
    "Gadus morhua": (450, "beyond this, most cod rows in these data lie at receiver sites where impossible matches "
                          "of other species are also listed, or in waters cod cannot reach; rows along the Labrador "
                          "coast (460 to 570 km), which may be real movements, are set aside with them"),
    "Salvelinus alpinus": (500, "sea-run Arctic char stay in coastal waters near their river"),
    "Salmo trutta": (1000, "sea trout stay in coastal waters and do not cross an ocean"),
    "Siganus rivulatus": (1000, "marbled spinefoot is a coastal fish of the Red Sea and the eastern Mediterranean"),
}
# 2. Waters where a species cannot be. Not applied to an animal released inside the same box.
MARINE = {   # species of salt water only, in these data
    "Gadus morhua", "Chionoecetes opilio", "Homarus americanus", "Scomber scombrus", "Prionace glauca",
    "Thunnus thynnus", "Hippoglossus hippoglossus", "Squalus acanthias", "Chelonia mydas", "Anarhichas lupus",
    "Clupea harengus", "Myoxocephalus scorpius", "Myoxocephalus octodecemspinosus", "Amblyraja radiata",
    "Somniosus microcephalus", "Paragaleus pectoralis", "Siganus rivulatus",
}
GREAT_LAKES = ("the Great Lakes and the inland waters between 41N and 49.5N, 93W and 76W", (41.0, 49.5, -93.0, -76.0))
UPPER_ST_LAWRENCE = ("the fresh water of the St. Lawrence River above Quebec City, the Richelieu River and Lake Champlain",
                     (45.0, 47.0, -76.0, -71.25))
QUEBEC_CITY = ("the fresh water of the St. Lawrence River from Quebec City to the east end of the Ile d'Orleans",
               (46.5, 47.1, -71.25, -70.8))
INLAND_NB = ("the inland waters of New Brunswick and Maine north of 45.6N and west of 66.2W", (45.6, 47.5, -68.5, -66.2))
LAKES_93W = ("the lakes of inland North America near 49.7N 93.8W", (48.0, 51.0, -96.0, -92.0))
COLD = {"Salmo salar", "Gadus morhua", "Chionoecetes opilio", "Homarus americanus", "Microgadus tomcod",
        "Salvelinus alpinus", "Anarhichas lupus", "Hippoglossus hippoglossus", "Clupea harengus", "Coregonus huntsmani"}
IMPOSSIBLE_WATERS = [
    # (region as named in the notes, (south, north, west, east), scientific names that cannot be there)
    ("the Gulf of Mexico, Florida and the Bahamas", (23.0, 31.5, -98.0, -75.0), COLD),   # cold-water species
    ("the central and western Canadian Arctic", (66.0, 76.0, -130.0, -95.0),
     COLD | {"Prionace glauca", "Thunnus thynnus", "Anguilla rostrata", "Scomber scombrus", "Squalus acanthias",
             "Chelonia mydas", "Siganus rivulatus"}),
    (GREAT_LAKES[0], GREAT_LAKES[1], MARINE),
    (UPPER_ST_LAWRENCE[0], UPPER_ST_LAWRENCE[1], MARINE),
    (QUEBEC_CITY[0], QUEBEC_CITY[1], MARINE),
    (INLAND_NB[0], INLAND_NB[1], MARINE),
    (LAKES_93W[0], LAKES_93W[1], MARINE),
]
# 3. Inland fresh waters that no animal released far away in another water system reaches: every
#    species, if the animal was released more than INLAND_FAR_KM away and outside the box.
INLAND_FAR_KM = 300
INLAND_FAR = [GREAT_LAKES, UPPER_ST_LAWRENCE, LAKES_93W]
# 4. Ocean crossings: (description, release box, detection box, species)
CROSSINGS = [
    ("tagged in North American or Greenland waters and heard in European waters",
     (-90.0, 90.0, -180.0, -40.0), (35.0, 90.0, -20.0, 60.0), {"Salmo salar", "Squalus acanthias"}),
    ("tagged in European waters and heard on the North American coast south of 55N",
     (35.0, 90.0, -20.0, 60.0), (20.0, 55.0, -100.0, -57.0), {"Salmo salar", "Squalus acanthias"}),
    ("tagged in British or Irish waters and heard on the coast of Norway",
     (49.0, 61.0, -11.0, 2.0), (57.5, 72.0, 4.5, 32.0), {"Squalus acanthias"}),
]
# 5. Pacific salmon and trout (genus Oncorhynchus) of two river systems. A fish released in the Columbia
#    basin is not in the fresh water of the Fraser basin, and a fish released farther north (British
#    Columbia, Puget Sound) is not in the fresh water of the Columbia and Snake rivers, at any distance.
#    On 2026-12-02 OTN listed BC smolts at Columbia dams in the next year's smolt run, moving downstream.
COLUMBIA_RELEASE = [(45.9, 46.4, -124.1, -123.3),          # the Columbia estuary (releases only)
                    (45.3, 46.4, -123.3, -121.5),          # the lower Columbia up to the Bonneville area
                    (42.0, 49.0, -121.5, -110.0)]          # the Columbia and Snake rivers above it, in the US
COLUMBIA_FRESH = ("the fresh water of the Columbia and Snake rivers (the river above 123.3W, and the basin in the US "
                  "east of 121.5W)", COLUMBIA_RELEASE[1:])
FRASER_FRESH = ("the fresh water of the Fraser basin (east of 122.85W between 49N and 56N, without the Columbia "
                "tributaries of southern British Columbia)",
                [(49.0, 56.0, -122.85, -121.0), (49.7, 56.0, -121.0, -119.9), (50.6, 51.4, -119.9, -118.95)])
NORTH_OF_COLUMBIA_LAT = 47.0                                # released at or north of this and outside the Columbia basin


def salmon_basin(sci, home, lat, lon):
    """The basin rule (table 5) for an animal released at home: a reason, or None."""
    if not (sci and sci.startswith("Oncorhynchus ") and home):
        return None
    from_columbia = any(inbox(b, *home) for b in COLUMBIA_RELEASE)
    if from_columbia and any(inbox(b, lat, lon) for b in FRASER_FRESH[1]):
        return f"{sci} released in the Columbia basin and heard in {FRASER_FRESH[0]}"
    if not from_columbia and home[0] >= NORTH_OF_COLUMBIA_LAT and any(inbox(b, lat, lon) for b in COLUMBIA_FRESH[1]):
        return f"{sci} released north of the Columbia basin and heard in {COLUMBIA_FRESH[0]}"
    return None


PAIR_MS = 3600000                   # a detection is confirmed by another of the same animal within this time ...
COHORT_KM = 10                      # animals of one collection released within this of each other share a code series
ALL_ROWS_MAX = 50_000              # rule 11: an animal with at most this many detection rows can be read whole
SILENCE_DAYS = 300                  # without an expected end date: a detection after this long without any record is not used
SHARED_MIN_SITES = 2                # code evidently shared: at least this many sites, and at least half the sites, are false
MIN_SEP_MS = 10000                  # rows closer in time than this are one transmission (a doubled decode, or one ping heard twice)
FOREIGN_MIN = 2                     # a site where at least this many other animals had false matches is a false-match site
FOREIGN_HOME_KM = 50                # ... and is not used for an animal released farther than this from it


def inbox(box, lat, lon):
    s_, n_, w_, e_ = box
    return s_ <= lat <= n_ and w_ <= lon <= e_


def impossible(sci, home, lat, lon):
    """The reason a detection cannot be this animal (a key for the notes), or None.

    home: (lat, lon) of the animal's first release, or None."""
    if not sci:
        return None
    if home and sci in RANGE_KM and km(home[0], home[1], lat, lon) > RANGE_KM[sci][0]:
        return f"{sci} more than {RANGE_KM[sci][0]:,} km from its release site"
    for region, box, species in IMPOSSIBLE_WATERS:
        if sci in species and inbox(box, lat, lon) and not (home and inbox(box, *home)):
            return sci + " in " + region
    if home:
        for region, box in INLAND_FAR:
            if inbox(box, lat, lon) and not inbox(box, *home) and km(home[0], home[1], lat, lon) > INLAND_FAR_KM:
                return f"{sci} in {region}, released more than {INLAND_FAR_KM} km away"
        for what, rbox, dbox, species in CROSSINGS:
            if sci in species and inbox(rbox, *home) and inbox(dbox, lat, lon):
                return f"{sci} {what}"
    return salmon_basin(sci, home, lat, lon)


_print_lock = threading.Lock()


def log(*a):
    with _print_lock:
        print(time.strftime("%H:%M:%S"), *a, flush=True)


# --- small helpers -----------------------------------------------------------------------------
_ISO_RX = re.compile(r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(\.\d+)?Z$")


def iso_ms(s):
    """'2016-06-10T13:07:17Z' (the only form both services use) -> epoch milliseconds, else None."""
    m = _ISO_RX.match(s or "")
    if not m:
        return None
    y, mo, d, h, mi, sec = (int(x) for x in m.groups()[:6])
    try:
        base = int(datetime(y, mo, d, h, mi, sec, tzinfo=timezone.utc).timestamp()) * 1000
    except ValueError:
        return None
    return base + (int(round(float(m.group(7)) * 1000)) if m.group(7) else 0)


def ms_iso(ms):
    return datetime.fromtimestamp(ms // 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def day(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d")


def text(v):
    """A trimmed non-empty string, or None."""
    if v is None:
        return None
    v = " ".join(str(v).split())
    return v or None


def good_pos(lat, lon):
    return (isinstance(lat, (int, float)) and isinstance(lon, (int, float)) and lat == lat and lon == lon
            and -90 <= lat <= 90 and -180 <= lon <= 180 and not (abs(lat) < 1e-9 and abs(lon) < 1e-9))


def km(lat1, lon1, lat2, lon2):
    """Great-circle distance. Used for the 5 km same-second test and for counts in the notes, never for a position."""
    r = math.radians
    x = math.sin(r(lat2 - lat1) / 2) ** 2 + math.cos(r(lat1)) * math.cos(r(lat2)) * math.sin(r(lon2 - lon1) / 2) ** 2
    return 12742.0 * math.asin(math.sqrt(min(1.0, x)))


def lit(s):
    """A double-quoted, percent-encoded ERDDAP string literal."""
    return urllib.parse.quote('"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"', safe="")


def fn(name, arg):
    """A server-side function such as &orderByCount("a,b"), percent-encoded."""
    return "&" + name + "(" + urllib.parse.quote('"' + arg + '"') + ")"


def table(resp):
    """ERDDAP .json -> list of dicts."""
    t = resp["table"]
    names = t["columnNames"]
    return [dict(zip(names, r)) for r in t["rows"]]


def strip_node(code):
    """'NEP.KNTM' -> 'KNTM'. Collections of partner nodes carry the node as a prefix in GeoServer."""
    return code.split(".", 1)[1] if "." in code else code


def names(items, limit=None):
    items = sorted(items)
    if limit and len(items) > limit:
        return ", ".join(items[:limit]) + f" and {len(items) - limit} more"
    return ", ".join(items)


def fill_down_runs(points):
    """Chains of three or more coordinate pairs in which latitude rises by exactly 1 degree and
    longitude changes by exactly 1 degree (always up, or always down) from one to the next.

    That is what dragging a cell down a spreadsheet column produces; real release sites do not
    line up like this. points: iterable of (lat, lon). Returns a list of chains (lists of points).
    """
    key = lambda p: (round(p[0], 6), round(p[1], 6))
    have = {key(p): p for p in points}
    out = []
    for step in (1.0, -1.0):
        for k in sorted(have):
            if (round(k[0] - 1.0, 6), round(k[1] - step, 6)) in have:
                continue                                    # not the start of a chain
            chain = [k]
            while (round(chain[-1][0] + 1.0, 6), round(chain[-1][1] + step, 6)) in have:
                chain.append((round(chain[-1][0] + 1.0, 6), round(chain[-1][1] + step, 6)))
            if len(chain) >= 3:
                out.append(chain)
    return out


class Otn:
    def __init__(self, workers, max_age_h):
        # min_interval spaces request starts; each per-project detection query runs for tens of
        # seconds on the server, so concurrency is kept at `workers` (default 2), well under 4.
        self.http = Http("otn", min_interval=0.5, timeout=480, retries=3)
        self.workers = workers
        self.max_age_h = max_age_h
        self.failed = []         # (tag project, why) for detection queries that could not be completed
        self.before_failed = []  # animals for which a fetch_before request failed or could not be asked
        self.silence_failed = [] # animals for which a fetch_all request failed
        self.resp_times = []     # when each response used was fetched (file time of its cache entry)

    def get(self, url, **kw):
        out = self.http.get(url, max_age_h=self.max_age_h, **kw)
        try:
            self.resp_times.append(self.http._path(url).stat().st_mtime)
        except OSError:
            pass
        return out

    def erddap(self, dataset, query):
        return table(self.get(f"{ERDDAP}tabledap/{dataset}.json?{query}"))

    def erddap_or_empty(self, dataset, query):
        """Like erddap(), but ERDDAP's 404 'Your query produced no matching results' is an empty list."""
        try:
            return self.erddap(dataset, query)
        except HttpError as e:
            if e.status == 404 and "no matching results" in e.body:
                return []
            raise

    def wfs(self, layer):
        return self.get(f"{WFS}?service=WFS&version=2.0.0&request=GetFeature&typeNames={urllib.parse.quote(layer)}"
                        f"&outputFormat=application/json")

    # --- stage A: the small tables ---------------------------------------------------------------
    def load_catalogue(self):
        idx = table(self.get(f"{ERDDAP}tabledap/index.json?page=1&itemsPerPage=1000"))
        self.erddap_ids = sorted(r["Dataset ID"] for r in idx if r["Dataset ID"] != "allDatasets")
        log("ERDDAP tabledap datasets:", ", ".join(self.erddap_ids))
        info = table(self.get(f"{ERDDAP}info/otn_aat_detections/index.json"))
        g = {r["Attribute Name"]: r["Value"] for r in info if r["Variable Name"] == "NC_GLOBAL"}
        self.license = text(g.get("license"))
        self.det_time_coverage_end = text(g.get("time_coverage_end"))
        self.det_time_coverage_start = text(g.get("time_coverage_start"))
        self.unc_units = sorted({text(r["Value"]) or "" for r in info
                                 if r["Variable Name"] in ("uncertainty_in_latitude", "uncertainty_in_longitude")
                                 and r["Attribute Name"] == "units"})
        caps = self.get(f"{WFS}?service=WFS&version=2.0.0&request=GetCapabilities", as_json=False).decode("utf-8", "replace")
        self.wfs_layers = sorted(set(re.findall(r"<Name>([^<]+)</Name>", caps)))
        log("GeoServer WFS layers:", ", ".join(self.wfs_layers))
        for need in ("otn:animals", "otn:otn_resources_metadata"):
            if need not in self.wfs_layers:
                raise SystemExit(f"GeoServer no longer lists {need}; the fetcher must be revised")

    def load_small_tables(self):
        self.e_animals = self.erddap("otn_aat_animals", "")
        self.e_releases = self.erddap("otn_aat_tag_releases", "")
        self.e_projects = {r["project_reference"]: r for r in self.erddap("otn_aat_project_attributes", PROJECT_VARS)}
        log(f"ERDDAP: {len(self.e_animals)} animals, {len(self.e_releases)} tag releases, {len(self.e_projects)} projects")
        fc = self.wfs("otn:animals")
        self.g_animals = fc["features"]
        matched = fc.get("numberMatched", fc.get("totalFeatures"))
        if matched is not None and matched != len(self.g_animals):
            raise SystemExit(f"otn:animals returned {len(self.g_animals)} of {matched} features: paging is needed")
        self.g_projects = {}
        for f in self.wfs("otn:otn_resources_metadata")["features"]:
            self.g_projects.setdefault(f["properties"]["collectioncode"], f["properties"])
        log(f"GeoServer: {len(self.g_animals)} animal features, {len(self.g_projects)} collections described")
        self.load_uncertainty()

    def load_uncertainty(self):
        # Which physical receiver each deployment record is (OTN's own data centre only; partner nodes are not in
        # this table). Used to recognise one receiver that OTN lists under two deployment records at once.
        self.receiver_of = {}
        for r in self.erddap("otn_aat_receivers", RECEIVER_VARS):
            model, serial = text(r.get("receiver_model")), text(r.get("receiver_serial_number"))
            if model and serial and serial.upper() != "UNKNOWN":
                self.receiver_of[r["deployment_id"] or ""] = (model, serial)
        log(f"receiver deployments with a serial number: {len(self.receiver_of)}")
        # Receiver deployments for which OTN states a positional uncertainty (a `!=0` constraint is
        # applied by the database and answers in about 10 s; rows without a value do not match it).
        self.unc = defaultdict(list)       # deployment_id -> [(lat, lon, uncertainty_in_latitude, uncertainty_in_longitude)]
        for col in ("uncertainty_in_latitude", "uncertainty_in_longitude"):
            for r in self.erddap_or_empty("otn_aat_detections", UNC_VARS + "&" + col + "!=0" + "&distinct()"):
                v = (r["latitude"], r["longitude"], r["uncertainty_in_latitude"], r["uncertainty_in_longitude"])
                if v not in self.unc[r["deployment_id"]]:
                    self.unc[r["deployment_id"]].append(v)
        log(f"deployments with a stated positional uncertainty: {len(self.unc)}")

    # --- stage B: detections ---------------------------------------------------------------------
    def tracker_projects(self):
        """Every value of tracker_reference (the tag owner's project) in the detections table.

        A whole-table distinct() fails (HTTP 413, out of memory), but the database applies `!=`
        constraints, so asking for the projects NOT already known is cheap. Repeat until none are left.
        """
        known = {a["animal_project_reference"] for a in self.e_animals}
        known |= {r["release_project_reference"] for r in self.e_releases}
        for _ in range(6):
            cons = "".join("&tracker_reference!=" + lit(p) for p in sorted(known))
            rows = self.erddap_or_empty("otn_aat_detections", "tracker_reference" + cons + "&distinct()")
            more = {r["tracker_reference"] for r in rows} - known
            if not more:
                break
            log("tag projects found only in the detections table:", ", ".join(sorted(more, key=str)))
            known |= more
        else:
            raise SystemExit("could not enumerate tracker_reference values")
        # every detection row must belong to an animal: sentinel tags would be reference type STATION
        other = self.erddap_or_empty("otn_aat_detections",
                                     "detection_reference_type&detection_reference_type!=" + lit("ANIMAL") + "&distinct()")
        self.det_other_types = sorted({str(r["detection_reference_type"]) for r in other})
        return sorted(p for p in known if p)

    def newest_rows(self, p, cnt):
        """The NEWEST_K newest detection rows of every (animal, deployment) of tag project p.

        Asked for in ranges of animal id that hold at most PART_MAX detections each (the counts are
        known from `cnt`): (-inf, h1], (h1, h2], ... (hk, +inf). The database and ERDDAP each apply
        the range with their own string order (the database's ignores punctuation), so a few ids near
        a boundary satisfy neither side and come back in no range. They are found by comparing with
        `cnt` and are then asked for one by one with an equality constraint, which both sides agree on.
        """
        per = Counter()
        for r in cnt:
            per[r["detection_reference_id"]] += r["time"]
        cuts, acc = [], 0
        ids = sorted(per)
        for i, ind in enumerate(ids):
            if acc and acc + per[ind] > PART_MAX:
                cuts.append(ids[i - 1])
                acc = 0
            acc += per[ind]
        where = "&tracker_reference=" + lit(p)
        tail = fn("orderByDescending", GROUP + ",time") + fn("orderByLimit", f"{GROUP},{NEWEST_K}")
        rows = []
        for lo, hi in zip([None] + cuts, cuts + [None]):
            rng = ("&detection_reference_id>" + lit(lo) if lo is not None else "") + \
                  ("&detection_reference_id<=" + lit(hi) if hi is not None else "")
            rows += self.erddap_or_empty("otn_aat_detections", TOP_VARS + where + rng + tail)
        want = {(r["detection_reference_id"], r["deployment_id"]) for r in cnt}
        lost = sorted({k[0] for k in want - {(r["detection_reference_id"], r["deployment_id"]) for r in rows}})
        if len(lost) > 400:
            raise HttpError(p, 0, f"{len(lost)} animals missing from the newest-rows answers")
        for ind in lost:
            rows += self.erddap_or_empty("otn_aat_detections", TOP_VARS + where + "&detection_reference_id=" + lit(ind) + tail)
        missing = want - {(r["detection_reference_id"], r["deployment_id"]) for r in rows}
        if missing:
            raise HttpError(p, 0, f"{len(missing)} (animal, deployment) groups missing from the newest-rows answers")
        return rows, len(cuts) + 1 + len(lost)

    def fetch_detections(self, trackers):
        """Per tag project: the detection count and the NEWEST_K newest rows of every (animal, deployment)."""
        self.det = {}      # tracker -> (count rows, newest rows)

        def one(p):
            t0 = time.time()
            try:
                cnt = self.erddap_or_empty("otn_aat_detections",
                                           GROUP + ",time&tracker_reference=" + lit(p) + fn("orderByCount", GROUP))
                top, parts = self.newest_rows(p, cnt) if cnt else ([], 0)
            except HttpError as e:
                self.failed.append((p, f"HTTP {e.status}: {e.body[:160]}"))
                log(f"  {p}: FAILED {e}")
                return
            self.det[p] = (cnt, top)
            if cnt:
                log(f"  {p}: {len(cnt)} (animal, deployment) groups, {sum(r['time'] for r in cnt)} detections, "
                    f"{len(top)} newest rows in {parts} request(s), {time.time() - t0:.0f}s")

        with ThreadPoolExecutor(self.workers) as ex:
            list(ex.map(one, trackers))

    def fetch_all(self, inds):
        """Every detection row of each of these animals (one request per animal). Returns {animal id: rows};
        animals whose request failed are added to self.silence_failed."""
        out = {}

        def one(ind):
            try:
                out[ind] = self.erddap("otn_aat_detections", TOP_VARS + "&detection_reference_id=" + lit(ind))
            except HttpError as e:
                self.silence_failed.append(ind)
                log(f"  all rows of {ind}: FAILED {e}")

        with ThreadPoolExecutor(self.workers) as ex:
            list(ex.map(one, sorted(inds)))
        return out

    def fetch_before(self, wants):
        """For animals whose newest rows at some deployment all fall after the tag's expected end date:
        the newest row at or before that date at every deployment (one small request per animal).

        wants: {animal id: expected end date, epoch ms}. Returns {animal id: rows}; animals whose request
        failed or could not be asked are added to self.before_failed.
        """
        out = {}
        lo = iso_ms(self.det_time_coverage_start)

        def one(item):
            ind, end = item
            if lo is not None and end < lo:
                # the server refuses a time<= earlier than its stale metadata range, although rows exist
                self.before_failed.append(ind)
                return
            try:
                out[ind] = self.erddap(
                    "otn_aat_detections", TOP_VARS + "&detection_reference_id=" + lit(ind) + "&time<=" + ms_iso(end)
                    + fn("orderByMax", "deployment_id,time"))
            except HttpError as e:
                if e.status == 404 and "nRows = 0" in e.body:
                    out[ind] = []                  # the animal has no detection at or before that date
                    self.resp_times.append(time.time())     # an empty answer is not cached: it was given just now
                else:                              # includes the 404 "outside of the variable's actual_range"
                    self.before_failed.append(ind)
                    log(f"  older rows of {ind}: FAILED {e}")

        with ThreadPoolExecutor(self.workers) as ex:
            list(ex.map(one, sorted(wants.items())))
        return out


# --- stage C: one record per animal -----------------------------------------------------------
def build_registry(o):
    """Read every table into one entry per animal. Returns (registry, counters)."""
    now = now_ms()
    c = Counter()
    reg = {}

    def entry(ind):
        a = reg.get(ind)
        if a is None:
            a = reg[ind] = {"coll": None, "proj": None, "sci": None, "commons": [], "sex": None, "stage": None,
                            "rels": {}, "rel_times": set(), "ends": [], "rows": {}, "gn": {}, "n": 0, "in": set()}
        return a

    # --- release coordinates that are a spreadsheet fill-down ---------------------------------
    pos = {"gs": defaultdict(dict), "er": defaultdict(lambda: defaultdict(set))}   # service -> project -> animal -> point(s)
    for f in o.g_animals:
        p = f["properties"]
        geom = f.get("geometry") or {}
        lat, lon = p.get("latitude"), p.get("longitude")
        if (lat is None or lon is None) and geom.get("type") == "Point":
            lon, lat = geom["coordinates"][:2]
        if text(p.get("catalognumber")) and good_pos(lat, lon):
            pos["gs"][strip_node(p["collectioncode"])].setdefault(p["catalognumber"], (round(lat, 6), round(lon, 6)))
    for r in o.e_releases:
        if r["release_reference_type"] == "ANIMAL" and good_pos(r.get("latitude"), r.get("longitude")):
            pos["er"][r["release_project_reference"]][r["release_reference_id"]].add((round(r["latitude"], 6), round(r["longitude"], 6)))
    bad = {"gs": defaultdict(set), "er": defaultdict(set)}      # service -> project -> fill-down points not to be used
    o.fill_down = []                                            # (service, project, chain, anchor) for the notes
    for svc, other in (("gs", "er"), ("er", "gs")):
        for proj, per in pos[svc].items():
            pts = set(per.values()) if svc == "gs" else set().union(*per.values())
            for chain in fill_down_runs(pts):
                chain_set = set(chain)
                # The one point of the chain worth keeping is the one the other service gives to
                # animals that this service puts elsewhere on the chain. Without that, none is.
                anchors = set()
                for ind, mine in per.items():
                    mine = {mine} if svc == "gs" else mine
                    theirs = pos[other].get(proj, {}).get(ind)
                    theirs = set() if theirs is None else ({theirs} if other == "gs" else theirs)
                    for q in theirs & chain_set:
                        if (mine & chain_set) - {q}:
                            anchors.add(q)
                anchor = next(iter(anchors)) if len(anchors) == 1 else None
                bad[svc][proj] |= chain_set - {anchor}
                o.fill_down.append((svc, proj, chain, anchor))
    o.fill_down_animals = set()

    def add_release(a, ind, svc, proj, t, lat, lon, rank):
        """One release per distinct time. rank 0 = the animal's own record (GeoServer), 1 = a tag's record (ERDDAP)."""
        a["rel_times"].add(t)
        if (round(lat, 6), round(lon, 6)) in bad[svc].get(proj, ()):
            c[svc + "_release_fill_down_coordinates"] += 1
            o.fill_down_animals.add(ind)
            return
        cur = a["rels"].get(t)
        if cur is None:
            a["rels"][t] = [lat, lon, rank, False]
        elif abs(cur[0] - lat) > 1e-6 or abs(cur[1] - lon) > 1e-6:
            cur[3] = True                      # two different positions for the same release time
            if rank < cur[2]:
                a["rels"][t] = [lat, lon, rank, True]

    # GeoServer otn:animals: species and the release event
    for f in o.g_animals:
        p = f["properties"]
        ind = p.get("catalognumber")
        if not text(ind):
            c["gs_no_catalognumber"] += 1
            continue
        a = entry(ind)
        if "gs" in a["in"]:
            c["gs_repeated_features"] += 1
        a["in"].add("gs")
        if a["coll"] and a["coll"] != p["collectioncode"]:
            c["gs_two_collections"] += 1
        a["coll"] = a["coll"] or p["collectioncode"]
        if text(p.get("kingdom")) not in (None, "Animalia"):
            a["not_animal"] = True
        sci = text(p.get("scientificname"))
        if a["sci"] and sci and a["sci"] != sci:
            c["gs_repeated_other_species"] += 1
        a["sci"] = a["sci"] or sci
        v = text(p.get("vernacularname"))
        if v and v not in a["commons"]:
            a["commons"].append(v)
        a["sex"] = a["sex"] or text(p.get("sex"))
        a["stage"] = a["stage"] or text(p.get("life_stage"))
        lat, lon = p.get("latitude"), p.get("longitude")
        if lat is None or lon is None:            # some nodes leave the two columns empty; the point geometry is there
            geom = f.get("geometry") or {}
            if geom.get("type") == "Point":
                lon, lat = geom["coordinates"][:2]
                c["gs_position_from_geometry"] += 1
        t = iso_ms(p.get("datecollected"))
        if t is None or not good_pos(lat, lon):
            c["gs_release_unusable"] += 1
            if t is not None and t <= now:
                a["rel_times"].add(t)
        elif t > now:
            c["gs_release_in_future"] += 1
        else:
            add_release(a, ind, "gs", strip_node(p["collectioncode"]), t, lat, lon, 0)

    # ERDDAP otn_aat_animals: species for the few animals GeoServer does not list
    for r in o.e_animals:
        ind = r["animal_reference_id"]
        if not text(ind):
            continue
        a = entry(ind)
        a["in"].add("ea")
        a["proj"] = a["proj"] or r["animal_project_reference"]
        sci = text(r.get("scientificname"))
        if a["sci"] and sci and a["sci"] != sci:
            c["species_differs_between_services"] += 1
        if a["sci"] is None:
            a["sci"] = sci
            if "gs" not in a["in"] and text(r.get("vernacularname")):
                a["commons"].append(text(r.get("vernacularname")))
        a["sex"] = a["sex"] or text(r.get("sex"))
        a["stage"] = a["stage"] or text(r.get("life_stage"))

    # ERDDAP otn_aat_tag_releases: release events (a second copy for most animals, the only one for some)
    # and the expected end date of each tag
    for r in o.e_releases:
        if r["release_reference_type"] != "ANIMAL":
            c["release_rows_not_on_animals"] += 1      # sentinel / range-test tags moored at stations
            continue
        ind = r["release_reference_id"]
        if not text(ind):
            continue
        a = entry(ind)
        a["in"].add("er")
        a["proj"] = a["proj"] or r["release_project_reference"]
        a["ends"].append(iso_ms(r.get("expected_enddate")))        # None when OTN gives no end date for this tag
        t, lat, lon = iso_ms(r.get("time")), r.get("latitude"), r.get("longitude")
        if t is None or not good_pos(lat, lon):
            c["erddap_release_unusable"] += 1
            if t is not None and t <= now:
                a["rel_times"].add(t)
        elif t > now:
            c["erddap_release_in_future"] += 1
        else:
            add_release(a, ind, "er", r["release_project_reference"], t, lat, lon, 1)

    # ERDDAP otn_aat_detections: count and newest rows per (animal, receiver deployment)
    o.newest_raw_det = None
    for tracker, (cnt, top) in o.det.items():
        for r in cnt:
            ind = r["detection_reference_id"]
            if not text(ind) or not isinstance(r["time"], int):
                c["det_groups_without_animal_id"] += 1
                continue
            a = entry(ind)
            a["in"].add("ed")
            a["proj"] = a["proj"] or tracker
            a["n"] += r["time"]
            a["gn"][r["deployment_id"] or ""] = r["time"]
            c["detections"] += r["time"]
            c["detection_groups"] += 1
        for r in top:
            add_row(o, reg, c, r, now)
    for a in reg.values():
        a["window"] = window(a)
    return reg, c


def add_row(o, reg, c, r, now, refetched=False):
    """Store one detection row under its animal and deployment. Returns True if it was new.

    refetched: the row comes from the second, per-animal request and may simply be one already read."""
    ind = r["detection_reference_id"]
    if not text(ind) or ind not in reg:
        return False
    if r["detection_reference_type"] != "ANIMAL":
        c["det_rows_not_on_animals"] += 1
        return False
    t, lat, lon = iso_ms(r.get("time")), r.get("latitude"), r.get("longitude")
    if t is None or not good_pos(lat, lon):
        c["det_rows_unusable"] += 1
        return False
    if t > now:
        c["det_rows_in_future"] += 1
        return False
    o.newest_raw_det = t if o.newest_raw_det is None else max(o.newest_raw_det, t)
    g = reg[ind]["rows"].setdefault(r["deployment_id"] or "", {})
    if t in g:
        if not refetched:
            c["det_rows_same_second_twice"] += 1      # the same second at the same deployment: one detection
        return False
    g[t] = (lat, lon, text(r.get("detection_quality")))
    reg[ind].pop("_pts", None)                       # the sorted copy that isolated() keeps is out of date
    return True


def window(a):
    """(release time, expected end) between which OTN's own tables say the animal carried a working tag.

    The release is the earliest release time OTN gives for the animal. The end is the latest
    expected_enddate of its tags, and None if any of its tags has none or the animal is not in the
    release table (then no end is applied).
    """
    start = min(a["rel_times"]) if a["rel_times"] else None
    end = max(a["ends"]) if a["ends"] and None not in a["ends"] else None
    return start, end


def site(lat, lon):
    """A receiver site: the position to 4 decimals (about 11 m). Several deployment records can share one."""
    return (round(lat, 4), round(lon, 4))


def row_reason(a, t, lat, lon, dep=None):
    """Why a detection row cannot be this animal according to OTN's tables or the species table, or None."""
    start, end = a["window"]
    if start is not None and t < start:
        return "before_release"
    if end is not None and t > end:
        # expected_enddate is OTN's estimate of the battery life. Past it, a detection is kept only at
        # (within AFTER_END_KM of) a place where the animal is confirmed before that date: one of its
        # releases or a confirmed detection inside the window that passed every test (a["anchors"], set
        # by set_anchors once the contradicted receivers are known; until then no such row is kept), and
        # only if another detection of the animal at that place within an hour confirms it.
        if not any(km(alat, alon, lat, lon) <= AFTER_END_KM for alat, alon in a.get("anchors", ())):
            return "after_expected_end"
        if isolated(a, dep, t, lat, lon):
            return "after_expected_end_single"
    if impossible(a["sci"], first_release(a), lat, lon):
        return "impossible_for_species"
    home = first_release(a)
    for _, ys, ye, ylat, ylon in a.get("rivals", ()):
        # OTN lists the same transmitter code for another animal whose tag was live at this time, and the
        # detection lies nearer that animal's release: the detection is evidently of the other tag
        if ys <= t and (ye is None or t <= ye) and (home is None or km(ylat, ylon, lat, lon) < km(home[0], home[1], lat, lon)):
            return "shared_code"
    return None


def isolated(a, dep, t, lat, lon):
    """True when no other detection row of the animal lies within PAIR_MS and SAME_SECOND_KM of this one.

    A single decode with no second one nearby in time is what a false detection (a collision of other
    tags' transmissions, or another tag with the same code passing by) looks like. When the row is the
    oldest one read at its deployment and OTN holds older rows there that were not read, a confirming
    row could be among them; the row is then treated as isolated (the older record is preferred)."""
    pts = a.get("_pts")
    if pts is None:
        pts = a["_pts"] = sorted((tt, la, lo) for g in a["rows"].values() for tt, (la, lo, _) in g.items())
        a["_ts"] = [p[0] for p in pts]
    import bisect
    i = bisect.bisect_left(a["_ts"], t - PAIR_MS)
    while i < len(pts) and pts[i][0] <= t + PAIR_MS:
        tt, la, lo = pts[i]
        if abs(tt - t) >= MIN_SEP_MS and km(la, lo, lat, lon) <= SAME_SECOND_KM:
            return False
        i += 1
    return True


def norm_code(code):
    """A transmitter code with leading zeros dropped from each numeric part: 'A69-1105-083' and 'A69-1105-83' are one id."""
    if not code:
        return code
    return "-".join(p.lstrip("0") or "0" if p.isdigit() else p for p in code.strip().upper().split("-"))


def set_rivals(o, reg):
    """For every animal: the other animals that OTN's release table gives the same transmitter code
    (transmittername), with the life of that tag: [(other animal, release ms, expected end ms or None, lat, lon)]."""
    by_code = defaultdict(list)
    for r in o.e_releases:
        code = norm_code(text(r.get("transmittername")))
        ind = r["release_reference_id"]
        t = iso_ms(r.get("time"))
        if r["release_reference_type"] != "ANIMAL" or not code or not text(ind) or t is None:
            continue
        lat, lon = r.get("latitude"), r.get("longitude")
        if not good_pos(lat, lon):
            continue
        by_code[code].append((ind, t, iso_ms(r.get("expected_enddate")), lat, lon))
    o.shared_codes = sum(1 for v in by_code.values() if len({x[0] for x in v}) > 1)
    for code, tags in by_code.items():
        if len({x[0] for x in tags}) < 2:
            continue
        for ind in {x[0] for x in tags}:
            if ind in reg:
                reg[ind].setdefault("rivals", []).extend(x for x in tags if x[0] != ind)


FALSE_MATCH = ("impossible_for_species", "shared_code")


def set_suspects(o, reg):
    """Two tests that use what the other tests found.

    1. Cohort: a receiver site where a detection of one animal was set aside as impossible for the species or
       as another tag's code is not used for any animal of the same collection released within COHORT_KM of
       that animal: such animals carry tags of one code series, and the false matches come from another
       project's tags of the same series.
    2. Code evidently shared: when, of the receiver sites at which an animal's rows were read, at least
       SHARED_MIN_SITES and at least half have only rows set aside as false matches, its code is evidently
       carried by other tags too, and none of its detections is used.
    Sets a["cohort_bad"] (list of (lat, lon)) and a["code_shared"]."""
    bad_by_coll = defaultdict(list)          # collection -> [(release lat, lon), {false sites}]
    for ind, a in reg.items():
        home = first_release(a)
        if not a["rows"] or home is None:
            continue
        sites = set()
        for dep, g in a["rows"].items():
            for t, (lat, lon, _) in g.items():
                if judge(o, ind, a, dep, t, lat, lon, stage=1) in FALSE_MATCH:
                    sites.add(site(lat, lon))
        if sites:
            bad_by_coll[a["coll"] or a["proj"]].append((home, sites))
    o.cohort_animals, o.shared_animals = set(), set()
    # sites where detections of animals of any collection were set aside as false matches
    false_at = defaultdict(set)              # site -> {(animal, collection)}
    for ind, a in reg.items():
        home = first_release(a)
        if not a["rows"] or home is None:
            continue
        for dep, g in a["rows"].items():
            for t, (lat, lon, _) in g.items():
                if judge(o, ind, a, dep, t, lat, lon, stage=1) in FALSE_MATCH:
                    false_at[site(lat, lon)].add((ind, a["coll"] or a["proj"]))
    o.false_sites = {s: v for s, v in false_at.items() if len({x[0] for x in v}) >= FOREIGN_MIN}
    grid = defaultdict(list)                 # 0.1-degree cells; +-1 cell in latitude and +-2 in longitude cover 5 km up to about 75N
    for s in o.false_sites:
        grid[(int(s[0] // 0.1), int(s[1] // 0.1))].append(s)
    for ind, a in reg.items():
        a["foreign_bad"] = []
        home = first_release(a)
        if not a["rows"] or home is None:
            continue
        mine = a["coll"] or a["proj"]
        near = set()
        for dep, g in a["rows"].items():
            for t, (lat, lon, _) in g.items():
                cy, cx = int(lat // 0.1), int(lon // 0.1)
                for s in (x for dy in (-1, 0, 1) for dx in (-2, -1, 0, 1, 2) for x in grid.get((cy + dy, cx + dx), ())):
                    who = o.false_sites[s]
                    others = {x[0] for x in who if x[0] != ind and x[1] != mine}
                    if len(others) >= FOREIGN_MIN and km(s[0], s[1], lat, lon) <= SAME_SECOND_KM \
                            and km(home[0], home[1], s[0], s[1]) > FOREIGN_HOME_KM:
                        near.add(s)
        a["foreign_bad"] = sorted(near)
    for ind, a in reg.items():
        a["cohort_bad"], a["code_shared"] = [], False
        if not a["rows"]:
            continue
        home = first_release(a)
        if home is not None:
            pts = set()
            for h2, sites in bad_by_coll.get(a["coll"] or a["proj"], ()):
                if km(h2[0], h2[1], home[0], home[1]) <= COHORT_KM:
                    pts |= sites
            a["cohort_bad"] = sorted(pts)
    for ind, a in reg.items():
        if not a["rows"]:
            continue
        per_site = defaultdict(set)
        for dep, g in a["rows"].items():
            for t, (lat, lon, _) in g.items():
                r = judge(o, ind, a, dep, t, lat, lon, stage=2)
                per_site[site(lat, lon)].add(r in FALSE_MATCH or r in ("false_match_site_of_cohort", "false_match_site_of_others"))
        false_sites = [s for s, v in per_site.items() if v == {True}]
        if len(false_sites) >= SHARED_MIN_SITES and 2 * len(false_sites) >= len(per_site):
            a["code_shared"] = True
            o.shared_animals.add(ind)


def set_anchors(o, reg):
    """For every animal with detections: the places where it is confirmed (its release positions, and every
    row that passes every other test and is confirmed by a second detection within PAIR_MS; for an animal with
    an expected end date only rows up to that date). Rows after the end date at these places are then kept
    (row_reason), and a single detection away from all of them is not used (judge)."""
    found = {}
    for ind, a in reg.items():
        start, end = a["window"]
        if not a["rows"]:
            continue
        pts = {(v[0], v[1]) for v in a["rels"].values()}
        for dep, g in a["rows"].items():
            for t, (lat, lon, _) in g.items():
                if (end is None or t <= end) and judge(o, ind, a, dep, t, lat, lon, stage=2) is None \
                        and not isolated(a, dep, t, lat, lon):
                    pts.add((lat, lon))
        found[ind] = sorted(pts)
    for ind, pts in found.items():
        reg[ind]["anchors"] = pts


def find_contradictions(o, reg):
    """Receiver deployments whose position (or clock) OTN's own detections contradict.

    Two deployments more than SAME_SECOND_KM apart contradict each other when two or more animals are
    recorded at both in the same second, or (if they are within NEIGHBOUR_KM) at one and then at the
    other, as consecutive records, faster than TRACK_KMH. Then one of the two has wrong coordinates
    or a wrong clock, or one receiver is listed under two deployment records at different places.
      1. Same second at both, and OTN's receiver table gives both records the same receiver model and
         serial number: one receiver listed in two places at once. Both records are set aside.
      2. Otherwise the deployment that contradicts the most other sites is set aside, again and again
         until no contradiction is left. Deployments that tie (two that contradict only each other,
         for instance) are all set aside, because nothing says which is right.
    A same-second pair seen for one animal only is not held against the receivers: those two rows are
    set aside (o.bad_rows). Rows already ruled out for the animal (row_reason) and deployments with a
    large stated uncertainty take no part.
    Sets o.bad_deployments {deployment: why}, o.deployment_site, o.bad_rows, and counts for the notes.
    """
    same, fast = defaultdict(set), defaultdict(set)
    o.pair_km = {}
    o.deployment_site = {}
    hits = []
    for ind, a in reg.items():
        if len(a["rows"]) < 2:
            continue
        by_t = defaultdict(list)
        for dep, g in a["rows"].items():
            if dep in o.unc_big:
                continue
            for t, (lat, lon, _) in g.items():
                if row_reason(a, t, lat, lon) is None:
                    by_t[t].append((dep, lat, lon))
        prev_t = prev = None
        for t in sorted(by_t):
            here = by_t[t]
            for i, (dep, lat, lon) in enumerate(here):
                others = [(x, 0.0) for x in here[i + 1:]]
                if prev is not None:
                    others += [(x, (t - prev_t) / 3600000) for x in prev]
                for (dep2, lat2, lon2), hours in others:
                    dist = km(lat, lon, lat2, lon2)
                    if dep2 == dep or dist <= SAME_SECOND_KM or dist <= TRACK_KMH * hours:
                        continue
                    if hours > 0 and dist > NEIGHBOUR_KM:
                        continue
                    pair = tuple(sorted((dep, dep2)))
                    fast[pair].add(ind)
                    o.pair_km[pair] = max(dist, o.pair_km.get(pair, 0))
                    o.deployment_site[dep], o.deployment_site[dep2] = site(lat, lon), site(lat2, lon2)
                    if hours == 0:
                        same[pair].add(ind)
                        hits.append((ind, t, pair))
            prev_t, prev = t, here
    o.bad_deployments = {}
    for pair, who in same.items():
        rx = o.receiver_of.get(pair[0])
        if len(who) >= 2 and rx is not None and rx == o.receiver_of.get(pair[1]):
            for dep in pair:
                o.bad_deployments[dep] = f"receiver {rx[0]} {rx[1]} is listed in two places at once"
    o.strong_pairs = {pair: len(who) for pair, who in fast.items() if len(who) >= 2}
    edges = {pair for pair in o.strong_pairs if pair[0] not in o.bad_deployments and pair[1] not in o.bad_deployments}
    while edges:
        partners = defaultdict(set)                  # deployment -> the sites it contradicts
        for x, y in edges:
            partners[x].add(o.deployment_site[y])
            partners[y].add(o.deployment_site[x])
        top = max(len(v) for v in partners.values())
        for dep, v in partners.items():
            if len(v) == top:
                o.bad_deployments[dep] = (f"contradicts {top} other sites" if top > 1 else
                                          "contradicts one other site, which is set aside too")
        edges = {pair for pair in edges if pair[0] not in o.bad_deployments and pair[1] not in o.bad_deployments}
    o.bad_rows = set()
    o.single_same_second = 0
    for ind, t, pair in hits:
        if pair[0] not in o.bad_deployments and pair[1] not in o.bad_deployments:
            o.bad_rows.add((ind, pair[0], t))
            o.bad_rows.add((ind, pair[1], t))
            o.single_same_second += 1


def uncertain_deployments(o):
    """Deployments for which OTN states an uncertainty of UNCERTAINTY_MAX or more in either direction."""
    big, small = {}, {}
    for dep, vals in o.unc.items():
        worst = max(max(abs(v[2] or 0), abs(v[3] or 0)) for v in vals)
        (big if worst >= UNCERTAINTY_MAX else small)[dep or ""] = vals
    o.unc_big, o.unc_small = big, small


def first_release(a):
    """(lat, lon) of the animal's earliest usable release, or None."""
    if not a["rels"]:
        return None
    v = a["rels"][min(a["rels"])]
    return v[0], v[1]


def judge(o, ind, a, dep, t, lat, lon, stage=3):
    """Why a detection row is set aside, or None if it is used.

    stage 1: OTN's tables, the receiver tests and the species tables; 2: also the cohort and shared-code
    tests (set_suspects); 3: also the single-detection test (needs set_anchors)."""
    if dep in o.unc_big:
        return "uncertain_deployment"
    if dep in o.bad_deployments:
        return "contradicted_deployment"
    if (ind, dep, t) in o.bad_rows:
        return "same_second_elsewhere"
    r = row_reason(a, t, lat, lon, dep)
    if r or stage < 2:
        return r
    if a.get("code_shared"):
        return "code_evidently_shared"
    if any(km(blat, blon, lat, lon) <= SAME_SECOND_KM for blat, blon in a.get("cohort_bad", ())):
        return "false_match_site_of_cohort"
    if any(km(blat, blon, lat, lon) <= SAME_SECOND_KM for blat, blon in a.get("foreign_bad", ())):
        return "false_match_site_of_others"
    if stage < 3:
        return None
    if isolated(a, dep, t, lat, lon) and not any(km(alat, alon, lat, lon) <= AFTER_END_KM
                                                 for alat, alon in a.get("anchors", ())):
        return "single_unconfirmed"
    return None


def newest_used(o, ind, a, stage=3):
    """The newest usable row at each deployment (judged at the given stage, see judge).

    Returns ([(t, lat, lon, deployment, quality)], {deployment: reason} for deployments with none,
    Counter of rows set aside by reason).
    """
    out, none, why = [], {}, Counter()
    for dep, g in a["rows"].items():
        hit = None
        for t in sorted(g, reverse=True):
            lat, lon, qual = g[t]
            reason = judge(o, ind, a, dep, t, lat, lon, stage)
            if reason is None:
                hit = (t, lat, lon, dep, qual)
                break
            why[reason] += 1
            last_reason = reason
        if hit is None:
            none[dep] = last_reason
        else:
            out.append(hit)
    return out, none, why


def needs_older(o, reg):
    """Animals with a deployment whose rows read so far all fall after the expected end date while
    OTN holds more rows there: the newest row at or before that date has to be asked for."""
    wants = {}
    for ind, a in reg.items():
        if not a["rows"] or a["window"][1] is None:
            continue
        _, none, _ = newest_used(o, ind, a, stage=1)
        if any(reason == "after_expected_end" and a["gn"].get(dep, 0) > len(a["rows"][dep]) for dep, reason in none.items()):
            wants[ind] = a["window"][1]
    return wants


def impossible_legs(events):
    """Indexes i for which events[i] -> events[i + 1] is more than SAME_SECOND_KM and faster than TRACK_KMH."""
    out = []
    for i, (e1, e2) in enumerate(zip(events, events[1:])):
        d = km(e1[4], e1[3], e2[4], e2[3])
        if d > SAME_SECOND_KM and d > TRACK_KMH * (e2[0] - e1[0]) / 3600000:
            out.append(i)
    return out


def drop_impossible_steps(events):
    """Remove detections until no two consecutive records of the animal need an impossible speed.

    events: oldest first, (t, 0 release / 1 detection, deployment, lon, lat, quality). At least one of
    the two records of such a step is wrong (position, clock or another tag with the same code). A
    release is the tagging team's own record and is never removed. In each round the detection(s) in
    the most impossible steps are removed (in A -> B -> C with both steps impossible, B); detections that
    tie are all removed, because nothing says which is right. Steps between two releases are left alone.
    Returns (kept events, removed events)."""
    dropped = []
    while True:
        count = Counter()
        for i in impossible_legs(events):
            for j in (i, i + 1):
                if events[j][1] == 1:
                    count[j] += 1
        if not count:
            return events, dropped
        top = max(count.values())
        gone = {j for j, k in count.items() if k == top}
        dropped += [events[j] for j in sorted(gone)]
        events = [e for j, e in enumerate(events) if j not in gone]


def drop_after_silence(events, records):
    """For an animal without an expected end date: remove every detection that follows more than SILENCE_DAYS
    without any usable record of the animal, and every later detection up to the next release. Without an end
    date nothing limits how long a code stays attributed to the animal, and a code heard again after a long
    silence is often another tag.

    events: the records used for the position and track (see kept_events). records: (t, 0 release / 1
    detection) for every release and every detection row read that passes every test (not only the newest
    row per deployment that events holds). Returns (kept events, removed events, [(silence start, end)])."""
    gaps, spans, prev, quiet = [], [], None, False
    for t, kind in sorted(records):
        if kind == 0:
            if quiet:
                spans[-1][1] = t
            quiet = False
        elif quiet:
            continue
        elif prev is not None and t - prev > SILENCE_DAYS * 86400000:
            gaps.append((prev, t))
            spans.append([t, None])
            quiet = True
            continue
        prev = t
    kept, removed = [], []
    for e in events:
        if e[1] == 1 and any(lo <= e[0] and (hi is None or e[0] < hi) for lo, hi in spans):
            removed.append(e)
        else:
            kept.append(e)
    return kept, removed, gaps


def gap_unverified(a, gap):
    """True when OTN holds rows of the animal that were not read and that could lie inside the gap (t0, t1):
    at some deployment more rows exist than were read, and the oldest row read there is later than t0."""
    t0, _ = gap
    if a.get("complete"):
        return False
    return any(a["gn"].get(dep, 0) > len(g) and g and min(g) > t0 for dep, g in a["rows"].items())


def kept_events(o, ind, a):
    """The records of the animal that are used, oldest first: (dets, none, why, events, dropped, quiet, gaps).

    events: (t, 0 release / 1 detection, deployment, lon, lat, quality); at equal times a detection sorts last."""
    dets, none, why = newest_used(o, ind, a) if a["rows"] else ([], {}, Counter())
    events = [(t, 0, "", v[1], v[0], None) for t, v in a["rels"].items()]
    events += [(t, 1, dep, lon, lat, qual) for (t, lat, lon, dep, qual) in dets]
    events.sort(key=lambda e: (e[0], e[1], e[2], e[3], e[4]))
    events, dropped = drop_impossible_steps(events)
    quiet, gaps = [], []
    if a["window"][1] is None and dets:
        records = [(t, 0) for t in a["rels"]]
        records += [(t, 1) for dep, g in a["rows"].items() for t, (lat, lon, _) in g.items()
                    if judge(o, ind, a, dep, t, lat, lon) is None]
        events, quiet, gaps = drop_after_silence(events, records)
    return dets, none, why, events, dropped, quiet, gaps


def silence_wants(o, reg):
    """Animals with a silence (rule 11) inside which rows not read could lie, and that have at most
    ALL_ROWS_MAX detection rows: {animal: the end of the first such gap, epoch ms}. All their rows are then read."""
    wants = {}
    for ind, a in reg.items():
        if a["window"][1] is not None or not a["rows"] or a.get("not_animal") or a["n"] > ALL_ROWS_MAX:
            continue
        gaps = kept_events(o, ind, a)[6]
        for gap in gaps:
            if gap_unverified(a, gap):
                wants[ind] = gap[1] - 1000
                break
    return wants


def assemble(o, reg, c):
    st = Counter()       # what the output contains
    known = set(o.g_projects) | {a["coll"] for a in reg.values() if a["coll"]}
    by_bare = defaultdict(set)
    for code in known:
        by_bare[strip_node(code)].add(code)

    def collection(a):
        if a["coll"]:
            return a["coll"]
        full = by_bare.get(a["proj"], ())
        if a["proj"] in full:
            return a["proj"]
        return next(iter(full)) if len(full) == 1 else a["proj"]

    animals, used = [], Counter()
    newest_det = newest_rel = None
    o.far_species = Counter()            # shown at a detection more than FAR_KM from the release
    o.impossible_used = defaultdict(set) # reason from impossible() -> animals it was applied to
    o.far_kept = defaultdict(set)        # species -> animals with a usable detection more than FAR_KM from the release
    o.left_out_fill_down = set()
    o.named = defaultdict(set)           # animals named in the notes, by reason
    o.impossible_step_rows = {}
    o.far_shown = defaultdict(set)       # species -> animals shown at a detection more than FAR_KM from the release
    o.have_end = set()
    o.no_end_collections = Counter()     # animals with detections but without an expected end date, by collection
    o.silence_rows = {}                  # animal -> detections not used because they follow a long silence
    o.by_reason = defaultdict(set)       # reason (judge) -> animals with rows set aside for it
    for ind in sorted(reg):
        a = reg[ind]
        if a.get("not_animal"):
            c["not_animalia"] += 1
            continue
        if a["window"][1] is not None:
            o.have_end.add(ind)
        dets, none, why, events, dropped, quiet, gaps = kept_events(o, ind, a)
        for reason, k in why.items():
            c["rows_set_aside:" + reason] += k
            o.by_reason[reason].add(ind)
        for dep, reason in none.items():
            c["deployments_without_usable_row:" + reason] += 1
            # an older row could still be usable, but only the rows read are known
            if reason == "same_second_elsewhere" and a["gn"].get(dep, 0) > len(a["rows"][dep]):
                c["deployments_not_fully_examined"] += 1
            if reason == "after_expected_end" and a["gn"].get(dep, 0) > len(a["rows"][dep]) and ind in o.before_failed:
                c["deployments_not_fully_examined"] += 1
        if quiet:
            st["animals_with_detections_after_silence"] += 1
            st["detections_dropped_after_silence"] += len(quiet)
            o.silence_rows[ind] = quiet
            if any(gap_unverified(a, gap) for gap in gaps):
                st["silence_not_verified"] += 1
        if dropped:
            st["animals_with_impossible_step"] += 1
            st["detections_dropped_impossible_step"] += len(dropped)
            o.impossible_step_rows[ind] = dropped
        if not events:
            if ind in o.fill_down_animals:
                o.left_out_fill_down.add(ind)
                c["no_position_fill_down_release"] += 1
            elif dropped:
                c["no_position_impossible_steps"] += 1
                o.named["left_out_impossible_steps"].add(ind)
            else:
                c["no_position_detections_set_aside" if a["n"] else "no_position_at_all"] += 1
            continue
        coll = collection(a)
        if not text(coll):
            c["no_collection"] += 1
            continue
        last = events[-1]
        t, lon, lat = last[0], last[3], last[4]
        is_det = last[1] == 1
        rec = {
            "id": f"otn:{coll}:{ind}", "dataset": coll, "individual": ind, "sci": a["sci"],
            "lat": lat, "lon": lon, "t": t, "method": "acoustic" if is_det else "release", "accM": None,
        }
        if len(a["commons"]) == 1:
            rec["common"] = a["commons"][0]
        elif len(a["commons"]) > 1:
            st["common_name_dropped_two_given"] += 1
        if not is_det and t % 86400000 == 0:
            rec["tPrecision"] = "date"       # exactly 00:00:00 UTC: the hour of the release was not recorded, or is midnight
            st["release_day_only"] += 1
        if a["rels"]:
            rec["tFirst"] = events[0][0]      # the earliest record kept: the first release (detections before it are set aside)
        if a["n"] > 0:
            rec["n"] = a["n"]
        # OTN's newest detection row of this animal, if it is later than the record shown: it is not used
        raw = max(((tt, dep) for dep, g in a["rows"].items() for tt in g), default=None)
        if raw is not None and raw[0] > t:
            rec["tHeardLater"] = raw[0]
        track, prev = [], None
        for e in events:
            pt = [e[3], e[4], e[0]]
            if pt != prev:
                track.append(pt)
            prev = pt
        if len(track) > 1:
            # no two consecutive points are an impossible step (drop_impossible_steps), so the track is drawn
            rec["track"] = track[-TRACK_MAX:]
            st["with_track"] += 1
            if len(track) > TRACK_MAX:
                st["track_cut_to_40"] += 1
        if a["sex"] and a["sex"].upper() not in ("U", "UNKNOWN"):
            rec["sex"] = a["sex"]
        if a["stage"] and a["stage"].upper() != "UNKNOWN":
            rec["lifeStage"] = a["stage"]
        animals.append(rec)
        used[coll] += 1
        # statistics for the notes
        st["acoustic" if is_det else "release"] += 1
        st["in_geoserver" if "gs" in a["in"] else "erddap_only"] += 1
        if a["sci"] is None:
            st["no_species"] += 1
        home = first_release(a)
        if is_det:
            newest_det = t if newest_det is None else max(newest_det, t)
            if last[5]:
                st["shown_detection_quality:" + last[5]] += 1
            if any(abs(v[0] - lat) < 1e-9 and abs(v[1] - lon) < 1e-9 for v in o.unc_small.get(last[2], ())):
                st["shown_at_position_with_small_uncertainty"] += 1
            # Is the detection shown the only one of this animal within an hour (the pattern a false match
            # usually has, but also that of a fish swimming past one receiver)? Counted for the notes only.
            if isolated(a, last[2], t, lat, lon):
                st["shown_single_detection"] += 1
                if len(events) > 1 and km(events[-2][4], events[-2][3], lat, lon) > 100:
                    st["shown_single_detection_over_100km_from_previous"] += 1
            if not a["rels"]:
                st["detections_but_no_release"] += 1
            elif km(home[0], home[1], lat, lon) > FAR_KM:
                st["shown_detection_far_from_release"] += 1
                o.far_species[a["sci"] or "species not given"] += 1
                o.far_shown[a["sci"] or "species not given"].add(ind)
        else:
            newest_rel = t if newest_rel is None else max(newest_rel, t)
            if a["rels"][t][3]:
                st["release_shown_has_two_positions"] += 1
            if t % 3600000 == 0 and t % 86400000 != 0:
                st["release_on_the_hour_not_midnight"] += 1
        if a["n"]:
            st["animals_with_detections"] += 1
            # OTN's newest row for the animal, whatever it is, against what is shown
            raw = max(((tt, dep) for dep, g in a["rows"].items() for tt in g), default=None)
            if raw is not None and raw[0] > t:
                rlat, rlon, _ = a["rows"][raw[1]][raw[0]]
                reason = judge(o, ind, a, raw[1], raw[0], rlat, rlon) or (
                    "after_silence" if any(e[0] == raw[0] and e[2] == raw[1] for e in o.silence_rows.get(ind, ()))
                    else "impossible_step")
                st["newest_detection_not_shown"] += 1
                st["newest_detection_not_shown:" + str(reason)] += 1
                if reason == "impossible_for_species":
                    o.named["impossible_was_newest"].add(ind)
                if reason == "impossible_step":
                    o.named["step_was_newest"].add(ind)
                if km(rlat, rlon, lat, lon) <= NEAR_KM:
                    st["newest_detection_not_shown_but_near:" + str(reason)] += 1
                if not is_det:
                    st["newest_detection_not_shown_release_shown"] += 1
            if why["impossible_for_species"]:
                for dep, g in a["rows"].items():
                    for tt, (rlat, rlon, _) in g.items():
                        reason = impossible(a["sci"], home, rlat, rlon)
                        if reason and judge(o, ind, a, dep, tt, rlat, rlon) == "impossible_for_species":
                            o.impossible_used[reason].add(ind)
            kept_dets = [e for e in events if e[1] == 1]
            if home and any(km(home[0], home[1], e[4], e[3]) > FAR_KM for e in kept_dets):
                o.far_kept[a["sci"] or "species not given"].add(ind)
            end = a["window"][1]
            if end is not None and any(e[0] > end for e in kept_dets):
                st["animals_kept_detection_after_end"] += 1
                if is_det and t > end:
                    st["shown_detection_after_end"] += 1
            if why["before_release"]:
                st["animals_with_detections_before_release"] += 1
                start = a["window"][0]
                early = [tt for g in a["rows"].values() for tt in g if tt < start]
                if start - min(early) <= 2 * 86400000:
                    st["animals_all_early_detections_within_2_days"] += 1
            if a["window"][1] is None:
                o.no_end_collections[coll] += 1
            if not kept_dets:
                st["animals_no_usable_detection"] += 1
    return animals, used, st, newest_det, newest_rel


def dataset_meta(o, coll):
    g = o.g_projects.get(coll) or {}
    e = o.e_projects.get(coll) or o.e_projects.get(strip_node(coll)) or {}
    name = text(g.get("shortname")) or text(e.get("project_name")) or text(g.get("longname")) or coll
    url = text(g.get("website")) or text(e.get("project_infourl"))
    if url and not re.match(r"^https?://\S+$", url):
        url = None
    cit = text(g.get("citation")) or text(e.get("project_citation"))
    if cit and len(re.findall(r"[A-Za-z]", cit)) < 6:      # ", 2010" and the like are not a citation
        cit = None
    aliases = ["otn:" + coll]
    if strip_node(coll) != coll:
        aliases.append("otn:" + strip_node(coll))          # OBIS and ERDDAP use the code without the node prefix
    doi = text(e.get("project_doi"))                        # empty for every project on 2026-12-02; kept for the day it is filled
    m = re.search(r"10\.\d{4,9}/\S+", doi or "")
    if m:
        aliases.append("doi:" + m.group(0).lower().rstrip(".,;"))
    return {"name": name, "url": url, "license": text(e.get("project_license")), "citation": cit, "aliases": aliases}


def node_sentence(animals):
    """Which nodes (the prefix of a collection code; none means OTN's own data centre) have any public detections."""
    colls = defaultdict(lambda: [set(), set()])
    for a in animals:
        node = a["dataset"].split(".", 1)[0] if "." in a["dataset"] else "OTN"
        colls[node][0].add(a["dataset"])
        if a.get("n"):
            colls[node][1].add(a["dataset"])
    none = sorted(k for k, v in colls.items() if not v[1])
    some = sorted(k for k, v in colls.items() if v[1])
    out = "Detections are public for " + ", ".join(f"{len(colls[k][1])} of {len(colls[k][0])} {k} collections" for k in some) + "."
    if none:
        out += " The collections of the nodes " + ", ".join(none) + " have none: their animals appear with their release only."
    return out


def build_notes(o, animals, used, c, st, newest_det, newest_rel):
    det_projects = sum(1 for cnt, _ in o.det.values() if cnt)
    quality = {k.split(":", 1)[1]: v for k, v in st.items() if k.startswith("shown_detection_quality:")}
    ns = "newest_detection_not_shown:"
    near = "newest_detection_not_shown_but_near:"
    with_end = sum(1 for a in animals if a.get("n") and a["individual"] in o.have_end)
    parts = [
        f"Ocean Tracking Network (OTN) data that can be read without a login, from two services on members.oceantrack.org: "
        f"the GeoServer layer otn:animals (one record per tagged animal with its species and its tagging/release event; "
        f"{len(o.g_animals)} records, {len(o.g_animals) - c['gs_repeated_features']} distinct animals) and the ERDDAP tables "
        f"otn_aat_animals ({len(o.e_animals)} animals), otn_aat_tag_releases ({len(o.e_releases)} tag releases) and "
        f"otn_aat_detections ({c['detections']} detection rows of {st['animals_with_detections']} animals, tags of "
        f"{det_projects} projects).",

        f"{len(animals)} animals in {len(used)} collections are listed: {st['acoustic']} at the newest acoustic detection OTN "
        f"publishes for them (the position is the receiver deployment that heard the tag, as OTN records it, not the animal "
        f"itself; newest {day(newest_det)}) and {st['release']} at their tagging/release event because no later usable "
        f"detection is public (method 'release': the position is the release site the tagging team recorded, not a telemetry "
        f"fix; newest {day(newest_rel)}).",

        f"Most of OTN's detection data is not public: the ERDDAP detections table holds tags of {det_projects} projects only and "
        f"ends on {day(o.newest_raw_det)}, so for most animals the release is the only public position and it can be many years "
        f"old. " + node_sentence(animals),

        f"IMPORTANT: OTN matches detections to animals by transmitter code and publishes no validity flag for a detection. "
        f"Its public table is not screened: it contains matches of other tags that happen to use the same code, receivers "
        f"with wrong coordinates and receivers listed twice. The newest detection OTN lists is shown, except where OTN's own "
        f"data contradict it (1 to 4 below), where the species cannot have been (5), where reaching it would need an "
        f"impossible speed (6), where the code evidently belongs to another tag (7 to 9), where a single detection away "
        f"from every place the animal is confirmed is not confirmed by a second one (10), or where it follows more than "
        f"{SILENCE_DAYS} days without any record of an animal whose tag has no published end date (11). Then the animal is shown at its newest remaining record, which is older, and the field "
        f"tHeardLater gives the time of OTN's newest detection row of the animal, which is not used "
        f"({sum(1 for a in animals if a.get('tHeardLater'))} animals). A position shown can still be a false match that "
        f"none of these tests recognises.",

        f"Set aside because OTN's own tables contradict them: (1) Detections dated before the animal's earliest release "
        f"({c['rows_set_aside:before_release']} of the rows read, {st['animals_with_detections_before_release']} animals) or "
        f"after the expected end date of every tag OTN lists for the animal (expected_enddate, OTN's estimate of the "
        f"battery life), unless the detection is within {AFTER_END_KM} km of a place where the animal is confirmed before "
        f"that date (one of its releases, or a detection inside the dates that passes every test here and is confirmed by a "
        f"second detection within an hour) and is itself confirmed by a second detection of the animal there within an "
        f"hour ({c['rows_set_aside:after_expected_end']} of the rows read are set aside because they are at no confirmed "
        f"place, and {c['rows_set_aside:after_expected_end_single']} more of {len(o.by_reason['after_expected_end_single'])} "
        f"animals because they are single detections at one). An end date exists only for the {with_end} animals with "
        f"detections that are in OTN's release table; for the other {st['animals_with_detections'] - with_end} (mostly "
        f"collections " + ", ".join(k for k, _ in o.no_end_collections.most_common(3)) + ") no end date is published and "
        f"none is applied. For {st['shown_detection_after_end']} animals a detection after the end date at a confirmed "
        f"place is shown. For {st[ns + 'after_expected_end'] + st[ns + 'after_expected_end_single']} animals OTN's newest detection falls after that date at a place "
        f"where the animal is not confirmed ({st[ns + 'after_expected_end']}; {st[near + 'after_expected_end']} of these "
        f"detections are within {NEAR_KM} km of the position shown, but more than {AFTER_END_KM} km from every confirmed "
        f"place) or is a single detection ({st[ns + 'after_expected_end_single']}), and an older record is shown instead. "
        f"For {st['animals_all_early_detections_within_2_days']} of the {st['animals_with_detections_before_release']} animals "
        f"with detections before their release, those detections are all less than two days before it, which suggests a "
        f"release time stored a day late rather than false detections; setting them aside never changes the position shown, "
        f"because the release is the newer record.",

        f"(2) Receiver deployments for which OTN itself states a positional uncertainty of {UNCERTAINTY_MAX} or more (the two "
        f"columns have no unit; where both positions appear in the rows read, the value equals the difference in degrees "
        f"between two positions OTN holds for the deployment): "
        + "; ".join(f"{dep} (latitude {max(abs(v[2] or 0) for v in vals):.3g}, longitude {max(abs(v[3] or 0) for v in vals):.3g})"
                    for dep, vals in sorted(o.unc_big.items()))
        + f". For {st[ns + 'uncertain_deployment']} animals OTN's newest detection is at one of them and an older record is "
          f"shown. "
        + "".join(f"{st['shown_at_position_with_small_uncertainty']} animals are shown at a position of {dep} for which "
                  f"OTN states a smaller uncertainty (latitude {max(abs(v[2] or 0) for v in vals):.3g}, longitude "
                  f"{max(abs(v[3] or 0) for v in vals):.3g}, a few hundred metres if these are degrees); they are kept. "
                  for dep, vals in sorted(o.unc_small.items()))
        + "accM is null for every animal: OTN gives no positional uncertainty with a unit, and an acoustic position is the "
          "receiver, not the animal.",

        f"(3) Receiver deployments whose position or clock OTN's own detections contradict. Two deployments more than "
        f"{SAME_SECOND_KM} km apart contradict each other when two or more animals are recorded at both in the same second, "
        f"or (within {NEIGHBOUR_KM} km) at one and then at the other, as consecutive records, faster than {TRACK_KMH} km/h, "
        f"which no animal tagged here can swim: one of the two has wrong coordinates or a wrong clock, or one receiver is "
        f"listed under two deployment records at different places. {len(o.strong_pairs)} such pairs were found in the rows "
        f"read. Where OTN's receiver table shows that both records are the same receiver (same model and serial number, "
        f"with the detections present under both), both are set aside. Otherwise the deployment that contradicts the most "
        f"other sites is set aside, again and again until no contradiction is left; deployments that tie, such as two that "
        f"contradict only each other, are all set aside, because nothing says which is right. {len(o.bad_deployments)} "
        f"deployment records ({c['rows_set_aside:contradicted_deployment']} of the rows read) are set aside this way (list "
        f"A). For {st[ns + 'contradicted_deployment']} animals OTN's newest detection is at one of them and an older record "
        f"is shown; for {st[near + 'contradicted_deployment']} of them it is within {NEAR_KM} km of the position shown. Where "
        f"the same second at two distant deployments was recorded for one animal only ({o.single_same_second} cases), just "
        f"those rows are set aside. Receivers with wrong coordinates that no second animal exposes remain in the data.",
    ]
    if o.fill_down:
        chains = {(proj, tuple(chain)): anchor for svc, proj, chain, anchor in o.fill_down}
        shown_elsewhere = o.fill_down_animals - o.left_out_fill_down
        parts.append(
            "(4) Release coordinates that are a spreadsheet fill-down (latitude and longitude both changing by exactly one "
            "degree from one record to the next): "
            + "; ".join(f"{len(chain)} positions of collection {proj} from {chain[0][0]},{chain[0][1]} to {chain[-1][0]},{chain[-1][1]}"
                        + (f" (only {anchor[0]},{anchor[1]} is kept: the other service gives it to animals of the run)" if anchor
                           else " (no position of the run is confirmed by the other service, so none is kept)")
                        for (proj, chain), anchor in sorted(chains.items()))
            + f". {len(o.left_out_fill_down)} animals have no other position and are LEFT OUT of this file (list B). "
            + (f"{len(shown_elsewhere)} more are shown at the position the GeoServer animal record gives instead (list B)."
               if shown_elsewhere else ""))
    used_imp = {k: v for k, v in o.impossible_used.items() if v}
    all_imp = set().union(*used_imp.values()) if used_imp else set()
    parts.append(
        f"(5) One judgement is made here that OTN's data do not state: where a species cannot be. The rules are tables in "
        f"tools/fetch_otn.py, written after listing every detection row read by species, distance from the release site and "
        f"place. A detection is set aside (a) when it lies farther from the animal's release site than the species moves: "
        + "; ".join(f"{k} {v[0]:,} km ({v[1]})" for k, v in sorted(RANGE_KM.items()))
        + "; (b) in waters the species cannot be in, unless the animal was released there: "
        + "; ".join(f"{region}: {', '.join(sorted(sp))}" for region, _, sp in IMPOSSIBLE_WATERS)
        + f"; (c) for any species, in {UPPER_ST_LAWRENCE[0]}, in {GREAT_LAKES[0]} and in {LAKES_93W[0]} when the animal "
          f"was released outside them more than {INLAND_FAR_KM} km away; (d) "
        + "; ".join(f"{', '.join(sorted(sp))} {what}" for what, _, _, sp in CROSSINGS)
        + f" (spiny dogfish do sometimes make these journeys; where the data cannot tell a true one from a false match "
          f"this rule prefers the older record); (e) Pacific salmon and trout (genus Oncorhynchus) released in the "
          f"Columbia basin and heard in {FRASER_FRESH[0]}, or released at or north of {NORTH_OF_COLUMBIA_LAT:g}N outside "
          f"the Columbia basin and heard in {COLUMBIA_FRESH[0]}, at any distance (OTN lists, for example, coho, chinook "
          f"and sockeye released in British Columbia in 2005 at receivers of the Columbia and Snake rivers in 2006, "
          f"such as KNTM-4608 and KNTM-4384). "
          f"{c['rows_set_aside:impossible_for_species']} of the rows read, of {len(all_imp)} animals, were set aside this way "
          f"(" + "; ".join(f"{k}: {len(v)}" for k, v in sorted(used_imp.items())) + f"). For "
          f"{st[ns + 'impossible_for_species']} of these animals it was OTN's newest detection, and the newest remaining "
          f"record is shown (list C).")
    parts.append(
        f"(6) Impossible steps. Of the records kept, two consecutive ones more than {SAME_SECOND_KM} km apart that would "
        f"need more than {TRACK_KMH} km/h, which no animal tagged here keeps up, cannot both be right: one has a wrong "
        f"position, a wrong clock or belongs to another tag, and the data do not say which. A release is the tagging "
        f"team's own record and is kept. Of the detections, the one in the most such steps is set aside, round after round "
        f"(in A, B, C with both steps impossible, B); detections that tie, such as two that contradict only each other, are "
        f"all set aside, because nothing says which is right. This set aside {st['detections_dropped_impossible_step']} "
        f"detections of {st['animals_with_impossible_step']} animals (list D); for "
        f"{st[ns + 'impossible_step']} of them OTN's newest detection was among them and an older record is shown"
        + (f", and {c['no_position_impossible_steps']} animals are left out because no record remained"
           if c["no_position_impossible_steps"] else "") + ". "
        f"'track' ({st['with_track']} animals) is not every detection: it is the releases followed by the newest usable "
        f"detection at each receiver deployment, in time order, newest {TRACK_MAX} points ({st['track_cut_to_40']} were cut "
        f"to {TRACK_MAX}), with no impossible step left. Every point is a record OTN publishes. When several receivers "
        f"heard the animal in the same second, the one whose deployment id sorts last gives the position. "
        f"'n' is the number of detection rows OTN holds for the animal, including rows set aside here, rows OTN lists twice "
        f"under two deployment records, and repeats of the same second at the same deployment "
        f"({c['det_rows_same_second_twice']} among the rows read), so it overstates the number of distinct detections. "
        f"'tFirst' is the time of the earliest record kept for the animal, which is its first release as OTN states it"
        + (f"; it is absent for the {st['detections_but_no_release']} animals without a usable release, because only their "
           f"newest detections were read." if st["detections_but_no_release"] else "; every animal listed has one."))
    br = o.by_reason
    parts.append(
        f"(7) Codes that OTN's release table gives to two animals. OTN's table otn_aat_tag_releases lists the same "
        f"transmitter code (transmittername) for more than one animal in {o.shared_codes} cases. A detection is set aside "
        f"when another animal with the same code carried a live tag at that time (between its release and its tag's "
        f"expected end date, or with no end date) and the receiver is nearer that animal's release site: the detection is "
        f"evidently of the other tag ({c['rows_set_aside:shared_code']} of the rows read, {len(br['shared_code'])} animals; "
        f"for {st[ns + 'shared_code']} it was OTN's newest detection). "
        f"(8) A receiver site where a detection was set aside under (5) or (7) is not used for any animal of the same "
        f"collection released within {COHORT_KM} km of that animal: animals tagged together carry tags of one code series, "
        f"and a false match of one is evidence that another project's tags with codes of that series pass that receiver "
        f"({c['rows_set_aside:false_match_site_of_cohort']} of the rows read, {len(br['false_match_site_of_cohort'])} animals; "
        f"for {st[ns + 'false_match_site_of_cohort']} it was OTN's newest detection). "
        f"(9) When at least {SHARED_MIN_SITES} of the receiver sites at which an animal's rows were read, and at least half "
        f"of them, hold only rows set aside under (5), (7) or (8), the code is evidently carried by other tags too, and none "
        f"of the animal's detections is used: it is shown at its release ({len(o.shared_animals)} animals, "
        f"{c['rows_set_aside:code_evidently_shared']} further rows read; for {st[ns + 'code_evidently_shared']} the newest "
        f"detection was not already set aside for another reason). The animals of (7), (8) and (9) are list E. "
        f"(8b) A receiver site, or any receiver within {SAME_SECOND_KM} km of it, where detections of at least "
        f"{FOREIGN_MIN} animals were set aside under (5) or (7) is not used for an animal of another collection released "
        f"more than {FOREIGN_HOME_KM} km from it: such a site is known to produce false matches of tag codes "
        f"({c['rows_set_aside:false_match_site_of_others']} of the rows read, "
        f"{len(br['false_match_site_of_others'])} animals; for {st[ns + 'false_match_site_of_others']} it was OTN's "
        f"newest detection). This also sets aside true detections of animals that travel far, such as bluefin tuna "
        f"crossing the Atlantic; the source cannot tell them apart. "
        f"Transmitter codes are compared with leading zeros removed from each number ('A69-1105-083' is 'A69-1105-83'). "
        f"Two rows less than {MIN_SEP_MS // 1000} s apart count as one transmission (a receiver that stores a decode "
        f"twice, or one ping heard by two receivers), so they never confirm each other under (10).")
    parts.append(
        f"(10) A single detection, with no second detection of the animal within one hour within {SAME_SECOND_KM} km, is "
        f"what a false detection (a collision of other tags' transmissions, or another tag with the same code passing by) "
        f"looks like; the usual screen in acoustic telemetry requires two. Such a detection is not used unless it lies "
        f"within {AFTER_END_KM} km of a place where the animal is confirmed (a release, or a detection that passes every "
        f"test and has a second one within an hour). For most animals only the {NEWEST_K} newest rows at each deployment "
        f"were read, so for the oldest row read at a deployment a confirming older row may exist unread; such a row is "
        f"treated as single. {c['rows_set_aside:single_unconfirmed']} of the rows read, of "
        f"{len(br['single_unconfirmed'])} animals, were set aside this way; for {st[ns + 'single_unconfirmed']} animals it "
        f"was OTN's newest detection and an older record is shown. Of the {st['acoustic']} detections shown, "
        f"{st['shown_single_detection']} are single detections at a confirmed place, and "
        f"{st['shown_single_detection_over_100km_from_previous']} of those lie more than 100 km from the animal's previous "
        f"record kept.")
    sil = sorted(o.silence_rows)
    parts.append(
        f"(11) For an animal without an expected end date nothing limits how long its code is attributed to it. A detection "
        f"that follows more than {SILENCE_DAYS} days without any usable record of the animal (its releases and the "
        f"detection rows read that pass every test), and every later detection up to a new release, is not used: {st['detections_dropped_after_silence']} detections of "
        f"{st['animals_with_detections_after_silence']} animals (list F); for {st[ns + 'after_silence']} animals OTN's newest "
        f"detection was among them and an older record is shown ({st[near + 'after_silence']} of these newest detections are "
        f"within {NEAR_KM} km of the position shown). Where rows not read could lie inside the silence, every detection "
        f"row of the animal was read ({c['animals_read_whole_for_silence']} animals with at most {ALL_ROWS_MAX:,} rows, "
        f"{c['rows_added_for_silence']} rows added)"
        + (f"; for {st['silence_not_verified']} animal(s) the silence could not be checked against all of OTN's rows "
           f"({st['silence_not_verified'] - len(o.silence_failed)} with more rows than that, {len(o.silence_failed)} whose "
           f"request failed), and the older record is preferred all the same"
           if st['silence_not_verified'] else "; every silence that remains is confirmed by all of OTN's rows of the animal")
        + ". A long silence can be real (an animal out of range of every receiver), "
        f"but the data cannot tell it from another tag with the same code, and the older record is preferred.")
    kept = sum(len(v) for v in o.far_kept.values())
    journeys = {
        "Thunnus thynnus": "Atlantic bluefin tuna tagged off Nova Scotia migrate to the Straits of Florida and the Bahamas "
                           "and across the Atlantic",
        "Salmo salar": "Atlantic salmon from North American rivers feed off west Greenland",
        "Oncorhynchus tshawytscha": "Chinook salmon from the Columbia basin feed in the Gulf of Alaska",
        "Prionace glauca": "blue sharks cross ocean basins",
    }
    far = sorted(o.far_shown)
    parts.append(
        f"Kept, and shown as OTN gives them, because they passed every test above: {kept} animals have a usable detection "
        f"more than {FAR_KM:,} km from their release site ("
        + ", ".join(f"{k} {len(v)}" for k, v in sorted(o.far_kept.items(), key=lambda kv: (-len(kv[1]), kv[0])))
        + f"), and {st['shown_detection_far_from_release']} of them are shown there ("
        + ", ".join(f"{k} {v}" for k, v in sorted(o.far_species.items(), key=lambda kv: (-kv[1], kv[0])))
        + "): " + "; ".join(f"{k}: {names(v)}" for k, v in sorted(o.far_shown.items())) + ". "
        + "; ".join(journeys[k] if k in journeys else f"for {k} such a journey has not been checked" for k in far)
        + (". " if far else "")
        + "No test can rule out every false match: a position shown remains a receiver that OTN lists as having heard "
          "the animal's code.")
    if c["deployments_not_fully_examined"] or o.before_failed:
        parts.append(
            f"Only the {NEWEST_K} newest rows of each animal at each deployment were read, plus, for the "
            f"{c['animals_asked_for_rows_before_end']} animals that needed it, the newest row at or before the expected end "
            f"date at each deployment, and for the {c['animals_read_whole_for_silence']} animals of rule (11) every row. "
            f"At {c['deployments_not_fully_examined']} animal-and-deployment pairs every row read "
            f"was set aside and older rows exist that were not examined"
            + (f" (for {len(o.before_failed)} animals the server refused the request, because it rejects a time limit earlier "
               f"than {(o.det_time_coverage_start or '')[:10]} although older rows exist)" if o.before_failed else "") + ".")
    else:
        parts.append(
            f"Only the {NEWEST_K} newest rows of each animal at each deployment were read, plus, for the "
            f"{c['animals_asked_for_rows_before_end']} animals that needed it, the newest row at or before the expected end "
            f"date at each deployment, and for the {c['animals_read_whole_for_silence']} animals of rule (11) every row.")
    if quality:
        parts.append("OTN marks some receiver deployments in a column named 'Deployment Quality': "
                     + ", ".join(f"for {v} animals the detection shown comes from a deployment marked '{k}'" for k, v in sorted(quality.items()))
                     + ". OTN's public metadata does not explain the marks, they are not attached to single detections, and "
                       "the positions are kept as OTN records them; a receiver that was 'found' may have been off its "
                       "station, so these positions are of unverified quality.")
    parts.append(
        f"Release times are as OTN stores them. Only the {st['release_day_only']} releases shown that are exactly 00:00:00 UTC "
        f"are marked as day precision. An unknown share of the others are also day-only values or placeholders: "
        f"{st['release_on_the_hour_not_midnight']} more of the releases shown fall exactly on another full hour (for example "
        f"03:00, 04:00, 05:00, 07:00 or 08:00 UTC, which is local midnight or a fixed clock time in the Americas and Europe), "
        f"and in several collections nearly every animal shares one clock time. Treat the time of day of a release as "
        f"unreliable."
        + (f" For {st['release_shown_has_two_positions']} animals shown at their release OTN holds two different positions for "
           f"that release time in its two services; the GeoServer animal record is used." if st["release_shown_has_two_positions"] else ""))
    left = []
    if c["no_position_impossible_steps"]:
        left.append(f"{c['no_position_impossible_steps']} animals whose only records were detections in impossible steps")
    if c["no_position_detections_set_aside"]:
        left.append(f"{c['no_position_detections_set_aside']} animals without a release whose detections were all set aside")
    if c["no_position_at_all"]:
        left.append(f"{c['no_position_at_all']} animals with no dated position")
    bad_rel = c["gs_release_unusable"] + c["erddap_release_unusable"]
    if bad_rel:
        left.append(f"{bad_rel} release records without a usable time or position")
    future = c["gs_release_in_future"] + c["erddap_release_in_future"] + c["det_rows_in_future"]
    if future:
        left.append(f"{future} records dated in the future")
    if c["not_animalia"]:
        left.append(f"{c['not_animalia']} records that are not animals")
    if c["det_rows_unusable"] or c["det_rows_not_on_animals"]:
        left.append(f"{c['det_rows_unusable'] + c['det_rows_not_on_animals']} detection rows without a usable time, position "
                    f"or animal")
    parts.append(
        f"{st['no_species']} animals have no species: they appear in the release table but in neither public animal table. "
        f"{c['gs_repeated_features']} animals have two GeoServer records that agree on species"
        + (" and release" if not c["gs_repeated_other_species"] else f" except {c['gs_repeated_other_species']}")
        + f"; {st['common_name_dropped_two_given']} animals are given two different common names by OTN, and for those no "
        f"common name is shown. Left out: {c['release_rows_not_on_animals']} tag releases on stations (sentinel and range-test tags, not animals)"
        + "".join(", " + x for x in left)
        + ". The GeoServer layers otn:glatos_project_averaged and otn:imosatf_project_averaged (project averages), otn:mysterytags "
          "(unidentified tags) and the receiver and station tables are not individual animals and were not used.")
    parts.append(
        "Server behaviour that limits this source: the ERDDAP dataset detection_extracts is listed but answers HTTP 500 (its "
        "table no longer exists); otn_aat_detections cannot be downloaded whole (HTTP 413, out of memory), and because its "
        f"metadata is stale it refuses a time>= constraint later than {(o.det_time_coverage_end or '')[:10]} and a time<= "
        f"constraint earlier than {(o.det_time_coverage_start or '')[:10]}, although it holds detections from before and up to "
        f"{day(o.newest_raw_det)}; neither service publishes a dataset DOI, so the only aliases are otn:<collection code>.")
    if o.det_other_types:
        parts.append("Detection rows of reference type " + ", ".join(o.det_other_types) + " exist and were not used.")
    if o.failed:
        parts.append("NOT READ in this run because the server kept failing: detections of tag projects "
                     + ", ".join(p for p, _ in o.failed) + "; their animals are shown at their release.")
    if o.resp_times:
        lo, hi = min(o.resp_times), max(o.resp_times)
        parts.append(f"The API responses used were fetched between {ms_iso(int(lo * 1000))} and {ms_iso(int(hi * 1000))} "
                     f"(responses are cached for up to a day; fetchedAt is the time this file was built).")
    # the lists the text refers to
    parts.append(
        "List A, receiver deployment records set aside (position, reason): "
        + "; ".join(f"{dep} at {o.deployment_site[dep][0]},{o.deployment_site[dep][1]} ({why})"
                    for dep, why in sorted(o.bad_deployments.items())) + ".")
    if o.fill_down:
        parts.append("List B, animals left out because their only release position is a fill-down value: "
                     + (names(o.left_out_fill_down) or "none") + "; animals shown at the GeoServer position instead: "
                     + (names(o.fill_down_animals - o.left_out_fill_down) or "none") + ".")
    parts.append("List C, animals with detections set aside as impossible for the species (* = it was the newest detection): "
                 + (", ".join(n + ("*" if n in o.named["impossible_was_newest"] else "") for n in sorted(all_imp)) or "none") + ".")
    parts.append("List D, animals with detections set aside for an impossible step (* = it was the newest detection): "
                 + (", ".join(n + ("*" if n in o.named["step_was_newest"] else "") for n in sorted(o.impossible_step_rows))
                    or "none") + ".")
    parts.append(
        "List E, animals with detections set aside because the code evidently belongs to another tag (7, 8, 9; * = all "
        "their detections, rule 9): "
        + (", ".join(n + ("*" if n in o.shared_animals else "") for n in
                     sorted(br["shared_code"] | br["false_match_site_of_cohort"] | br["false_match_site_of_others"] | o.shared_animals)) or "none") + ".")
    parts.append("List F, animals with detections not used after a long silence (11): " + (", ".join(sil) or "none") + ".")
    return " ".join(p for p in parts if p)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--workers", type=int, default=2, help="concurrent detection queries (default 2, at most 4)")
    ap.add_argument("--max-age-h", type=float, default=24.0, help="reuse cached responses younger than this many hours")
    ap.add_argument("--fetch-only", action="store_true", help="fill the cache and stop")
    args = ap.parse_args()
    fetched_at = now_iso()
    o = Otn(max(1, min(4, args.workers)), args.max_age_h)
    o.load_catalogue()
    o.load_small_tables()
    trackers = o.tracker_projects()
    log(f"{len(trackers)} tag projects to read detections for")
    o.fetch_detections(trackers)
    reg, c = build_registry(o)
    set_rivals(o, reg)
    uncertain_deployments(o)
    find_contradictions(o, reg)
    wants = needs_older(o, reg)
    log(f"{len(wants)} animals need the newest row at or before their tag's expected end date")
    now = now_ms()
    for ind, rows in o.fetch_before(wants).items():
        c["animals_asked_for_rows_before_end"] += 1
        for r in rows:
            c["rows_before_end_added"] += add_row(o, reg, c, r, now, refetched=True)
    find_contradictions(o, reg)          # again: the added rows can coincide with others
    set_suspects(o, reg)                 # cohort sites and codes evidently shared
    set_anchors(o, reg)                  # from here on, rows after the end date at confirmed places are kept
    # rule 11: where rows not read could fill a long silence, ask for the newest row before its end at every deployment
    wants = silence_wants(o, reg)
    log(f"{len(wants)} animals with a long silence are read whole")
    added = 0
    for ind, rows in o.fetch_all(wants).items():
        c["animals_read_whole_for_silence"] += 1
        for r in rows:
            added += add_row(o, reg, c, r, now, refetched=True)
        reg[ind]["complete"] = True
    c["rows_added_for_silence"] = added
    log(f"requests {o.http.requests}, cache hits {o.http.cache_hits}, failed {len(o.failed)}, "
        f"older-row requests failed or impossible {len(o.before_failed) + len(o.silence_failed)}")
    if args.fetch_only:
        return
    if added:
        find_contradictions(o, reg)
        set_suspects(o, reg)
        set_anchors(o, reg)
    animals, used, st, newest_det, newest_rel = assemble(o, reg, c)
    datasets = {coll: dataset_meta(o, coll) for coll in sorted(used)}
    log("read / set aside:", json.dumps(dict(c), sort_keys=True))
    log("output:", json.dumps(dict(st), sort_keys=True))
    payload = {
        "source": "otn", "sourceName": "Ocean Tracking Network", "kind": "telemetry", "homepage": HOMEPAGE,
        "fetchedAt": fetched_at, "license": o.license or "per dataset",
        "notes": build_notes(o, animals, used, c, st, newest_det, newest_rel),
        "datasets": datasets, "animals": animals,
    }
    write_source(payload)
    log("notes:", payload["notes"])


if __name__ == "__main__":
    main()
