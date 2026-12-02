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
    otn_aat_tag_releases        tag releases (on ANIMALs, and sentinel tags on STATIONs)
    otn_aat_project_attributes  project names, citations, licence text
    otn_aat_detections          detections of tags at receivers. Too large to read whole (the
                                server answers 413, out of memory), and its `time` variable has a
                                stale actual_range, so any `time>=` constraint after 2016-11-16
                                is refused. It is read per tag-owner project (tracker_reference)
                                with server-side functions:
                                  orderByCount("animal,deployment")            number of detections
                                  orderByDescending("animal,deployment,time")
                                    + orderByLimit("animal,deployment,10")     the 10 newest rows
                                for every (animal, receiver deployment). The second one sorts in
                                the server's memory and fails (413 or 503) above roughly 4 million
                                detections, so large projects are asked for in ranges of animal id.

One output record per animal. Its position is the newest of
  * the last accepted detection (method "acoustic": the position is the receiver deployment), and
  * the tagging / release event (method "release": the position the tagging team recorded).
A detection is accepted only if the same tag was heard again within 60 minutes (see
newest_accepted). Nothing is modelled, averaged or interpolated here. Every HTTP response is
cached on disk, so a run that is interrupted resumes where it stopped.
"""
import argparse
import bisect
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
SHORT_INTERVAL_MS = 3600 * 1000     # a detection needs a second one within 60 minutes (see newest_accepted)
FAR_KM = 2000                       # detections farther than this from the release site are counted in the notes

TOP_VARS = "detection_reference_id,deployment_id,time,latitude,longitude,detection_reference_type,detection_quality"
GROUP = "detection_reference_id,deployment_id"
PROJECT_VARS = ("project_reference,datacenter_reference,project_name,project_citation,project_infourl,"
                "project_doi,project_license,project_distribution_statement")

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
    """Great-circle distance, used only to count far-away detections for the notes."""
    r = math.radians
    x = math.sin(r(lat2 - lat1) / 2) ** 2 + math.cos(r(lat1)) * math.cos(r(lat2)) * math.sin(r(lon2 - lon1) / 2) ** 2
    return 12742.0 * math.asin(math.sqrt(x))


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


class Otn:
    def __init__(self, workers, max_age_h):
        # min_interval spaces request starts; each per-project detection query runs for tens of
        # seconds on the server, so concurrency is kept at `workers` (default 2), well under 4.
        self.http = Http("otn", min_interval=0.5, timeout=480, retries=3)
        self.workers = workers
        self.max_age_h = max_age_h
        self.failed = []         # (tag project, why) for detection queries that could not be completed

    def get(self, url, **kw):
        return self.http.get(url, max_age_h=self.max_age_h, **kw)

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


# --- stage C: one record per animal -----------------------------------------------------------
def newest_accepted(groups):
    """Apply the short-interval rule to one animal.

    groups: {deployment_id: {"ts": [distinct detection times, newest first, from at most NEWEST_K rows],
                             "lat": .., "lon": .., "qual": OTN's deployment quality remark or None}}

    OTN matches detections to animals by transmitter code, and the public table is not screened:
    on 2026-12-02 it placed, for example, a sea trout tagged in northern Norway (V2LCHASES-60-2017)
    at a receiver in the Gulf of Mexico on the strength of one decode. A code decoded once, with
    no second decode close in time, is the classic false detection in acoustic telemetry
    (colliding transmissions can decode as a valid third code), and the usual screen is a
    short-interval test. That test is applied here (it is this fetcher's screen, not a flag OTN
    publishes): a detection is accepted only if another detection of the same animal, at a
    different second or at another receiver, lies within 60 minutes of it.
    Only the newest NEWEST_K rows per deployment are known, so "another detection" is looked for
    among those; a detection whose only neighbour is outside what we were given stays unaccepted.

    Returns ([(t, lat, lon, deployment, qual)] = the newest accepted detection of each deployment
    that has one, number of newer detections passed over, [deployments with none]).
    """
    known = sorted((t, dep) for dep, g in groups.items() for t in g["ts"])
    times = [k[0] for k in known]
    out, skipped, none = [], 0, []
    for dep, g in groups.items():
        hit = None
        for t in g["ts"]:                                   # newest first
            lo = bisect.bisect_left(times, t - SHORT_INTERVAL_MS)
            hi = bisect.bisect_right(times, t + SHORT_INTERVAL_MS)
            if any(not (t2 == t and dep2 == dep) for t2, dep2 in known[lo:hi]):
                hit = t
                break
            skipped += 1
        if hit is None:
            none.append(dep)
        else:
            out.append((hit, g["lat"], g["lon"], dep, g["qual"]))
    return out, skipped, none


def assemble(o):
    now = now_ms()
    c = Counter()        # what was read and what was set aside
    st = Counter()       # what the output contains
    reg = {}

    def entry(ind):
        a = reg.get(ind)
        if a is None:
            a = reg[ind] = {"coll": None, "proj": None, "sci": None, "common": None, "sex": None, "stage": None,
                            "rels": {}, "groups": {}, "gn": {}, "n": 0, "in": set()}
        return a

    def add_release(a, t, lat, lon, rank):
        """One release per distinct time. rank 0 = the animal's own record (GeoServer), 1 = a tag's record (ERDDAP)."""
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
        a["common"] = a["common"] or text(p.get("vernacularname"))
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
        elif t > now:
            c["gs_release_in_future"] += 1
        else:
            add_release(a, t, lat, lon, 0)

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
            a["sci"], a["common"] = sci, text(r.get("vernacularname"))
        a["sex"] = a["sex"] or text(r.get("sex"))
        a["stage"] = a["stage"] or text(r.get("life_stage"))

    # ERDDAP otn_aat_tag_releases: release events (a second copy for most animals, the only one for some)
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
        t, lat, lon = iso_ms(r.get("time")), r.get("latitude"), r.get("longitude")
        if t is None or not good_pos(lat, lon):
            c["erddap_release_unusable"] += 1
        elif t > now:
            c["erddap_release_in_future"] += 1
        else:
            add_release(a, t, lat, lon, 1)

    # ERDDAP otn_aat_detections: count and newest rows per (animal, receiver deployment)
    newest_raw = None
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
            ind = r["detection_reference_id"]
            if not text(ind):
                continue
            if r["detection_reference_type"] != "ANIMAL":
                c["det_rows_not_on_animals"] += 1
                continue
            t, lat, lon = iso_ms(r.get("time")), r.get("latitude"), r.get("longitude")
            if t is None or not good_pos(lat, lon):
                c["det_rows_unusable"] += 1
                continue
            if t > now:
                c["det_rows_in_future"] += 1
                continue
            newest_raw = t if newest_raw is None else max(newest_raw, t)
            a = entry(ind)
            dep = r["deployment_id"] or ""
            g = a["groups"].get(dep)
            if g is None:
                g = a["groups"][dep] = {"ts": set(), "lat": lat, "lon": lon, "qual": text(r.get("detection_quality"))}
            elif abs(g["lat"] - lat) > 1e-9 or abs(g["lon"] - lon) > 1e-9:
                c["det_rows_other_position_same_deployment"] += 1
                continue
            if t in g["ts"]:
                c["det_rows_same_second_twice"] += 1      # the same second at the same receiver is one detection
            g["ts"].add(t)

    # which collection (dataset) each animal belongs to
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
    o.far_species = Counter()
    for ind in sorted(reg):
        a = reg[ind]
        if a.get("not_animal"):
            c["not_animalia"] += 1
            continue
        for g in a["groups"].values():
            g["ts"] = sorted(g["ts"], reverse=True)
        dets, skipped, none = newest_accepted(a["groups"]) if a["groups"] else ([], 0, [])
        c["isolated_detections_passed_over"] += skipped
        c["deployments_without_accepted_detection"] += len(none)
        # more rows exist than the NEWEST_K we were given, and none of those was accepted: older ones were not examined
        c["deployments_not_fully_examined"] += sum(1 for dep in none if a["gn"].get(dep, 0) > NEWEST_K)
        if not a["rels"] and not dets:
            c["no_position_only_isolated_detections" if a["n"] else "no_position_at_all"] += 1
            continue
        coll = collection(a)
        if not text(coll):
            c["no_collection"] += 1
            continue
        # every dated position event of this animal, oldest first; at equal times a detection sorts last
        events = [(t, 0, "", v[1], v[0], None) for t, v in a["rels"].items()]
        events += [(t, 1, dep, lon, lat, qual) for (t, lat, lon, dep, qual) in dets]
        events.sort(key=lambda e: (e[0], e[1], e[2], e[3], e[4]))
        last = events[-1]
        t, lon, lat = last[0], last[3], last[4]
        is_det = last[1] == 1
        rec = {
            "id": f"otn:{coll}:{ind}", "dataset": coll, "individual": ind, "sci": a["sci"],
            "lat": lat, "lon": lon, "t": t, "method": "acoustic" if is_det else "release", "accM": None,
        }
        if a["common"]:
            rec["common"] = a["common"]
        if not is_det and t % 86400000 == 0:
            rec["tPrecision"] = "date"       # exactly 00:00:00 UTC: the hour of the release was not recorded, or is midnight
            st["release_day_only"] += 1
        if a["rels"]:
            rec["tFirst"] = min(min(a["rels"]), t)          # the day the animal was tagged and released
        if a["n"] > 0:
            rec["n"] = a["n"]
        track, prev = [], None
        for e in events:
            pt = [e[3], e[4], e[0]]
            if pt != prev:
                track.append(pt)
            prev = pt
        if len(track) > 1:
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
        if is_det:
            newest_det = t if newest_det is None else max(newest_det, t)
            if last[5]:
                st["shown_detection_quality:" + last[5]] += 1
            if not a["rels"]:
                st["detections_but_no_release"] += 1
            else:
                first = a["rels"][min(a["rels"])]
                if km(first[0], first[1], lat, lon) > FAR_KM:
                    st["shown_detection_far_from_release"] += 1
                    o.far_species[a["sci"] or "species not given"] += 1
        else:
            newest_rel = t if newest_rel is None else max(newest_rel, t)
            if a["rels"][t][3]:
                st["release_shown_has_two_positions"] += 1
        if a["n"]:
            st["animals_with_detections"] += 1
            raw = max((g["ts"][0] for g in a["groups"].values() if g["ts"]), default=None)
            if not dets:
                st["animals_only_isolated_detections"] += 1
            if raw is not None and raw > t:
                st["animals_newer_isolated_detection_not_shown"] += 1
            if dets and not is_det:
                st["release_newer_than_accepted_detections"] += 1
    o.newest_raw_det = newest_raw
    return animals, used, c, st, newest_det, newest_rel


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
    left = []
    if c["no_position_only_isolated_detections"]:
        left.append(f"{c['no_position_only_isolated_detections']} animals known only from isolated detections")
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
    if c["det_rows_other_position_same_deployment"]:
        left.append(f"{c['det_rows_other_position_same_deployment']} detection rows whose position differs from the newest "
                    f"row of the same receiver deployment")
    if c["det_rows_unusable"] or c["det_rows_not_on_animals"]:
        left.append(f"{c['det_rows_unusable'] + c['det_rows_not_on_animals']} detection rows without a usable time, position "
                    f"or animal")
    parts = [
        f"Ocean Tracking Network (OTN) data that can be read without a login, from two services on members.oceantrack.org: "
        f"the GeoServer layer otn:animals (one record per tagged animal with its species and its tagging/release event; "
        f"{len(o.g_animals)} records, {len(o.g_animals) - c['gs_repeated_features']} distinct animals) and the ERDDAP tables "
        f"otn_aat_animals ({len(o.e_animals)} animals), otn_aat_tag_releases ({len(o.e_releases)} tag releases) and "
        f"otn_aat_detections ({c['detections']} detections of {st['animals_with_detections']} animals, tags of "
        f"{det_projects} projects).",

        f"{len(animals)} animals in {len(used)} collections are listed: {st['acoustic']} at their last accepted acoustic detection "
        f"(the position is the receiver deployment that heard the tag, as OTN records it, not the animal itself; newest "
        f"{day(newest_det)}) and {st['release']} at their tagging/release event because no later accepted detection is public here "
        f"(method 'release': the position is the release site the tagging team recorded, not a telemetry fix; newest "
        f"{day(newest_rel)}).",

        f"Most of OTN's detection data is not public: the ERDDAP detections table holds tags of {det_projects} projects only and "
        f"ends on {day(o.newest_raw_det)}, so for most animals the release is the only public position and it can be many years "
        f"old. " + node_sentence(animals),

        f"OTN matches detections to animals by transmitter code and the public table is not screened for false detections "
        f"(single decodes of a code far outside the animal's range do occur in it). As a screen, which is this page's rule and "
        f"not a flag from OTN, a detection is accepted only if the same animal was detected again within 60 minutes, at a "
        f"different second or at another receiver (the short-interval test commonly used for acoustic telemetry). "
        f"The server was asked for the {NEWEST_K} newest detections of every animal at every receiver "
        f"deployment and the newest accepted one is used. {c['isolated_detections_passed_over']} newer isolated detections were "
        f"passed over: for {st['animals_newer_isolated_detection_not_shown']} animals the record shown is therefore older than "
        f"OTN's newest detection, and {st['animals_only_isolated_detections']} of them have no accepted detection and are shown "
        f"at their release. At {c['deployments_not_fully_examined']} animal-and-receiver pairs with more than {NEWEST_K} "
        f"detections none of the {NEWEST_K} newest was accepted and the older ones were not examined. The rule cannot catch two tags that share a code, and the public data gives no way to tell such "
        f"a match from a true one: for {st['shown_detection_far_from_release']} animals the detection shown is more than "
        f"{FAR_KM} km from the release site ("
        + ", ".join(f"{k} {v}" for k, v in sorted(o.far_species.items(), key=lambda kv: (-kv[1], kv[0])))
        + "), which is possible for ocean migrants such as tuna and salmon but not for a crab or a lobster. They are listed "
          "as OTN gives them.",

        f"'n' is the number of detection rows OTN holds for the animal (isolated ones included; {c['det_rows_same_second_twice']} "
        f"of the rows read repeat the same second at the same receiver and count as one detection for the 60-minute rule). "
        f"'tFirst' is the time of the animal's first release. "
        f"'track' ({st['with_track']} animals) is the release followed by the newest accepted detection at each receiver "
        f"deployment, in time order, newest {TRACK_MAX} points ({st['track_cut_to_40']} were cut to {TRACK_MAX}): real records, "
        f"but one per deployment, not every detection.",
    ]
    if quality:
        parts.append("OTN marks some receiver deployments: "
                     + ", ".join(f"for {v} animals the detection shown comes from a deployment marked '{k}'" for k, v in sorted(quality.items()))
                     + ". These are kept; the position is the deployment position OTN records.")
    parts.append(
        f"Release times are as OTN stores them; {st['release_day_only']} of the releases shown are exactly 00:00:00 UTC and are "
        f"marked as day precision. For {st['release_shown_has_two_positions']} animals shown at their release OTN holds two "
        f"different positions for that release (two tags); the GeoServer animal record is used when there is one, otherwise the "
        f"first tag's. accM is null everywhere: OTN publishes no positional uncertainty with a unit.")
    parts.append(
        f"{st['no_species']} animals have no species: they appear in the release table but in neither public animal table. "
        f"Left out: {c['release_rows_not_on_animals']} tag releases on stations (sentinel and range-test tags, not animals)"
        + "".join(", " + x for x in left)
        + ". The GeoServer layers otn:glatos_project_averaged and otn:imosatf_project_averaged (project averages), otn:mysterytags "
          "(unidentified tags) and the receiver and station tables are not individual animals and were not used.")
    parts.append(
        "Server behaviour that limits this source: the ERDDAP dataset detection_extracts is listed but answers HTTP 500 (its "
        "table no longer exists); otn_aat_detections cannot be downloaded whole (HTTP 413, out of memory) and refuses a time>= "
        f"constraint later than {(o.det_time_coverage_end or '')[:10]} because its metadata is stale, although it holds "
        f"detections up to {day(o.newest_raw_det)}; neither service publishes a dataset DOI, so the only aliases are "
        f"otn:<collection code>.")
    if o.det_other_types:
        parts.append("Detection rows of reference type " + ", ".join(o.det_other_types) + " exist and were not used.")
    if o.failed:
        parts.append("NOT READ in this run because the server kept failing: detections of tag projects "
                     + ", ".join(p for p, _ in o.failed) + "; their animals are shown at their release.")
    return " ".join(parts)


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
    log(f"requests {o.http.requests}, cache hits {o.http.cache_hits}, failed {len(o.failed)}")
    if args.fetch_only:
        return
    animals, used, c, st, newest_det, newest_rel = assemble(o)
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
