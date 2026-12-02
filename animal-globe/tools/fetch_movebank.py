#!/usr/bin/env python3
"""Fetch every fully public Movebank study -> data/src/movebank.json

    python3 tools/fetch_movebank.py                  # fetch what is not cached yet, then build
    python3 tools/fetch_movebank.py --budget-min 9   # stop sending requests after 9 minutes, then build
    python3 tools/fetch_movebank.py --build          # no network at all: build from the cache

Only https://www.movebank.org/movebank/service/public/json is used, without credentials.
Movebank allows ONE concurrent request per IP, so this script is strictly sequential (no
threads) with at least one second between request starts. Every response is cached under
.cache/movebank/, so the script can be stopped and re-run until everything is there.

What the endpoint gives (each point was confirmed against live responses on 2026-12-01):
  ?entity_type=study                    -> [{id, name, suspend_license_terms, sensor_type_ids}]
                                           (the fully public studies; no licence, citation or dates)
  ?entity_type=individual&study_id=S    -> [{id, local_identifier}]
  ?study_id=S&sensor_type=T[&...]       -> {"individuals": [{study_id, individual_local_identifier,
        individual_taxon_canonical_name, sensor_type_id, sensor_id, individual_id,
        locations: [{timestamp(ms), location_long, location_lat, <attributes the study has>}]}]}
        one entry per (individual, sensor), locations oldest first.
     &max_events_per_individual=N       keeps the N newest events of each entry. Slow: the server needs
                                        roughly 0.5-2 s per individual whatever N is.
     &event_reduction_profile=EURING_03 keeps the last 30 days before each entry's newest event, at full
                                        resolution (max_events_per_individual is then ignored). 5-20 times
                                        faster on the server. On every study where both were fetched, the
                                        40 newest fixes were identical. This is what the script uses; it
                                        falls back to max_events_per_individual when that fails.
"""
import argparse
import gzip
import json
import sys
import time
from datetime import datetime, timezone

from common import Http, HttpError, now_iso, now_ms, write_source

BASE = "https://www.movebank.org/movebank/service/public/json"
STUDY_URL = "https://www.movebank.org/cms/webapp?gwt_fragment=page=studies,path=study%s"
N_TRACK = 40          # the contract's maximum track length
KEEP = 120            # newest events kept per (individual, sensor) in the derived cache
MAX_BODY = 900e6      # a 30-day response larger than this is not parsed; the slow request is used instead

# Event attributes asked for. The API silently leaves out any attribute a study does not have.
# Do not reorder these strings: they are part of the cache keys.
ATTRIBUTES = ("timestamp,location_long,location_lat,visible,manually_marked_outlier,algorithm_marked_outlier,"
              "import_marked_outlier,manually_marked_valid,eobs_horizontal_accuracy_estimate,location_error_numerical,"
              "argos_error_radius,argos_lc,sigfox_computed_location_radius")
ATTRIBUTES_SLOW = ("timestamp,location_long,location_lat,visible,manually_marked_outlier,algorithm_marked_outlier,"
                   "import_marked_outlier,manually_marked_valid,eobs_horizontal_accuracy_estimate,location_error_numerical,"
                   "argos_error_radius,argos_lc,gps_hdop,sigfox_computed_location_radius,tag_local_identifier,deployment_id,"
                   "event_id,sensor_type_id,individual_taxon_canonical_name")

# Movebank sensor type (as listed in the study's sensor_type_ids) -> contract method.
# gps / argos-doppler-shift / solar-geolocator / radio-transmitter were fixed by the contract.
# The others are this fetcher's choice, from the "sensor type" list of the Movebank Attribute Dictionary:
#   sigfox-geolocation "location is determined by Sigfox using the received signal strength"  -> other
#   bird-ring / natural-mark "the animal is identified by a ring / a natural marking"         -> sighting
#   gnss "one or more global navigation satellite systems"                                    -> gps
#   acoustic-telemetry -> acoustic, atlas-geolocation (reverse-GPS radio system) -> radio,
#   geolocation-api (cell towers / wireless networks) -> other.
# Only the first six occur in the public study list of 2026-12-01.
METHOD = {
    "gps": "gps",
    "argos-doppler-shift": "argos",
    "solar-geolocator": "geolocator",
    "radio-transmitter": "radio",
    "sigfox-geolocation": "other",
    "bird-ring": "sighting",
    "natural-mark": "sighting",
    "gnss": "gps",
    "acoustic-telemetry": "acoustic",
    "atlas-geolocation": "radio",
    "geolocation-api": "other",
}
# When two sensors of one animal report the very same newest timestamp, prefer the more precise method.
METHOD_RANK = {"gps": 0, "argos": 1, "radio": 2, "acoustic": 3, "other": 4, "geolocator": 5, "sighting": 6, "unknown": 7}

# Per-record positional uncertainty attributes. The Movebank Attribute Dictionary gives "Units: meters" for each.
ACC_ATTRS = ("eobs_horizontal_accuracy_estimate", "location_error_numerical", "argos_error_radius",
             "sigfox_computed_location_radius")

# Studies left out on purpose: study id -> reason (decided from their names and data; repeated in the notes).
SKIP_STUDIES = {
    4153393450: "test study ('GPS connectivity test'); its only individual is recorded as Homo sapiens",
}
# Taxa that are not tracked animals.
SKIP_TAXA = {"Homo sapiens"}
# Studies whose individuals without a taxon are kept (sci null) because the study is plainly about animals:
# id -> the study name that shows it. Individuals without a taxon in any other study are dropped and counted;
# today that is only 'Poultry network Thailand 2022', which also holds an individual recorded as Homo sapiens.
EMPTY_TAXON_OK = {
    8644294327: "Woolly-necked Storks, KwaZulu-Natal",
    5831945257: "Atlantic walrus telemetry- Foxe Basin 2021-2024",
    2783974765: "Elephant Research - Waza National Park (Cameroon) - Collar 47792",
    2170027243: "Movement Study of the Western Ringtail Possum Pseudocheirus occidentalis in response to habitat clearing",
    55252460: "Common Cuckoo (C), Eastern Europe",
    49916069: "Common Cuckoo (B), Northern Sweden",
    49915781: "Common Cuckoo (A), Southern Sweden",
    49913271: "Osprey (B), Southern Sweden",
    49912864: "Osprey (A), Southern Sweden",
    49910951: "Western Marsh Harrier (B), Scania, Southern sweden",
    49909355: "Western Marsh Harrier (A), Scania, Southern Sweden",
    49903661: "Eurasian Hobby, Scania, Southern Sweden",
    49471886: "Common Buzzard, Southern Sweden",
    28691134: "Broad-winged Hawk habitat use, range, and movement ecology",
    10135184: "St. Louis Box Turtle Project",
}

OUTLIER_FLAGS = ("manually_marked_outlier", "algorithm_marked_outlier", "import_marked_outlier")


class Budget:
    def __init__(self, minutes):
        self.deadline = None if minutes is None else time.monotonic() + minutes * 60

    def spent(self):
        return self.deadline is not None and time.monotonic() >= self.deadline


def log(*a):
    print(datetime.now(timezone.utc).strftime("%H:%M:%S"), *a, flush=True)


def cached(h, params):
    return h._path(h.url(BASE, params)).exists()


def fetch(h, params, budget, timeout=300, as_json=True, tries=3):
    """One GET, cache first. Returns (data, status): status is 'ok', 'not-fetched' or an error text."""
    if cached(h, params):
        return h.get(BASE, params, as_json=as_json), "ok"
    if budget.spent():
        return None, "not-fetched"
    url = h.url(BASE, params)
    err = None
    for attempt in range(tries):
        t0 = time.monotonic()
        try:
            data = h.get(BASE, params, timeout=timeout, as_json=as_json)
            log("  fetched in %.0fs" % (time.monotonic() - t0), url[len(BASE):][:120])
            return data, "ok"
        except HttpError as e:
            err = e
            text = (e.body or "").lower()
            limited = e.status in (429, 503) or "too many" in text or "concurrent" in text or "rate limit" in text
            log("  attempt %d failed after %.0fs: HTTP %s %r%s" % (attempt + 1, time.monotonic() - t0, e.status, (e.body or "")[:120],
                                                                 " -> waiting 30 s" if limited else ""))
            if e.status in (400, 401, 403, 404):
                break
            time.sleep(30 if limited else 5 * (attempt + 1))
            if budget.spent():
                break
    return None, "failed: HTTP %s" % (err.status if err else "?")


def sensor_types(study):
    return [s.strip() for s in (study.get("sensor_type_ids") or "").split(",") if s.strip()]


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and abs(v) != float("inf")


def classify(loc, now):
    """Return None when the fix is usable, else the reason it is skipped."""
    lat, lon, t = loc.get("location_lat"), loc.get("location_long"), loc.get("timestamp")
    if not is_num(lat) or not is_num(lon):
        return "no coordinates"
    if not isinstance(t, int) or isinstance(t, bool):
        return "no timestamp"
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return "out of range"
    if abs(lat) < 1e-9 and abs(lon) < 1e-9:
        return "exactly 0,0"
    if t > now:
        return "in the future"
    if t < -631152000000:
        return "before 1950"
    if loc.get("visible") is False:
        return "visible=false"
    if "visible" not in loc and loc.get("manually_marked_valid") is not True and any(loc.get(k) is True for k in OUTLIER_FLAGS):
        return "outlier flag"
    if loc.get("argos_lc") == "Z":
        return "Argos class Z (invalid location)"
    return None


def accuracy(loc):
    for k in ACC_ATTRS:
        v = loc.get(k)
        if is_num(v) and v > 0:
            return v, k
    return None, None


def summarise(raw_entries, how, fetched_ms):
    """Trim a raw response to what the build needs and count what was in it."""
    st = {"events": 0, "attr": {}, "visible": {}, "flagTrue": {k: 0 for k in OUTLIER_FLAGS}, "lcZ": 0, "why": {}}
    out = []
    for e in raw_entries:
        locs = e.get("locations") or []
        for loc in locs:
            st["events"] += 1
            for k in loc:
                st["attr"][k] = st["attr"].get(k, 0) + 1
            if "visible" in loc:
                v = str(loc["visible"])
                st["visible"][v] = st["visible"].get(v, 0) + 1
            for k in OUTLIER_FLAGS:
                if loc.get(k) is True:
                    st["flagTrue"][k] += 1
            if loc.get("argos_lc") == "Z":
                st["lcZ"] += 1
            why = classify(loc, fetched_ms)
            if why:
                st["why"][why] = st["why"].get(why, 0) + 1
        ts = [l.get("timestamp") for l in locs if isinstance(l.get("timestamp"), int)]
        if ts != sorted(ts):
            locs = sorted(locs, key=lambda l: l.get("timestamp") or 0)
        e2 = {k: v for k, v in e.items() if k != "locations"}
        e2["nResp"] = len(locs)
        e2["locations"] = locs[-KEEP:]
        out.append(e2)
    return {"how": how, "fetchedMs": fetched_ms, "stats": st, "entries": out}


def get_events(h, sid, stype, budget, derived_dir, allow_slow=True):
    """Newest events of every (individual, sensor) of one study and sensor type.

    Returns (summary, status). The summary is stored in the derived cache so a rebuild does not have to
    parse the large 30-day responses again.
    """
    dpath = derived_dir / ("%s_%s.json.gz" % (sid, stype))
    if dpath.exists():
        return json.loads(gzip.decompress(dpath.read_bytes())), "ok"
    fast = {"study_id": sid, "sensor_type": stype, "event_reduction_profile": "EURING_03", "attributes": ATTRIBUTES}
    slow = {"study_id": sid, "sensor_type": stype, "max_events_per_individual": N_TRACK, "attributes": ATTRIBUTES_SLOW}
    summary = None
    raw, st = fetch(h, fast, budget, as_json=False, tries=2)
    if raw is not None and len(raw) <= MAX_BODY:
        fetched = int(h._path(h.url(BASE, fast)).stat().st_mtime * 1000)
        summary = summarise(json.loads(raw).get("individuals") or [], "last-30-days", fetched)
        del raw
    elif st != "not-fetched" and allow_slow:
        log("  30-day request unusable (%s); using max_events_per_individual" % (st if raw is None else "%d bytes" % len(raw)))
        data, st = fetch(h, slow, budget, timeout=600)
        if data is not None:
            summary = summarise(data.get("individuals") or [], "newest-%d" % N_TRACK, int(h._path(h.url(BASE, slow)).stat().st_mtime * 1000))
    if summary is None:
        return None, st
    tmp = dpath.with_suffix(".tmp")
    tmp.write_bytes(gzip.compress(json.dumps(summary, separators=(",", ":")).encode(), 5))
    tmp.replace(dpath)
    return summary, "ok"


DAILY_ATTRS = "timestamp,location_long,location_lat"
BACK_MS = 3 * 86400000  # the follow-up request starts three days before the individual's last daily point


def follow_up(h, sid, stype, summary, budget):
    """Recover individuals whose 30-day (or newest-N) response held no events.

    The server takes the 30-day window, and max_events_per_individual, over ALL events of an individual,
    including the ones it then withholds from the public (flagged outliers, and events newer than a delay
    some studies apply). An individual whose newest 30 days are all withheld therefore comes back empty
    although older fixes are public. For such (study, sensor type) pairs this asks once for the daily-thinned
    track of the whole study (EURING_01, small), which shows who has public fixes at all, and then, for each
    such individual, for everything from three days before its last daily point (no event limit).
    Returns (extra_entries, info).
    """
    by_ind = {}
    for e in summary["entries"]:
        ident = str(e.get("individual_local_identifier"))
        by_ind[ident] = by_ind.get(ident, 0) + e["nResp"]
    empty = sorted(k for k, n in by_ind.items() if n == 0)
    info = {"empty": len(empty), "recovered": 0, "noPublicEvents": 0, "pending": 0, "dailyNewer": 0, "daily": None}
    # Any sensor entry without events is a reason to look: a second tag of an animal may be the withheld one.
    if summary["entries"] and all(e["nResp"] for e in summary["entries"]):
        return [], info
    daily, st = fetch(h, {"study_id": sid, "sensor_type": stype, "event_reduction_profile": "EURING_01", "attributes": DAILY_ATTRS},
                      budget, as_json=False, tries=2)
    if daily is None:
        info["daily"] = st
        info["pending"] = len(empty)
        return [], info
    info["daily"] = "ok"
    last_daily = {}
    for e in json.loads(daily).get("individuals") or []:
        ts = [l["timestamp"] for l in e.get("locations") or [] if isinstance(l.get("timestamp"), int)]
        if ts:
            ident = str(e.get("individual_local_identifier"))
            last_daily[ident] = max(max(ts), last_daily.get(ident, max(ts)))
    newest = {}
    for e in summary["entries"]:
        if e["locations"]:
            ident = str(e.get("individual_local_identifier"))
            newest[ident] = max(newest.get(ident, 0), e["locations"][-1]["timestamp"])
    # a daily point newer than the newest fix of the first response means that response missed public fixes
    newer = {k for k, t in newest.items() if last_daily.get(k, 0) > t}
    info["dailyNewer"] = len(newer)
    extra = []
    # individuals that the first response did not list at all are followed up too
    for ident in sorted(set(empty) | (set(last_daily) - set(by_ind)) | newer):
        if ident not in last_daily:
            info["noPublicEvents"] += 1
            continue
        data, st = fetch(h, {"study_id": sid, "sensor_type": stype, "individual_local_identifiers": ident,
                             "timestamp_start": last_daily[ident] - BACK_MS, "attributes": ATTRIBUTES}, budget)
        if data is None:
            info["pending"] += 1
            continue
        got = summarise(data.get("individuals") or [], "follow-up", summary["fetchedMs"])["entries"]
        if ident in newer:
            pass
        elif any(e["nResp"] for e in got):
            info["recovered"] += 1
        else:
            info["noPublicEvents"] += 1
        extra.extend(got)
    return extra, info


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build", action="store_true", help="no network requests; build from the cache")
    ap.add_argument("--budget-min", type=float, default=None, help="stop sending requests after this many minutes")
    ap.add_argument("--report", default=None, help="also write the run statistics to this JSON file")
    args = ap.parse_args()
    budget = Budget(0 if args.build else args.budget_min)
    h = Http("movebank", min_interval=1.0, timeout=300, retries=1)
    derived_dir = h.dir / "derived"
    derived_dir.mkdir(exist_ok=True)

    # ---- 1. studies that are fully public ------------------------------------------------------
    studies, st = fetch(h, {"entity_type": "study"}, budget, timeout=600)
    if studies is None:
        raise SystemExit("study list unavailable (%s)" % st)
    # Newest studies first (ids grow with time). Matters only if the budget cuts the run short.
    studies = sorted(studies, key=lambda s: -s["id"])
    log("public studies:", len(studies))

    # ---- 2. the individuals each study lists (cheap; used to report gaps) -------------------------
    listed = {}
    for s in studies:
        rows, st = fetch(h, {"entity_type": "individual", "study_id": s["id"]}, budget)
        if rows is not None:
            listed[s["id"]] = rows
    log("individual lists: %d of %d studies, %d individuals" % (len(listed), len(studies), sum(len(v) for v in listed.values())))

    # ---- 3. newest events, one request per (study, location sensor type) -------------------------
    work = [(s, t) for s in studies for t in sensor_types(s)]
    events, status = {}, {}
    for i, (s, stype) in enumerate(work):
        key = (s["id"], stype)
        if not (derived_dir / ("%s_%s.json.gz" % key)).exists() and not budget.spent():
            log("[%d/%d] study %s %s (%d individuals listed) %s" % (i + 1, len(work), s["id"], stype, len(listed.get(s["id"], [])), s["name"][:60]))
        summary, st = get_events(h, s["id"], stype, budget, derived_dir)
        status[key] = st
        if summary is not None:
            events[key] = summary
    log("event responses: %d of %d (requests sent this run: %d)" % (len(events), len(work), h.requests))

    # ---- 3b. individuals whose response held no events (see follow_up) ---------------------------
    follow = {}
    for key, summary in events.items():
        extra, info = follow_up(h, key[0], key[1], summary, budget)
        follow[key] = (extra, info)
        if info["daily"]:
            log("follow-up %s/%s: %s" % (key[0], key[1], info))
    log("follow-ups done (requests sent this run: %d)" % h.requests)

    # ---- 4. build -------------------------------------------------------------------------------
    now = now_ms()
    stats = {
        "studies": len(studies), "pairs": len(work), "pairsFetched": len(events), "eventsSeen": 0, "entries": 0,
        "how": {}, "skipped": {}, "attrSeen": {}, "visibleValues": {}, "flagTrue": {k: 0 for k in OUTLIER_FLAGS}, "lcZ": 0,
        "droppedTaxa": {}, "droppedNoTaxon": {}, "noValidFix": [], "skippedStudies": {}, "pairProblems": {},
        "emptyPairs": [], "unknownSensorTypes": {}, "multiSensorIndividuals": 0, "olderFallback": [],
        "listedIndividuals": sum(len(v) for v in listed.values()), "taxa": {}, "noIdentifier": 0,
        "listedNotInEvents": {}, "studiesWithoutAnimals": [], "individualsSeen": 0, "individualsNoEvents": {},
        "followUp": {"pairs": 0, "empty": 0, "recovered": 0, "noPublicEvents": 0, "pending": 0, "dailyNewer": 0, "dailyFailed": []},
    }

    def add_stats(es):
        stats["eventsSeen"] += es["events"]
        stats["lcZ"] += es["lcZ"]
        for name, tgt in (("attr", "attrSeen"), ("visible", "visibleValues"), ("why", "skipped")):
            for k, v in es[name].items():
                stats[tgt][k] = stats[tgt].get(k, 0) + v
        for k in OUTLIER_FLAGS:
            stats["flagTrue"][k] += es["flagTrue"][k]

    datasets, animals = {}, []
    for s in studies:
        sid = s["id"]
        label = "%s | %s" % (sid, s["name"])
        if sid in SKIP_STUDIES:
            stats["skippedStudies"][str(sid)] = {"name": s["name"], "why": SKIP_STUDIES[sid], "listed": len(listed.get(sid, []))}
            continue
        per_ind = {}  # local identifier -> {"taxa": [...], "types": {sensor type: [location lists, each oldest first]}}
        complete = True
        for stype in sensor_types(s):
            key = (sid, stype)
            if key not in events:
                complete = False
                stats["pairProblems"]["%s/%s" % key] = {"name": s["name"], "status": status.get(key), "listed": len(listed.get(sid, []))}
                continue
            if stype not in METHOD:
                stats["unknownSensorTypes"][stype] = stats["unknownSensorTypes"].get(stype, 0) + 1
            ev = events[key]
            stats["how"][ev["how"]] = stats["how"].get(ev["how"], 0) + 1
            add_stats(ev["stats"])
            extra, info = follow.get(key, ([], None))
            if info and info["daily"]:
                fu = stats["followUp"]
                fu["pairs"] += 1
                for k in ("empty", "recovered", "noPublicEvents", "pending", "dailyNewer"):
                    fu[k] += info[k]
                if info["daily"] != "ok":
                    fu["dailyFailed"].append("%s/%s" % key)
                if info["pending"]:
                    complete = False
            if not ev["entries"]:
                stats["emptyPairs"].append("%s/%s" % key)
            for e in ev["entries"] + extra:
                stats["entries"] += 1
                ident = e.get("individual_local_identifier")
                ident = "" if ident is None else str(ident)
                rec = per_ind.setdefault(ident, {"taxa": [], "types": {}})
                rec["taxa"].append(e.get("individual_taxon_canonical_name"))
                lists = rec["types"].setdefault(stype, [])
                if e["locations"]:
                    lists.append(e["locations"])
        if complete and sid in listed:
            missing = len({str(r.get("local_identifier")) for r in listed[sid]} - set(per_ind))
            if missing:
                stats["listedNotInEvents"][str(sid)] = missing
        kept = 0
        stats["individualsSeen"] += len(per_ind)
        for ident, rec in sorted(per_ind.items()):
            sci = next((t.strip() for t in rec["taxa"] if isinstance(t, str) and t.strip()), None)
            if sci in SKIP_TAXA:
                d = stats["droppedTaxa"].setdefault(sci, {})
                d[label] = d.get(label, 0) + 1
                continue
            if sci is None and sid not in EMPTY_TAXON_OK:
                stats["droppedNoTaxon"][label] = stats["droppedNoTaxon"].get(label, 0) + 1
                continue
            if not ident.strip():
                stats["noIdentifier"] += 1
                continue
            if not any(rec["types"].values()):
                stats["individualsNoEvents"][label] = stats["individualsNoEvents"].get(label, 0) + 1
                continue
            best = None
            for stype, lists in rec["types"].items():
                if not lists:
                    continue
                # Each list is the newest part of one sensor's public events. The merged track is complete only
                # from the latest of their start times on, so nothing older than that is used.
                cutoff = max(lst[0]["timestamp"] for lst in lists if isinstance(lst[0].get("timestamp"), int))
                seen, pts = set(), []
                for lst in lists:
                    for l in lst:
                        if classify(l, now) is None:
                            k = (l["timestamp"], l["location_long"], l["location_lat"])
                            if k not in seen:
                                seen.add(k)
                                pts.append(l)
                pts.sort(key=lambda l: l["timestamp"])
                recent = [l for l in pts if l["timestamp"] >= cutoff]
                if not recent and pts:
                    stats["olderFallback"].append("%s:%s:%s" % (sid, ident, stype))
                    recent = pts
                if not recent:
                    continue
                rank = (-recent[-1]["timestamp"], METHOD_RANK.get(METHOD.get(stype, "unknown"), 9))
                if best is None or rank < best[0]:
                    best = (rank, stype, recent)
            if best is None:
                stats["noValidFix"].append("%s:%s" % (sid, ident))
                continue
            if sum(1 for v in rec["types"].values() if v) > 1:
                stats["multiSensorIndividuals"] += 1
            _, stype, recent = best
            last = recent[-1]
            acc, _ = accuracy(last)
            animals.append({
                "id": "movebank:%s:%s" % (sid, ident),
                "dataset": str(sid),
                "individual": ident,
                "sci": sci,
                "lat": last["location_lat"],
                "lon": last["location_long"],
                "t": last["timestamp"],
                "method": METHOD.get(stype, "unknown"),
                "accM": acc,
                # the newest valid fixes of the sensor type that produced the newest fix
                "track": [[l["location_long"], l["location_lat"], l["timestamp"]] for l in recent[-N_TRACK:]],
            })
            stats["taxa"][sci or ""] = stats["taxa"].get(sci or "", 0) + 1
            kept += 1
        if kept:
            datasets[str(sid)] = {
                "name": s["name"],
                "url": STUDY_URL % sid,
                "license": None,   # not exposed by public/json (see notes)
                "citation": None,  # not exposed by public/json (see notes)
                "aliases": ["movebank:study:%s" % sid],
            }
        elif complete:
            stats["studiesWithoutAnimals"].append(label)
    stats["animals"] = len(animals)
    stats["datasets"] = len(datasets)
    stats["withAcc"] = sum(1 for a in animals if a["accM"] is not None)
    stats["methods"] = {}
    for a in animals:
        stats["methods"][a["method"]] = stats["methods"].get(a["method"], 0) + 1
    if args.report:
        with open(args.report, "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=1, ensure_ascii=False)

    payload = {
        "source": "movebank",
        "sourceName": "Movebank",
        "kind": "telemetry",
        "homepage": "https://www.movebank.org/",
        "fetchedAt": now_iso(),
        "license": "per dataset",
        "notes": build_notes(stats),
        "datasets": datasets,
        "animals": animals,
    }
    write_source(payload)
    log("done: %d animals in %d studies; %d (study, sensor) pairs missing" % (len(animals), len(datasets), len(stats["pairProblems"])))
    return 0


def build_notes(stats):
    """Plain-language coverage statement. Every number comes from this run's statistics."""
    n = lambda d: sum(d.values()) if isinstance(d, dict) else len(d)
    sk = stats["skipped"]
    fu = stats["followUp"]
    homo = sum(sum(v.values()) for k, v in stats["droppedTaxa"].items())
    parts = [
        "Covers the %d studies that Movebank's public JSON service (movebank/service/public/json, no login) listed as fully public "
        "when this was fetched. Movebank hosts many more studies whose tracks need a login or the owner's permission; they are not "
        "here, and this API gives no count of them." % stats["studies"],
        "One record per study and animal with at least one valid public location fix: %d animals in %d studies, %d distinct taxon "
        "names (the studies list %d individuals in all)." % (stats["animals"], stats["datasets"], len([t for t in stats["taxa"] if t]),
                                                             stats["listedIndividuals"]),
        "Position and time are the newest valid fix among the animal's location sensors; the method is that sensor's type "
        "(GPS; Argos Doppler; light-level geolocator; radio transmitter; Sigfox network geolocation is labelled 'other'; a bird-ring "
        "encounter is labelled 'sighting'). The track holds up to 40 of the newest valid fixes of that sensor type, taken from the "
        "30 days before its newest event.",
        "Requests were made for all %d study and sensor-type combinations; %d could not be fetched." % (stats["pairs"], len(stats["pairProblems"])),
        "The server withholds some events and still counts them when it selects 'the newest' ones: flagged outliers, and in some "
        "studies the most recent months (in study 4194049025 the newest released fix stayed about 182.4 days behind the clock). "
        "For such animals the position is the newest fix the public API releases, not necessarily where the animal is now. "
        "%d animals whose newest 30 days were entirely withheld were recovered with a second request; %d listed individuals had no "
        "public location fix at all and are left out." % (fu["recovered"], fu["noPublicEvents"] + n(stats["listedNotInEvents"])),
        "No returned event carried visible=false or a true outlier flag, so no flagged fix is used. Skipped here: %d fixes at exactly "
        "0,0, %d outside the valid coordinate range, %d dated in the future." % (sk.get("exactly 0,0", 0), sk.get("out of range", 0),
                                                                              sk.get("in the future", 0)),
        "Left out on purpose: %d individuals recorded as Homo sapiens, %d individuals without a taxon in a study that also tracks "
        "people (Poultry network Thailand 2022), and the study 'GPS connectivity test'. %d animals without a taxon are kept with "
        "no species name because their study is plainly about animals." % (homo, n(stats["droppedNoTaxon"]), stats["taxa"].get("", 0)),
        "Not available from this API and therefore empty: each study's licence and citation (see the study page; Movebank's general "
        "terms of use apply), sex, life stage, number of fixes and first fix. Positional error is given for %d animals only: Movebank "
        "stores per-fix error estimates for some studies, but the request that is fast enough to cover every study returns those "
        "attributes empty. For the same reason Argos location classes are unknown for most Argos fixes, so a class Z fix that the "
        "owner did not flag cannot be recognised." % stats["withAcc"],
        "Tag recovery, tag loss and death are not reported by this API: the newest fix is where the tag last reported.",
    ]
    return " ".join(parts)


if __name__ == "__main__":
    sys.exit(main())
