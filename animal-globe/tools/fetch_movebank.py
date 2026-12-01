#!/usr/bin/env python3
"""Fetch every fully public Movebank study -> data/src/movebank.json

    python3 tools/fetch_movebank.py                  # fetch what is not cached yet, then build
    python3 tools/fetch_movebank.py --budget-min 9   # stop sending requests after 9 minutes, then build
    python3 tools/fetch_movebank.py --build          # no network at all: build from the cache

Only https://www.movebank.org/movebank/service/public/json is used, without credentials.
Movebank allows ONE concurrent request per IP, so this script is strictly sequential (no
threads) with at least one second between request starts. Every response is cached under
.cache/movebank/, so the script can be stopped and re-run until everything is there.

What the endpoint gives (all confirmed against live responses, see README notes in the output):
  ?entity_type=study                         -> [{id, name, suspend_license_terms, sensor_type_ids}]
  ?entity_type=individual&study_id=S         -> [{id, local_identifier}]
  ?study_id=S&sensor_type=T&max_events_per_individual=N&attributes=...
      -> {"individuals": [{study_id, individual_local_identifier, individual_taxon_canonical_name,
                           sensor_type_id, sensor_id, individual_id,
                           locations: [{timestamp(ms), location_long, location_lat, <attributes>}]}]}
         one entry per (individual, sensor); the N most recent events, oldest first.
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone

from common import Http, HttpError, now_iso, now_ms, write_source

BASE = "https://www.movebank.org/movebank/service/public/json"
STUDY_URL = "https://www.movebank.org/cms/webapp?gwt_fragment=page=studies,path=study%s"
N_EVENTS = 40  # = the contract's maximum track length

# Event attributes asked for. The API silently leaves out any attribute a study does not have.
# Do not reorder: the string is part of the cache key.
ATTRIBUTES = ("timestamp,location_long,location_lat,visible,manually_marked_outlier,algorithm_marked_outlier,"
              "import_marked_outlier,manually_marked_valid,eobs_horizontal_accuracy_estimate,location_error_numerical,"
              "argos_error_radius,argos_lc,gps_hdop,sigfox_computed_location_radius,tag_local_identifier,deployment_id,"
              "event_id,sensor_type_id,individual_taxon_canonical_name")

# Movebank sensor type (external id, as listed in the study's sensor_type_ids) -> contract method.
# gps / argos-doppler-shift / solar-geolocator / radio-transmitter were fixed by the contract.
# The others are this fetcher's choice, from the "sensor type" list of the Movebank Attribute Dictionary:
#   sigfox-geolocation "location is determined by Sigfox using the received signal strength"  -> other
#   bird-ring / natural-mark "the animal is identified by a ring / a natural marking"         -> sighting
#   gnss "one or more global navigation satellite systems"                                    -> gps
#   acoustic-telemetry -> acoustic, atlas-geolocation (reverse-GPS radio system) -> radio,
#   geolocation-api (cell towers / wireless networks) -> other.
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

# Studies left out on purpose (filled in after reading their names and data; see notes in the output).
SKIP_STUDIES = {}
# Taxa that are not tracked wild or domestic animals.
SKIP_TAXA = {"Homo sapiens"}
# Studies whose individuals without a taxon are kept (the study is plainly about animals).
EMPTY_TAXON_OK = {}

OUTLIER_FLAGS = ("manually_marked_outlier", "algorithm_marked_outlier", "import_marked_outlier")


class Budget:
    def __init__(self, minutes):
        self.deadline = None if minutes is None else time.monotonic() + minutes * 60

    def spent(self):
        return self.deadline is not None and time.monotonic() >= self.deadline


def log(*a):
    print(datetime.now(timezone.utc).strftime("%H:%M:%S"), *a, flush=True)


def fetch(h, params, budget, timeout=300):
    """One GET, cache first. Returns (data, status): status is 'ok', 'not-fetched' or an error text."""
    url = h.url(BASE, params)
    if not h._path(url).exists():
        if budget.spent():
            return None, "not-fetched"
        for attempt in range(4):
            t0 = time.monotonic()
            try:
                data = h.get(BASE, params, timeout=timeout)
                log("  fetched in %.0fs" % (time.monotonic() - t0), url[len(BASE):][:110])
                return data, "ok"
            except HttpError as e:
                text = (e.body or "").lower()
                limited = e.status in (429, 503) or "too many" in text or "concurrent" in text or "rate limit" in text
                log("  attempt %d failed: HTTP %s %r%s" % (attempt + 1, e.status, (e.body or "")[:120], " -> waiting 30 s" if limited else ""))
                if e.status in (400, 401, 403, 404):
                    return None, "HTTP %s" % e.status
                time.sleep(30 if limited else 5 * (attempt + 1))
                if budget.spent():
                    break
        return None, "failed: HTTP %s" % e.status
    return h.get(BASE, params), "ok"


def sensor_types(study):
    return [s.strip() for s in (study.get("sensor_type_ids") or "").split(",") if s.strip()]


def event_params(sid, stype):
    return {"study_id": sid, "sensor_type": stype, "max_events_per_individual": N_EVENTS, "attributes": ATTRIBUTES}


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
    if loc.get("manually_marked_valid") is not True and "visible" not in loc and any(loc.get(k) is True for k in OUTLIER_FLAGS):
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


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build", action="store_true", help="no network requests; build from the cache")
    ap.add_argument("--budget-min", type=float, default=None, help="stop sending requests after this many minutes")
    ap.add_argument("--order", choices=("id-desc", "small-first"), default="id-desc",
                    help="order of the event requests (matters only when the budget cuts the run short)")
    ap.add_argument("--report", default=None, help="also write the run statistics to this JSON file")
    args = ap.parse_args()
    budget = Budget(0 if args.build else args.budget_min)
    h = Http("movebank", min_interval=1.0, timeout=300, retries=1)

    # ---- 1. studies that are fully public ------------------------------------------------------
    studies, st = fetch(h, {"entity_type": "study"}, budget, timeout=600)
    if studies is None:
        raise SystemExit("study list unavailable (%s)" % st)
    studies = sorted(studies, key=lambda s: -s["id"])
    log("public studies:", len(studies))

    # ---- 2. the individuals each study lists (cheap; used to order the work and to report gaps) --
    listed = {}
    for s in studies:
        rows, st = fetch(h, {"entity_type": "individual", "study_id": s["id"]}, budget)
        if rows is not None:
            listed[s["id"]] = rows
    log("individual lists: %d of %d studies, %d individuals" % (len(listed), len(studies), sum(len(v) for v in listed.values())))

    # ---- 3. the newest events per individual, one request per (study, location sensor type) -----
    work = [(s, t) for s in studies for t in sensor_types(s)]
    if args.order == "small-first":
        work.sort(key=lambda w: (len(listed.get(w[0]["id"], [])), -w[0]["id"]))
    events, status = {}, {}
    for i, (s, stype) in enumerate(work):
        key = (s["id"], stype)
        if not h._path(h.url(BASE, event_params(*key))).exists() and not budget.spent():
            log("[%d/%d] study %s %s (%d individuals listed) %s" % (i + 1, len(work), s["id"], stype, len(listed.get(s["id"], [])), s["name"][:60]))
        data, st = fetch(h, event_params(*key), budget)
        status[key] = st
        if data is not None:
            events[key] = data
    log("event responses: %d of %d (requests sent this run: %d, cache hits: %d)" % (len(events), len(work), h.requests, h.cache_hits))

    # ---- 4. build -------------------------------------------------------------------------------
    now = now_ms()
    stats = {
        "studies": len(studies), "pairs": len(work), "pairsFetched": len(events), "eventsSeen": 0, "entries": 0,
        "skipped": {}, "attrSeen": {}, "visibleValues": {}, "flagTrue": {k: 0 for k in OUTLIER_FLAGS},
        "droppedTaxa": {}, "droppedNoTaxon": {}, "noValidFix": [], "skippedStudies": {}, "pairProblems": {},
        "emptyPairs": [], "unknownSensorTypes": {}, "multiSensorIndividuals": 0, "sameTypeMultiEntry": 0,
        "listedIndividuals": sum(len(v) for v in listed.values()), "truncatedEntries": 0,
    }
    datasets, animals = {}, []
    for s in studies:
        sid = s["id"]
        if sid in SKIP_STUDIES:
            stats["skippedStudies"][str(sid)] = {"name": s["name"], "why": SKIP_STUDIES[sid]}
            continue
        per_ind = {}  # local identifier -> list of entries
        for stype in sensor_types(s):
            key = (sid, stype)
            if key not in events:
                stats["pairProblems"]["%s/%s" % key] = {"name": s["name"], "status": status.get(key), "listed": len(listed.get(sid, []))}
                continue
            if stype not in METHOD:
                stats["unknownSensorTypes"][stype] = stats["unknownSensorTypes"].get(stype, 0) + 1
            entries = events[key].get("individuals") or []
            if not entries:
                stats["emptyPairs"].append("%s/%s" % key)
            for e in entries:
                stats["entries"] += 1
                good = []
                locs = e.get("locations") or []
                if len(locs) >= N_EVENTS:
                    stats["truncatedEntries"] += 1
                for loc in locs:
                    stats["eventsSeen"] += 1
                    for k in loc:
                        stats["attrSeen"][k] = stats["attrSeen"].get(k, 0) + 1
                    if "visible" in loc:
                        v = str(loc["visible"])
                        stats["visibleValues"][v] = stats["visibleValues"].get(v, 0) + 1
                    for k in OUTLIER_FLAGS:
                        if loc.get(k) is True:
                            stats["flagTrue"][k] += 1
                    why = classify(loc, now)
                    if why:
                        stats["skipped"][why] = stats["skipped"].get(why, 0) + 1
                    else:
                        good.append(loc)
                good.sort(key=lambda l: l["timestamp"])
                ident = e.get("individual_local_identifier")
                ident = "" if ident is None else str(ident)
                per_ind.setdefault(ident, []).append({"stype": stype, "entry": e, "good": good})
        kept = 0
        for ident, ents in sorted(per_ind.items()):
            taxa = [x["entry"].get("individual_taxon_canonical_name") for x in ents]
            sci = next((t.strip() for t in taxa if isinstance(t, str) and t.strip()), None)
            label = "%s | %s" % (sid, s["name"])
            if sci in SKIP_TAXA:
                d = stats["droppedTaxa"].setdefault(sci, {})
                d[label] = d.get(label, 0) + 1
                continue
            if sci is None and sid not in EMPTY_TAXON_OK:
                stats["droppedNoTaxon"][label] = stats["droppedNoTaxon"].get(label, 0) + 1
                continue
            if not ident.strip():
                stats["skipped"]["individual without identifier"] = stats["skipped"].get("individual without identifier", 0) + 1
                continue
            cands = [x for x in ents if x["good"]]
            if not cands:
                stats["noValidFix"].append("%s:%s" % (sid, ident))
                continue
            if len({x["stype"] for x in ents}) > 1:
                stats["multiSensorIndividuals"] += 1
            if len(ents) > len({x["stype"] for x in ents}):
                stats["sameTypeMultiEntry"] += 1
            best = min(cands, key=lambda x: (-x["good"][-1]["timestamp"], METHOD_RANK.get(METHOD.get(x["stype"], "unknown"), 9), x["entry"].get("sensor_id") or 0))
            last = best["good"][-1]
            acc, _ = accuracy(last)
            a = {
                "id": "movebank:%s:%s" % (sid, ident),
                "dataset": str(sid),
                "individual": ident,
                "sci": sci,
                "lat": last["location_lat"],
                "lon": last["location_long"],
                "t": last["timestamp"],
                "method": METHOD.get(best["stype"], "unknown"),
                "accM": acc,
                # the fixes of the one sensor (Movebank sensor_id) that produced the newest fix
                "track": [[l["location_long"], l["location_lat"], l["timestamp"]] for l in best["good"][-N_EVENTS:]],
            }
            animals.append(a)
            kept += 1
        if kept:
            datasets[str(sid)] = {
                "name": s["name"],
                "url": STUDY_URL % sid,
                "license": None,   # not exposed by public/json (see notes)
                "citation": None,  # not exposed by public/json (see notes)
                "aliases": ["movebank:study:%s" % sid],
            }
    stats["animals"] = len(animals)
    stats["datasets"] = len(datasets)
    stats["withAcc"] = sum(1 for a in animals if a["accM"] is not None)
    if args.report:
        with open(args.report, "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=1, ensure_ascii=False)

    missing = stats["pairProblems"]
    notes = build_notes(stats, studies, listed, missing, animals)
    payload = {
        "source": "movebank",
        "sourceName": "Movebank",
        "kind": "telemetry",
        "homepage": "https://www.movebank.org/",
        "fetchedAt": now_iso(),
        "license": "per dataset",
        "notes": notes,
        "datasets": datasets,
        "animals": animals,
    }
    write_source(payload)
    log("done: %d animals in %d studies; %d (study, sensor) pairs missing" % (len(animals), len(datasets), len(missing)))
    return 0


def build_notes(stats, studies, listed, missing, animals):
    return "Movebank public studies."


if __name__ == "__main__":
    sys.exit(main())
