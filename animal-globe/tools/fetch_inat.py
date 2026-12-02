#!/usr/bin/env python3
"""Fetch a recent snapshot of iNaturalist animal observations -> data/src/inat.json

    python3 tools/fetch_inat.py                      # 1,500 newest per animal iconic taxon (about 85 requests, 4 minutes)
    python3 tools/fetch_inat.py --max-age-h 0        # ignore the cache: fetch everything again now
    python3 tools/fetch_inat.py --per-taxon 200 --taxa Amphibia --dry-run   # small test, nothing written

iNaturalist records are sightings made by people, not tagged animals (kind "sighting"): one
record per observation. Only https://api.inaturalist.org/v1 is used for the data, without
authentication, strictly sequentially and with at least 1.1 s between request starts
(iNaturalist asks for about one request per second), per_page 200 (the maximum) and never
past the 10,000-result window. Responses are cached under .cache/inat/, so a run that was
interrupted can be repeated without re-sending finished requests (--max-age-h sets how old
a cached page may be).

What the API does (each point was confirmed against live responses on 2026-12-01):
  /observations/iconic_taxa_counts?<filters>
        -> results: [{count, taxon: {id, name, rank, ancestor_ids}}], one per iconic taxon.
           13 came back; 9 have taxon 1 (Animalia, rank kingdom) in ancestor_ids: Mammalia, Aves,
           Reptilia, Amphibia, Actinopterygii, Mollusca, Insecta, Arachnida and Animalia itself
           (the others are Plantae, Fungi, Chromista, Protozoa). The list is read from the API
           on every run, not hard-coded.
  /observations?iconic_taxa=<Name>
        filters on taxon.iconic_taxon_name. An unknown name gives total_results 0, not an error.
        iconic_taxa=Animalia returns only observations whose iconic taxon is Animalia itself,
        i.e. animals outside the other eight groups.
  quality_grade=research, captive=false
        (research grade already excludes captive: adding captive=false did not change the count)
  geoprivacy=open, taxon_geoprivacy=open
        each narrows the count; every record then has obscured=false, geoprivacy null and
        taxon_geoprivacy null or "open", and positional_accuracy == public_positional_accuracy.
  license=cc0,cc-by,cc-by-nc
        comma separated values are OR-ed (the three single-licence counts add up to the combined
        count); the record's own licence is license_code. No version number is given.
  order_by=observed_on&order=desc
        newest local calendar day first (observed_on), inside a day newest time_observed_at
        first; records without a time come last in their day.
  locale=en
        taxon.preferred_common_name is then the English name (same as sending no locale);
        absent when iNaturalist has no English name.
  Record fields used: id, uri, quality_grade, captive, spam, obscured, mappable, geoprivacy,
        taxon_geoprivacy, license_code, geojson.coordinates [lon, lat] (numbers; equal to the
        "lat,lon" string in location), positional_accuracy (integer metres or null),
        time_observed_at (ISO 8601 with offset, or null), observed_on (YYYY-MM-DD), created_at,
        outlinks, user.login, taxon.{id, name, rank, preferred_common_name, iconic_taxon_name,
        ancestor_ids}.

Records are skipped (and counted, see "stats" in the output and the notes) when they are
obscured, have no coordinates, are dated in the future, carry an observation time later than
the moment the record was created on iNaturalist (impossible, so the clock or time zone of
that record is wrong; seen on about 1 % of the newest records, median error 50 minutes), or are
flagged mappable=false by iNaturalist. On 2026-12-01 every mappable=false record in the pages
read (58) had a positional_accuracy of 31,425 m or more, and no kept record had more than
29,161 m; the run reports the range it met.

"In the future" is judged against the moment each page was retrieved (the cache file's time),
and fetchedAt is the retrieval time of the last page, so a re-run from the cache gives the same
file as the run that filled it.

One extra check uses api.gbif.org (three or four requests): iNaturalist exports these same
observations to GBIF. Older observations carry outlinks [{source: "GBIF", url: .../occurrence/<key>}];
the script follows one such link per licence and reads the GBIF dataset key and DOI from GBIF's
answer, so that the dataset aliases are confirmed live and not written from memory.
"""
import argparse
import pathlib
import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from common import Http, HttpError, now_iso, write_source  # noqa: E402

API = "https://api.inaturalist.org/v1"
GBIF = "https://api.gbif.org/v1"
SITE = "https://www.inaturalist.org"
ANIMALIA_ID = 1                 # checked against the API's own answer in iconic_animal_taxa()
PER_PAGE = 200                  # the API's maximum
WINDOW = 10000                  # the API serves at most page * per_page <= 10,000
# licence code as the API gives it -> (label for "license", label inside the dataset name)
LICENCES = {"cc0": ("CC0", "CC0"), "cc-by": ("CC-BY", "CC BY"), "cc-by-nc": ("CC-BY-NC", "CC BY-NC")}
FILTERS = {
    "quality_grade": "research",
    "geoprivacy": "open",
    "taxon_geoprivacy": "open",
    "captive": "false",
    "license": ",".join(LICENCES),
}
# Order the lead asked for; anything else the API lists as an animal iconic taxon is appended.
PREFERRED_ORDER = ["Mammalia", "Aves", "Reptilia", "Amphibia", "Actinopterygii", "Mollusca", "Insecta", "Arachnida", "Animalia"]
UTC_PLUS_14 = timezone(timedelta(hours=14))   # the furthest-ahead clock on Earth

SKIP_TEXT = {   # each phrase follows a count: "14 with an observation time ..."
    "observed_after_created": "with an observation time later than the moment the record itself was created on iNaturalist (impossible, so that record's clock or time zone is wrong)",
    "not_mappable": "flagged by iNaturalist as not mappable (mappable=false)",
    "future": "dated in the future",
    "date_only_before_noon": "with only a calendar day whose 12:00 UTC had not been reached at fetch time (the 12:00 UTC convention would have put them in the future)",
    "obscured": "with obscured or private coordinates",
    "no_coordinates": "without coordinates (or at exactly 0,0)",
    "no_date": "without a usable observation date",
    "not_animal": "outside kingdom Animalia or without a taxon",
    "filter_mismatch": "not matching the requested filters (not research grade, captive, another licence, or flagged as spam)",
    "duplicate": "returned a second time because the list moved between two page requests (each is kept once)",
}


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_dt(s):
    """ISO 8601 with offset -> aware datetime, or None."""
    if not isinstance(s, str) or not s:
        return None
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return d if d.tzinfo is not None else None


def to_ms(d):
    return int((d - datetime(1970, 1, 1, tzinfo=timezone.utc)) / timedelta(milliseconds=1))


def iconic_animal_taxa(h, max_age_h):
    """Ask the API which iconic taxa exist under the filters. Returns ({name: matching count}, [non-animal names])."""
    r = h.get(API + "/observations/iconic_taxa_counts", FILTERS, max_age_h=max_age_h)
    animals, others = {}, []
    root_ok = False
    for row in r.get("results", []):
        t = row.get("taxon") or {}
        if t.get("id") == ANIMALIA_ID:
            root_ok = t.get("name") == "Animalia" and t.get("rank") == "kingdom"
        if ANIMALIA_ID in (t.get("ancestor_ids") or []):
            animals[t["name"]] = row.get("count")
        elif t.get("name"):
            others.append(t["name"])
    if not root_ok:
        raise SystemExit("the API no longer reports taxon 1 as kingdom Animalia; refusing to guess which iconic taxa are animals")
    return animals, sorted(others)


def animal_count(h, params, max_age_h):
    """How many observations of animal iconic taxa match `params`, as the API counts them."""
    r = h.get(API + "/observations/iconic_taxa_counts", params, max_age_h=max_age_h)
    return sum(row.get("count") or 0 for row in r.get("results", [])
               if ANIMALIA_ID in ((row.get("taxon") or {}).get("ancestor_ids") or []))


def convert(o, seen, now):
    """One API observation -> (animal, None) or (None, skip reason). Values are copied, never altered."""
    oid = o.get("id")
    if not isinstance(oid, int):
        return None, "filter_mismatch"
    if oid in seen:
        return None, "duplicate"
    lic = o.get("license_code")
    if o.get("quality_grade") != "research" or o.get("captive") is not False or lic not in LICENCES or o.get("spam"):
        return None, "filter_mismatch"
    tx = o.get("taxon") or {}
    if not tx.get("name") or ANIMALIA_ID not in (tx.get("ancestor_ids") or []):
        return None, "not_animal"
    if o.get("obscured") is not False or o.get("geoprivacy") not in (None, "open") or o.get("taxon_geoprivacy") not in (None, "open"):
        return None, "obscured"
    co = (o.get("geojson") or {}).get("coordinates")
    lon = lat = None
    if isinstance(co, list) and len(co) == 2:
        try:
            lon, lat = float(co[0]), float(co[1])
        except (TypeError, ValueError):
            lon = lat = None
    if lat is None and isinstance(o.get("location"), str) and "," in o["location"]:
        try:
            a, b = o["location"].split(",")
            lat, lon = float(a), float(b)
        except ValueError:
            lon = lat = None
    if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180) or (abs(lat) < 1e-9 and abs(lon) < 1e-9):
        return None, "no_coordinates"
    if o.get("mappable") is False:
        return None, "not_mappable"
    created = parse_dt(o.get("created_at"))
    seen_at = parse_dt(o.get("time_observed_at"))
    if seen_at is not None:
        t, precision = to_ms(seen_at), "datetime"
        if t > now:
            return None, "future"
        if created is not None and seen_at > created:
            return None, "observed_after_created"
    else:
        try:
            day = date.fromisoformat(o.get("observed_on") or "")
        except ValueError:
            return None, "no_date"
        # Only the day is known. Contract convention: 12:00 UTC of that day, tPrecision "date".
        t, precision = to_ms(datetime(day.year, day.month, day.day, 12, tzinfo=timezone.utc)), "date"
        if day > datetime.fromtimestamp(now / 1000, UTC_PLUS_14).date():
            return None, "future"       # not yet that day anywhere on Earth
        if created is not None and day > created.astimezone(UTC_PLUS_14).date():
            return None, "observed_after_created"
        if t > now:
            return None, "date_only_before_noon"
    acc = o.get("positional_accuracy")
    acc_zero = acc == 0
    if isinstance(acc, bool) or not isinstance(acc, (int, float)) or acc <= 0:
        acc = None      # absent (or 0, which is not an uncertainty): unknown
    a = {
        "id": f"inat:{lic}:{oid}",
        "dataset": lic,
        "individual": str(oid),
        "sci": tx["name"],
        "lat": lat,
        "lon": lon,
        "t": t,
        "tPrecision": precision,
        "method": "sighting",
        "accM": acc,
        "url": f"{SITE}/observations/{oid}",
    }
    if tx.get("preferred_common_name"):
        a["common"] = tx["preferred_common_name"]
    if tx.get("rank"):
        a["taxonRank"] = tx["rank"]
    login = (o.get("user") or {}).get("login")
    if login:
        a["observer"] = login       # needed to attribute CC BY / CC BY-NC records
    extra = {
        "acc_zero": acc_zero,
        "iconic": tx.get("iconic_taxon_name"),
        "gbif_outlink": any((l or {}).get("source") == "GBIF" for l in o.get("outlinks") or []),
        "uri_differs": bool(o.get("uri")) and o["uri"] != a["url"],
    }
    return a, extra


def fetch_taxon(h, name, want, max_pages, max_age_h, seen):
    """Newest observations of one iconic taxon, in the API's order, until `want` are kept."""
    kept, skipped, flags = [], Counter(), Counter()
    st = {"matching": None, "pages": 0, "examined": 0, "error": None, "exhausted": False, "totalsSeen": [], "fetchTimes": [],
          "notMappableAccM": []}
    page = 1
    while len(kept) < want and page <= max_pages and page * PER_PAGE <= WINDOW:
        params = dict(FILTERS, iconic_taxa=name, order_by="observed_on", order="desc", locale="en", per_page=PER_PAGE, page=page)
        try:
            r = h.get(API + "/observations", params, max_age_h=max_age_h)
        except HttpError as e:
            st["error"] = f"page {page}: HTTP {e.status}"
            break
        fetched = h._path(h.url(API + "/observations", params)).stat().st_mtime    # when this page really was retrieved
        st["fetchTimes"].append(fetched)
        results = r.get("results") or []
        st["pages"] += 1
        st["totalsSeen"].append(r.get("total_results"))
        if st["matching"] is None:
            st["matching"] = r.get("total_results")
        now = int(fetched * 1000)       # "in the future" is judged against the retrieval time, also on a cached re-run
        for o in results:
            if len(kept) >= want:
                break
            st["examined"] += 1
            a, info = convert(o, seen, now)
            if a is None:
                skipped[info] += 1
                if info == "not_mappable":
                    st["notMappableAccM"].append(o.get("positional_accuracy"))
                continue
            seen.add(o["id"])
            kept.append(a)
            flags["acc_zero"] += info["acc_zero"]
            flags["gbif_outlink"] += info["gbif_outlink"]
            flags["uri_differs"] += info["uri_differs"]
            flags["iconic_mismatch"] += info["iconic"] != name
        if len(results) < PER_PAGE:
            st["exhausted"] = True
            break
        page += 1
    st["kept"] = len(kept)
    st["observedFrom"] = iso(min(a["t"] for a in kept)) if kept else None
    st["observedTo"] = iso(max(a["t"] for a in kept)) if kept else None
    st["skipped"] = dict(skipped)
    st["flags"] = dict(flags)
    st["capReached"] = len(kept) < want and not st["exhausted"] and st["error"] is None
    return kept, st


def gbif_aliases(h, max_age_h):
    """Follow one GBIF outlink per licence from an older observation and read the dataset from GBIF.

    Returns ({licence: [aliases]}, description of what was confirmed or why not).
    """
    out, proof, dataset = {}, [], {}
    old = (datetime.now(timezone.utc) - timedelta(days=3 * 365)).strftime("%Y-%m-%d")
    for lic in LICENCES:
        try:
            params = dict(FILTERS, license=lic, iconic_taxa="Mammalia", d2=old, order_by="observed_on", order="desc", per_page=30, page=1)
            r = h.get(API + "/observations", params, max_age_h=max_age_h)
            for o in r.get("results") or []:
                link = next((l for l in o.get("outlinks") or [] if (l or {}).get("source") == "GBIF" and "/occurrence/" in (l.get("url") or "")), None)
                if not link or o.get("license_code") != lic:
                    continue
                key = link["url"].rstrip("/").rsplit("/", 1)[-1]
                if not key.isdigit():
                    continue
                occ = h.get(f"{GBIF}/occurrence/{key}", max_age_h=max_age_h)
                dk = occ.get("datasetKey")
                if not dk or occ.get("occurrenceID") != f"{SITE}/observations/{o['id']}":
                    continue    # GBIF's record does not name this observation: no proof
                if dk not in dataset:
                    dataset[dk] = h.get(f"{GBIF}/dataset/{dk}", max_age_h=max_age_h)
                al = ["gbif:dataset:" + dk]
                if dataset[dk].get("doi"):
                    al.append("doi:" + dataset[dk]["doi"].lower())
                out[lic] = al
                proof.append(f"{lic}: observation {o['id']} -> GBIF occurrence {key} -> dataset {dk} \"{dataset[dk].get('title')}\"")
                break
        except HttpError as e:
            proof.append(f"{lic}: check failed (HTTP {e.status})")
    return out, proof, dataset


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--per-taxon", type=int, default=1500, help="observations to keep per iconic taxon (default 1500)")
    ap.add_argument("--max-pages", type=int, default=15, help="pages of 200 to read per taxon at most (default 15; the API allows 50)")
    ap.add_argument("--max-age-h", type=float, default=3.0, help="reuse cached pages younger than this many hours (default 3)")
    ap.add_argument("--taxa", default="", help="comma separated iconic taxa to fetch (default: every animal one the API lists)")
    ap.add_argument("--no-gbif-check", action="store_true", help="skip the api.gbif.org alias confirmation")
    ap.add_argument("--dry-run", action="store_true", help="fetch and report, write nothing")
    args = ap.parse_args()

    h = Http("inat", min_interval=1.1)      # one request at a time, ~1 per second, as iNaturalist asks
    t0 = time.time()
    listed, non_animal = iconic_animal_taxa(h, args.max_age_h)
    names = [n for n in PREFERRED_ORDER if n in listed] + sorted(n for n in listed if n not in PREFERRED_ORDER)
    if args.taxa:
        asked = [x.strip() for x in args.taxa.split(",") if x.strip()]
        unknown = [x for x in asked if x not in listed]
        if unknown:
            raise SystemExit(f"not an animal iconic taxon according to the API: {unknown}; it lists {sorted(listed)}")
        names = asked
    print(f"animal iconic taxa from the API: {names}; not animals, left out: {non_animal}", flush=True)

    animals, stats, seen = [], {}, set()
    for name in names:
        kept, st = fetch_taxon(h, name, args.per_taxon, args.max_pages, args.max_age_h, seen)
        animals += kept
        stats[name] = st
        ts = [a["t"] for a in kept]
        print(f"{name}: kept {len(kept)} of {st['examined']} examined on {st['pages']} pages; {st['matching']:,} match the filters; "
              f"skipped {st['skipped']}; {iso(min(ts)) if ts else '-'} .. {iso(max(ts)) if ts else '-'}"
              + (f"; ERROR {st['error']}" if st["error"] else ""), flush=True)

    # Whole-database context, so the notes can say how much the filters and the cut leave out.
    funnel = {}
    try:
        funnel["researchGradeAnimals"] = animal_count(h, {"quality_grade": "research"}, args.max_age_h)
        funnel["withOpenCoordinates"] = animal_count(h, {"quality_grade": "research", "geoprivacy": "open", "taxon_geoprivacy": "open"}, args.max_age_h)
    except HttpError as e:
        print("context counts failed:", e, flush=True)
        funnel = {}
    print("context counts:", funnel, flush=True)

    if args.no_gbif_check:
        aliases, proof, gbif_ds = {}, ["not run"], {}
    else:
        aliases, proof, gbif_ds = gbif_aliases(h, args.max_age_h)
    for line in proof:
        print("GBIF link check:", line, flush=True)

    # ---- assemble -------------------------------------------------------------------------
    per_lic = Counter(a["dataset"] for a in animals)
    datasets = {}
    for lic, (label, pretty) in LICENCES.items():
        if not per_lic[lic]:
            continue
        datasets[lic] = {
            "name": f"iNaturalist research-grade observations ({pretty})",
            "url": SITE,
            "license": label,
            "citation": None,       # the API gives no dataset citation; each record names its observer instead
        }
        if aliases.get(lic):
            datasets[lic]["aliases"] = aliases[lic]

    total_matching = sum(st["matching"] or 0 for st in stats.values())
    skipped = Counter()
    flags = Counter()
    for st in stats.values():
        skipped.update(st["skipped"])
        flags.update(st["flags"])
    examined = sum(st["examined"] for st in stats.values())
    n = len(animals)
    n_date = sum(1 for a in animals if a["tPrecision"] == "date")
    n_noacc = sum(1 for a in animals if a["accM"] is None)
    n_nocommon = sum(1 for a in animals if "common" not in a)
    n_noobserver = sum(1 for a in animals if "observer" not in a)
    ts = [a["t"] for a in animals]
    fetch_times = [t for st in stats.values() for t in st["fetchTimes"]]
    short = {k: st["kept"] for k, st in stats.items() if st["kept"] < args.per_taxon}

    notes = []
    notes.append(
        "iNaturalist records are sightings reported by people, not tagged animals; each record is one observation. "
        "This is a snapshot of the newest observations, not full coverage.")
    notes.append(
        f"For each of the {len(names)} animal groups that the iNaturalist API lists as iconic taxa ({', '.join(names)}"
        + ("; 'Animalia' is the API's group for animals outside the other groups" if "Animalia" in names and len(names) > 1 and not flags["iconic_mismatch"] else "")
        + ") the fetcher kept up to "
        f"{args.per_taxon:,} of the most recently observed records (the API's order_by=observed_on: newest local calendar day first, "
        "then newest time) that are research grade, not captive, have open geoprivacy and open taxon geoprivacy "
        "(so the coordinates are the observer's true ones, not obscured) and carry an observation licence of CC0, CC BY or CC BY-NC.")
    if n:
        notes.append(
            f"Kept: {n:,} observations of {total_matching:,} that matched those filters at fetch time "
            f"({100.0 * n / total_matching:.4f}%), observed between {iso(min(ts))} and {iso(max(ts))}. "
            "Everything older than that per-group cut, every observation with another licence or none, with obscured or private "
            "coordinates, of casual or needs-ID quality, and every captive or cultivated record is left out.")
        if len(funnel) == 2 and not args.taxa:
            notes.append(
                f"For scale: in the same run the API counted {funnel['researchGradeAnimals']:,} research-grade animal observations in all, "
                f"{funnel['withOpenCoordinates']:,} of them with open geoprivacy and open taxon geoprivacy, and {total_matching:,} of those "
                "with one of the three licences.")
        notes.append(
            "Because each group is cut at the same number of records, the groups reach back different lengths of time; oldest kept observation per group: "
            + ", ".join(f"{k} {st['observedFrom']}" for k, st in stats.items() if st["observedFrom"]) + ".")
    if short:
        notes.append("Groups with fewer than the target: " + ", ".join(
            f"{k} {v:,}" + (f" (fetch failed at {stats[k]['error']})" if stats[k]["error"] else
                            " (page limit of %d reached)" % args.max_pages if stats[k]["capReached"] else " (no more records)")
            for k, v in short.items()) + ".")
    if sum(skipped.values()):
        parts = [f"{c:,} {SKIP_TEXT[k]}" for k, c in skipped.most_common() if c]
        nm = [x for st in stats.values() for x in st["notMappableAccM"]]
        if nm and all(isinstance(x, (int, float)) for x in nm):
            parts = [x + (f" (their stated positional accuracy was {min(nm):,} to {max(nm):,} m)" if x.endswith(SKIP_TEXT["not_mappable"]) else "") for x in parts]
        notes.append(f"While reading the newest {examined:,} records, {sum(skipped.values()):,} were skipped: " + "; ".join(parts) + ".")
    notes.append(
        "Positions and times are the ones the observers entered and were not checked beyond the skips listed here. "
        "accM is iNaturalist's positional_accuracy in metres and is null for "
        f"{n_noacc:,} records where none was given" + (f" ({flags['acc_zero']:,} of them reported 0)" if flags["acc_zero"] else "") + ". "
        f"t is time_observed_at; {n_date:,} records give only a calendar day (observed_on), so their t is 12:00 UTC of that day "
        "and tPrecision is 'date'.")
    notes.append(
        f"Scientific name and rank are the observation's taxon as iNaturalist reports it; common names are iNaturalist's English names (locale=en) and "
        f"{n_nocommon:,} records have none. The API gives licence codes without a version number. "
        "Each record carries the observer's iNaturalist login ('observer') for attribution"
        + (f"; {n_noobserver:,} have none" if n_noobserver else "") + ".")
    if aliases and gbif_ds:
        d = next(iter(gbif_ds.values()))
        notes.append(
            f"iNaturalist exports observations with these licences to GBIF (dataset '{d.get('title')}', {d.get('key')}"
            + (f", doi:{d['doi'].lower()}" if d.get("doi") else "") + "), so the same sightings can also be counted in GBIF-based layers; "
            f"{flags['gbif_outlink']:,} of the records here already carried a GBIF link at fetch time.")
    if fetch_times:
        notes.append(f"API pages were retrieved between {iso(min(fetch_times) * 1000)} and {iso(max(fetch_times) * 1000)}.")

    payload = {
        "source": "inat",
        "sourceName": "iNaturalist",
        "kind": "sighting",
        "homepage": SITE,
        "fetchedAt": iso(max(fetch_times) * 1000) if fetch_times else now_iso(),   # when the last page really was retrieved
        "license": "per observation: CC0, CC-BY or CC-BY-NC (one dataset per licence)",
        "notes": " ".join(notes),
        "datasets": datasets,
        "animals": animals,
        # Not part of the contract (the validator and build.py ignore it): the run's own bookkeeping.
        "stats": {
            "filters": dict(FILTERS, order_by="observed_on", order="desc", locale="en", per_page=PER_PAGE),
            "perTaxonTarget": args.per_taxon,
            "maxPages": args.max_pages,
            "matchingTotal": total_matching,
            "context": funnel,
            "examined": examined,
            "kept": n,
            "skipped": dict(skipped),
            "flags": dict(flags),
            "dateOnly": n_date,
            "noAccuracy": n_noacc,
            "noCommonName": n_nocommon,
            "perLicence": dict(per_lic),
            "nonAnimalIconicTaxaLeftOut": non_animal,
            "gbifLinkCheck": proof,
            "taxa": {k: {kk: vv for kk, vv in st.items() if kk != "fetchTimes"} for k, st in stats.items()},
        },
    }
    print(f"requests sent: {h.requests}, served from cache: {h.cache_hits}, {time.time() - t0:.0f} s", flush=True)
    print("NOTES:", payload["notes"], flush=True)
    if args.dry_run:
        from validate_source import validate
        errors, warnings, vstats = validate(payload)
        print("dry run:", len(errors), "errors", errors[:10], warnings[:10], vstats)
        return
    write_source(payload)


if __name__ == "__main__":
    main()
