"""Find one free-licensed example photo per taxon on the globe -> data/photos.json

    python3 tools/fetch_taxon_photos.py                 # after build.py (reads data/index.json)
    python3 tools/fetch_taxon_photos.py --limit 20      # small test, prints, writes nothing

Source: the iNaturalist API (https://api.inaturalist.org/v1), read without credentials, about one
request per second, cached under .cache/inat-photos/.

  1. GET /v1/taxa?q=<name>&is_active=true&per_page=30 for the taxon's accepted name (then each
     other name it was published under, in `aka`). A result is used only when its `name` equals
     the name searched (ignoring case) and its ancestor_ids include 1 (Animalia). Nothing fuzzy.
  2. GET /v1/taxa/<id,id,...> (30 at a time) gives each matched taxon's `taxon_photos`, in the
     order iNaturalist's curators set. The first photo whose license_code is a Creative Commons
     licence (cc0, cc-by, cc-by-sa, cc-by-nd, cc-by-nc, cc-by-nc-sa, cc-by-nc-nd) is used.
     Photos marked all rights reserved (license_code null) are never used.

The photo is a generic picture of the taxon, NOT of the tagged animal. For a taxon above species
(a genus or family) it shows one member of that group. The page says both.

Output data/photos.json:
  {"fetchedAt", "hosts": [url prefix, ...], "photos": {<taxon index in index.json>:
     [host index, photo id, file extension, licence code, attribution name, iNaturalist taxon id]}}
The page builds <host><photo id>/medium.<ext> and links the credit to the photo's iNaturalist page.
"""
import argparse
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from common import Http, now_iso  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parent.parent
API = "https://api.inaturalist.org/v1"
CC = ("cc0", "cc-by", "cc-by-sa", "cc-by-nd", "cc-by-nc", "cc-by-nc-sa", "cc-by-nc-nd")


def split_url(u):
    """'https://host/photos/123/medium.jpg' -> ('https://host/photos/', 123, 'jpg'), or None."""
    head, sep, tail = u.rpartition("/photos/")
    if not sep:
        return None
    pid, _, fname = tail.partition("/")
    stem, _, ext = fname.rpartition(".")
    if not pid.isdigit() or stem != "medium" or not ext:
        return None
    return head + "/photos/", int(pid), ext


def find_taxon(http, name):
    r = http.get(f"{API}/taxa", {"q": name, "is_active": "true", "per_page": 30})
    for t in r.get("results", []):
        if t.get("name", "").casefold() == name.casefold() and 1 in (t.get("ancestor_ids") or []):
            return t["id"]
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="only the first N taxa; print, do not write")
    ap.add_argument("--max-age-h", type=float, default=24 * 30)
    args = ap.parse_args()
    http = Http("inat-photos", min_interval=1.0)
    taxa = json.load(open(ROOT / "data/index.json"))["taxa"]
    todo = list(enumerate(taxa))[: args.limit or None]
    inat_id, unmatched = {}, 0
    for n, (i, t) in enumerate(todo):
        names = [x for x in [t.get("sci")] + list(t.get("aka") or []) if x]
        names = list(dict.fromkeys(names))
        for name in names:
            if len(name.split()) > 3:          # not a plain scientific name
                continue
            tid = find_taxon(http, name)
            if tid:
                inat_id[i] = tid
                break
        else:
            unmatched += 1
        if n % 200 == 0:
            print(f"{n}/{len(todo)} matched {len(inat_id)}", flush=True)
    ids = sorted(set(inat_id.values()))
    photo_of = {}
    for k in range(0, len(ids), 30):
        chunk = ids[k:k + 30]
        r = http.get(f"{API}/taxa/" + ",".join(map(str, chunk)), {})
        for t in r.get("results", []):
            for tp in t.get("taxon_photos") or []:
                p = tp.get("photo") or {}
                if p.get("license_code") in CC and p.get("medium_url"):
                    parts = split_url(p["medium_url"])
                    if parts:
                        photo_of[t["id"]] = (parts, p["license_code"], p.get("attribution_name") or "")
                        break
    hosts, out = [], {}
    for i, tid in sorted(inat_id.items()):
        if tid not in photo_of:
            continue
        (host, pid, ext), lic, who = photo_of[tid]
        if host not in hosts:
            hosts.append(host)
        out[str(i)] = [hosts.index(host), pid, ext, lic, who, tid]
    print(f"taxa {len(todo)}, matched on iNaturalist {len(inat_id)}, not matched {unmatched}, "
          f"with a free-licensed photo {len(out)}; requests {http.requests}, cache hits {http.cache_hits}")
    if args.limit:
        for i, v in list(out.items())[:10]:
            print(taxa[int(i)]["sci"], hosts[v[0]] + f"{v[1]}/medium.{v[2]}", v[3], v[4])
        return
    (ROOT / "data/photos.json").write_text(json.dumps(
        {"fetchedAt": now_iso(), "hosts": hosts, "photos": out}, separators=(",", ":")), encoding="utf-8")
    print("wrote data/photos.json")


if __name__ == "__main__":
    main()
