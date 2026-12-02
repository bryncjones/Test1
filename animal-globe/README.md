# Dougie's Animal Watch (from Space)

A globe of animals that carry tracking tags, drawn at the last position each open data platform publishes for them. Click an animal to see its species, exact coordinates, the time of that fix, how the position was obtained, the uncertainty the platform reports (if any), its recent track, and the study and licence it comes from. Sightings reported by people are a separate, labelled layer.

`index.html` plus the `data/` folder is the whole app. It uses three.js from a CDN and has no build step.

## What it shows, and what it does not

- **One dot is one tagged animal** at the newest position its platform will hand over without a login. Many tags stopped reporting years ago, so a dot is where that animal was last recorded, not where it is now. A white rim marks a fix from the last 30 days.
- **A dot is where the tag reported from.** A tag can be shed, recovered or keep transmitting after its animal has died, and an acoustic receiver can mistake noise or another tag for a tag's code. Platforms do not always flag this, so a few dots will be a tag rather than an animal, or a false detection. Records are shown as published.
- **This is a snapshot**, not a live feed. The date is shown in the panel. Re-run the tools below to refresh it.
- **It is far from every tagged animal on Earth.** Most tracking data is not public. Movebank, for example, lists only its fully public studies to anonymous users.
- **Open rings are sightings** from iNaturalist: a recent sample of research-grade observations, not tagged animals.
- **The optional glow layer** shows where GBIF holds any occurrence record of an animal. It follows recording effort as much as animals.

Exact counts, the fetch time of each source, and each source's coverage limits are in the page under **About the data and its limits**, and in `data/index.json`.

## Sources

All are read without credentials.

| Platform | What is taken | How an animal's position is chosen |
|---|---|---|
| [Movebank](https://www.movebank.org) | Every study its public JSON service lists as fully public | Newest valid fix across the animal's location sensors, plus up to 40 recent fixes as a track |
| [IMOS Animal Tracking](https://imos.org.au) (Australia, via the AODN GeoServer) | Acoustic detections and satellite-tag, turtle and seabird layers | Acoustic: the newest detection the layer rates valid (flag 1), else the release. Tags: the newest fix that passes the layer's own quality control. Screened for typing errors, impossible places and impossible speeds |
| [Ocean Tracking Network](https://oceantrack.org) | Every animal its public GeoServer and ERDDAP list | The newest acoustic detection that passes every false-match test, else the tagging or release event |
| [OBIS](https://obis.org) | Datasets that are tracking data by their own metadata and whose records carry an `organismID` | Newest record per organism in each dataset |
| [GBIF](https://www.gbif.org) | Occurrence datasets from telemetry and bio-logging whose records carry an `organismID` | Newest georeferenced record per organism in each dataset |
| [iNaturalist](https://www.inaturalist.org) | The most recently observed research-grade animal observations with open coordinates and a CC0, CC BY or CC BY-NC licence, up to 1,500 per iconic taxon | Each observation as reported |
| GBIF density (glow layer) | GBIF's own density tiles for all georeferenced animal records | One pixel per 0.088-degree cell, brightness on a log scale |

Left out on purpose: records that cannot be tied to one individual (no `organismID`), OBIS-SEAMAP datasets "aggregated per 1-degree cell" (a cell centre and a list of animals, not a fix), fixes the platform flags as outliers, fixes at exactly 0,0 or dated in the future, and people or test tags.

The same study is often published on two platforms. An animal is drawn once when two platforms carry the same study (a shared DOI, Movebank study id, network collection code or title) with the same owner-given animal ID, when the ID, species and position are identical, or when the ID and species match within 500 km. The record from the platform the owner publishes to (Movebank, IMOS, Ocean Tracking Network) is used over a copy on OBIS or GBIF, even when the copy is newer, and the card then says a later record exists. Otherwise the copy with the newest fix is kept. A record that one platform lists in two of its own datasets is also drawn once. Copies that share none of these cannot be recognised and would appear twice.

## How precise a position is

Coordinates are shown exactly as the platform publishes them. How close they are to the animal depends on the method, which each card states:

- **GPS tag**, **Argos**, **light-level geolocator**, **radio tag**: the tag's own fix, with very different accuracy between methods.
- **Acoustic tag**: the position of the underwater receiver that heard the tag, not of the animal. Receivers recognise a tag by its code, and different projects' tags can share a code, so a detection can be a false match. The IMOS and OTN fetchers set aside detections that the source's quality flags, the species' range, a second tag with the same code, a known false-match site or a lone unconfirmed transmission put in doubt, and show the older, certain record instead. Their notes list every rule and count. Some false matches can remain, and some true detections are set aside.
- **Tagging or release site**: the newest public record is the moment the animal was tagged. No later fix is published.
- **Sighting**: where the observer placed it.

When a platform reports an uncertainty for a record, the card shows it. Otherwise it says "Not reported for this record". Nothing is estimated.

## Names

Species names are matched to the GBIF backbone taxonomy (`tools/enrich_taxa.py`). An exact match gives the accepted name, an English common name, a group and the IUCN Red List category GBIF holds. A fuzzy or genus-only match never replaces the platform's name. When the accepted name differs from what the platform wrote, the card shows both. Groups are taxonomic and say nothing about habitat.

## Run it

```sh
python3 -m http.server 8000
# open http://localhost:8000/
```

The page fetches its own `data/` files, so open it through a web server rather than as a file. GitHub Pages works.

## Refresh the data

The tools need Python 3 with the standard library only (`fetch_gbif_density.py` also needs Pillow). Every response is cached under `.cache/`, and each fetcher takes a time budget, so a run can be stopped and resumed.

```sh
python3 tools/fetch_movebank.py            # strictly one request at a time: Movebank allows one per IP
python3 tools/fetch_obis.py --budget-min 55
python3 tools/fetch_gbif.py --budget-min 55   # repeat until its notes say every dataset was reached
python3 tools/fetch_imos.py --budget-min 25
python3 tools/fetch_otn.py
python3 tools/fetch_inat.py
python3 tools/fetch_gbif_density.py
python3 tools/enrich_taxa.py               # names, groups, Red List categories
python3 tools/build.py                     # writes data/index.json, data/animals.*.json, data/tracks/
python3 tools/fetch_taxon_photos.py        # example photo per taxon -> data/photos.json (after build.py; about 90 minutes uncached)
```

Each fetcher writes `data/src/<key>.json` following `tools/SOURCE_SCHEMA.md` and refuses to write a file that breaks that contract (`tools/validate_source.py`). `data/src/` is not committed. Each file's `notes` field says what was covered and what was left out; the page shows it.

## Files

| Path | What it is |
|---|---|
| `index.html` | The page: globe, panel, search, filters |
| `data/index.json` | Sources, taxa, totals |
| `data/animals.<key>.json` | One columnar file per platform |
| `data/tracks/<key>.<n>.json` | Recent tracks, 1,000 animals per file, loaded when an animal is selected |
| `data/gbif-density.png`, `data/gbif-density.json` | The glow layer and its exact description |
| `data/earth.jpg`, `data/borders.json` | Base map |
| `tools/` | Fetchers, the contract, the name resolver and the merge step |

## Credits and licences

- Tracking data belongs to the owners of each study or dataset. The card for each animal names the study, its licence and its citation where the platform gives them. Movebank's public JSON service does not give a study's licence or citation, so those are blank here; see the study's page on Movebank, whose general terms of use apply.
- iNaturalist observations are shown with their observer's name and licence (CC0, CC BY or CC BY-NC).
- Names, common names and Red List categories: GBIF backbone taxonomy and species API.
- Example photos on the cards: one Creative Commons photo per taxon from iNaturalist (`tools/fetch_taxon_photos.py` writes `data/photos.json`), loaded from iNaturalist's servers when a card opens. Each caption credits the photographer and licence. Many are CC BY-NC (no commercial use). The photo shows the species, not the individual animal.
- Earth image: `earth-blue-marble.jpg` from the [three-globe](https://github.com/vasturiano/three-globe) package (MIT). Its name and appearance say NASA Blue Marble; the exact NASA product was not traced.
- Coastlines and borders: Natural Earth 1:50m via the `world-atlas` package. Borders are for orientation only.

Check each provider's current terms before any public or commercial use.

## Known limits

- GBIF limits how fast it can be read, so its tracking datasets are only partly fetched. The page's About section gives the exact number reached.
- IMOS and OTN data were checked against the live services by independent reviewers: every sampled record matched, and each false position they found was fixed by a rule or, for two release typos, by name. They are still acoustic data, so read the method line on each card.
- An animal that IMOS or OTN leaves out for a doubtful position can still appear from its copy on OBIS or GBIF, which do not apply those checks.
- IMOS states no licence on its GeoServer; the Ocean Tracking Network publishes under its data policy, which asks for attribution. Check both before reuse.
- Movebank's public service withholds some recent fixes and does not return per-fix error estimates, so Movebank animals show no reported accuracy.
- OBIS and GBIF often hold a thinned copy of a study (for example the first fix of each hour), so the newest record there can be older than the newest fix on the original platform.
- The Earth image is 4096 by 2048 pixels, so the ground blurs when zoomed in close. Coordinates in the card stay exact.
- If this folder is served from the same origin as another app with a service worker, that worker may serve a cached copy of the data for one reload after a refresh.
