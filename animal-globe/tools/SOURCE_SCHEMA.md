# Per-source file contract

Each fetcher (`tools/fetch_<key>.py`) writes one file, `data/src/<key>.json`, by calling `common.write_source(payload)`. `tools/build.py` later merges these files into what the page loads. `python3 tools/validate_source.py data/src/<key>.json` must report `RESULT: PASS`.

Every value must come from a live response of the source's API. Nothing is invented, estimated or interpolated. When the source does not say, the value is `null`.

## Top level

| Field | Type | Meaning |
|---|---|---|
| `source` | string | The key, e.g. `movebank`. Equals the file name. |
| `sourceName` | string | Display name, e.g. `Movebank`. |
| `kind` | `"telemetry"` or `"sighting"` | `telemetry`: each record is one tagged individual. `sighting`: each record is one observation of an untagged animal. |
| `homepage` | string | The platform's public URL. |
| `fetchedAt` | string | UTC, `YYYY-MM-DDTHH:MM:SSZ`, when the fetch ran. |
| `license` | string | The platform-level licence or terms, or "per dataset". |
| `notes` | string | What is covered, what was left out and why, in plain sentences. Shown to users, so it must be true. |
| `datasets` | object | Keyed by the source's own dataset or study id. See below. |
| `animals` | array | One entry per tracked individual (or per sighting). See below. |

## `datasets[<id>]`

| Field | Type | Meaning |
|---|---|---|
| `name` | string | Title as the source gives it. |
| `url` | string or null | Public page for the dataset or study. |
| `license` | string or null | As the source states it, e.g. `CC0`, `CC-BY 4.0`, `CC-BY-NC 4.0`. |
| `citation` | string or null | Citation or rights holder, if the source gives one. |
| `aliases` | string array, optional | Identifiers that let the same dataset be recognised on another platform. Use these prefixes: `doi:10.x/y` (lower case), `movebank:study:<id>`, `gbif:dataset:<uuid>`, `obis:dataset:<uuid>`, `imos:<collection or layer>`, `otn:<collection code>`. Add every one the source's metadata mentions. |

## `animals[]`

| Field | Type | Meaning |
|---|---|---|
| `id` | string | Unique across the file and stable between runs: `<source>:<dataset id>:<individual>`. |
| `dataset` | string | A key of `datasets`. |
| `individual` | string | The animal or tag identifier exactly as the data owner wrote it (Movebank `individual_local_identifier`, Darwin Core `organismID`, a tag or PTT number). For sightings, the observation id. |
| `sci` | string or null | Scientific name exactly as the source gives it. Do not correct or expand it. |
| `lat`, `lon` | number | WGS84 decimal degrees of the **most recent valid fix** the API offers, at the source's full precision. Never rounded, never 0,0. |
| `t` | integer | Epoch **milliseconds** UTC of that fix. Not in the future. |
| `method` | string | How the position was obtained: `gps`, `argos` (Argos Doppler), `geolocator` (light level), `acoustic` (the position is the receiver that heard the tag), `radio` (VHF or automated radio), `satellite` (satellite tag where the source does not say GPS or Argos), `release` (the newest public record is the tagging or release event, at the position the tagging team noted), `sighting`, `other`, `unknown`. |
| `accM` | number or null | Positional uncertainty in metres **only if the source reports one for this record** (for example `coordinateUncertaintyInMeters`, iNaturalist `positional_accuracy`). Otherwise `null`. Do not put typical sensor accuracies here. |
| `tPrecision` | `"datetime"` or `"date"`, optional | `date` when the source gives only a day. Default `datetime`. |
| `tFirst` | integer, optional | Epoch ms of the earliest fix known for this individual. |
| `n` | integer, optional | Number of fixes the source holds for this individual, if it says. |
| `tHeardLater` | integer, optional | Epoch ms. The platform holds a later record of this animal (a detection or a fix) that is **not** used for its position because it could not be confirmed as a true position of this animal (rejected by the owner's quality control, outside the period the tag was on the animal, at an unnamed station, or a species-impossible place). The time of the newest such record. Must be later than `t`. |
| `track` | array, optional | Up to 40 most recent fixes as `[lon, lat, tMs]`, oldest first. The last point equals this animal's `lon`, `lat`, `t`. Include it when the API gives recent fixes cheaply. |
| `common` | string, optional | A common name only if the source itself supplies one. |
| `taxonRank`, `sex`, `lifeStage` | string, optional | As the source gives them. |
| `url` | string, optional | Deep link to this individual or record, if the platform has one. |

## Rules that the validator cannot check

- Only animals (kingdom Animalia). No plants, fungi, receivers, moorings, vehicles, drifters or test tags.
- A fix flagged by the source as an outlier, invalid or not visible is skipped. The "most recent valid fix" is the newest one that passes that filter and is not in the future.
- No silent caps. If a limit, a page ceiling or a time budget cut coverage, `notes` says what was dropped and how much.
- Keep each file under about 60 MB. Drop `track` from the oldest animals first if it grows past that, and say so in `notes`.
