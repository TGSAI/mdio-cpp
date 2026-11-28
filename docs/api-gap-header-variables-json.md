# API gap: creation-JSON header variables

Status: closed on `feat/creation-header-variables`

## Motivation

Header variables (e.g. the SEG-Y file header) are metadata-only Zarr arrays:
TensorStore cannot open their string/bytes dtypes, so mdio-cpp surfaces them in
`Dataset::header_variables` for inspection and attribute updates
(`mdio/header_variable.h`). The creation JSON consumed and produced by
`Dataset::from_json()` / `Dataset::to_json()` had no representation for them,
which #180 documented as a loss:

- a mixed dataset serialized only its standard variables and emitted one
  aggregate warning saying the output was partial;
- a header-only dataset failed `to_json()` with an
  `InvalidArgumentError`, because re-creating from the output could not
  preserve anything.

This extension closes the gap: the creation schema gained an optional root
`headerVariables` array, `to_json()` serializes header variables into it
(replacing the warn/error policy of #180), and `Construct()`/`Open` translate
the entries back into header-only specs for the existing V2/V3 create paths.

## Entry form

Optional root key; emitted by `to_json()` only when non-empty. Datasets
without header variables keep the exact previous output shape (no key).

```jsonc
{
  "metadata": { "name": "campos_3d", "apiVersion": "1.0.0", "createdOn": "..." },
  "variables": [ /* unchanged; ALWAYS emitted, possibly [] */ ],
  "headerVariables": [
    {
      "name": "segy_file_header",        // required string
      "longName": "SEG-Y file header",   // optional; omitted unless stored long_name != variable name
      "dataType": "U32",                 // required: "U<n>" | "S<n>" | "V240"
      "dimensions": [],                  // required: string labels; [] = scalar header
      "metadata": {                      // optional; attributes always present (may be {})
        "attributes": {
          "textHeader": "C01 EXAMPLE ...",
          "binaryHeader": {"job_id": 1},
          "_ARRAY_DIMENSIONS": [],       // carried only when the store's attrs had it
          "dimension_names": []          // emitted when the header's reduced metadata carries it
        }
      }
    }
  ]
}
```

Never emitted in a creation entry: `kvstore`, `driver`, the store-only
`_mdio_*` keys, `chunks`, `compressor`, `coordinates`, `chunkGrid`, `statsV1`,
`unitsV1`. `HeaderVariable::ToCommitJson()` remains the store/commit form and
is not reused.

## Schema (C++)

`mdio/dataset_schema.h` carries the root `headerVariables` property and the
`$defs/HeaderVariable` / `$defs/HeaderVariableMetadata` definitions. The root
`additionalProperties: false` and `required: ["variables", "metadata"]` are
unchanged; `variables: []` stays valid when only header variables exist.

Deliberate differences from `$defs/Variable`: no `compressor`, no
`coordinates`, no `StructuredType` in `dataType`; `dimensions` accepts the
string-label form and `[]` only; `dataType` is the strict form (`"V240"` enum
plus the `^[SU][1-9][0-9]*$` pattern) instead of the full `ScalarType` enum, so
openable numeric dtypes fail at schema validation rather than at translation.

Provenance: the embedded schema is a copy of mdio-python v1.2.3's
`Dataset.model_json_schema()`. `headerVariables` and its `$defs` are a
**deliberate C++ extension beyond mdio-python v1.2.3's model** (tracking the
upstream issue for Python-side acceptance); the next regeneration from Python
must re-derive these additions, otherwise they are silently dropped.
`kSchemaVersion` is not bumped (Python is still 1.2.3).

## Dtype mapping table

`mdio::internal::HeaderDataTypeToCreation` / `HeaderDataTypeFromCreation`
(`mdio/dataset_factory.h`). The array dtype paths
(`zarr::v2::ToZarrDtype` / `zarr::v3::ToZarrDtype`) stay numeric-only.

| creation | V2 internal / on-disk (`.zarray` `dtype`) | V3 internal / on-disk (`zarr.json` `data_type`) |
|---|---|---|
| `"U<n>"` (n >= 1) | `"<Un"` (write) | `{"name": "fixed_length_utf32", "configuration": {"length_bytes": 4*n}}` |
| `"<Un"`, `">Un"`, `"|Un"`, `"=Un"` (V2 read) | — | `"U<n>"` (byte-order prefix stripped) |
| `fixed_length_utf32` + `length_bytes = 4*n` exactly (V3 read) | `"U<n>"` | — |
| `"S<n>"` | `"|Sn"` (write) | **rejected** in v1: no on-disk pin for `fixed_length_ascii` yet |
| `"|Sn"`, `"<Sn"`, `">Sn"`, `"=Sn"` (V2 read) | — | `"S<n>"` (read direction only; re-creating under V3 then errors per the row above) |
| `fixed_length_ascii` / `string` / `variable_length_utf8` / `null_terminated_bytes` / `variable_length_bytes` / `numpy.datetime64` / `numpy.timedelta64` (V3 read) | — | **unrepresentable in v1**: `to_json()` fails loudly |
| `"V240"` | no V2 path (raw_bytes is a V3 feature) | `{"name": "raw_bytes"}` |
| `raw_bytes` (V3 read) | — | `"V240"` |

`fixed_length_utf32` with `length_bytes % 4 != 0` (or missing) is
unrepresentable. Every unrepresentable dtype fails `to_json()` with an
`InvalidArgumentError` naming the header variable and dtype — never a silent
drop, never a per-header warning.

## Open / Create behavior

- `from_json(spec, path, version, kCreate|kCreateClean)`: `Construct`
  validates (the schema knows `headerVariables`), resolves dimensions,
  translates the standard variables, then translates each header entry and
  **appends** the header specs after the standard specs. `json_variables[0]`
  stays the first standard variable whenever one exists — the metadata writers
  use it for version detection and base-path derivation. Header entry names
  must not collide with variable names or with each other (`InvalidArgumentError`
  from `Construct`); header `dimensions` must reference dimensions registered
  by the variables (`InvalidArgumentError` naming the label, unlike
  `transform_shape`'s silent 0).
- `Dataset::Open`: header specs go through `HeaderVariable::FromSpec` into
  `header_collection` (disjoint from `variables`); standard specs go through
  `Variable<>::Open`. On create, `write_zmetadata` receives the full spec
  vector; the V2/V3 writers already persist header specs (V2 `.zarray`
  verbatim in `.zmetadata`; V3 child `zarr.json`). A header-only spec vector
  has no array futures and builds a rank-0 domain — creation succeeds with
  `variables: []` and `header_variables` populated.
- The fabricated internal specs carry **complete** on-disk metadata forms
  (V2 `.zarray`, V3 `zarr.json`), because the create path persists those blobs
  verbatim. `chunks`/`chunk_shape` equal the shape (`[]` for rank 0);
  `fill_value` is `null` for both versions.
- `variables: []` with no `headerVariables` creates an empty dataset (rank-0
  domain) as before; `write_zmetadata` no-ops on an empty spec vector, since
  the writers derive version and base path from `json_variables[0]`.
- `headerVariables: []` (key present, empty) behaves exactly like an absent
  key and is never emitted by `to_json()`.

## Interop boundary

mdio-python v1.2.3 has no creation-JSON consumer: create is programmatic
(`MDIODatasetBuilder` -> Pydantic `Dataset` -> `to_xarray_dataset` -> zarr).
Its `Dataset` model sets `extra="forbid"` and has no `headerVariables` field,
so a creation JSON carrying the key is rejected by `model_validate` — and by
pre-extension C++ binaries through the strict root schema. That is the
expected cost of the extension, not silent tolerance: the Python model is
canonical, and Python-side acceptance (`header_variables` field, builder
entry point, xarray write pass) is a separate wave.

## Physical-layout caveat

A discovered header may carry a chunk grid/compressor on disk (e.g.
`raw_headers`: Blosc plus a chunk grid). The headerVariables creation entry
deliberately has no such vocabulary, so re-creating preserves name, dtype,
shape and attributes but **not** the physical storage layout. The
creation-JSON identity tests gate this: two consecutive `to_json()` calls
produce equal output, while the re-created store's chunking/compression is
the fabricated default, not the original.
