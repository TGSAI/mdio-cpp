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
the entries back into the existing V2/V3 create paths — including shaped
(rank > 0) header-only datasets, which are representable through the optional
root `dimensions` catalog below.

## Entry form

Two optional root keys, each emitted by `to_json()` only when non-empty.
Datasets without header variables keep the exact previous output shape (no
key, never `null` or `[]`).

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
  ],
  "dimensions": [                        // optional; standalone declarations (see below)
    {"name": "trace", "size": 4}
  ]
}
```

The root `dimensions` catalog contains ONLY the standalone declarations the
headers need: labels a shaped header references that no ordinary variable
embeds in object form (those sizes already flow through the variables). Scalar
headers carry no entries; a header-only dataset whose every header is scalar
emits `headerVariables` with no `dimensions` key. Header entries keep
`dimensions` as label strings — objects live only in the root catalog. No
user-coordinate arrays are invented and no ordinary-variable data is
serialized into header entries.

Never emitted in a creation entry: `kvstore`, `driver`, the store-only
`_mdio_*` keys, `chunks`, `compressor`, `coordinates`, `chunkGrid`, `statsV1`,
`unitsV1`. `HeaderVariable::ToCommitJson()` remains the store/commit form and
is not reused.

## Schema (C++)

`mdio/dataset_schema.h` carries the root `headerVariables` property, the root
`dimensions` property (`$ref: #/$defs/NamedDimension` items), and the
`$defs/HeaderVariable` / `$defs/HeaderVariableMetadata` definitions. The root
`additionalProperties: false` and `required: ["variables", "metadata"]` are
unchanged; `variables: []` stays valid when only header variables exist.
`DatasetMetadata` requires `name`, `apiVersion` and `createdOn` — a
`"metadata": {}` object is rejected (by the schema and by pydantic alike);
tests use a metadata object with all three fields set.

Deliberate differences from `$defs/Variable`: no `compressor`, no
`coordinates`, no `StructuredType` in `dataType`; header `dimensions` accept
the string-label form and `[]` only; `dataType` is the strict form (`"V240"`
enum plus the `^[SU][1-9][0-9]*$` pattern) instead of the full `ScalarType`
enum, so openable numeric dtypes fail at schema validation rather than at
translation.

Provenance: the embedded schema is a copy of mdio-python v1.2.3's
`Dataset.model_json_schema()`. `headerVariables`, the root `dimensions`
property and their `$defs` are a **deliberate C++ extension beyond
mdio-python v1.2.3's model** (tracking the upstream issue for Python-side
acceptance); the next regeneration from Python must re-derive these
additions, otherwise they are silently dropped. `kSchemaVersion` is not bumped
(Python is still 1.2.3). A 2026-12-01 conformance probe against the
Python-side implementation of the same contract confirmed no critical schema
mismatch for the actual creation documents (every meaningful
Python-serialized form revalidates against the C++ schema and vice versa);
the known residual diffs are cosmetic or pre-existing — see
"Interop boundary".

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
| `"V240"` | no V2 path (raw_bytes is a V3 feature) | `{"name": "raw_bytes", "configuration": {"length_bytes": 240}}` |
| `raw_bytes` (V3 read) | — | `"V240"` |

`fixed_length_utf32` with `length_bytes % 4 != 0` (or missing) is
unrepresentable. Every unrepresentable dtype fails `to_json()` with an
`InvalidArgumentError` naming the header variable and dtype — never a silent
drop, never a per-header warning.

`length_bytes` in a directly opened store is external input and is validated
strictly (strict-integer rule, same as the root-catalog reader): a string
(`"16"`), boolean, `null`, fractional (`8.5`, and `8.0` — a float is not an
integer), zero or negative value makes `to_json()` return an
`InvalidArgumentError` naming the header — never an uncaught nlohmann
`get<>` throw, never a silent truncation to `"U2"`, never a negative
reinterpretation as a huge unsigned count. Huge-but-representable positive
integer counts stay accepted, matching the creation-side overflow gate.

## Fill values (created header children)

Created header children get dtype-correct fills, never a placeholder `null`
where the reader requires a value — measured against zarr-python/xarray, not
assumed:

- V3 `fixed_length_utf32` (`U<n>`): concrete string fill `""`;
  zarr-python rejects `null` for this family.
- V3 `raw_bytes` (`V240`): base64-encoded 240 NUL bytes (zarr-python's
  byte-string fill form) with `configuration.length_bytes = 240`.
- V2 `.zarray` string families: `fill_value: null` — what xarray itself
  persists and reads back with the correct dtype for these dtypes (the
  `set_fill_value` rule-set outcome for unmapped families).

Advertised reader matrix (zarr 3.1.3 / xarray 2025.10.1 / numpy 2.3.3, the
project venv): V3 opens with the correct dtype/fill/dims — U1 scalar, U16 and
U80 shaped, U40 scalar+shaped, and V240 scalar; V2 U16/U40 scalar+shaped open
through both the physical (`.zarray`/`.zattrs`) and consolidated
(`.zmetadata`) routes. This is exactly what ran — no S-family created store
is claimed against real readers.

## Open / Create behavior

- `from_json(spec, path, version, kCreate|kCreateClean)`: `Construct`
  validates (the schema knows `headerVariables` and `dimensions`), resolves
  dimensions, translates the standard variables, then translates each header
  entry and **appends** the header specs after the standard specs.
  `json_variables[0]` stays the first standard variable whenever one exists.
  Header entry names must be non-empty and must not collide with variable
  names or with each other (`InvalidArgumentError`; `Construct` rejects
  these on the create path, and the shared `Dataset::Open` first pass
  re-checks the same rules before any IO); header `dimensions` must
  reference labels registered by the variables or the root `dimensions`
  catalog (`InvalidArgumentError` naming the label — never a synthesized
  zero shape). Root catalog entries must carry a positive integer size;
  duplicate same-size entries collapse, conflicting sizes are rejected.
- A truly empty dataset (no variables, no headerVariables, `headerVariables:
  []` behaving like an absent key) fails creation with an explicit
  `InvalidArgumentError` **before any IO** — no store directory is created.
- `Dataset::Open`: header specs go through `HeaderVariable::FromSpec` into
  `header_collection` (disjoint from `variables`); standard specs go through
  `Variable<>::Open`. A first-pass validation runs before any IO — on the
  create path and when opening an existing store alike: spec names must be
  non-empty, header names unique among themselves, and header names must not
  collide with ordinary variable names (`InvalidArgumentError`). On create,
  the create pipeline owns the initial
  metadata writes: `write_zmetadata` receives the full spec vector and the
  V2/V3 writers persist header specs — V2 gets PHYSICAL per-child
  `.zarray`/`.zattrs` files (not only consolidated `.zmetadata` entries) plus
  root `.zmetadata`/`.zgroup`/`.zattrs`; V3 gets the root group `zarr.json`
  plus each child's `zarr.json`. A header-only spec vector has no array
  futures and builds a rank-0 domain — creation succeeds with `variables: []`
  and `header_variables` populated.
- Create failure propagation: the create completion checks the combined write
  future, so a failed root or child metadata write (e.g. the root metadata
  path occupied by a directory, a transient S3/GCS failure) resolves the
  Open future to that error. A create never resolves a Dataset over a store
  whose metadata write failed. Returned errors are the whole contract: there
  is no automatic rollback or partial cleanup of already-written children.

## Root dimensions catalog (round-trip)

- `to_json()` emits `dimensions` only when a header references a standalone
  label (absent from every variable's object-form dimensions); omitted
  entirely otherwise (never `null` or `[]`).
- One size per label is what re-input resolves, so every reference of the
  same label must agree: a second header (or an ordinary variable's
  object-form declaration) carrying a different size makes `to_json()` fail
  with an `InvalidArgumentError` naming the label, both sizes and the
  offending header — instead of silently keeping the first size seen and
  reshaping the other header on re-creation. Identical sizes collapse into
  one entry.
- Shaped header-only datasets round-trip fully through
  `to_json()` -> `from_json()`: dtype, longName, attributes and structural
  keys are preserved; the emitted catalog carries exactly the standalone
  declarations, no duplicates, in header order.

## Commit semantics (edited headers)

`Dataset::CommitMetadata()` writes edited header variables through two
mechanisms whose responsibilities are kept disjoint:

- `write_zmetadata` — the decoupled overload taking an explicit version and
  store base (no derivation from `json_variables[0]`, no dummy specs) —
  receives the commit specs of every header that is not excluded below, so
  the consolidated/registration view always carries the current attributes,
  including `long_name` and, when the reduced metadata has it,
  `dimension_names`. An empty spec vector is legal: only the root group
  metadata is persisted.
- `HeaderVariable::PublishMetadata()` rewrites the persisted attributes of
  modified headers only (V2: `<name>/.zattrs`; V3: `<name>/zarr.json`
  "attributes" member).

For V3 both mechanisms would otherwise write the same child `zarr.json`
unsynchronized, with the final `attributes` content depending on completion
order. `CommitMetadata` therefore excludes modified headers from the spec
vector handed to `write_zmetadata` on V3: each modified child `zarr.json` has
exactly one writer (`PublishMetadata`), and unmodified children are rewritten
idempotently from their commit specs. There is no all-modified fallback and
no dummy spec; the root write is decoupled and always happens.

`BuildPublishAttrs()` re-injects the structural keys that live alongside the
user attributes on disk (`_ARRAY_DIMENSIONS`, `long_name`, `dimension_names`)
from the original on-disk attributes; the `long_name` VALUE comes from the
live member, so an edited long name survives publish+commit. Without this, a
commit on a Python-written header (which stores `long_name` inside its
attributes) silently stripped the key from the persisted attributes while the
consolidated V2 view kept it. Modified tracking uses the existing
`was_updated()`/`should_publish()` flags; committing with nothing modified is
an explicit `InvalidArgumentError` ("No variables were modified").

In both phases (create and commit) a failed child or root write surfaces to
the caller as a returned error from the future. There is no distributed
transaction, no automatic rollback and no cross-process locking: concurrent
external writers remain last-writer-wins on the shared metadata keys
(documented limitation, unchanged from the base behavior).

Invariant note (V3): `dimension_names` is a top-level `zarr.json` key. The
consolidated commit spec additionally mirrors it inside `attributes`
(`ToCommitJson`), matching what the V2 `.zmetadata` entry needs; a direct
`PublishMetadata` write does not add that mirror. Readers resolve labels from
the top-level key first, so both forms are equivalent on re-open.

## Interop boundary

mdio-python implements the same contract on its side (#911): the v1 `Dataset`
model carries `header_variables` and the root `dimensions` catalog, the
builder accepts shaped headers whose labels are registered, and serialization
omits both keys when `None`. The two schemas agree on the structural contract
(root `additionalProperties: false`, `NamedDimension` reuse, required fields,
header label-string dimensions). Remaining, deliberate differences — none of
them silent on either side:

- `S<n>` cannot be *created* under V3 in C++ (no on-disk pin for
  `fixed_length_ascii`); Python-side raw-header support is V3-only for the
  same family reasons. V2 `S<n>` passthrough is read-direction only.
- An unknown or conflicting dimension label is rejected at runtime on both
  sides (C++ `InvalidArgumentError` from `Construct`/`Open`; Python
  `ValueError` at builder/conversion time) — the JSON schemas alone cannot
  express label uniqueness or size agreement.
- pydantic's lax input coercions (e.g. `"4"` or `8.0` as a size,
  snake_case keys) are Python-input-tolerance only; C++ validates strictly
  (`is_number_integer`, exact keys). Booleans are the sharp edge across
  layers: the Python builder rejects them outright (`ValueError`), the raw
  pydantic model lax-coerces `true` to the integer `1` (and `false` fails
  the positive-size bound), and C++ rejects `true` outright. No layer ever
  emits a boolean/string/fractional size, so exchanged documents conform to
  both schemas.
- The creation form carries no codec/chunk-grid/storage-layout vocabulary:
  re-creating preserves name, dtype, shape and attributes but not the
  physical layout (below). Storage unit types and normalizers are not part
  of the inbound creation conformance either side enforces.
- A pre-existing, out-of-scope schema diff remains: the `TimeUnitEnum` /
  `VoltageUnitEnum` spellings use different mu codepoints (C++ U+03BC,
  Python U+00B5), so a stored `unitsV1` value from one side can fail
  revalidation on the other. This predates the header-variables work and is
  not fixed by it; a one-character alignment decision is tracked separately.

## Physical-layout caveat

A discovered header may carry a chunk grid/compressor on disk (e.g.
`raw_headers`: Blosc plus a chunk grid). The headerVariables creation entry
deliberately has no such vocabulary, so re-creating preserves name, dtype,
shape and attributes but **not** the physical storage layout. The
creation-JSON identity tests gate this: two consecutive `to_json()` calls
produce equal output, while the re-created store's chunking/compression is
the fabricated default, not the original.
