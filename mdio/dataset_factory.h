// Copyright 2024 TGS

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at

//    http://www.apache.org/licenses/LICENSE-2.0

// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef MDIO_DATASET_FACTORY_H_
#define MDIO_DATASET_FACTORY_H_

#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

#include "absl/strings/escaping.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_split.h"
#include "mdio/dataset_validator.h"
#include "mdio/header_variable.h"
#include "mdio/impl.h"
#include "mdio/variable.h"
#include "mdio/zarr/zarr.h"

/**
 * @brief Encodes a string in base64
 * This function is intended to be an internal helper function for formatting
 * Variable specs
 * @param raw A string to be encoded
 * @return A string encoded in base64
 */
inline std::string encode_base64(const std::string raw) {
  std::string encoded = absl::Base64Escape(raw);
  return encoded;
}

/**
 * @brief Converts a Dataset spec dtype to the appropriate Zarr format
 * @param dtype A string representing the dtype of a Variable
 * @param version The Zarr version to target
 * @return The dtype in the appropriate format for the version
 */
inline tensorstore::Result<nlohmann::json> to_zarr_dtype(
    const std::string dtype, mdio::zarr::ZarrVersion version) {
  return mdio::zarr::ConvertDtype(version, dtype);
}

/**
 * @brief Single source of truth for how a Variable spec differs across Zarr
 * versions.
 *
 * Every version-specific naming and structural decision -- the metadata key
 * that holds the data type, the JSON spec stub, where the chunk shape lives,
 * and how compression is encoded -- is captured here so the transform_*
 * helpers can stay version-agnostic. Supporting a new Zarr version should be a
 * matter of extending LayoutFor() and the branch in MakeStub() rather than
 * threading new conditionals through every helper.
 */
struct ZarrLayout {
  mdio::zarr::ZarrVersion version;
  // Metadata key holding the data type ("dtype" for V2, "data_type" for V3).
  std::string dtype_key;
  // True when compression uses a V3 codec pipeline vs a V2 compressor object.
  bool uses_codec_pipeline;

  /**
   * @brief Builds the empty Variable spec stub for this version.
   * @return A JSON stub with version-appropriate driver and metadata skeleton.
   */
  nlohmann::json MakeStub() const {
    if (version == mdio::zarr::ZarrVersion::kV3) {
      return R"(
          {
              "driver": "zarr3",
              "kvstore": {
                  "driver": "file",
                  "path": "VARIABLE_NAME"
              },
              "metadata": {
                  "data_type": "DATA_TYPE",
                  "shape": [],
                  "chunk_grid": {
                      "name": "regular",
                      "configuration": {
                          "chunk_shape": []
                      }
                  },
                  "chunk_key_encoding": {
                      "name": "default",
                      "configuration": {
                          "separator": "/"
                      }
                  },
                  "codecs": [{"name": "bytes"}]
              },
              "attributes": {}
          }
      )"_json;
    }
    return R"(
        {
            "driver": "zarr",
            "kvstore": {
                "driver": "file",
                "path": "VARIABLE_NAME"
            },
            "metadata": {
                "dtype": "DATA_TYPE",
                "dimension_separator": "/",
                "shape": "SHAPE",
                "chunks": "CHUNKS"
            },
            "attributes": {}
        }
    )"_json;
  }

  /**
   * @brief Writes the chunk shape into the version-appropriate metadata slot.
   *
   * V3 stores it under chunk_grid/configuration/chunk_shape; V2 under "chunks".
   * @param variable A Variable stub (will be modified).
   * @param chunk_shape The chunk shape array to write.
   */
  void SetChunkShape(nlohmann::json& variable /*NOLINT*/,
                     const nlohmann::json& chunk_shape) const {
    if (version == mdio::zarr::ZarrVersion::kV3) {
      variable["metadata"]["chunk_grid"]["configuration"]["chunk_shape"] =
          chunk_shape;
    } else {
      variable["metadata"]["chunks"] = chunk_shape;
    }
  }
};

/**
 * @brief Returns the layout describing version-specific spec differences.
 * @param version The Zarr version to target.
 * @return A ZarrLayout populated for that version.
 */
inline ZarrLayout LayoutFor(mdio::zarr::ZarrVersion version) {
  switch (version) {
    case mdio::zarr::ZarrVersion::kV3:
      return ZarrLayout{version, "data_type", true};
    case mdio::zarr::ZarrVersion::kV2:
    default:
      return ZarrLayout{version, "dtype", false};
  }
}

/**
 * @brief Modifies a Variable spec to use proper Zarr dtype
 * This function is intended to be an internal helper function for formatting
 * Variable specs It will modify with side-effect on "input"
 * @param input A MDIO Variable spec
 * @param variable A Variable stub (Will be modified)
 * @param version The Zarr version to target (defaults to V2)
 * @return OkStatus if successful, InvalidArgumentError if dtype is not
 * supported
 */
inline absl::Status transform_dtype(
    nlohmann::json& input /*NOLINT*/, nlohmann::json& variable /*NOLINT*/,
    mdio::zarr::ZarrVersion version = mdio::zarr::ZarrVersion::kV2) {
  const ZarrLayout layout = LayoutFor(version);

  if (input["dataType"].contains("fields")) {
    // Structured dtypes are supported in both V2 and V3
    nlohmann::json dtypeFields = nlohmann::json::array();
    for (const auto& field : input["dataType"]["fields"]) {
      MDIO_ASSIGN_OR_RETURN(auto dtype,
                            to_zarr_dtype(field["format"], version));
      dtypeFields.emplace_back(nlohmann::json{field["name"], dtype});
    }
    variable["metadata"][layout.dtype_key] = dtypeFields;
  } else {
    MDIO_ASSIGN_OR_RETURN(auto dtype,
                          to_zarr_dtype(input["dataType"], version));
    variable["metadata"][layout.dtype_key] = dtype;
  }
  return absl::OkStatus();
}

/**
 * @brief Maps a Blosc shuffle value to the numcodecs (Zarr V2) integer form.
 * Accepts the MDIO schema string enum (noshuffle/shuffle/bitshuffle) as well as
 * the legacy integer form, which is passed through unchanged.
 */
inline nlohmann::json blosc_shuffle_to_int(const nlohmann::json& shuffle) {
  if (shuffle.is_string()) {
    const std::string value = shuffle.get<std::string>();
    if (value == "noshuffle") {
      return 0;
    }
    if (value == "bitshuffle") {
      return 2;
    }
    // Default / "shuffle"
    return 1;
  }
  return shuffle;
}

/**
 * @brief Maps a Blosc shuffle value to the Zarr V3 codec string form.
 * Accepts the MDIO schema string enum as well as the legacy integer form
 * (0 -> noshuffle, 2 -> bitshuffle, otherwise shuffle).
 */
inline nlohmann::json blosc_shuffle_to_string(const nlohmann::json& shuffle) {
  if (shuffle.is_number_integer()) {
    const int value = shuffle.get<int>();
    if (value == 0) {
      return "noshuffle";
    }
    if (value == 2) {
      return "bitshuffle";
    }
    return "shuffle";
  }
  return shuffle;
}

/**
 * @brief Resolves the Blosc compressor name (cname).
 * Accepts the schema key "cname" and the legacy MDIO-cpp key "algorithm" for
 * backward compatibility, defaulting to "lz4" when neither is present.
 */
inline nlohmann::json resolve_blosc_cname(const nlohmann::json& compressor) {
  if (compressor.contains("cname")) {
    return compressor["cname"];
  }
  if (compressor.contains("algorithm")) {
    return compressor["algorithm"];
  }
  return "lz4";
}

/**
 * @brief Resolves and validates the Blosc compression level (clevel).
 * Accepts the schema key "clevel" and the legacy key "level", defaulting to 5
 * when neither is present.
 * @return The clevel value, or InvalidArgumentError if outside [0, 9].
 */
inline tensorstore::Result<nlohmann::json> resolve_blosc_clevel(
    const nlohmann::json& compressor) {
  if (compressor.contains("clevel") || compressor.contains("level")) {
    auto clevel = compressor.contains("clevel") ? compressor["clevel"]
                                                : compressor["level"];
    if (clevel > 9 || clevel < 0) {
      return absl::InvalidArgumentError(
          "Compressor level must be between 0 and 9");
    }
    return clevel;
  }
  return nlohmann::json(5);
}

/**
 * @brief Resolves the Blosc blocksize, defaulting to 0 when not present.
 */
inline nlohmann::json resolve_blosc_blocksize(
    const nlohmann::json& compressor) {
  if (compressor.contains("blocksize")) {
    return compressor["blocksize"];
  }
  return nlohmann::json(0);
}

/**
 * @brief Applies the Blosc compressor to a V3 codec pipeline.
 *
 * When no compressor is supplied the stub's default "bytes" codec is left
 * untouched. Otherwise a [bytes, blosc] codec array is emitted.
 * @param input A MDIO Variable spec
 * @param variable A Variable stub (will be modified)
 * @return OkStatus if successful, InvalidArgumentError if the compressor is not
 * a supported Blosc compressor.
 */
inline absl::Status apply_v3_codecs(nlohmann::json& input /*NOLINT*/,
                                    nlohmann::json& variable /*NOLINT*/) {
  if (!input.contains("compressor")) {
    // If no compressor, use default bytes codec (already in stub)
    return absl::OkStatus();
  }
  if (!input["compressor"].contains("name") ||
      input["compressor"]["name"] != "blosc") {
    return absl::InvalidArgumentError("Only blosc compressor is supported");
  }

  nlohmann::json blosc_codec = {{"name", "blosc"}};
  blosc_codec["configuration"] = nlohmann::json::object();
  blosc_codec["configuration"]["cname"] =
      resolve_blosc_cname(input["compressor"]);

  MDIO_ASSIGN_OR_RETURN(auto clevel, resolve_blosc_clevel(input["compressor"]));
  blosc_codec["configuration"]["clevel"] = clevel;

  // V3 blosc codec expects shuffle as a string enum. Accept the schema's
  // string form as well as the legacy integer form (0/1/2).
  if (input["compressor"].contains("shuffle") &&
      !input["compressor"]["shuffle"].is_null()) {
    blosc_codec["configuration"]["shuffle"] =
        blosc_shuffle_to_string(input["compressor"]["shuffle"]);
  } else {
    blosc_codec["configuration"]["shuffle"] = "shuffle";
  }

  blosc_codec["configuration"]["blocksize"] =
      resolve_blosc_blocksize(input["compressor"]);

  // V3 uses a codec array: bytes first, then compression
  variable["metadata"]["codecs"] =
      nlohmann::json::array({{{"name", "bytes"}}, blosc_codec});
  return absl::OkStatus();
}

/**
 * @brief Applies the Blosc compressor to a V2 compressor object.
 *
 * When no compressor is supplied the compressor metadata is set to null.
 * @param input A MDIO Variable spec
 * @param variable A Variable stub (will be modified)
 * @return OkStatus if successful, InvalidArgumentError if the compressor is not
 * a supported Blosc compressor.
 */
inline absl::Status apply_v2_compressor(nlohmann::json& input /*NOLINT*/,
                                        nlohmann::json& variable /*NOLINT*/) {
  if (!input.contains("compressor")) {
    variable["metadata"]["compressor"] = nullptr;
    return absl::OkStatus();
  }
  if (!input["compressor"].contains("name")) {
    return absl::InvalidArgumentError("Compressor name must be specified");
  }
  if (input["compressor"]["name"] != "blosc") {
    return absl::InvalidArgumentError("Only blosc compressor is supported");
  }

  nlohmann::json& compressor = variable["metadata"]["compressor"];
  compressor["id"] = input["compressor"]["name"];
  compressor["cname"] = resolve_blosc_cname(input["compressor"]);

  MDIO_ASSIGN_OR_RETURN(auto clevel, resolve_blosc_clevel(input["compressor"]));
  compressor["clevel"] = clevel;

  // V2 (numcodecs) blosc expects shuffle as an integer. Accept the schema's
  // string enum as well as the legacy integer form.
  if (input["compressor"].contains("shuffle") &&
      !input["compressor"]["shuffle"].is_null()) {
    compressor["shuffle"] =
        blosc_shuffle_to_int(input["compressor"]["shuffle"]);
  } else {
    compressor["shuffle"] = 1;
  }

  compressor["blocksize"] = resolve_blosc_blocksize(input["compressor"]);
  return absl::OkStatus();
}

/**
 * @brief Modifies a Variable spec to use proper Zarr compressor
 * This function is intended to be an internal helper function for formatting
 * Variable specs It will modify with side-effect on "input"
 * @param input A MDIO Variable spec
 * @param variable A Variable stub (Will be modified)
 * @param version The Zarr version to target (defaults to V2)
 * @return OkStatus if successful, InvalidArgumentError if compressor is invalid
 * for MDIO
 */
inline absl::Status transform_compressor(
    nlohmann::json& input /*NOLINT*/, nlohmann::json& variable /*NOLINT*/,
    mdio::zarr::ZarrVersion version = mdio::zarr::ZarrVersion::kV2) {
  if (LayoutFor(version).uses_codec_pipeline) {
    return apply_v3_codecs(input, variable);
  }
  return apply_v2_compressor(input, variable);
}

/**
 * @brief Modifies a Variable spec to use proper Zarr shape
 * This function is intended to be an internal helper function for formatting
 * Variable specs It will modify with side-effect on "input"
 * @param input A MDIO Variable spec
 * @param variable A Variable stub (Will be modified)
 * @param dimensionMap A map of dimension names to sizes
 * @return void -- Can only be successful because validation must always pass
 * before this step This presumes that the user does not attempt to use these
 * functions directly. get_dimensions() guarantees every label of every
 * variable is registered before this runs, so lookups use find() and never
 * insert implicit operator[] zeros into the map.
 */
inline void transform_shape(
    nlohmann::json& input /*NOLINT*/, nlohmann::json& variable /*NOLINT*/,
    std::unordered_map<std::string, uint64_t>& dimensionMap /*NOLINT*/) {
  nlohmann::json shape = nlohmann::json::array();
  if (input["dimensions"][0].is_object()) {
    for (auto& dimension : input["dimensions"]) {
      const auto it = dimensionMap.find(dimension["name"].get<std::string>());
      if (it != dimensionMap.end()) {
        shape.emplace_back(it->second);
      }
    }
  } else {
    for (auto& dimension : input["dimensions"]) {
      const auto it = dimensionMap.find(dimension.get<std::string>());
      if (it != dimensionMap.end()) {
        shape.emplace_back(it->second);
      }
    }
  }
  variable["metadata"]["shape"] = shape;
}

/**
 * @brief Modifies a Variable spec to use proper Zarr metadata
 * This function is intended to be an internal helper function for formatting
 * Variable specs It will modify with side-effect on "input"
 * @param metadata The "path" supplied in the Dataset metadata attributes spec
 * @param variable A Variable stub (Will be modified)
 * @return OkStatus if successful, InvalidArgumentError if the path is invalid
 */
inline absl::Status transform_metadata(const std::string& path,
                                       nlohmann::json& variable /*NOLINT*/) {
  std::string var_name = variable["kvstore"]["path"].get<std::string>();
  MDIO_ASSIGN_OR_RETURN(auto loc, mdio::zarr::ResolveKvStoreLocation(path));
  variable["kvstore"] = mdio::zarr::BuildKvStoreSpec(loc, var_name);
  return absl::OkStatus();
}

/**
 * @brief Returns the byte size of a single Zarr field dtype string.
 *
 * Handles both Zarr versions; the trailing number already encodes the size:
 *   - V2: "<i2"/"<c8"/"|u1" - the number is the byte size, so it is returned
 *         directly (complex c8 -> 8, c16 -> 16).
 *   - V3: "int16"/"complex64"/"bool" - the number is the bit size, so it is
 *         divided by 8 (complex64 -> 8). "bool" has no number and is 1 byte.
 *
 * @param dtype A single Zarr dtype string for one structured field
 * @param version The Zarr version the dtype string is formatted for
 * @return The size of the dtype in bytes
 */
inline uint16_t zarr_dtype_byte_size(const std::string& dtype,
                                     mdio::zarr::ZarrVersion version) {
  if (version == mdio::zarr::ZarrVersion::kV2) {
    return static_cast<uint16_t>(std::stoi(dtype.substr(2)));
  }
  if (dtype == "bool") {
    return 1;
  }
  const size_t pos = dtype.find_first_of("0123456789");
  if (pos == std::string::npos) {
    return 0;
  }
  return static_cast<uint16_t>(std::stoi(dtype.substr(pos)) / 8);
}

/**
 * @brief Sets the Zarr fill value on a Variable stub based on its data type.
 *
 * The selected fill values mirror mdio-python's `fill_value_map`, which is the
 * source of truth for cross-implementation parity:
 *   - bool            -> null (no fill); Zarr V3 requires a concrete value, so
 *                        we emit false to match mdio-python materializing 0.
 *   - float{16,32,64} -> NaN
 *   - int{8,16,32,64} -> type maximum (e.g. int32 -> 2147483647)
 *   - uint{8..64}     -> type maximum (e.g. uint32 -> 4294967295)
 *   - complex{64,128} -> complex(NaN, NaN), encoded as [real, imag]
 *   - structured      -> zero-initialized bytes (base64 encoded)
 *
 * This must be applied to every Variable regardless of whether the spec carries
 * a "metadata" block, so that dimension coordinates (which often omit metadata)
 * receive the same fill values as data variables.
 *
 * @param json A MDIO Dataset Variable list element
 * @param variable A Variable stub (will be modified). Its dtype metadata must
 *                 already be populated via transform_dtype.
 * @param version The Zarr version to target
 */
inline void set_fill_value(const nlohmann::json& json,
                           nlohmann::json& variable /*NOLINT*/,
                           mdio::zarr::ZarrVersion version) {
  if (!json["dataType"].contains("fields")) {
    // Scalar dtypes map directly to a fixed fill value. Floats use NaN, complex
    // uses [NaN, NaN], and integers use their type maximum. bool is version
    // dependent and handled below.
    static const std::unordered_map<std::string, nlohmann::json> kScalarFill = {
        {"float16", std::nan("")},
        {"float32", std::nan("")},
        {"float64", std::nan("")},
        {"complex64", nlohmann::json::array({std::nan(""), std::nan("")})},
        {"complex128", nlohmann::json::array({std::nan(""), std::nan("")})},
        {"int8", std::numeric_limits<int8_t>::max()},
        {"int16", std::numeric_limits<int16_t>::max()},
        {"int32", std::numeric_limits<int32_t>::max()},
        {"int64", std::numeric_limits<int64_t>::max()},
        {"uint8", std::numeric_limits<uint8_t>::max()},
        {"uint16", std::numeric_limits<uint16_t>::max()},
        {"uint32", std::numeric_limits<uint32_t>::max()},
        {"uint64", std::numeric_limits<uint64_t>::max()},
    };

    const std::string dtype_str = json["dataType"].get<std::string>();
    const auto it = kScalarFill.find(dtype_str);
    if (it != kScalarFill.end()) {
      variable["metadata"]["fill_value"] = it->second;
    } else if (dtype_str == "bool" && version == mdio::zarr::ZarrVersion::kV3) {
      // Zarr V3 mandates a fill value; mdio-python resolves bool's null to
      // 0 (false) when materializing the array. Zarr V2 keeps null.
      variable["metadata"]["fill_value"] = false;
    } else {
      variable["metadata"]["fill_value"] = nlohmann::json::value_t::null;
    }
  } else {
    // Structured dtypes for both V2 and V3 use zero-initialized bytes, matching
    // mdio-python's np.void zero fill. Sum the byte size of every field.
    const std::string dtype_key = LayoutFor(version).dtype_key;
    uint16_t num_bytes = 0;
    for (const auto& field : variable["metadata"][dtype_key]) {
      num_bytes += zarr_dtype_byte_size(field[1].get<std::string>(), version);
    }
    variable["metadata"]["fill_value"] =
        encode_base64(std::string(num_bytes, '\0'));
  }
}

/**
 * @brief Sets the chunk shape on a Variable stub.
 *
 * Uses the explicit chunkGrid from the spec's "metadata" block when present,
 * otherwise falls back to the full array shape (a single chunk per array). The
 * shape metadata must already be populated via transform_shape.
 *
 * @param json A MDIO Dataset Variable list element
 * @param variable A Variable stub (will be modified)
 * @param layout The version layout describing where the chunk shape lives
 */
inline void transform_chunks(const nlohmann::json& json,
                             nlohmann::json& variable /*NOLINT*/,
                             const ZarrLayout& layout) {
  nlohmann::json chunk_shape = variable["metadata"]["shape"];
  if (json.contains("metadata") && json["metadata"].contains("chunkGrid")) {
    chunk_shape = json["metadata"]["chunkGrid"]["configuration"]["chunkShape"];
  }
  layout.SetChunkShape(variable, chunk_shape);
}

/**
 * @brief Populates the version-agnostic "attributes" block of a Variable stub.
 *
 * Copies through any user metadata, resolves the optional long name, derives
 * dimension names (supporting both the object and string dimension forms), and
 * serializes non-dimension coordinates as a space-separated string. None of
 * this differs between Zarr versions.
 *
 * @param json A MDIO Dataset Variable list element
 * @param variable A Variable stub (will be modified)
 */
inline void transform_attributes(const nlohmann::json& json,
                                 nlohmann::json& variable /*NOLINT*/) {
  if (json.contains("metadata")) {
    variable["attributes"]["metadata"] = json["metadata"];
  }

  // The longName field should be optional for a Variable, but defaulting it to
  // an empty string keeps the spec valid.
  if (json.contains("longName")) {
    variable["attributes"]["long_name"] = json["longName"];
  } else {
    variable["attributes"]["long_name"] = "";
  }

  nlohmann::json dimension_names = nlohmann::json::array();
  if (!json.contains("dimensions")) {
    dimension_names.emplace_back(json["name"]);
  } else if (json["dimensions"][0].is_object()) {
    for (const auto& dimension : json["dimensions"]) {
      dimension_names.emplace_back(dimension["name"]);
    }
  } else {
    dimension_names = json["dimensions"];
  }
  variable["attributes"]["dimension_names"] = dimension_names;

  // We do not want to serialize "dimension coordinates"
  std::set<std::string> dims;
  for (const auto& dim : dimension_names) {
    dims.insert(dim.get<std::string>());
  }

  if (json.contains("coordinates")) {
    // This appears to need to be a space separated string, not a list
    std::string coordinates;
    std::size_t coords_size = json["coordinates"].size();
    for (size_t i = 0; i < coords_size; ++i) {
      std::string coord = json["coordinates"][i].get<std::string>();
      if (dims.count(coord) > 0) {
        continue;
      }
      coordinates += coord;
      if (i != coords_size - 1) {
        coordinates += " ";
      }
    }
    variable["attributes"]["coordinates"] = coordinates;
  }
}

/**
 * @brief Constructs an MDIO Variable spec from an MDIO Dataset Variable list
 * element This function is intended to be an internal helper function for
 * formatting Variable specs
 * @param json A MDIO Dataset Variable list element
 * @param dimensionMap A map of dimension names to sizes
 * @param path The path for the variable
 * @param version The Zarr version to use (defaults to V2)
 * @return A Variable spec or an error if the Variable spec is invalid
 */
inline tensorstore::Result<nlohmann::json> from_json_to_spec(
    nlohmann::json& json /*NOLINT*/,
    std::unordered_map<std::string, uint64_t>& dimensionMap /*NOLINT*/,
    const std::string& path,
    mdio::zarr::ZarrVersion version = mdio::zarr::ZarrVersion::kV2) {
  const ZarrLayout layout = LayoutFor(version);

  nlohmann::json variableStub = layout.MakeStub();
  variableStub["kvstore"]["path"] = json["name"];

  MDIO_RETURN_IF_ERROR(transform_dtype(json, variableStub, version));
  MDIO_RETURN_IF_ERROR(transform_compressor(json, variableStub, version));
  transform_shape(json, variableStub, dimensionMap);
  transform_chunks(json, variableStub, layout);

  // Fill values depend only on the data type, so they must be set for every
  // Variable (including dimension coordinates that omit a "metadata" block) to
  // stay aligned with mdio-python.
  set_fill_value(json, variableStub, version);

  MDIO_RETURN_IF_ERROR(transform_metadata(path, variableStub));

  transform_attributes(json, variableStub);

  return variableStub;
}

/**
 * @brief Merges the optional root "dimensions" catalog into the dimension
 * map.
 *
 * The catalog declares standalone dimension labels that header variables
 * reference but no ordinary variable embeds in object form. Entries merge
 * with the variable-embedded dimensions under the usual rules: an identical
 * name+size collapses into one entry, and a conflicting size is an error.
 * Sizes must be positive integers within the kMaxSize bound.
 * @param spec A Dataset spec
 * @param dimensions The dimension map accumulated so far (modified in
 * place)
 * @return OkStatus, or InvalidArgumentError for a malformed entry, a
 * non-positive / non-integer size, or a conflicting size.
 */
inline absl::Status MergeRootDimensionCatalog(
    const nlohmann::json& spec,
    std::unordered_map<std::string, uint64_t>& dimensions /*NOLINT*/) {
  if (!spec.contains("dimensions")) {
    return absl::OkStatus();
  }
  if (!spec["dimensions"].is_array()) {
    return absl::InvalidArgumentError(
        "The root \"dimensions\" catalog must be an array of "
        "{name, size} objects.");
  }
  for (const auto& dimension : spec["dimensions"]) {
    if (!dimension.is_object() || !dimension.contains("name") ||
        !dimension["name"].is_string()) {
      return absl::InvalidArgumentError(
          "The root \"dimensions\" catalog entries must be objects with a "
          "string \"name\".");
    }
    const std::string name = dimension["name"].get<std::string>();
    if (name.empty()) {
      return absl::InvalidArgumentError(
          "The root \"dimensions\" catalog contains an empty dimension "
          "name.");
    }
    if (!dimension.contains("size") || !dimension["size"].is_number_integer() ||
        dimension["size"] <= 0) {
      return absl::InvalidArgumentError(
          "Root dimension '" + name +
          "' must declare a positive integer size.");
    }
    if (dimension["size"].get<uint64_t>() > mdio::constants::kMaxSize) {
      return absl::InvalidArgumentError(
          "Dimension " + dimension["name"].dump() +
          " exceeds maximum size of " +
          std::to_string(mdio::constants::kMaxSize));
    }
    const uint64_t size = dimension["size"].get<uint64_t>();
    const auto it = dimensions.find(name);
    if (it == dimensions.end()) {
      dimensions[name] = size;
    } else if (it->second != size) {
      return absl::InvalidArgumentError("Dimension '" + name +
                                        "' has conflicting sizes: the root "
                                        "catalog declares " +
                                        std::to_string(size) +
                                        " while the variables declare " +
                                        std::to_string(it->second) + ".");
    }
  }
  return absl::OkStatus();
}

/**
 * @brief Accumulates a map of the dimensions in a Dataset and their sizes
 * This function is intended to be an internal helper function for formatting
 * Variable specs It's intended to be used while the Variables are considered to
 * be the same size. This behavior will need to change as MDIO gains
 * functionality
 *
 * The map merges two sources: the object-form dimensions embedded by the
 * ordinary variables and the optional root "dimensions" catalog. Every
 * string-form dimension label used by an ordinary variable must resolve in
 * the merged map -- an unresolvable label is an actionable error, never an
 * implicit zero shape.
 *
 * @param spec A Dataset spec
 * @return A map of dimension names to sizes or error if the dimensions are
 * not consistently sized or a label is unresolvable
 */
inline tensorstore::Result<std::unordered_map<std::string, uint64_t>>
get_dimensions(nlohmann::json& spec /*NOLINT*/) {
  std::unordered_map<std::string, uint64_t> dimensions;
  for (auto& variable : spec["variables"]) {
    if (variable["dimensions"][0].is_object()) {
      for (auto& dimension : variable["dimensions"]) {
        if (dimension["size"].get<uint64_t>() > mdio::constants::kMaxSize) {
          return absl::InvalidArgumentError(
              "Dimension " + dimension["name"].dump() +
              " exceeds maximum size of " +
              std::to_string(mdio::constants::kMaxSize));
        }
        if (dimensions.count(dimension["name"]) == 0) {
          dimensions[dimension["name"]] = dimension["size"];
        } else {
          if (dimensions[dimension["name"]] != dimension["size"]) {
            return absl::InvalidArgumentError("Dimension " +
                                              dimension["name"].dump() +
                                              " has conflicting sizes");
          }
        }
      }
    }
  }
  MDIO_RETURN_IF_ERROR(MergeRootDimensionCatalog(spec, dimensions));
  // String-form labels must resolve explicitly in the merged map.
  for (auto& variable : spec["variables"]) {
    if (variable["dimensions"][0].is_object()) {
      continue;
    }
    for (auto& dimension : variable["dimensions"]) {
      const std::string label = dimension.get<std::string>();
      if (dimensions.count(label) == 0) {
        return absl::InvalidArgumentError(
            "Dimension '" + label + "' of variable '" +
            variable["name"].get<std::string>() +
            "' is not registered by the variables or the root dimensions "
            "catalog; refusing to synthesize a zero-size shape.");
      }
    }
  }
  return dimensions;
}

/**
 * @brief Constructs a vector of valid Variable specs from a Dataset spec
 * This should be the only function called by the user to construct a Dataset
 * from a spec
 * @param spec A Dataset spec
 * @param path The path for the dataset
 * @param version Optional Zarr version to use. If not specified, auto-detects
 *                from spec's "zarr_version" field, defaulting to V3.
 * @return A vector of Variable specs or an error if the Dataset spec is invalid
 */
// The header-variable creation translator lives in mdio::internal below (it
// shares the serializer block's context); Construct needs it before that
// point, so it is forward-declared here.
namespace mdio {
namespace internal {
tensorstore::Result<nlohmann::json> HeaderSpecFromCreation(
    const nlohmann::json& entry,
    const std::unordered_map<std::string, uint64_t>& dimensionMap,
    const std::string& path, mdio::zarr::ZarrVersion version);
}  // namespace internal
}  // namespace mdio

inline tensorstore::Result<
    std::tuple<nlohmann::json, std::vector<nlohmann::json>>>
Construct(nlohmann::json& spec /*NOLINT*/, const std::string& path,
          std::optional<mdio::zarr::ZarrVersion> version = std::nullopt) {
  // Determine the version to use
  mdio::zarr::ZarrVersion zarr_version = mdio::zarr::ZarrVersion::kV3;
  if (version.has_value()) {
    zarr_version = version.value();
  } else if (spec.contains("zarr_version")) {
    auto version_result = mdio::zarr::ParseVersion(spec["zarr_version"]);
    if (version_result.ok()) {
      zarr_version = version_result.value();
    }
  }

  // A truly empty dataset (no variables and no header variables) has no
  // store to create; reject it before any IO happens downstream.
  const bool has_variables =
      spec.contains("variables") && !spec["variables"].empty();
  const bool has_headers =
      spec.contains("headerVariables") && !spec["headerVariables"].empty();
  if (!has_variables && !has_headers) {
    return absl::InvalidArgumentError(
        "Dataset spec has no variables and no headerVariables; refusing to "
        "create an empty dataset.");
  }

  // Names must be non-empty strings: an empty name would derive an empty
  // kvstore path and clobber the dataset root metadata.
  for (const auto& variable : spec["variables"]) {
    if (!variable.contains("name") || !variable["name"].is_string() ||
        variable["name"].get<std::string>().empty()) {
      return absl::InvalidArgumentError(
          "Variable name must be a non-empty string.");
    }
  }

  // Validation should only return status codes. If it returns data then it
  // should be a "constructor"
  auto status = validate_dataset(spec);
  if (!status.ok()) {
    return status;
  }

  // This made more sense to validate in the constructor because I require this
  // data
  auto dimensions = get_dimensions(spec);
  if (!dimensions.status().ok()) {
    return dimensions.status();
  }

  std::unordered_map<std::string, uint64_t> dimensionMap = dimensions.value();

  std::vector<nlohmann::json> datasetSpec;
  for (auto& variable : spec["variables"]) {
    auto variableSpec =
        from_json_to_spec(variable, dimensionMap, path, zarr_version);
    if (!variableSpec.status().ok()) {
      return variableSpec.status();
    }
    datasetSpec.emplace_back(variableSpec.value());
  }

  // Header variables translate after the standard variables so that
  // json_variables[0] stays the first standard variable whenever one exists:
  // the metadata writers use it for version detection and base-path
  // derivation. Header specs are appended, never interleaved. A header-only
  // spec vector therefore starts with a header spec, whose "driver" and
  // kvstore path carry the same information the writers need.
  // validate_coordinates_present() above reads only spec["variables"], so
  // header variables cannot be coordinates and need no check there.
  if (spec.contains("headerVariables")) {
    // The creation schema cannot express cross-field uniqueness, so name
    // collisions (header vs. variable, header vs. header) are rejected here.
    std::set<std::string> taken_names;
    for (const auto& variable : spec["variables"]) {
      taken_names.insert(variable.at("name").get<std::string>());
    }
    for (const auto& entry : spec["headerVariables"]) {
      if (!entry.contains("name") || !entry["name"].is_string()) {
        return absl::InvalidArgumentError(
            "headerVariables entry is missing a string \"name\".");
      }
      const std::string header_name = entry["name"].get<std::string>();
      if (header_name.empty()) {
        return absl::InvalidArgumentError(
            "Header variable name must be a non-empty string.");
      }
      if (taken_names.count(header_name) > 0) {
        return absl::InvalidArgumentError(
            "Header variable '" + header_name +
            "' collides with an existing variable or header variable name.");
      }
      taken_names.insert(header_name);
      auto headerSpec = mdio::internal::HeaderSpecFromCreation(
          entry, dimensionMap, path, zarr_version);
      if (!headerSpec.status().ok()) {
        return headerSpec.status();
      }
      datasetSpec.emplace_back(headerSpec.value());
    }
  }

  if (!spec.contains("metadata")) {
    spec["metadata"] = nlohmann::json::object();
  }
  return std::make_tuple(spec["metadata"], datasetSpec);
}

namespace mdio {
namespace internal {

// ==========================================================================
// Creation-JSON serialization helpers (Dataset::to_json)
// ==========================================================================

/**
 * @brief Reverse of zarr::v2::ToZarrDtype: maps a numpy-style dtype string to
 * the MDIO scalar name.
 *
 * One-byte dtypes accept both the "<" and "|" byte-order prefixes (numpy
 * emits "|" for types that carry no endianness).
 * @param dtype The numpy-style dtype string (e.g. "<i4").
 * @return The MDIO scalar name (e.g. "int32"), or InvalidArgumentError for an
 * unknown dtype.
 */
inline Result<std::string> FromZarrV2Dtype(const std::string& dtype) {
  if (dtype == "<i1" || dtype == "|i1") return "int8";
  if (dtype == "<i2") return "int16";
  if (dtype == "<i4") return "int32";
  if (dtype == "<i8") return "int64";
  if (dtype == "<u1" || dtype == "|u1") return "uint8";
  if (dtype == "<u2") return "uint16";
  if (dtype == "<u4") return "uint32";
  if (dtype == "<u8") return "uint64";
  if (dtype == "<f2") return "float16";
  if (dtype == "<f4") return "float32";
  if (dtype == "<f8") return "float64";
  if (dtype == "|b1") return "bool";
  if (dtype == "<c8") return "complex64";
  if (dtype == "<c16") return "complex128";
  return absl::InvalidArgumentError("Unknown Zarr V2 dtype: " + dtype);
}

/**
 * @brief Reads the stored user attributes of a Variable from its kvstore.
 *
 * V2 stores keep them in "<variable>/.zattrs" and V3 stores in
 * "<variable>/zarr.json" under "attributes". The stored form is authoritative
 * for "statsV1"/"unitsV1"/"attributes" because the in-memory UserAttributes
 * flatten unitsV1 objects (e.g. {"speed": "m/s"} becomes "m/s"), a form the
 * creation schema rejects.
 * @param var The Variable to read from.
 * @param version The Zarr version of the underlying store.
 * @return The stored attributes object; a missing attribute file yields an
 * empty object. Read and parse errors are propagated.
 */
inline Result<nlohmann::json> ReadStoredAttributes(
    const Variable<>& var, const zarr::ZarrVersion version) {
  const tensorstore::KvStore kvstore = var.get_store().kvstore();
  // The store's kvstore path keeps its trailing slash on local file systems;
  // joining it with a leading-slash key would form an invalid "//" path.
  const char* attribute_file =
      version == zarr::ZarrVersion::kV3 ? "zarr.json" : ".zattrs";
  const std::string separator =
      kvstore.path.empty() || kvstore.path.back() == '/' ? "" : "/";
  auto read_result =
      tensorstore::kvstore::Read(kvstore, separator + attribute_file).result();
  if (!read_result.ok()) {
    return read_result.status();
  }
  if (!read_result->has_value()) {
    return nlohmann::json::object();
  }
  const auto parsed =
      nlohmann::json::parse(std::string(read_result->value), nullptr, false);
  if (parsed.is_discarded()) {
    return absl::InvalidArgumentError(
        "Failed to parse stored attributes of variable '" +
        var.get_variable_name() + "'.");
  }
  if (version == zarr::ZarrVersion::kV3) {
    if (!parsed.contains("attributes")) {
      return nlohmann::json::object();
    }
    return parsed.at("attributes");
  }
  return parsed;
}

/**
 * @brief Builds the creation-schema struct fields from a V2 numpy-style dtype
 * array (e.g. [["cdp-x", "<i4"], ["cdp-y", "<i4"]]).
 */
inline Result<nlohmann::json> StructFieldsFromV2Dtype(
    const nlohmann::json& dtype, const std::string& variable_name) {
  nlohmann::json fields = nlohmann::json::array();
  for (const nlohmann::json& pair : dtype) {
    if (!pair.is_array() || pair.size() != 2 || !pair.at(0).is_string() ||
        !pair.at(1).is_string()) {
      return absl::InvalidArgumentError(
          "Variable '" + variable_name +
          "' has a malformed V2 struct dtype entry.");
    }
    MDIO_ASSIGN_OR_RETURN(const std::string format,
                          FromZarrV2Dtype(pair.at(1).get<std::string>()));
    fields.push_back({{"name", pair.at(0)}, {"format", format}});
  }
  return nlohmann::json{{"fields", fields}};
}

/**
 * @brief Builds the creation-schema struct fields from a V3 data_type
 * descriptor ({"name": "struct", "configuration": {"fields": [...]}}).
 */
inline Result<nlohmann::json> StructFieldsFromV3DataType(
    const nlohmann::json& data_type, const std::string& variable_name) {
  if (!data_type.is_object() || !data_type.contains("configuration") ||
      !data_type.at("configuration").contains("fields")) {
    return absl::InvalidArgumentError(
        "Variable '" + variable_name +
        "' has an unsupported V3 data_type layout.");
  }
  nlohmann::json fields = nlohmann::json::array();
  for (const nlohmann::json& field :
       data_type.at("configuration").at("fields")) {
    if (!field.contains("name") || !field.contains("data_type")) {
      return absl::InvalidArgumentError(
          "Variable '" + variable_name +
          "' has a struct field without a name or data_type.");
    }
    fields.push_back(
        {{"name", field.at("name")}, {"format", field.at("data_type")}});
  }
  return nlohmann::json{{"fields", fields}};
}

/**
 * @brief Builds the creation-schema "dataType" from a Variable's zarr spec.
 *
 * Scalars map through the zarr dtype metadata (V2 numpy-style strings, V3
 * MDIO names). Structured arrays translate their per-field layout into the
 * schema's {"fields": [{"name", "format"}]} form. The top-level spec "dtype"
 * is deliberately not used: for structured arrays it is the byte view
 * ("byte"), which the creation schema rejects.
 * @param spec The Variable's zarr spec (from Variable::spec()).
 * @param version The Zarr version of the underlying store.
 * @param variable_name The Variable name, for error context.
 * @return The creation-schema dataType (a scalar name or a fields object), or
 * InvalidArgumentError for an unsupported layout.
 */
inline Result<nlohmann::json> DataTypeFromSpec(
    const nlohmann::json& spec, const zarr::ZarrVersion version,
    const std::string& variable_name) {
  const nlohmann::json& metadata = spec.at("metadata");
  if (version == zarr::ZarrVersion::kV3) {
    const nlohmann::json& data_type = metadata.at("data_type");
    if (data_type.is_string()) {
      return data_type;
    }
    return StructFieldsFromV3DataType(data_type, variable_name);
  }
  const nlohmann::json& dtype = metadata.at("dtype");
  if (dtype.is_string()) {
    return FromZarrV2Dtype(dtype.get<std::string>());
  }
  if (dtype.is_array()) {
    return StructFieldsFromV2Dtype(dtype, variable_name);
  }
  return absl::InvalidArgumentError("Variable '" + variable_name +
                                    "' has an unsupported V2 dtype.");
}

/**
 * @brief Builds the creation-schema Blosc compressor from a zarr Blosc
 * configuration.
 *
 * The V2 (numcodecs) integer shuffle form is translated to the schema's
 * string enum; the V3 form already uses the string enum and passes through.
 * @param config The Blosc configuration (cname, clevel, shuffle, blocksize,
 * optional typesize).
 * @param variable_name The Variable name, for error context.
 * @return The creation-schema compressor object, or InvalidArgumentError when
 * a required key is missing.
 */
inline Result<nlohmann::json> BloscCompressorFromConfig(
    const nlohmann::json& config, const std::string& variable_name) {
  for (const auto* key : {"cname", "clevel", "shuffle", "blocksize"}) {
    if (!config.contains(key)) {
      return absl::InvalidArgumentError("Blosc configuration of variable '" +
                                        variable_name + "' is missing key '" +
                                        key + "'.");
    }
  }
  nlohmann::json compressor = {
      {"name", "blosc"},
      {"cname", config.at("cname")},
      {"clevel", config.at("clevel")},
      {"shuffle", blosc_shuffle_to_string(config.at("shuffle"))},
      {"blocksize", config.at("blocksize")}};
  if (config.contains("typesize")) {
    compressor["typesize"] = config.at("typesize");
  }
  return compressor;
}

/**
 * @brief Builds the creation-schema "compressor" from a Variable's zarr spec.
 *
 * V2 stores express compression as metadata.compressor (numcodecs form, null
 * when uncompressed); V3 stores as a metadata.codecs pipeline ([bytes] alone
 * means uncompressed, [bytes, blosc] means Blosc). Only Blosc is supported by
 * the creation path (transform_compressor), so any other codec is reported
 * instead of being silently dropped.
 * @param spec The Variable's zarr spec (from Variable::spec()).
 * @param version The Zarr version of the underlying store.
 * @param variable_name The Variable name, for error context.
 * @return The creation-schema compressor object, null when the Variable is
 * uncompressed, or InvalidArgumentError for an unsupported codec.
 */
inline Result<nlohmann::json> CompressorFromSpec(
    const nlohmann::json& spec, const zarr::ZarrVersion version,
    const std::string& variable_name) {
  const nlohmann::json& metadata = spec.at("metadata");
  if (version == zarr::ZarrVersion::kV3) {
    if (!metadata.contains("codecs")) {
      return absl::InvalidArgumentError("Variable '" + variable_name +
                                        "' has no codecs pipeline.");
    }
    for (const nlohmann::json& codec : metadata.at("codecs")) {
      if (!codec.is_object() || !codec.contains("name")) {
        return absl::InvalidArgumentError("Variable '" + variable_name +
                                          "' has a malformed codec.");
      }
      if (codec.at("name") == "bytes") {
        continue;  // Endianness codec, always present.
      }
      if (codec.at("name") != "blosc") {
        return absl::InvalidArgumentError(
            "Variable '" + variable_name + "' uses codec '" +
            codec.at("name").get<std::string>() +
            "', which the creation schema does not support.");
      }
      if (!codec.contains("configuration")) {
        return absl::InvalidArgumentError(
            "Variable '" + variable_name +
            "' has a blosc codec without configuration.");
      }
      return BloscCompressorFromConfig(codec.at("configuration"),
                                       variable_name);
    }
    return nlohmann::json();  // [bytes] only: uncompressed.
  }
  if (!metadata.contains("compressor") || metadata.at("compressor").is_null()) {
    return nlohmann::json();  // Uncompressed.
  }
  const nlohmann::json& compressor = metadata.at("compressor");
  if (!compressor.contains("id") || compressor.at("id") != "blosc") {
    return absl::InvalidArgumentError("Variable '" + variable_name +
                                      "' uses a compressor the creation "
                                      "schema does not support.");
  }
  return BloscCompressorFromConfig(compressor, variable_name);
}

/**
 * @brief Reads the chunk grid name from a Variable's zarr spec.
 *
 * V3 specs carry it in metadata.chunk_grid.name; V2 "chunks" arrays are
 * regular grids by definition, so "regular" is returned for them.
 */
inline std::string ChunkGridNameFromSpec(const nlohmann::json& spec,
                                         const zarr::ZarrVersion version) {
  if (version == zarr::ZarrVersion::kV3) {
    const nlohmann::json& metadata = spec.at("metadata");
    if (metadata.contains("chunk_grid") &&
        metadata.at("chunk_grid").contains("name")) {
      return metadata.at("chunk_grid").at("name").get<std::string>();
    }
  }
  return "regular";
}

/**
 * @brief Builds the creation-schema "dimensions" for a Variable.
 *
 * Dimension coordinates (rank 1, name matching the dimension label) use the
 * object form [{"name", "size"}] so the create path registers the dimension;
 * every other variable uses the string form. The trailing unlabeled byte axis
 * of structured arrays is not part of the logical schema and is dropped.
 * @param var The Variable to serialize.
 * @return The creation-schema dimensions entry, or InvalidArgumentError when
 * a dimension is unlabeled in a way the schema cannot express.
 */
inline Result<nlohmann::json> DimensionsFromVariable(const Variable<>& var) {
  const std::string& name = var.get_variable_name();
  auto dimensions_view = var.dimensions();
  std::vector<std::string_view> labels(dimensions_view.labels().begin(),
                                       dimensions_view.labels().end());
  std::vector<tensorstore::Index> shape(dimensions_view.shape().begin(),
                                        dimensions_view.shape().end());
  // Drop the trailing byte axis of structured arrays (unlabeled).
  while (!labels.empty() && labels.back().empty()) {
    labels.pop_back();
    shape.pop_back();
  }
  for (const std::string_view& label : labels) {
    if (label.empty()) {
      return absl::InvalidArgumentError(
          "Variable '" + name +
          "' has an unlabeled dimension that is not "
          "the trailing byte axis; the creation schema cannot express it.");
    }
  }
  if (labels.size() == 1 && labels.front() == name) {
    // Dimension coordinate: the object form registers name and size.
    nlohmann::json dimension = {{"name", name}, {"size", shape.front()}};
    return nlohmann::json::array({dimension});
  }
  return nlohmann::json(std::vector<std::string>(labels.begin(), labels.end()));
}

/**
 * @brief Serializes one Variable into a creation-schema variable entry.
 *
 * The zarr spec supplies the dataType, dimensions and chunk grid; the stored
 * attributes ("statsV1"/"unitsV1"/"attributes") are read from the kvstore
 * because the in-memory forms flatten unitsV1 objects (see
 * ReadStoredAttributes).
 * @param var The Variable to serialize.
 * @param coordinates The non-dimension coordinate names of the Variable.
 * @param defaults Whether to include default values in the spec
 * serialization.
 * @return The creation-schema variable entry, or an error.
 */
inline Result<nlohmann::json> VariableToCreationJson(
    const Variable<>& var, const std::vector<std::string>& coordinates,
    const IncludeDefaults defaults) {
  const std::string& name = var.get_variable_name();

  auto spec_result = var.spec();
  if (!spec_result.ok()) {
    return spec_result.status();
  }
  auto json_result = spec_result.value().ToJson(defaults);
  if (!json_result.ok()) {
    return json_result.status();
  }
  const nlohmann::json spec = json_result.value();
  const zarr::ZarrVersion version = zarr::GetVersionFromSpec(spec);

  nlohmann::json entry;
  entry["name"] = name;
  MDIO_ASSIGN_OR_RETURN(entry["dataType"],
                        DataTypeFromSpec(spec, version, name));
  MDIO_ASSIGN_OR_RETURN(entry["dimensions"], DimensionsFromVariable(var));

  if (!var.get_long_name().empty()) {
    entry["longName"] = var.get_long_name();
  }

  MDIO_ASSIGN_OR_RETURN(const nlohmann::json compressor,
                        CompressorFromSpec(spec, version, name));
  if (!compressor.is_null()) {
    entry["compressor"] = compressor;
  }

  nlohmann::json metadata_block;
  MDIO_ASSIGN_OR_RETURN(const auto chunk_shape, var.get_chunk_shape());
  metadata_block["chunkGrid"] = {
      {"name", ChunkGridNameFromSpec(spec, version)},
      {"configuration", {{"chunkShape", chunk_shape}}}};
  MDIO_ASSIGN_OR_RETURN(const nlohmann::json stored_attributes,
                        ReadStoredAttributes(var, version));
  for (const auto* attribute_key : {"statsV1", "unitsV1", "attributes"}) {
    if (stored_attributes.contains(attribute_key) &&
        !stored_attributes.at(attribute_key).is_null()) {
      metadata_block[attribute_key] = stored_attributes.at(attribute_key);
    }
  }
  entry["metadata"] = metadata_block;

  if (!coordinates.empty()) {
    entry["coordinates"] = coordinates;
  }
  return entry;
}

// ==========================================================================
// Creation-JSON header variable translation
// ==========================================================================

/**
 * @brief Normalizes a V2 numpy typestring into the creation-schema form.
 *
 * Accepts the optional numpy byte-order prefix ("<", ">", "|", "="). The
 * count must match the creation schema's "^[SU][1-9][0-9]*$" item form (no
 * leading zero), so "U0"/"U01" are rejected.
 * @param typestr The raw V2 "dtype" string (e.g. "<U40", "|S8").
 * @return The creation form ("U40", "S8"), or an error.
 */
inline Result<std::string> HeaderCreationDtypeFromV2Typestr(
    const std::string& typestr) {
  size_t pos = 0;
  if (!typestr.empty() && (typestr[0] == '<' || typestr[0] == '>' ||
                           typestr[0] == '|' || typestr[0] == '=')) {
    pos = 1;
  }
  if (pos >= typestr.size()) {
    return absl::InvalidArgumentError("V2 header dtype '" + typestr +
                                      "' has no kind character.");
  }
  const char kind = typestr[pos];
  if (kind != 'U' && kind != 'S') {
    return absl::InvalidArgumentError(
        "V2 header dtype '" + typestr +
        "' is not a U/S string type; the creation schema cannot express it.");
  }
  const std::string count = typestr.substr(pos + 1);
  if (count.empty() ||
      count.find_first_not_of("0123456789") != std::string::npos ||
      count[0] == '0') {
    return absl::InvalidArgumentError("V2 header dtype '" + typestr +
                                      "' has an invalid item count.");
  }
  return std::string(1, kind) + count;
}

/**
 * @brief Validates a creation-schema header dataType string.
 *
 * The strict creation form: "U<n>"/"S<n>" (n >= 1, no leading zero) or
 * "V240". The creation schema enforces the same pattern; this is the
 * defense-in-depth re-check for direct internal calls.
 */
inline Result<std::string> ValidateHeaderCreationDtype(
    const std::string& dtype) {
  if (dtype == "V240") {
    return dtype;
  }
  if (dtype.size() < 2 || (dtype[0] != 'U' && dtype[0] != 'S')) {
    return absl::InvalidArgumentError(
        "Header dataType '" + dtype +
        "' is not supported: expected \"U<n>\", \"S<n>\" or \"V240\".");
  }
  const std::string count = dtype.substr(1);
  if (count.empty() ||
      count.find_first_not_of("0123456789") != std::string::npos ||
      count[0] == '0') {
    return absl::InvalidArgumentError(
        "Header dataType '" + dtype +
        "' has an invalid item count: expected \"U<n>\"/\"S<n>\" with n >= 1.");
  }
  return dtype;
}

/**
 * @brief Creation-schema header dataType from the on-disk dtype.
 *
 * Implements the header dtype mapping table
 * (docs/api-gap-header-variables-json.md):
 *   - V2 read: "<Un"/">Un"/"|Un"/"=Un" and the S equivalents -> "U<n>"/"S<n>"
 *     (byte-order prefix stripped).
 *   - V3 read (dtype_on_disk is the data_type "name"):
 *     "fixed_length_utf32" + length_bytes = 4*n exactly -> "U<n>";
 *     "raw_bytes" -> "V240"; every other V3 name (fixed_length_ascii,
 *     string, variable_length_utf8, null_terminated_bytes,
 *     variable_length_bytes, numpy.datetime64, numpy.timedelta64, ...) is
 *     unrepresentable and errors loudly.
 * @param dtype_on_disk V2 numpy typestring, or the V3 data_type name.
 * @param version The Zarr version the dtype was discovered under.
 * @param length_bytes The V3 "fixed_length_utf32" configuration value; only
 *                     consulted for V3.
 * @return The creation dataType JSON string, or InvalidArgumentError when
 *         the dtype has no v1 creation representation.
 */
inline Result<nlohmann::json> HeaderDataTypeToCreation(
    const std::string& dtype_on_disk, zarr::ZarrVersion version,
    std::optional<uint64_t> length_bytes = std::nullopt) {
  if (version == zarr::ZarrVersion::kV2) {
    auto typestr = HeaderCreationDtypeFromV2Typestr(dtype_on_disk);
    if (!typestr.ok()) {
      return typestr.status();
    }
    return nlohmann::json(typestr.value());
  }
  if (dtype_on_disk == "fixed_length_utf32") {
    if (!length_bytes.has_value() || *length_bytes == 0 ||
        *length_bytes % 4 != 0) {
      return absl::InvalidArgumentError(
          "V3 header data type 'fixed_length_utf32' with length_bytes " +
          (length_bytes.has_value() ? std::to_string(*length_bytes)
                                    : std::string("missing")) +
          " is not representable: length_bytes must be 4*n with n >= 1.");
    }
    return nlohmann::json("U" + std::to_string(*length_bytes / 4));
  }
  if (dtype_on_disk == "raw_bytes") {
    return nlohmann::json("V240");
  }
  return absl::InvalidArgumentError(
      "V3 header data type '" + dtype_on_disk +
      "' is not representable in the v1 creation schema (supported: "
      "fixed_length_utf32 with length_bytes = 4*n, raw_bytes).");
}

/**
 * @brief On-disk header dtype from a creation-schema dataType string.
 *
 * Inverse of HeaderDataTypeToCreation:
 *   - V2 write: "U<n>" -> "<Un", "S<n>" -> "|Sn"; "V240" has no V2
 *     representation (the Python raw-headers feature is V3-only) and errors.
 *   - V3 write: "U<n>" -> {"name": "fixed_length_utf32",
 *     "configuration": {"length_bytes": 4*n}}; "V240" -> {"name":
 *     "raw_bytes"}; "S<n>" is rejected in v1 because no real store pins the
 *     "fixed_length_ascii" on-disk configuration yet.
 * @param dtype_creation The creation dataType ("U<n>", "S<n>" or "V240").
 * @param version The Zarr version to target.
 * @return The on-disk dtype (V2 typestring or V3 data_type object), or an
 *         error when the mapping does not exist.
 */
/**
 * @brief The byte length of the "V240" raw-bytes header dtype.
 *
 * The creation schema pins the raw_bytes family to exactly 240 bytes (the
 * SEG-Y trace header size), so the on-disk data_type carries the matching
 * configuration for zarr-python to parse.
 */
constexpr uint64_t kRawBytesLengthBytes = 240;

inline Result<nlohmann::json> HeaderDataTypeFromCreation(
    const std::string& dtype_creation, zarr::ZarrVersion version) {
  auto validated = ValidateHeaderCreationDtype(dtype_creation);
  if (!validated.ok()) {
    return validated.status();
  }
  if (version == zarr::ZarrVersion::kV2) {
    if (dtype_creation == "V240") {
      return absl::InvalidArgumentError(
          "Header dataType 'V240' has no V2 representation: the raw_bytes "
          "data type is a Zarr V3 feature.");
    }
    const std::string typestr =
        (dtype_creation[0] == 'U' ? "<" : "|") + dtype_creation;
    return nlohmann::json(typestr);
  }
  if (dtype_creation[0] == 'S') {
    return absl::InvalidArgumentError(
        "Header dataType '" + dtype_creation +
        "' cannot be created on a Zarr V3 store: no on-disk pin exists for "
        "the fixed_length_ascii configuration yet.");
  }
  if (dtype_creation == "V240") {
    return nlohmann::json(
        {{"name", "raw_bytes"},
         {"configuration", {{"length_bytes", kRawBytesLengthBytes}}}});
  }
  // Checked parse: the creation schema pattern admits arbitrarily large
  // counts, so std::stoull would either throw std::out_of_range (uncaught,
  // e.g. "U99999999999999999999999") or the *4 below would silently wrap
  // around 2^64 (e.g. "U4611686018427387904" -> length_bytes 0). Both must
  // surface as InvalidArgumentError instead.
  uint64_t count = 0;
  if (!absl::SimpleAtoi(dtype_creation.substr(1), &count) || count == 0) {
    return absl::InvalidArgumentError(
        "Header dataType '" + dtype_creation +
        "' has an unrepresentable item count: expected a positive integer "
        "that fits in 64 bits.");
  }
  constexpr uint64_t kUtf32BytesPerElement = 4;
  if (count > std::numeric_limits<uint64_t>::max() / kUtf32BytesPerElement) {
    return absl::InvalidArgumentError(
        "Header dataType '" + dtype_creation +
        "' is not representable: length_bytes = " +
        std::to_string(kUtf32BytesPerElement) + " * " + std::to_string(count) +
        " overflows the 64-bit range.");
  }
  const uint64_t length_bytes = count * kUtf32BytesPerElement;
  return nlohmann::json({{"name", "fixed_length_utf32"},
                         {"configuration", {{"length_bytes", length_bytes}}}});
}

/**
 * @brief Resolves the fill value a CREATED header persists for its V3
 * data_type.
 *
 * Parity with mdio-python's `_get_fill_value` and the JSON forms zarr-python
 * 3.1.3 itself persists (verified by opening created stores with
 * zarr-python/xarray):
 *   - fixed_length_utf32 (U<n>): the empty string; zarr-python requires a
 *     concrete string fill and rejects null on open.
 *   - raw_bytes (V240): the byte-string fill b"\\x00" * length_bytes,
 *     which zarr-python persists base64-encoded.
 *
 * Created headers only ever carry these two data_type families
 * (HeaderDataTypeFromCreation produces exactly these), so the fallback for
 * any other name keeps the schema-legal null of the pre-parity form.
 */
inline nlohmann::json CreatedHeaderV3FillValue(
    const nlohmann::json& data_type) {
  const std::string name = zarr::v3::GetDataTypeName(data_type);
  if (name == "fixed_length_utf32") {
    return nlohmann::json("");
  }
  if (name == "raw_bytes") {
    uint64_t length_bytes = kRawBytesLengthBytes;
    if (data_type.is_object() && data_type.contains("configuration") &&
        data_type["configuration"].is_object() &&
        data_type["configuration"].contains("length_bytes") &&
        data_type["configuration"]["length_bytes"].is_number_integer()) {
      length_bytes = data_type["configuration"]["length_bytes"].get<uint64_t>();
    }
    return encode_base64(std::string(length_bytes, '\0'));
  }
  // Unreachable through the creation path; keep the schema-legal null.
  return nlohmann::json(nullptr);
}

/**
 * @brief Builds the complete V3 "zarr.json" metadata for a created header.
 *
 * The create path persists "_mdio_array_metadata" verbatim (zarr_v3.h
 * BuildHeaderOnlyArrayMetadata), so the blob must be a complete, valid V3
 * array document, not a minimal stub. Mirrors the on-disk forms the
 * DatasetMetadataOnlyOpenTest fixtures pin. chunks equal the shape (full
 * over-partitioning is the convention for tiny metadata-only arrays) and
 * fill_value follows the mdio-python/zarr-python parity (never null for the
 * supported U<n>/V240 families).
 */
inline nlohmann::json BuildCreatedHeaderArrayMetadata(
    const nlohmann::json& shape, const std::vector<std::string>& labels,
    const nlohmann::json& data_type, const nlohmann::json& attrs) {
  nlohmann::json metadata = {
      {"zarr_format", 3},
      {"node_type", "array"},
      {"shape", shape},
      {"data_type", data_type},
      {"chunk_grid",
       {{"name", "regular"}, {"configuration", {{"chunk_shape", shape}}}}},
      {"chunk_key_encoding",
       {{"name", "default"}, {"configuration", {{"separator", "/"}}}}},
      {"fill_value", CreatedHeaderV3FillValue(data_type)},
      {"codecs", nlohmann::json::array({{{"name", "bytes"}}})},
      {"attributes", attrs}};
  if (!labels.empty()) {
    metadata["dimension_names"] = labels;
  }
  return metadata;
}

/**
 * @brief Resolves the fill value a CREATED header persists for its V2
 * numpy typestring.
 *
 * The rule set is set_fill_value's (:484): the kScalarFill map plus a
 * version-dependent bool rule, with everything else null. The U/S string
 * families are not in the map, so a created V2 header persists the
 * schema-legal null. This is also what the ecosystem itself persists for
 * V2 string arrays (xarray's to_zarr writes fill_value null) and the only
 * form xarray reads back with the correct <Un dtype: a concrete "" fill
 * makes xarray materialize object/nan (verified against zarr-python 3.1.3
 * and xarray 2025.10.1). Zarr V2 does not require a fill value, unlike V3,
 * whose utf32/raw_bytes families carry the concrete parity fills.
 */
inline nlohmann::json CreatedHeaderV2FillValue(const std::string& typestr) {
  (void)typestr;
  return nlohmann::json(nullptr);
}

/**
 * @brief Builds the complete V2 ".zarray" metadata for a created header.
 *
 * The V2 create path persists "_mdio_zarray" verbatim (zarr_v2.h
 * BuildHeaderOnlyZarray passes it through; GetZarray rejects string dtypes),
 * so the blob must be a complete, valid V2 .zarray document with the
 * mdio-python parity fill (never an ad-hoc null for the U/S families).
 */
inline nlohmann::json BuildCreatedHeaderZarray(const nlohmann::json& shape,
                                               const std::string& dtype) {
  return {{"zarr_format", 2},
          {"shape", shape},
          {"chunks", shape},
          {"dtype", dtype},
          {"compressor", nullptr},
          {"fill_value", CreatedHeaderV2FillValue(dtype)},
          {"order", "C"},
          {"filters", nullptr},
          {"dimension_separator", "/"}};
}

/**
 * @brief Translates one creation-schema headerVariables entry into the
 * internal header-only spec that HeaderVariable::FromSpec consumes.
 *
 * The fabricated internal spec carries the complete on-disk metadata forms
 * (see BuildCreatedHeaderArrayMetadata / BuildCreatedHeaderZarray) because
 * the create path persists those blobs verbatim. The kvstore path always
 * ends in the entry name, which is how FromSpec derives the variable name.
 * A stored long_name equal to the variable name is not re-emitted by the
 * serializer (FromSpec defaults it), so longName is only injected when the
 * entry carries it.
 * @param entry A schema-valid headerVariables entry.
 * @param dimensionMap The dataset dimensions registered by the variables.
 * @param path The dataset path (kvstore location is resolved from it).
 * @param version The Zarr version to target.
 * @return The internal header-only spec, or InvalidArgumentError for an
 *         unregistered dimension label, a non-string dimension, or an
 *         unrepresentable dataType.
 */
inline tensorstore::Result<nlohmann::json> HeaderSpecFromCreation(
    const nlohmann::json& entry,
    const std::unordered_map<std::string, uint64_t>& dimensionMap,
    const std::string& path, zarr::ZarrVersion version) {
  if (!entry.contains("name") || !entry["name"].is_string()) {
    return absl::InvalidArgumentError(
        "Header variable entry is missing a string \"name\".");
  }
  const std::string name = entry["name"].get<std::string>();
  if (!entry.contains("dimensions") || !entry["dimensions"].is_array()) {
    return absl::InvalidArgumentError("Header variable '" + name +
                                      "' is missing a \"dimensions\" array.");
  }
  std::vector<std::string> labels;
  for (const auto& dimension : entry["dimensions"]) {
    if (!dimension.is_string()) {
      return absl::InvalidArgumentError(
          "Header variable '" + name +
          "' has a non-string dimension label; the creation schema only "
          "accepts the string-label form.");
    }
    labels.push_back(dimension.get<std::string>());
  }
  nlohmann::json shape = nlohmann::json::array();
  for (const auto& label : labels) {
    const auto it = dimensionMap.find(label);
    if (it == dimensionMap.end()) {
      return absl::InvalidArgumentError(
          "Header variable '" + name + "' references dimension '" + label +
          "' which is not registered by the dataset variables or the root "
          "dimensions catalog.");
    }
    shape.push_back(it->second);
  }
  if (!entry.contains("dataType") || !entry["dataType"].is_string()) {
    return absl::InvalidArgumentError("Header variable '" + name +
                                      "' is missing a string \"dataType\".");
  }
  auto data_type =
      HeaderDataTypeFromCreation(entry["dataType"].get<std::string>(), version);
  if (!data_type.ok()) {
    return absl::InvalidArgumentError(
        "Header variable '" + name +
        "': " + std::string(data_type.status().message()));
  }

  MDIO_ASSIGN_OR_RETURN(auto loc, zarr::ResolveKvStoreLocation(path));
  nlohmann::json attrs = nlohmann::json::object();
  if (entry.contains("metadata") && entry["metadata"].is_object() &&
      entry["metadata"].contains("attributes") &&
      entry["metadata"]["attributes"].is_object()) {
    attrs = entry["metadata"]["attributes"];
  }
  if (entry.contains("longName") && entry["longName"].is_string()) {
    attrs["long_name"] = entry["longName"];
  }

  nlohmann::json spec = {{"_mdio_header_only", true},
                         {"driver", version == zarr::ZarrVersion::kV3
                                        ? std::string(zarr::v3::kDriverName)
                                        : std::string(zarr::v2::kDriverName)},
                         {"kvstore", zarr::BuildKvStoreSpec(loc, name)}};
  if (version == zarr::ZarrVersion::kV3) {
    spec["_mdio_array_metadata"] = BuildCreatedHeaderArrayMetadata(
        shape, labels, data_type.value(), attrs);
  } else {
    spec["_mdio_zarray"] =
        BuildCreatedHeaderZarray(shape, data_type.value().get<std::string>());
    // The fabricated _ARRAY_DIMENSIONS always mirrors the entry's declared
    // dimensions so the store metadata stays self-consistent.
    if (!labels.empty()) {
      attrs["_ARRAY_DIMENSIONS"] = labels;
    }
    spec["_mdio_zattrs"] = attrs;
  }
  return spec;
}

/**
 * @brief Serializes one header variable into a creation-schema
 * headerVariables entry.
 *
 * Mirrors VariableToCreationJson but is sourced purely from live header
 * state: name, dtype, dimensions, long name and the published attributes.
 * The entry never carries kvstore, driver, store-only "_mdio_" keys, chunks
 * or compressor keys --
 * ToCommitJson() remains the store/commit form and is not reused. The
 * stored long_name defaults to the variable name (FromSpec), so longName is
 * emitted only when it differs; a store-carried long_name equal to the name
 * is lost on re-create (documented limitation). Physical layout (chunk
 * grid, compressor, codecs) is deliberately not part of the v1 creation
 * form, so a discovered header's storage layout is not carried.
 * @param header The header variable to serialize.
 * @return The creation-schema entry, or InvalidArgumentError when the
 *         header's dtype is not representable in the v1 creation schema or
 *         when a shaped header carries missing/empty dimension labels (the
 *         reader could not re-input such an entry).
 */
inline Result<nlohmann::json> HeaderVariableToCreationJson(
    const HeaderVariable<>& header) {
  const std::string& name = header.get_variable_name();
  const zarr::ZarrVersion version = header.zarr_version();

  nlohmann::json entry;
  entry["name"] = name;

  std::optional<uint64_t> length_bytes;
  if (version == zarr::ZarrVersion::kV3) {
    const nlohmann::json& array_metadata = header.get_array_metadata();
    if (array_metadata.contains("data_type") &&
        array_metadata["data_type"].is_object() &&
        array_metadata["data_type"].contains("configuration") &&
        array_metadata["data_type"]["configuration"].is_object() &&
        array_metadata["data_type"]["configuration"].contains("length_bytes")) {
      const nlohmann::json& length_bytes_value =
          array_metadata["data_type"]["configuration"]["length_bytes"];
      // Store metadata is external input: a non-integer length_bytes must
      // surface as a Result error -- never an uncaught nlohmann get<>()
      // throw (string/bool/null), never a silent float truncation
      // (8.5 -> "U2") and never a negative reinterpretation as a huge
      // unsigned count. Strict-integer matches the root-catalog reader.
      if (!length_bytes_value.is_number_integer() || length_bytes_value <= 0) {
        return absl::InvalidArgumentError(
            "Header variable '" + name +
            "': \"length_bytes\" must be a positive integer, got " +
            length_bytes_value.dump() + ".");
      }
      length_bytes = length_bytes_value.get<uint64_t>();
    }
  }
  auto data_type =
      HeaderDataTypeToCreation(header.get_dtype_name(), version, length_bytes);
  if (!data_type.ok()) {
    return absl::InvalidArgumentError(
        "Header variable '" + name +
        "': " + std::string(data_type.status().message()));
  }
  entry["dataType"] = data_type.value();

  nlohmann::json labels = nlohmann::json::array();
  for (const auto& label : header.dimensions().labels()) {
    labels.push_back(std::string(label));
  }
  // A shaped header whose dimensions are unlabeled (e.g. a foreign store
  // without dimension_names/_ARRAY_DIMENSIONS) must not be serialized: the
  // reader resolves sizes from the label list, so an entry carrying empty
  // labels would be rejected on re-input (unknown label "") and an entry
  // carrying fewer labels than the rank would silently re-create a lower-rank
  // header. Scalar headers (rank 0) legitimately serialize as [].
  const std::size_t header_rank = header.rank();
  if (header_rank > 0) {
    bool labels_usable = labels.size() == header_rank;
    for (const auto& label : labels) {
      if (label.get<std::string>().empty()) {
        labels_usable = false;
      }
    }
    if (!labels_usable) {
      return absl::InvalidArgumentError(
          "Header variable '" + name + "' has rank " +
          std::to_string(header_rank) +
          " but its dimension labels are missing or empty; the creation "
          "schema cannot represent an unlabeled shaped header.");
    }
  }
  entry["dimensions"] = labels;

  if (header.get_long_name() != name) {
    entry["longName"] = header.get_long_name();
  }

  const nlohmann::json reduced_metadata = header.getReducedMetadata();
  nlohmann::json attrs = header.BuildPublishAttrs();
  if (reduced_metadata.contains("dimension_names")) {
    attrs["dimension_names"] = reduced_metadata["dimension_names"];
  }
  nlohmann::json metadata_block;
  metadata_block["attributes"] = attrs;
  entry["metadata"] = metadata_block;
  return entry;
}

}  // namespace internal
}  // namespace mdio

#endif  // MDIO_DATASET_FACTORY_H_
