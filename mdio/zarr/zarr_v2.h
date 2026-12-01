// Copyright 2026 TGS

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at

//    http://www.apache.org/licenses/LICENSE-2.0

// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef MDIO_ZARR_ZARR_V2_H_
#define MDIO_ZARR_ZARR_V2_H_

#include <cctype>
#include <memory>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "mdio/impl.h"
#include "mdio/zarr/zarr_driver.h"
#include "tensorstore/driver/zarr/dtype.h"
#include "tensorstore/driver/zarr/metadata.h"
#include "tensorstore/kvstore/kvstore.h"
#include "tensorstore/kvstore/operations.h"
#include "tensorstore/util/future.h"

// clang-format off
#include <nlohmann/json.hpp>  // NOLINT
// clang-format on

namespace mdio {
namespace zarr {
namespace v2 {

/**
 * @brief Gets the Zarr V2 driver name.
 * @return constexpr std::string_view The driver name.
 */
constexpr std::string_view kDriverName = "zarr";

/**
 * @brief The Zarr format version for V2.
 */
constexpr int kZarrFormat = 2;

/**
 * @brief The consolidated metadata format version.
 */
constexpr int kConsolidatedFormat = 1;

/**
 * @brief Retrieves the .zarray JSON metadata from the given metadata.
 *
 * This function derives the .zarray JSON metadata without actually reading it.
 *
 * @param metadata The input JSON metadata.
 * @return An `mdio::Result` containing the .zarray JSON metadata on success, or
 * an error on failure.
 */
inline Result<nlohmann::json> GetZarray(const ::nlohmann::json& metadata) {
  auto json = metadata;
  if (!json.contains("metadata")) {
    json["metadata"] = nlohmann::json::object();
    json["metadata"]["attributes"] = nlohmann::json::object();
  }

  auto& meta = json["metadata"];
  nlohmann::json zarray;

  zarray["order"] = GetJsonString(meta, "order", "C");
  zarray["filters"] = GetJsonValue(meta, "filters", nullptr);
  zarray["fill_value"] = GetJsonValue(meta, "fill_value", nullptr);
  zarray["zarr_format"] = GetJsonValue(meta, "zarr_format", kZarrFormat);
  if (!meta.contains("chunks") && meta.contains("shape")) {
    zarray["chunks"] = meta["shape"];
  } else {
    zarray["chunks"] = GetJsonValue(meta, "chunks", nullptr);
  }
  zarray["compressor"] = GetJsonValue(meta, "compressor", nullptr);
  zarray["dimension_separator"] =
      GetJsonString(meta, "dimension_separator", "/");
  zarray["shape"] = meta["shape"];
  zarray["dtype"] = meta["dtype"];

  MDIO_ASSIGN_OR_RETURN(
      auto zarr_metadata,
      tensorstore::internal_zarr::ZarrMetadata::FromJson(zarray));

  return ::nlohmann::json(zarr_metadata);
}

/**
 * @brief Extracts the field names of a Zarr V2 structured dtype.
 *
 * Zarr V2 represents structured dtypes as a numpy-style list of fields
 * (e.g. [["cdp-x", "<i4"], ["cdp-y", "<i4"]]). Parsing is delegated to
 * TensorStore so all numpy dtype variants are handled consistently.
 *
 * @param dtype The Zarr V2 "dtype" metadata value.
 * @return Field names in declaration order, or empty if not structured.
 */
inline std::vector<std::string> GetStructFieldNames(
    const nlohmann::json& dtype) {
  std::vector<std::string> names;
  auto parsed = tensorstore::internal_zarr::ParseDType(dtype);
  if (parsed.ok() && parsed.value().has_fields) {
    for (const auto& field : parsed.value().fields) {
      names.push_back(field.name);
    }
  }
  return names;
}

/**
 * @brief Reports whether a Zarr V2 dtype is a metadata-only dtype.
 *
 * Mirrors the Zarr V3 behavior: Python `mdio` stores some variables (e.g. the
 * SEG-Y file header) using string/bytes/datetime dtypes whose content lives in
 * the variable attributes rather than in chunk data. TensorStore's zarr driver
 * cannot open these, so they are treated as metadata-only header variables
 * during discovery instead of failing the whole dataset open.
 *
 * Zarr V2 dtypes are numpy typestrings such as "<f4", "|b1", "<U40", "|S8",
 * "|O" or "<M8[ns]". The numpy "kind" character identifies the metadata-only
 * families: U (unicode), S (byte string), O (object/variable-length),
 * M (datetime64) and m (timedelta64). Numeric kinds (b/i/u/f/c) and structured
 * (record) dtypes are openable and never metadata-only.
 *
 * @param dtype The Zarr V2 "dtype" metadata value.
 * @return True if the dtype cannot be opened as a tensorstore array.
 */
inline bool IsMetadataOnlyDataType(const nlohmann::json& dtype) {
  // Structured/record dtypes are represented as arrays of fields and are
  // openable (handled via open_as_void elsewhere).
  if (!dtype.is_string()) {
    return false;
  }
  const std::string typestr = dtype.get<std::string>();
  for (char c : typestr) {
    if (std::isalpha(static_cast<unsigned char>(c))) {
      // First alphabetic character is the numpy kind character.
      switch (c) {
        case 'U':  // unicode string (UTF-32)
        case 'S':  // byte string
        case 'O':  // python object / variable-length
        case 'M':  // datetime64
        case 'm':  // timedelta64
          return true;
        default:
          return false;
      }
    }
  }
  return false;
}

/**
 * @brief Creates the .zgroup JSON for Zarr V2.
 * @return nlohmann::json The .zgroup content.
 */
inline nlohmann::json CreateZgroup() {
  nlohmann::json zgroup;
  zgroup["zarr_format"] = kZarrFormat;
  return zgroup;
}

/**
 * @brief Prepares variable attributes JSON for .zattrs file.
 *
 * @param json The variable JSON specification.
 * @return nlohmann::json The prepared attributes.
 */
inline nlohmann::json PrepareVariableAttributes(const nlohmann::json& json) {
  nlohmann::json fixedJson = json["attributes"];
  fixedJson["_ARRAY_DIMENSIONS"] = fixedJson["dimension_names"];
  fixedJson.erase("dimension_names");

  // We do not want to be serializing the variable_name
  if (fixedJson.contains("variable_name")) {
    fixedJson.erase("variable_name");
  }
  if (fixedJson.contains("long_name") &&
      fixedJson["long_name"].get<std::string>() == "") {
    fixedJson.erase("long_name");
  }
  if (fixedJson.contains("metadata")) {
    if (fixedJson["metadata"].contains("chunkGrid")) {
      fixedJson["metadata"].erase("chunkGrid");
    }
    for (auto& item : fixedJson["metadata"].items()) {
      fixedJson[item.key()] = std::move(item.value());
    }
    fixedJson.erase("metadata");
  }
  // Case where an empty array of coordinates were provided
  if (fixedJson.contains("coordinates")) {
    auto coords = fixedJson["coordinates"];
    if (coords.empty() ||
        (coords.is_string() && coords.get<std::string>() == "")) {
      fixedJson.erase("coordinates");
    }
  }
  return fixedJson;
}

/**
 * @brief Extracts the consolidated .zarray metadata from a header-only spec.
 *
 * V2 consolidated metadata must preserve the original string-dtype .zarray
 * verbatim (GetZarray rejects those dtypes), so a header-only variable spec
 * has to carry it under "_mdio_zarray". Reading that key with the const
 * operator[] on a spec shaped for another version (e.g. a V3 spec carrying
 * "_mdio_array_metadata") would be undefined behavior on the missing key and
 * aborts in builds with assertions enabled. Mirrors the V3 error-status
 * pattern (zarr_v3.h BuildHeaderOnlyArrayMetadata).
 *
 * @param json The header-only variable spec.
 * @param var_name The variable name, used for error context.
 * @return The "_mdio_zarray" JSON object on success, or an error naming the
 * offending variable and spec problem.
 */
inline Result<nlohmann::json> BuildHeaderOnlyZarray(
    const nlohmann::json& json, const std::string& var_name) {
  auto zarray = json.find("_mdio_zarray");
  if (zarray == json.end() || !zarray->is_object()) {
    return absl::InvalidArgumentError(absl::StrCat(
        "V2 header-only variable \"", var_name,
        "\" has no valid \"_mdio_zarray\" object: header-only specs must "
        "carry the consolidated .zarray metadata (V3-shaped specs with "
        "\"_mdio_array_metadata\" are rejected here)."));
  }
  return *zarray;
}

/**
 * @brief Writes the consolidated metadata (.zmetadata) under a pre-resolved
 * store location.
 *
 * This is the decoupled form of WriteConsolidatedMetadata: the store base
 * comes from the caller instead of json_variables[0], so a commit whose
 * every variable is a modified header (empty spec vector) still rewrites
 * the root .zmetadata / .zattrs / .zgroup files.
 *
 * Header-only children additionally get their PHYSICAL per-child files
 * written here (.zarray / .zattrs), not only the consolidated entries
 * (triage CPP-3): directory-listing readers (zarr-python without
 * consolidated metadata, xarray) need the physical files. The physical
 * content is exactly the consolidated entry content, so create and commit
 * produce byte-identical stores either way.
 *
 * @param location The resolved kvstore location of the DATASET root.
 * @param dataset_metadata The metadata for the dataset.
 * @param json_variables The JSON variables (may be empty).
 * @param context Optional TensorStore context for credentials/configuration.
 * @return An `mdio::Future<void>` representing the asynchronous write.
 */
inline Future<void> WriteConsolidatedMetadataAtLocation(
    const KvStoreLocation& location, const ::nlohmann::json& dataset_metadata,
    const std::vector<::nlohmann::json>& json_variables,
    tensorstore::Context context = tensorstore::Context::Default()) {
  auto zattrs = dataset_metadata;
  ::nlohmann::json zgroup = CreateZgroup();

  // The consolidated metadata for the dataset
  ::nlohmann::json zmetadata;
  zmetadata["zarr_consolidated_format"] = kConsolidatedFormat;
  zmetadata["metadata"][".zattrs"] = zattrs;
  zmetadata["metadata"][".zgroup"] = zgroup;

  // Physical child writes for header-only specs: (key, content) pairs.
  std::vector<std::pair<std::string, nlohmann::json>> child_writes;

  for (const auto& json : json_variables) {
    // Extract variable name from path (last component)
    std::string path = json["kvstore"]["path"].get<std::string>();
    std::vector<std::string> path_parts = absl::StrSplit(path, '/');
    std::string var_name = path_parts.back();

    std::string zarray_key = var_name + "/.zarray";
    std::string zattrs_key = var_name + "/.zattrs";

    if (json.contains("_mdio_header_only") &&
        json["_mdio_header_only"].is_boolean() &&
        json["_mdio_header_only"].get<bool>()) {
      MDIO_ASSIGN_OR_RETURN(const nlohmann::json header_zarray,
                            BuildHeaderOnlyZarray(json, var_name));
      zmetadata["metadata"][zarray_key] = header_zarray;
      // CPP-3: persist the physical .zarray alongside the entry. The
      // physical keys carry a leading separator because the resolved store
      // base has no trailing slash (same convention as the root writes
      // below).
      child_writes.emplace_back("/" + zarray_key, header_zarray);
      nlohmann::json header_zattrs;
      if (json.contains("attributes")) {
        header_zattrs = json["attributes"];
      } else if (json.contains("_mdio_zattrs")) {
        header_zattrs = json["_mdio_zattrs"];
      } else {
        header_zattrs = nlohmann::json::object();
      }
      zmetadata["metadata"][zattrs_key] = header_zattrs;
      // CPP-3: persist the physical .zattrs alongside the entry.
      child_writes.emplace_back("/" + zattrs_key, header_zattrs);
      continue;
    }

    MDIO_ASSIGN_OR_RETURN(zmetadata["metadata"][zarray_key], GetZarray(json));
    zmetadata["metadata"][zattrs_key] = PrepareVariableAttributes(json);
  }

  nlohmann::json kvstore = nlohmann::json::object();
  kvstore["driver"] = location.driver;
  // The V2 keys carry a leading separator ("/.zattrs"), so the kvstore path
  // must NOT end in one: NormalizePathWithSlash's trailing slash (from
  // ResolveKvStoreLocation) would form an invalid "base//.zattrs" key.
  kvstore["path"] = NormalizePath(location.path);
  if (location.driver == "gcs" || location.driver == "s3") {
    kvstore["bucket"] = location.bucket;
  }

  auto kvs_future = tensorstore::kvstore::Open(kvstore, context);

  std::vector<tensorstore::AnyFuture> write_futures;
  write_futures.push_back(tensorstore::MapFutureValue(
      tensorstore::InlineExecutor{},
      [zattrs = std::move(zattrs)](const tensorstore::KvStore& kvs) {
        return tensorstore::kvstore::Write(kvs, "/.zattrs",
                                           absl::Cord(zattrs.dump(4)));
      },
      kvs_future));

  write_futures.push_back(tensorstore::MapFutureValue(
      tensorstore::InlineExecutor{},
      [zmetadata = std::move(zmetadata)](const tensorstore::KvStore& kvs) {
        return tensorstore::kvstore::Write(kvs, "/.zmetadata",
                                           absl::Cord(zmetadata.dump(4)));
      },
      kvs_future));

  write_futures.push_back(tensorstore::MapFutureValue(
      tensorstore::InlineExecutor{},
      [zgroup = std::move(zgroup)](const tensorstore::KvStore& kvs) {
        return tensorstore::kvstore::Write(kvs, "/.zgroup",
                                           absl::Cord(zgroup.dump(4)));
      },
      kvs_future));

  for (auto& [key, content] : child_writes) {
    write_futures.push_back(tensorstore::MapFutureValue(
        tensorstore::InlineExecutor{},
        [key, content](const tensorstore::KvStore& kvs) {
          return tensorstore::kvstore::Write(kvs, key,
                                             absl::Cord(content.dump(4)));
        },
        kvs_future));
  }

  return tensorstore::WaitAllFuture(write_futures);
}

/**
 * @brief Writes the consolidated metadata (.zmetadata) for a dataset.
 *
 * The store base and driver are derived from json_variables[0]; the
 * explicit-location overload (WriteConsolidatedMetadataAtLocation) is the
 * decoupled form used when no leading variable spec exists.
 *
 * @param dataset_metadata The metadata for the dataset.
 * @param json_variables The JSON variables.
 * @param context Optional TensorStore context for credentials/configuration.
 * @return An `mdio::Future<void>` representing the asynchronous write.
 */
inline Future<void> WriteConsolidatedMetadata(
    const ::nlohmann::json& dataset_metadata,
    const std::vector<::nlohmann::json>& json_variables,
    tensorstore::Context context = tensorstore::Context::Default()) {
  std::string driver =
      json_variables[0]["kvstore"]["driver"].get<std::string>();

  // Extract base path by removing the last component (variable name)
  std::vector<std::string> file_parts = absl::StrSplit(
      json_variables[0]["kvstore"]["path"].get<std::string>(), '/');
  size_t toRemove = file_parts.back().size();
  std::string basePath =
      json_variables[0]["kvstore"]["path"].get<std::string>().substr(
          0, json_variables[0]["kvstore"]["path"].get<std::string>().size() -
                 toRemove - 1);

  std::string bucket;
  if (driver == "gcs" || driver == "s3") {
    bucket = json_variables[0]["kvstore"]["bucket"].get<std::string>();
  }

  return WriteConsolidatedMetadataAtLocation(
      KvStoreLocation{driver, bucket, basePath}, dataset_metadata,
      json_variables, context);
}

// ============================================================================
// Async Metadata Discovery for V2
// ============================================================================

namespace internal {

/**
 * @brief State for V2 consolidated metadata reading operations.
 *
 * This struct holds all state needed across the async callback chain.
 */
struct V2MetadataState {
  using ResultType = std::tuple<nlohmann::json, std::vector<nlohmann::json>>;
  using PromiseType = tensorstore::Promise<ResultType>;

  PromiseType promise;
  tensorstore::KvStore kvs;
  std::string dataset_path;
  KvStoreLocation location;

  V2MetadataState(PromiseType p, std::string path, KvStoreLocation loc)
      : promise(std::move(p)),
        dataset_path(std::move(path)),
        location(std::move(loc)) {}

  /// Completes with an error status.
  void Fail(absl::Status status) { promise.SetResult(std::move(status)); }

  /// Completes successfully.
  void Complete(nlohmann::json metadata, std::vector<nlohmann::json> vars) {
    promise.SetResult(std::make_tuple(std::move(metadata), std::move(vars)));
  }

  /// Builds a variable spec for the given variable name.
  nlohmann::json MakeVariableSpec(const std::string& var_name) const {
    return BuildVariableSpec(std::string(kDriverName), location, var_name);
  }
};

/// Step 2: Parse .zmetadata and build variable specs.
inline void OnZmetadataRead(
    std::shared_ptr<V2MetadataState> state,
    tensorstore::ReadyFuture<tensorstore::kvstore::ReadResult> read_ready) {
  if (!read_ready.result().ok()) {
    state->Fail(read_ready.result().status());
    return;
  }

  auto parsed = ParseJsonFromReadResult(read_ready.value());
  if (!parsed.ok()) {
    if (!state->dataset_path.empty() && state->dataset_path.back() != '/') {
      state->Fail(absl::InvalidArgumentError(
          "Failed to parse .zmetadata. Try adding a trailing slash to the "
          "path."));
    } else {
      state->Fail(parsed.status());
    }
    return;
  }

  const auto& zmetadata = parsed.value();

  if (!zmetadata.contains("metadata")) {
    state->Fail(
        absl::InvalidArgumentError("zmetadata does not contain metadata."));
    return;
  }

  if (!zmetadata["metadata"].contains(".zattrs")) {
    state->Fail(absl::InvalidArgumentError(
        "zmetadata does not contain dataset metadata."));
    return;
  }

  auto dataset_metadata = zmetadata["metadata"][".zattrs"];
  std::vector<nlohmann::json> json_vars;

  for (const auto& element : zmetadata["metadata"].items()) {
    const std::string& key = element.key();
    // Skip if not a .zarray entry
    size_t dot_pos = key.find_last_of('.');
    if (dot_pos == std::string::npos || key.substr(dot_pos + 1) != "zarray") {
      continue;
    }
    if (element.value().contains("dtype") &&
        IsMetadataOnlyDataType(element.value()["dtype"])) {
      std::string var_name = ExtractVariableName(key);
      auto spec = state->MakeVariableSpec(var_name);
      spec["_mdio_header_only"] = true;
      spec["_mdio_zarray"] = element.value();
      const std::string zattrs_key = var_name + "/.zattrs";
      if (zmetadata["metadata"].contains(zattrs_key)) {
        spec["_mdio_zattrs"] = zmetadata["metadata"][zattrs_key];
      } else {
        spec["_mdio_zattrs"] = nlohmann::json::object();
      }
      json_vars.push_back(std::move(spec));
      continue;
    }
    std::string var_name = ExtractVariableName(key);
    json_vars.push_back(state->MakeVariableSpec(var_name));
  }

  if (json_vars.empty()) {
    state->Fail(absl::InvalidArgumentError("No variables found in zmetadata."));
    return;
  }

  state->Complete(std::move(dataset_metadata), std::move(json_vars));
}

/// Step 1: Start reading .zmetadata.
inline void OnV2KvStoreReady(
    std::shared_ptr<V2MetadataState> state,
    tensorstore::ReadyFuture<tensorstore::KvStore> kvs_ready) {
  if (!kvs_ready.result().ok()) {
    state->Fail(kvs_ready.result().status());
    return;
  }

  state->kvs = kvs_ready.value();
  auto read_future = tensorstore::kvstore::Read(state->kvs, ".zmetadata");
  read_future.ExecuteWhenReady(
      [state](
          tensorstore::ReadyFuture<tensorstore::kvstore::ReadResult> ready) {
        OnZmetadataRead(state, std::move(ready));
      });
}

}  // namespace internal

/**
 * @brief Reads and parses the consolidated metadata from a dataset path.
 *
 * @param dataset_path The path to the dataset.
 * @param kvs_future A future to the KvStore.
 * @return A future containing dataset metadata and variable JSON specs.
 */
inline Future<std::tuple<::nlohmann::json, std::vector<::nlohmann::json>>>
ReadConsolidatedMetadata(const std::string& dataset_path,
                         tensorstore::Future<tensorstore::KvStore> kvs_future) {
  MDIO_ASSIGN_OR_RETURN(auto location, ResolveKvStoreLocation(dataset_path));

  auto pair = tensorstore::PromiseFuturePair<
      std::tuple<::nlohmann::json, std::vector<::nlohmann::json>>>::Make();

  auto state = std::make_shared<internal::V2MetadataState>(
      std::move(pair.promise), dataset_path, std::move(location));

  kvs_future.ExecuteWhenReady(
      [state](tensorstore::ReadyFuture<tensorstore::KvStore> ready) {
        internal::OnV2KvStoreReady(state, std::move(ready));
      });

  return pair.future;
}

/**
 * @brief Creates a Variable spec for Zarr V2.
 * @param variable_name The name of the variable.
 * @param path The path prefix.
 * @return nlohmann::json The variable spec stub.
 */
inline nlohmann::json CreateVariableSpec(const std::string& variable_name,
                                         const std::string& path = "") {
  nlohmann::json spec = {
      {"driver", std::string(kDriverName)},
      {"kvstore", {{"driver", "file"}, {"path", variable_name}}},
      {"metadata",
       {{"dtype", "DATA_TYPE"},
        {"dimension_separator", "/"},
        {"shape", "SHAPE"},
        {"chunks", "CHUNKS"}}},
      {"attributes", nlohmann::json::object()}};
  return spec;
}

/**
 * @brief Writes variable attributes to .zattrs file.
 *
 * @param store The TensorStore to write to.
 * @param json_var The variable attributes JSON.
 * @param isCloudStore Whether the store is a cloud store.
 * @return Future<tensorstore::TimestampedStorageGeneration> The write result.
 */
template <typename T, DimensionIndex R, ReadWriteMode M>
Future<tensorstore::TimestampedStorageGeneration> WriteVariableAttributes(
    const tensorstore::TensorStore<T, R, M>& store,
    const ::nlohmann::json& json_var, bool isCloudStore) {
  auto output_json = json_var;
  output_json["_ARRAY_DIMENSIONS"] = output_json["dimension_names"];
  output_json.erase("dimension_names");
  output_json.erase("variable_name");

  if (output_json.contains("metadata")) {
    output_json["metadata"].erase("chunkGrid");
    for (auto& item : output_json["metadata"].items()) {
      output_json[item.key()] = std::move(item.value());
    }
    output_json.erase("metadata");
  }
  if (output_json.contains("long_name")) {
    if (output_json["long_name"] == "") {
      output_json.erase("long_name");
    }
  }
  // Case where empty array of coordinates is provided
  if (output_json.contains("coordinates")) {
    auto coords = output_json["coordinates"];
    if (coords.empty() ||
        (coords.is_string() && coords.get<std::string>() == "")) {
      output_json.erase("coordinates");
    }
  }

  std::string outpath = ".zattrs";
  return tensorstore::kvstore::Write(store.kvstore(), outpath,
                                     absl::Cord(output_json.dump(4)));
}

/**
 * @brief Reads variable attributes from .zattrs file.
 *
 * @param kvstore The KvStore to read from.
 * @return Future<nlohmann::json> The attributes JSON.
 */
inline Future<nlohmann::json> ReadVariableAttributes(
    const tensorstore::KvStore& kvstore) {
  auto pair = tensorstore::PromiseFuturePair<nlohmann::json>::Make();

  auto read_future = tensorstore::kvstore::Read(kvstore, "/.zattrs");
  read_future.ExecuteWhenReady(
      [promise = std::move(pair.promise)](
          tensorstore::ReadyFuture<tensorstore::kvstore::ReadResult>
              ready_result) {
        if (!ready_result.result().ok()) {
          promise.SetResult(ready_result.result().status());
          return;
        }
        auto attributes = nlohmann::json::parse(
            std::string(ready_result.value().value), nullptr, false);
        promise.SetResult(attributes);
      });

  return pair.future;
}

/**
 * @brief Converts a dtype string to Zarr V2 numpy-style dtype.
 * @param dtype The input dtype string.
 * @return Result<std::string> The Zarr V2 dtype string.
 */
inline Result<std::string> ToZarrDtype(const std::string& dtype) {
  if (dtype == "int8") return "<i1";
  if (dtype == "int16") return "<i2";
  if (dtype == "int32") return "<i4";
  if (dtype == "int64") return "<i8";
  if (dtype == "uint8") return "<u1";
  if (dtype == "uint16") return "<u2";
  if (dtype == "uint32") return "<u4";
  if (dtype == "uint64") return "<u8";
  if (dtype == "float16") return "<f2";
  if (dtype == "float32") return "<f4";
  if (dtype == "float64") return "<f8";
  if (dtype == "bool") return "|b1";
  if (dtype == "complex64") return "<c8";
  if (dtype == "complex128") return "<c16";
  return absl::InvalidArgumentError("Unknown dtype: " + dtype);
}

}  // namespace v2
}  // namespace zarr
}  // namespace mdio

#endif  // MDIO_ZARR_ZARR_V2_H_
