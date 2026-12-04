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

#pragma once

#define MDIO_API_VERSION "1.0.0"

#include <algorithm>
#include <array>
#include <cstddef>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "absl/log/log.h"
#include "absl/strings/str_join.h"
#include "mdio/dataset_factory.h"
#include "mdio/header_variable.h"
#include "mdio/variable.h"
#include "mdio/variable_collection.h"
#include "mdio/zarr/zarr.h"
#include "tensorstore/driver/zarr/metadata.h"
#include "tensorstore/util/future.h"
#include "tensorstore/util/option.h"
#include "tensorstore/util/status.h"

// clang-format off
#include <nlohmann/json-schema.hpp>  // NOLINT
// clang-format on

namespace mdio {
namespace internal {

/**
 * @brief Retrieves the .zarray JSON metadata from the given `metadata`.
 *
 * This function derives the .zarray JSON metadata without actually reading it.
 * This is a compatibility wrapper that delegates to the zarr V2 implementation.
 *
 * @param metadata The input JSON metadata.
 * @return An `mdio::Result` containing the .zarray JSON metadata on success, or
 * an error on failure.
 * @deprecated Use zarr::v2::GetZarray directly for V2 stores.
 */
inline Result<nlohmann::json> get_zarray(const ::nlohmann::json metadata) {
  return zarr::v2::GetZarray(metadata);
}

/**
 * @brief Writes the metadata for the dataset.
 *
 * For Zarr V2, writes consolidated metadata (.zmetadata, .zgroup, .zattrs).
 * For Zarr V3, writes only root zarr.json (no consolidated metadata support).
 *
 * This overload auto-detects the Zarr version from the first variable's
 * driver specification.
 *
 * @param dataset_metadata The metadata for the dataset.
 * @param json_variables The JSON variables.
 * @param context Optional TensorStore context for credentials/configuration.
 * @return An `mdio::Future<void>` representing the asynchronous write.
 */
inline Future<void> write_zmetadata(
    const ::nlohmann::json& dataset_metadata,
    const std::vector<::nlohmann::json>& json_variables,
    tensorstore::Context context = tensorstore::Context::Default()) {
  // The writers derive the version and the base kvstore path from
  // json_variables[0]; an empty spec vector carries neither, so there is
  // nothing to persist (an empty dataset only needs its root group, which
  // the array-less create leaves untouched).
  if (json_variables.empty()) {
    auto pair = tensorstore::PromiseFuturePair<void>::Make();
    pair.promise.SetResult(absl::OkStatus());
    return pair.future;
  }
  zarr::ZarrVersion version = zarr::GetVersionFromSpec(json_variables[0]);
  return zarr::WriteDatasetMetadata(version, dataset_metadata, json_variables,
                                    context);
}

/**
 * @brief Writes the metadata for the dataset at an explicitly given version
 * and store base.
 *
 * This is the decoupled form of write_zmetadata: neither the Zarr version
 * nor the store location is derived from json_variables[0], so a commit
 * whose every variable is a modified header (empty spec vector) still
 * rewrites the root metadata. An empty spec vector is legal: only the root
 * group metadata is persisted.
 *
 * @param version The Zarr version to use.
 * @param store_base The dataset root path (local path or gs:// / s3:// URI).
 * @param dataset_metadata The metadata for the dataset.
 * @param json_variables The JSON variables (may be empty).
 * @param context Optional TensorStore context for credentials/configuration.
 * @return An `mdio::Future<void>` representing the asynchronous write.
 */
inline Future<void> write_zmetadata(
    zarr::ZarrVersion version, const std::string& store_base,
    const ::nlohmann::json& dataset_metadata,
    const std::vector<::nlohmann::json>& json_variables,
    tensorstore::Context context = tensorstore::Context::Default()) {
  return zarr::WriteDatasetMetadata(version, store_base, dataset_metadata,
                                    json_variables, context);
}

/**
 * @brief Reconstructs the dataset root path from a variable spec's kvstore.
 *
 * The commit path needs the dataset root to pass to the decoupled
 * write_zmetadata overload. A file kvstore yields the path minus its last
 * component; a cloud kvstore yields the reconstructed gs:// / s3:// URI so
 * ResolveKvStoreLocation can split it back into bucket + path.
 *
 * @param spec A variable (or commit) spec carrying a kvstore object.
 * @param version The Zarr version, for error context only.
 * @return The dataset root path, or InvalidArgumentError for a spec without
 * a usable kvstore path.
 */
inline Result<std::string> StoreBaseFromSpec(const ::nlohmann::json& spec,
                                             zarr::ZarrVersion version) {
  if (!spec.contains("kvstore") || !spec["kvstore"].is_object() ||
      !spec["kvstore"].contains("path") ||
      !spec["kvstore"]["path"].is_string()) {
    return absl::InvalidArgumentError(
        "Cannot derive the dataset root: a commit spec has no string "
        "kvstore path (version " +
        std::string(version == zarr::ZarrVersion::kV3 ? "3" : "2") + ").");
  }
  const std::string driver = spec["kvstore"].contains("driver") &&
                                     spec["kvstore"]["driver"].is_string()
                                 ? spec["kvstore"]["driver"].get<std::string>()
                                 : std::string("file");
  std::string path = spec["kvstore"]["path"].get<std::string>();
  // Strip the trailing variable name; the kvstore path of a Variable spec
  // may carry a trailing slash that belongs to the variable itself.
  while (!path.empty() && path.back() == '/') {
    path.pop_back();
  }
  const size_t last_slash = path.find_last_of('/');
  const std::string base = last_slash == std::string::npos
                               ? std::string()
                               : path.substr(0, last_slash);
  if (driver == "gcs" || driver == "s3") {
    if (!spec["kvstore"].contains("bucket") ||
        !spec["kvstore"]["bucket"].is_string()) {
      return absl::InvalidArgumentError(
          "Cannot derive the dataset root: a cloud commit spec has no "
          "string kvstore bucket.");
    }
    const std::string scheme = driver == "gcs" ? "gs://" : "s3://";
    return scheme + spec["kvstore"]["bucket"].get<std::string>() + "/" + base;
  }
  return base;
}

/**
 * @brief Retrieves the .zmetadata for the dataset.
 * This is for executing a read on the dataset's consolidated metadata.
 * It will also attempt to infer the driver based on the prefix of the path.
 * It will default to the "file" driver if no prefix is found.
 * @param dataset_path The path to the dataset.
 * @param context Optional TensorStore context for credentials/configuration.
 */
inline Future<tensorstore::KvStore> dataset_kvs_store(
    const std::string& dataset_path,
    tensorstore::Context context = tensorstore::Context::Default()) {
  MDIO_ASSIGN_OR_RETURN(auto loc, zarr::ResolveKvStoreLocation(dataset_path));
  return tensorstore::kvstore::Open(zarr::BuildKvStoreSpec(loc), context);
}

/**
 * @brief Retrieves the metadata for the dataset with auto-detection.
 * This version auto-detects the Zarr version by checking for V3 markers first.
 * @param dataset_path The path to the dataset.
 * @param context Optional TensorStore context for credentials/configuration.
 * @return An `mdio::Future` containing the metadata JSON on success, or an
 * error on failure.
 */
inline Future<std::tuple<::nlohmann::json, std::vector<::nlohmann::json>>>
from_zmetadata(const std::string& dataset_path,
               tensorstore::Context context = tensorstore::Context::Default()) {
  auto kvs_future = mdio::internal::dataset_kvs_store(dataset_path, context);

  auto pair = tensorstore::PromiseFuturePair<
      std::tuple<::nlohmann::json, std::vector<::nlohmann::json>>>::Make();

  kvs_future.ExecuteWhenReady(
      [promise = std::move(pair.promise),
       dataset_path](tensorstore::ReadyFuture<tensorstore::KvStore> ready_kvs) {
        if (!ready_kvs.result().ok()) {
          promise.SetResult(
              internal::CheckMissingDriverStatus(ready_kvs.result().status()));
          return;
        }

        // Auto-detect version
        auto version_future = zarr::DetectVersion(ready_kvs.value());
        version_future.ExecuteWhenReady(
            [promise = std::move(promise), dataset_path,
             kvs = ready_kvs.value()](
                tensorstore::ReadyFuture<zarr::ZarrVersion> version_ready) {
              // A version detection failure means the path has no store
              // markers; propagate it instead of falling back to V2.
              if (!version_ready.result().ok()) {
                promise.SetResult(version_ready.result().status());
                return;
              }
              zarr::ZarrVersion version = version_ready.value();
              auto result_future = zarr::ReadDatasetMetadata(
                  version, dataset_path,
                  tensorstore::MakeReadyFuture<tensorstore::KvStore>(kvs));

              result_future.ExecuteWhenReady(
                  [promise = std::move(promise)](
                      tensorstore::ReadyFuture<std::tuple<
                          ::nlohmann::json, std::vector<::nlohmann::json>>>
                          result) { promise.SetResult(result.result()); });
            });
      });

  return pair.future;
}

/**
 * @brief Dataset metadata fields that are purely informational.
 *
 * They do not affect how data is read, so the read path tolerates their
 * absence (with a warning) instead of rejecting the store. The create
 * path (`from_json` -> `Construct` -> `validate_dataset`) keeps requiring
 * them, and stores written by mdio-cpp always carry them.
 */
inline constexpr std::array<std::string_view, 3> kInformationalDatasetFields = {
    "name", "apiVersion", "createdOn"};

/**
 * @brief Warns when an opened store is missing informational dataset metadata.
 *
 * The fields above do not affect how data is read, so an open store missing
 * them is still usable; this only reports the gap. Stores carrying the v0
 * marker (`api_version`) are skipped -- they are rejected downstream with a
 * dedicated v0 error and would only produce a misleading warning here.
 *
 * @param metadata The dataset metadata read from the store.
 * @param dataset_path The path the store was opened from.
 */
inline void WarnOnMissingDatasetMetadata(const ::nlohmann::json& metadata,
                                         const std::string& dataset_path) {
  if (metadata.contains("api_version")) {
    // v0 store; rejected downstream with its own error message.
    return;
  }
  std::vector<std::string_view> missing;
  for (const auto field : kInformationalDatasetFields) {
    if (!metadata.contains(field)) {
      missing.push_back(field);
    }
  }
  if (missing.empty()) {
    return;
  }
  ABSL_LOG(WARNING)
      << "Dataset '" << dataset_path
      << "' is missing dataset metadata field(s): "
      << absl::StrJoin(missing, ", ")
      << ". Continuing without them; these fields are informational and do "
         "not affect how the dataset is read.";
}
}  // namespace internal

using coordinate_map =
    std::unordered_map<std::string, std::vector<std::string>>;

/**
 * @brief The Dataset class
 * The dataset represents a collection of variables sharing a common grid.
 */
class Dataset {
 public:
  Dataset(const nlohmann::json& metadata, const VariableCollection& variables,
          const coordinate_map& coordinates,
          const tensorstore::IndexDomain<>& domain,
          tensorstore::Context context = tensorstore::Context::Default(),
          HeaderVariableCollection header_variables = {})
      : metadata(metadata),
        variables(variables),
        coordinates(coordinates),
        domain(domain),
        context_(context),
        header_variables(std::move(header_variables)) {}

  friend std::ostream& operator<<(std::ostream& os, const Dataset& dataset) {
    // Output metadata
    os << "Metadata: " << dataset.metadata.dump(4) << "\n";

    // Output variables
    const auto keys = dataset.variables.get_iterable_accessor();
    for (const auto& key : keys) {
      os << "Variable: " << key
         << " - Dimensions: " << dataset.variables.at(key).value().dimensions()
         << "\n";
    }

    const auto header_keys = dataset.header_variables.get_iterable_accessor();
    for (const auto& key : header_keys) {
      os << "Header Variable: " << key << " - Dimensions: "
         << dataset.header_variables.at(key).value().dimensions() << "\n";
    }

    // Output coordinates
    for (const auto& [key, coord_list] : dataset.coordinates) {
      os << "Variable: " << key << " - Coordinates: ";
      for (std::size_t i = 0; i < coord_list.size(); i++) {
        os << coord_list[i];
        if (i < coord_list.size() - 1) {
          os << ", ";
        }
      }
      os << "\n";
    }

    // Output domain information
    os << "Domain: " << dataset.domain << "\n";

    return os;
  }

  template <typename T = void, DimensionIndex R = dynamic_rank,
            ReadWriteMode M = ReadWriteMode::dynamic>
  Result<HeaderVariable<T, R, M>> get_header_variable(
      const std::string& variable_name) {
    return header_variables.get<T, R, M>(variable_name);
  }

  /**
   * @brief Retrieves a variable from within the dataset.
   * @param variable_name The name of the variable to retrieve.
   * @return An `mdio::Result` containing the retrieved variable if successful,
   * or an error if the label is not found.
   */
  template <typename T = void, DimensionIndex R = dynamic_rank,
            ReadWriteMode M = ReadWriteMode::dynamic>
  Result<Variable<T, R, M>> get_variable(const std::string& variable_name) {
    // return a variable from within the dataset.
    return variables.get<T, R, M>(variable_name);
  }

  /**
   * @brief Gets the intervals of the the dataset.
   * @param 0 or more dimension labels for the intervals to retrieve.
   * No labels will return all intervals in the dataset.
   * @return A vector of intervals or NotFoundError if no intervals could be
   * found.
   */
  template <typename... DimensionIdentifier>
  mdio::Result<std::vector<Variable<>::Interval>> get_intervals(
      const DimensionIdentifier&... labels) const {
    std::vector<Variable<>::Interval> intervals;
    std::unordered_set<std::string_view> labels_set;
    auto idents = variables.get_iterable_accessor();
    for (auto& ident : idents) {
      MDIO_ASSIGN_OR_RETURN(auto var, variables.at(ident));
      auto intervalRes = var.get_intervals(labels...);
      if (intervalRes.status().ok()) {
        for (auto& interval : intervalRes.value()) {
          if (labels_set.count(interval.label.label()) == 0) {
            labels_set.insert(interval.label.label());
            intervals.push_back(interval);
          }
        }
      }
    }

    if (intervals.empty()) {
      return absl::NotFoundError("No intervals found for the given labels.");
    }
    return intervals;
  }

  /**
   * @brief Constructs a Dataset from a JSON schema with explicit Zarr version.
   * This method will validate the JSON schema against the MDIO Dataset schema
   * and use the specified Zarr format version.
   * @param json_schema The JSON schema to validate.
   * @param path The path to create/open the dataset.
   * @param zarr_version The Zarr format version to use (kV2 or kV3).
   * @param options Variadic options for dataset creation/opening.
   * @details \b Usage
   *
   * Create a Zarr V3 dataset given a schema and a path:
   * @code
   * auto dataset_future = mdio::Dataset::from_json(
   *   json_spec,
   *   dataset_path,
   *   mdio::zarr::ZarrVersion::kV3,
   *   mdio::constants::kCreate
   * );
   * @endcode
   *
   * @return An `mdio::Future` resolves to a Dataset if successful, or an error
   * if the schema is invalid.
   */
  template <typename... Option>
  static Future<Dataset> from_json(::nlohmann::json& json_schema /*NOLINT*/,
                                   const std::string& path,
                                   zarr::ZarrVersion zarr_version,
                                   Option&&... options) {
    // json describing the vars ...
    MDIO_ASSIGN_OR_RETURN(auto validated_schema,
                          Construct(json_schema, path, zarr_version));
    auto [dataset_metadata, json_vars] = validated_schema;

    return mdio::Dataset::Open(dataset_metadata, json_vars,
                               std::forward<Option>(options)...);
  }

  /**
   * @brief Constructs a Dataset from a JSON schema with optional Zarr version.
   * This method will validate the JSON schema against the MDIO Dataset schema
   * and optionally use the specified Zarr format version.
   * @param json_schema The JSON schema to validate.
   * @param path The path to create/open the dataset.
   * @param zarr_version Optional Zarr format version. If not specified,
   *        auto-detects from the schema or defaults to V3.
   * @param options Variadic options for dataset creation/opening.
   * @details \b Usage
   *
   * Create a dataset with optional Zarr version:
   * @code
   * // With explicit version
   * auto dataset_future = mdio::Dataset::from_json(
   *   json_spec,
   *   dataset_path,
   *   std::optional<mdio::zarr::ZarrVersion>(mdio::zarr::ZarrVersion::kV3),
   *   mdio::constants::kCreate
   * );
   *
   * // Without version (use std::nullopt for auto-detection or default to V3)
   * std::optional<mdio::zarr::ZarrVersion> version = std::nullopt;
   * auto dataset_future = mdio::Dataset::from_json(
   *   json_spec,
   *   dataset_path,
   *   version,
   *   mdio::constants::kCreate
   * );
   * @endcode
   *
   * @return An `mdio::Future` resolves to a Dataset if successful, or an error
   * if the schema is invalid.
   */
  template <typename... Option>
  static Future<Dataset> from_json(
      ::nlohmann::json& json_schema /*NOLINT*/, const std::string& path,
      std::optional<zarr::ZarrVersion> zarr_version, Option&&... options) {
    // json describing the vars ...
    MDIO_ASSIGN_OR_RETURN(auto validated_schema,
                          Construct(json_schema, path, zarr_version));
    auto [dataset_metadata, json_vars] = validated_schema;

    return mdio::Dataset::Open(dataset_metadata, json_vars,
                               std::forward<Option>(options)...);
  }

  /**
   * @brief Constructs a Dataset from a JSON schema.
   * This method will validate the JSON schema against the MDIO Dataset schema.
   * @param json_schema The JSON schema to validate.
   * @param path The path to create/open the dataset.
   * @param options Variadic options for dataset creation/opening.
   * @details \b Usage
   *
   * Create a dataset given a schema and a path, for a new dataset use options,
   * @code
   * auto dataset_future = mdio::Dataset::from_json(
   *   json_spec,
   *   dataset_path,
   *   mdio::constants::kCreate
   * );
   * @endcode
   *
   * @return An `mdio::Future` resolves to a Dataset if successful, or an error
   * if the schema is invalid.
   */
  template <typename... Option>
  static Future<Dataset> from_json(::nlohmann::json& json_schema /*NOLINT*/,
                                   const std::string& path,
                                   Option&&... options) {
    // json describing the vars ...
    MDIO_ASSIGN_OR_RETURN(auto validated_schema, Construct(json_schema, path));
    auto [dataset_metadata, json_vars] = validated_schema;

    return mdio::Dataset::Open(dataset_metadata, json_vars,
                               std::forward<Option>(options)...);
  }

  /**
   * @brief Performs an indexed slice on the Dataset
   * @param descriptors The descriptors to use for the slice.
   * @details \b Usage
   *
   * Supply a variadic list of object to slice along the dimension coordinates.
   * @code
   * mdio::RangeDescriptor<Index> desc1 = {"inline", 20, 120, 1};
   * mdio::RangeDescriptor<Index> desc2 = {"crossline", 100, 200, 1};
   *
   * MDIO_ASSIGN_OR_RETURN(
   *  auto slice, dataset.isel(desc1, desc2)
   * );
   * @endcode
   *
   * @return An `mdio::Result` containing a sliced Dataset if successful, or an
   * error if the slice is invalid.
   */
  template <typename... Descriptors>
  Result<Dataset> isel(Descriptors&... descriptors) {
    VariableCollection vars;

    // the shape of the new domain
    std::map<std::string, tensorstore::IndexDomainDimension<>> dims;
    std::vector<std::string> keys = variables.get_iterable_accessor();

    for (const auto& name : keys) {
      MDIO_ASSIGN_OR_RETURN(auto variable,
                            variables.at(name).value().slice(
                                std::forward<Descriptors>(descriptors)...));
      // add to variable
      vars.add(name, variable);

      // FIXME - check consistent dims ...
      DimensionIndex idx = 0;
      for (const auto label : variable.get_store().domain().labels()) {
        // structarrays must have a byte dimension.
        if (!label.empty()) {
          dims[label] = variable.get_store().domain()[idx];
        }
        ++idx;
      }
    }

    size_t size = dims.size();
    std::vector<std::string> labels(size);
    std::vector<Index> origin(size);
    std::vector<Index> shape(size);

    DimensionIndex idx = 0;
    for (const auto& [key, val] : dims) {
      labels[idx] = key;
      origin[idx] = val.interval().inclusive_min();
      shape[idx] = val.interval().size();
      ++idx;
    }

    MDIO_ASSIGN_OR_RETURN(auto new_domain,
                          tensorstore::IndexDomainBuilder<>(size)
                              .origin(origin)
                              .shape(shape)
                              .labels(labels)
                              .Finalize());
    return Dataset{metadata,   vars,     coordinates,
                   new_domain, context_, header_variables};
  }

  /**
   * @brief Internal use only.
   */
  template <typename First, typename... Rest>
  constexpr bool are_same() {
    return (... && std::is_same_v<typename outer_type<First>::type,
                                  typename outer_type<Rest>::type>);
  }

  // Generate an index sequence
  template <size_t... I>
  struct index_sequence {};

  template <size_t N, size_t... I>
  struct make_index_sequence : make_index_sequence<N - 1, N - 1, I...> {};

  template <size_t... I>
  struct make_index_sequence<0, I...> : index_sequence<I...> {};

  // Function to call `isel` with a parameter pack expanded from the vector
  /**
   * @brief Internal use only.
   * Calls the `isel` method with a parameter pack expanded from the vector.
   */
  template <std::size_t... I>
  Result<Dataset> call_isel_with_vector_impl(
      const std::vector<RangeDescriptor<Index>>& slices,
      std::index_sequence<I...>) {
    return isel(slices[I]...);
  }

  // Wrapper function that generates the index sequence
  /**
   * @brief This version of isel is only expected to be used interally.
   * Documentation is provided for clarity and usage in the case where
   * the number of descriptors cannot be known at compile time.
   * Calls the `isel` method with a vector of `RangeDescriptor` objects.
   * Limited to `internal::kMaxNumSlices` slices which may not be equal to the
   * number of descriptors.
   */
  Result<Dataset> isel(const std::vector<RangeDescriptor<Index>>& slices) {
    if (slices.empty()) {
      return absl::InvalidArgumentError("No slices provided.");
    }

    // 1) Group descriptors by their dimension label
    std::map<std::string_view, std::vector<RangeDescriptor<Index>>> groups;
    for (auto& desc : slices) {
      groups[desc.label.label()].push_back(desc);
    }

    // 2) Walk through each dimension-group and break it into kMax-sized windows
    Dataset current = *this;
    for (auto& [label, descs] : groups) {
      for (size_t i = 0; i < descs.size(); i += internal::kMaxNumSlices) {
        size_t end = std::min(i + internal::kMaxNumSlices, descs.size());
        std::vector<RangeDescriptor<Index>> window(descs.begin() + i,
                                                   descs.begin() + end);

        // 3) Pad this window up to kMax (if your impl still needs padding)
        window.reserve(internal::kMaxNumSlices);
        for (size_t p = window.size(); p < internal::kMaxNumSlices; ++p) {
          window.emplace_back(
              RangeDescriptor<Index>{internal::kInertSliceKey, 0, 1, 1});
        }

        MDIO_ASSIGN_OR_RETURN(
            current,
            current.call_isel_with_vector_impl(
                window, std::make_index_sequence<internal::kMaxNumSlices>{}));
      }
    }

    return current;
  }

  /**
   * @brief Internal use only.
   * Converts the `sel` descriptors to their `isel` equivalents.
   */
  template <typename... Descriptors>
  Result<std::map<std::string_view, std::vector<Index>>> descriptor_to_index(
      Descriptors... descriptors) {
    absl::Status trueStatus =
        absl::OkStatus();  // A hack to allow for true error status return.
    std::map<std::string_view, std::vector<Index>> label_to_indices;
    auto processDescriptor = [this, &label_to_indices,
                              &trueStatus](auto& descriptor) -> absl::Status {
      using ValueType =
          typename extract_descriptor_Ttype<decltype(descriptor)>::type;

      auto varRes =
          variables.get<ValueType>(std::string(descriptor.label.label()));
      if (!varRes.status().ok()) {
        trueStatus = varRes.status();
        return trueStatus;
      }
      auto var = varRes.value();
      auto varFut = var.Read();
      if (!varFut.status().ok()) {
        trueStatus = varFut.status();
        return trueStatus;
      }
      auto varDat = varFut.value();
      auto varAccessor = varDat.get_data_accessor();

      std::vector<Index> indices;
      auto offset = varDat.get_flattened_offset();
      if constexpr ((std::is_same_v<
                         Descriptors,
                         ListDescriptor<typename Descriptors::type>> &&
                     ...)) {
        std::set<ValueType> values;
        for (auto val : descriptor.values) {
          if (values.count(val) > 0) {
            trueStatus = absl::InvalidArgumentError(
                "Repeated value found in ListDescriptor.");
            return trueStatus;
          }
          values.insert(val);
          bool found = false;
          for (Index i = offset; i < var.num_samples() + offset; ++i) {
            if (varAccessor({i}) == val) {
              if (found) {
                trueStatus = absl::InvalidArgumentError(
                    "Repeated value found in ListDescriptor.");
                return trueStatus;
              }
              label_to_indices[descriptor.label.label()].push_back(i);
              found = true;
            }
          }
          if (!found) {
            trueStatus = absl::InvalidArgumentError(
                "Value not found in ListDescriptor.");
            return trueStatus;
          }
        }
      } else {
        // We must check for every occurance of the value
        for (Index i = offset; i < var.num_samples() + offset; ++i) {
          if (varAccessor({i}) == descriptor.value) {
            label_to_indices[descriptor.label.label()].push_back(i);
          }
        }
      }

      // Add the indices to the map
      return absl::OkStatus();
    };

    auto status = (processDescriptor(descriptors).ok() && ...);
    if (!status) {
      return trueStatus;
    }

    return label_to_indices;
  }

  /**
   * @brief Performs a label-based slice on the Dataset
   * This method will slice the Dataset based on coordinates rather than
   * indicies. It may generate multiple slices depending on the type of
   * descriptors provided.
   * @param descriptors The descriptors to use for the slice. May be
   * `RangeDescriptor`, `ValueDescriptor`, or `ListDescriptor`.
   */
  template <typename... Descriptors>
  Result<Dataset> sel(Descriptors... descriptors) {
    /*
    Case 1: ValueDescriptor with repeated values: Get all occurrences of the
    value Case 2: ListDescriptor with repeated values (single element): Return
    Invalid Reindexing error Case 3: ListDescriptor with repeated values
    (multiple elements): Return Invalid Reindexing error (Case 2) Case 4: Same
    as Case 1 Case 5: RangeDescriptor with repeated values: Return Invalid
    Reindexing error Case 6: RangeDescriptor with unique values: Get the range
    from start to stop, include everything in-between

    Case fail: label is not 1D
    Case fail: label is repeated. This is a dictionary in xarray, so not
    allowed.
    */

    /*
    Valid cases:
      Case 1: ValueDescriptor with unique value: Get the single value.
        No error state.
        Get the index and convert to conventional isel.
      Case 2: ValueDescriptor with non-unique value: Get all occurrences of the
    value. No error state. Case 3: ListDescriptor with unique values: Get the
    individual values. Error state for repeated values. Case 4: RangeDescriptor
    with unique start and stop values: Get the range from start to stop, include
    everything in-between. Error state for repeated start/stop values. Any
    repeated values that are not start/stop are fair game. Get the start and
    stop indicies and create a single isel.
    */

    // Check that all descriptors are of the same outer type
    if (!are_same<Descriptors...>()) {
      return absl::InvalidArgumentError(
          "All descriptors must be of the same type.");
    }

    // Validate each descriptor (for example, ListDescriptor not yet supported)
    auto validateDescriptors = [this](auto& descriptor) {
      using DescriptorType = typename outer_type<decltype(descriptor)>::type;
      if constexpr (std::is_same_v<
                        std::remove_reference_t<DescriptorType>,
                        ListDescriptor<typename std::remove_reference_t<
                            decltype(descriptor)>::type>>) {
        return absl::UnimplementedError(
            "Support for ListDescriptor is not yet implemented.");
      }
      // TODO(BrianMichell): Remove this check when SliceDescriptor is removed
      if constexpr (std::is_same_v<DescriptorType, SliceDescriptor>) {
        return absl::InvalidArgumentError(
            "SliceDescriptor is deprecated and will be removed in future "
            "versions. Please use RangeDescriptor instead.\nThe sel method "
            "does not support SliceDescriptor.");
      }

      MDIO_ASSIGN_OR_RETURN(
          auto var, variables.at(std::string(descriptor.label.label())));
      if (var.dimensions().rank() != 1) {
        return absl::InvalidArgumentError("Label must be 1D.");
      }

      return absl::OkStatus();
    };

    std::set<std::string_view> labels;

    // Call validateDescriptors for each descriptor
    {
      // Manage the scope of status
      absl::Status status;
      for (auto& descriptor : {descriptors...}) {
        status = validateDescriptors(descriptor);
        if (!status.ok()) {
          return status;
        }
        if (labels.count(descriptor.label.label()) > 0) {
          return absl::InvalidArgumentError("Label must not be repeated.");
        }
        if (descriptor.label.index() !=
            std::numeric_limits<DimensionIndex>::max()) {
          return absl::InvalidArgumentError(
              "Expected label to be a dimension name but got an index.");
        }
        labels.insert(descriptor.label.label());
      }
    }

    // Check if the descriptors are of type ValueDescriptor
    if constexpr ((std::is_same_v<
                       Descriptors,
                       ValueDescriptor<typename Descriptors::type>> &&
                   ...)) {
      auto slicer = descriptor_to_index(descriptors...);
      if (!slicer.status().ok()) {
        return slicer.status();
      }

      auto label_to_indices = slicer.value();

      // Build out the slice descriptors
      std::vector<RangeDescriptor<Index>> slices;
      for (auto& elem : label_to_indices) {
        auto size = elem.second.size();
        for (int i = 0; i < size; ++i) {
          slices.emplace_back(RangeDescriptor<Index>(
              {elem.first, elem.second[i], elem.second[i] + 1, 1}));
        }
      }

      if (slices.empty()) {
        return absl::InvalidArgumentError(
            "No slices could be made from the given descriptors.");
      }
      // The map 'label_to_indices' is now populated with all the relevant
      // indices. You can now proceed with further processing based on this map.

      return isel(
          static_cast<const std::vector<RangeDescriptor<Index>>&>(slices));
    } else if constexpr ((std::is_same_v</*NOLINT: readability/braces*/
                                         Descriptors,
                                         ListDescriptor<
                                             typename Descriptors::type>> &&
                          ...)) {
      auto slicer = descriptor_to_index(descriptors...);
      if (!slicer.status().ok()) {
        return slicer.status();
      }

      auto label_to_indices = slicer.value();

      // Build out the slice descriptors
      std::vector<RangeDescriptor<Index>> slices;
      for (auto& elem : label_to_indices) {
        auto size = elem.second.size();
        for (int i = 0; i < size; ++i) {
          slices.emplace_back(RangeDescriptor<Index>(
              {elem.first, elem.second[i], elem.second[i] + 1, 1}));
        }
      }

      if (slices.empty()) {
        return absl::InvalidArgumentError(
            "No slices could be made from the given descriptors.");
      }
      // The map 'label_to_indices' is now populated with all the relevant
      // indices. You can now proceed with further processing based on this map.

      return isel(
          static_cast<const std::vector<RangeDescriptor<Index>>&>(slices));
    } else {
      std::map<std::string_view, std::pair<Index, Index>>
          label_to_range;  // pair.first = start, pair.second = stop
      absl::Status trueStatus =
          absl::OkStatus();  // A hack to allow for true error status return.

      auto processDescriptor = [this, &label_to_range,
                                &trueStatus](auto& descriptor) -> absl::Status {
        using ValueType =
            typename extract_descriptor_Ttype<decltype(descriptor)>::type;

        if (descriptor.start == descriptor.stop) {
          trueStatus = absl::InvalidArgumentError(
              "Start and stop values must be different.");
          return trueStatus;
        }

        auto varRes =
            variables.get<ValueType>(std::string(descriptor.label.label()));
        if (!varRes.status().ok()) {
          trueStatus = varRes.status();
          return trueStatus;
        }
        auto var = varRes.value();
        auto varFut = var.Read();
        if (!varFut.status().ok()) {
          trueStatus = varFut.status();
          return trueStatus;
        }
        auto varDat = varFut.value();
        auto varAccessor = varDat.get_data_accessor();

        std::pair<bool, Index> start = {false, 0};
        std::pair<bool, Index> stop = {false, 0};
        auto offset = varDat.get_flattened_offset();

        for (Index i = offset; i < var.num_samples() + offset; i++) {
          if (varAccessor({i}) == descriptor.start) {
            if (start.first) {
              trueStatus = absl::InvalidArgumentError("Repeated start value.");
              return trueStatus;
            }
            start = {true, i};
          }
          if (varAccessor({i}) == descriptor.stop) {
            if (stop.first) {
              trueStatus = absl::InvalidArgumentError("Repeated stop value.");
              return trueStatus;
            }
            stop = {true, i};
          }
        }

        if (!start.first) {
          trueStatus = absl::InvalidArgumentError("Start value not found.");
          return trueStatus;
        }
        if (!stop.first) {
          trueStatus = absl::InvalidArgumentError("Stop value not found.");
          return trueStatus;
        }

        // Xarray behavior is to effectively remove the Variable in this case.
        if (start.second >= stop.second) {
          trueStatus = absl::UnimplementedError(
              "Start value happens after stop value. This is not a supported "
              "case.");
          return trueStatus;
        }
        // This case should be caught by the earlier check, but it's here for
        // completeness.
        if (label_to_range.count(descriptor.label.label()) > 0) {
          trueStatus =
              absl::InvalidArgumentError("Label must not be repeated.");
          return trueStatus;
        }
        label_to_range[descriptor.label.label()] = {start.second, stop.second};
        return absl::OkStatus();
      };

      auto status = (processDescriptor(descriptors).ok() && ...);
      if (!status) {
        return trueStatus;
      }

      std::vector<RangeDescriptor<Index>> slices;
      for (auto& elem : label_to_range) {
        slices.emplace_back(RangeDescriptor<Index>(
            {elem.first, elem.second.first, elem.second.second + 1, 1}));
      }

      if (slices.empty()) {
        return absl::InvalidArgumentError(
            "No slices could be made from the given descriptors.");
      }

      return isel(
          static_cast<const std::vector<RangeDescriptor<Index>>&>(slices));
    }

    return absl::OkStatus();
  }

  /**
   * @brief Performs a label-based slice on the Dataset
   * @param descriptors The descriptors to use for the slice.
   * @return An `mdio::Result` containing a sliced Dataset if successful, or an
   * error if the slice is invalid.
   */
  Result<Dataset> operator[](const std::string& label) {
    // extract the variable (+ coordinates)
    VariableCollection vars;

    MDIO_ASSIGN_OR_RETURN(auto var, variables.get(label));
    vars.add(label, var);

    auto domain = var.dimensions();

    // collect and dimension variables.
    for (const auto& dim_label : domain.labels()) {
      if (!vars.contains_key(dim_label)) {
        MDIO_ASSIGN_OR_RETURN(auto var, variables.get(dim_label));
        vars.add(dim_label, var);
      }
    }

    // coordinates associated with the variable
    coordinate_map coords;
    if (coordinates.count(label) > 0) {
      for (const auto& coord_name : coordinates.at(label)) {
        MDIO_ASSIGN_OR_RETURN(auto coord, variables.get(coord_name));
        vars.add(coord_name, coord);
      }

      coords = {{label, coordinates.at(label)}};
    }

    return Dataset{metadata, vars, coords, domain, context_, header_variables};
  }

  /**
   * @brief Opens a Dataset from a file path.
   * This method will assume that the Dataset already exists at the specified
   * path.
   * @param dataset_path The path to the dataset.
   * @details \b Usage
   * @code
   * auto existing_dataset = mdio::Dataset::Open(
   *      dataset_path, mdio::constants::kOpen
   * );
   * @endcode
   * @return An `mdio::Future` containing a Dataset if successful, or an error
   * if the path is invalid.
   */
  template <typename S = std::string, typename... Option>
  static std::enable_if_t<(std::is_same_v<S, std::string>), Future<Dataset>>
  Open(const S& dataset_path, Option&&... options) {
    TransactionalOpenOptions transact_options;
    TENSORSTORE_RETURN_IF_ERROR(
        tensorstore::internal::SetAll(transact_options, options...));

    if (transact_options.open_mode != constants::kOpen) {
      return absl::Status(absl::StatusCode::kInvalidArgument,
                          "Open from path is only valid in open-mode.");
    }

    // Extract context from options for metadata reading
    tensorstore::Context context = transact_options.context;

    MDIO_ASSIGN_OR_RETURN(
        auto params_from_zmetadata,
        mdio::internal::from_zmetadata(dataset_path, context).result());
    auto [dataset_metadata, json_vars] = params_from_zmetadata;

    // The read path tolerates stores without the informational dataset
    // metadata fields; warn about the gap. Creation specs keep going
    // through `Construct`'s strict validation.
    internal::WarnOnMissingDatasetMetadata(dataset_metadata, dataset_path);

    return mdio::Dataset::Open(dataset_metadata, json_vars,
                               std::forward<Option>(options)...);
  }

  /**
   * @brief Opens the Dataset from a constructed JSON schema.
   * This method should be used in conjunction with the dataset_factory
   * Construct function. It expects a fully valid metadata and vector of MDIO
   * compliant Variable specs.
   * @param metadata The metadata for the dataset.
   * @param json_variables A vector of correctly constructed Variable specs.
   * @return An `mdio::Result` containing a Dataset if successful, or an error
   * if the schema is invalid.
   */
  template <typename... Option>
  static Future<Dataset> Open(
      const ::nlohmann::json& metadata,
      const std::vector<::nlohmann::json>& json_variables,
      Option&&... options) {
    // I need to know if we are intending to create a dataset from scratch?
    TransactionalOpenOptions transact_options;
    TENSORSTORE_RETURN_IF_ERROR(
        tensorstore::internal::SetAll(transact_options, options...));
    bool do_create = transact_options.open_mode == constants::kCreateClean ||
                     transact_options.open_mode == constants::kCreate;

    // Extract context from options for metadata writing
    tensorstore::Context context = transact_options.context;

    HeaderVariableCollection header_collection;
    std::vector<::nlohmann::json> normal_specs;
    normal_specs.reserve(json_variables.size());

    // First pass: derive and validate every spec name BEFORE any store is
    // touched. Header names must be unique among themselves, non-empty, and
    // must not collide with an ordinary variable name; ordinary variable
    // names must be non-empty (an empty kvstore path component would
    // otherwise clobber the dataset root metadata).
    {
      std::unordered_set<std::string> header_names;
      std::unordered_set<std::string> ordinary_names;
      for (const auto& json : json_variables) {
        if (!json.contains("kvstore") || !json["kvstore"].is_object() ||
            !json["kvstore"].contains("path") ||
            !json["kvstore"]["path"].is_string()) {
          return absl::InvalidArgumentError(
              "Variable spec is missing a string kvstore path.");
        }
        const std::string name = internal::VariableNameFromKvstorePath(
            json["kvstore"]["path"].get<std::string>());
        if (name.empty()) {
          return absl::InvalidArgumentError(
              "Variable name must be a non-empty string: a spec kvstore "
              "path must end in the variable name.");
        }
        if (internal::IsHeaderOnlySpec(json)) {
          if (!header_names.insert(name).second) {
            return absl::InvalidArgumentError(
                "Duplicate header variable name '" + name +
                "': header variable specs must have unique names.");
          }
        } else {
          ordinary_names.insert(name);
        }
      }
      for (const auto& header_name : header_names) {
        if (ordinary_names.count(header_name) > 0) {
          return absl::InvalidArgumentError(
              "Header variable '" + header_name +
              "' collides with an existing variable name.");
        }
      }
    }

    for (const auto& json : json_variables) {
      if (internal::IsHeaderOnlySpec(json)) {
        auto header_var = HeaderVariable<>::FromSpec(json);
        if (!header_var.ok()) {
          return header_var.status();
        }
        // HeaderVariableCollection::add overwrites silently, so two specs
        // deriving the same name (kvstore path last component) would drop all
        // but the last one without a trace. Fail loudly instead; Construct
        // already guards the creation-JSON path, this covers Open called
        // directly with user-supplied specs.
        if (header_collection.contains_key(header_var->get_variable_name())) {
          return absl::InvalidArgumentError(
              "Duplicate header variable name '" +
              header_var->get_variable_name() +
              "': header variable specs must have unique names.");
        }
        header_collection.add(header_var->get_variable_name(),
                              header_var.value());
      } else {
        normal_specs.push_back(json);
      }
    }

    // FIXME - publish dataset
    std::vector<Future<mdio::Variable<>>> variables;
    std::vector<tensorstore::Promise<void>> promises;
    std::vector<tensorstore::AnyFuture> futures;
    for (const auto& json : normal_specs) {
      auto pair = tensorstore::PromiseFuturePair<void>::Make();

      auto var = mdio::Variable<>::Open(json, std::forward<Option>(options)...);

      // Attach a continuation to the first future
      var.ExecuteWhenReady(
          [promise = std::move(pair.promise)](
              tensorstore::ReadyFuture<mdio::Variable<>> readyVar) {
            // When firstFuture is ready, fulfill the second promise
            promise.SetResult(
                absl::OkStatus());  // Set appropriate result or status
          });

      variables.push_back(std::move(var));
      promises.push_back(std::move(pair.promise));
      futures.push_back(std::move(pair.future));
    }

    // here we have to publish the zmetadata ...
    if (do_create) {
      futures.push_back(
          mdio::internal::write_zmetadata(metadata, json_variables, context));
    }

    if (futures.empty()) {
      futures.push_back(tensorstore::MakeReadyFuture());
    }

    // ready when everything's available ...
    auto all_done_future = tensorstore::WaitAllFuture(futures);

    auto pair = tensorstore::PromiseFuturePair<Dataset>::Make();
    all_done_future.ExecuteWhenReady(
        [promise = std::move(pair.promise), variables = std::move(variables),
         header_collection = std::move(header_collection), metadata,
         context](tensorstore::ReadyFuture<void> readyFut) {
          // WaitAllFuture carries the first error of the linked writes (the
          // root/child metadata write is one of them). A create whose store
          // write failed must resolve to that error -- never to a Dataset
          // claiming a creation that did not happen.
          if (!readyFut.result().ok()) {
            promise.SetResult(readyFut.result().status());
            return;
          }
          if (metadata.contains("api_version") &&
              !metadata.contains("apiVersion")) {
            promise.SetResult(
                absl::Status(absl::StatusCode::kInvalidArgument,
                             "Detected MDIO v0 dataset model " +
                                 metadata["api_version"].get<std::string>() +
                                 " but expected v1"));
            return;
          }
          mdio::VariableCollection collection;
          mdio::coordinate_map coords;
          std::unordered_map<std::string, Index> shape_size;

          for (const auto& fvar : variables) {
            // we should have waited for this to be ready so it's not blocking
            // ...
            auto _var = fvar.result();
            if (!_var.ok()) {
              promise.SetResult(_var.status());
              return;
            }
            auto var = _var.value();

            collection.add(var.get_variable_name(), std::move(var));
            // update coordinates if any:
            auto meta = var.getMetadata();
            if (meta.contains("coordinates")) {
              // Because of how Variable is set up, we need to break down a
              // space delimited string to the vector
              std::string coords_str = meta["coordinates"].get<std::string>();
              std::vector<std::string> coords_vec =
                  absl::StrSplit(coords_str, ' ');
              coords[var.get_variable_name()] = coords_vec;
            }

            auto domain = var.dimensions();
            auto shape = domain.shape().cbegin();
            for (const auto& label : domain.labels()) {
              // FIXME check that if exists shape is the same ...
              shape_size[label] = *shape;
              ++shape;
            }
          }

          std::vector<std::string> keys;
          std::vector<Index> values;

          keys.reserve(shape_size.size());
          values.reserve(shape_size.size());
          for (const auto& pair : shape_size) {
            keys.push_back(std::move(pair.first));
            values.push_back(pair.second);
          }

          auto dataset_domain =
              tensorstore::IndexDomainBuilder<>(shape_size.size())
                  .shape(values)
                  .labels(keys)
                  .Finalize();

          if (!dataset_domain.ok()) {
            promise.SetResult(dataset_domain.status());
            return;
          }

          Dataset new_dataset{metadata, collection,
                              coords,   dataset_domain.value(),
                              context,  header_collection};
          promise.SetResult(std::move(new_dataset));
        });
    return pair.future;
  }

  /**
   * @brief Selects a field from a Variable with a structured data type.
   * This will need to re-open the Variable.
   * The new Variable will replace the original one in the Dataset once the
   * future has been resolved. Attempting to access the Variable before the
   * future has been resolved may result in a race condition.
   * @param variableName The name of the variable to select the field from.
   * @param fieldName The name of the field to select.
   * @return An `mdio::Future` if the selection was valid and successful, or an
   * error if the selection was invalid.
   */
  template <typename T = void, DimensionIndex R = dynamic_rank,
            ReadWriteMode M = ReadWriteMode::dynamic>
  Future<Variable<T, R, M>> SelectField(const std::string& variableName,
                                        const std::string& fieldName) {
    // Ensure that the variable exists in the Dataset
    if (!variables.contains_key(variableName)) {
      return absl::Status(
          absl::StatusCode::kInvalidArgument,
          "Variable '" + variableName + "' not found in the dataset.");
    }

    // Grab the Variable from the Dataset
    MDIO_ASSIGN_OR_RETURN(auto var, variables.at(variableName));
    // Preserve the intervals so it can be re-sliced to the same dimensions
    MDIO_ASSIGN_OR_RETURN(auto intervals, var.get_intervals());
    intervals.pop_back();  // Remove the byte dimension (Doesn't matter if it
                           // doesn't exist)

    // Ensure that the Variable is of dtype structarray
    auto spec = var.spec();
    if (!spec.status().ok()) {
      // Something went wrong with Tensorstore retrieving the spec
      return spec.status();
    }
    auto specJsonResult = spec.value().ToJson(IncludeDefaults{});
    if (!specJsonResult.status().ok()) {
      return specJsonResult.status();
    }
    nlohmann::json specJson = specJsonResult.value();

    // Detect Zarr version from the spec. The struct dtype layout differs
    // between zarr formats, so delegate field extraction to the zarr layer.
    std::string driverName = specJson.contains("driver")
                                 ? specJson["driver"].get<std::string>()
                                 : "zarr";
    zarr::ZarrVersion zarrVersion = zarr::GetVersionFromSpec(specJson);

    auto fieldNames =
        zarr::GetStructFieldNames(zarrVersion, specJson["metadata"]);
    if (fieldNames.empty()) {
      return absl::Status(
          absl::StatusCode::kInvalidArgument,
          "Variable '" + variableName + "' is not a structured dtype.");
    }

    // Ensure the field exists in the Variable
    int found = -1;
    if (fieldName == "") {
      found = -2;
    } else {
      for (std::size_t i = 0; i < fieldNames.size(); i++) {
        if (fieldNames[i] == fieldName) {
          found = static_cast<int>(i);
          break;
        }
      }
    }
    if (found == -1) {
      return absl::Status(absl::StatusCode::kInvalidArgument,
                          "Field: '" + fieldName + "' not found in Variable '" +
                              variableName + "'.");
    }

    // Create a new Variable with the selected field
    std::string baseStr = R"(
            {
                "driver": "DRIVER_PLACEHOLDER",
                "field": "FIELD",
                "kvstore": {
                    "driver": "DRIVER",
                    "path": "PATH"
                }
            }
        )";
    nlohmann::json base = nlohmann::json::parse(baseStr, nullptr, false);
    base["driver"] = driverName;
    if (base.is_discarded()) {
      return absl::Status(absl::StatusCode::kInternal,
                          "Failed to parse base JSON.");
    }
    if (found >= 0) {
      base["field"] = fieldNames[found];
    } else {
      base.erase("field");
    }
    base["kvstore"]["driver"] = specJson["kvstore"]["driver"];
    base["kvstore"]["path"] = specJson["kvstore"]["path"];
    // Remove trailing slashes. This causes issue #130
    while (base["kvstore"]["path"].get<std::string>().back() == '/') {
      base["kvstore"]["path"] =
          base["kvstore"]["path"].get<std::string>().substr(
              0, base["kvstore"]["path"].get<std::string>().size() - 1);
    }

    // Handle cloud stores
    if (specJson["kvstore"].contains("bucket")) {
      base["kvstore"]["bucket"] = specJson["kvstore"]["bucket"];
      std::string cloudPath = base["kvstore"]["path"].get<std::string>();
      // cloudPath
      //     .pop_back();  // We need to remove the trailing / from a cloud path
      base["kvstore"]["path"] = cloudPath;
    }

    auto fieldedVar = mdio::Variable<T, R, M>::Open(base, constants::kOpen);

    auto pair = tensorstore::PromiseFuturePair<mdio::Variable<T, R, M>>::Make();
    fieldedVar.ExecuteWhenReady(
        [this, promise = pair.promise, variableName, intervals](
            tensorstore::ReadyFuture<mdio::Variable<T, R, M>> readyFut) {
          auto ready_result = readyFut.result();
          if (!ready_result.ok()) {
            promise.SetResult(ready_result.status());
          } else {
            // Re-slice the Variable to the same dimensions as the original
            std::vector<mdio::RangeDescriptor<Index>> slices;
            slices.reserve(intervals.size() - 1);
            for (const auto& interval : intervals) {
              slices.emplace_back(mdio::RangeDescriptor<Index>(
                  {interval.label, interval.inclusive_min,
                   interval.exclusive_max, 1}));
            }
            auto slicedVarRes = ready_result.value().slice(slices);
            if (!slicedVarRes.status().ok()) {
              promise.SetResult(slicedVarRes.status());
            } else {
              this->variables.add(variableName, ready_result.value());
              promise.SetResult(slicedVarRes);
            }
          }
        });
    return pair.future;
  }

  /**
   * @brief Commits changes made to the Variables metadata to durable media.
   * @return A future representing the completion of the commit or an error if
   * no changes were made but the commit was requested.
   */
  tensorstore::Future<void> CommitMetadata() {
    auto keys = variables.get_iterable_accessor();
    auto header_keys = header_variables.get_iterable_accessor();

    // Build out list of modified variables
    std::vector<std::string> modifiedVariables;
    for (const auto& key : keys) {
      auto var = variables.at(key).value();
      if (var.was_updated() || var.should_publish()) {
        modifiedVariables.push_back(key);
      }
      if (var.should_publish()) {
        // Reset the flag. This should only get set by the trim util.
        var.set_metadata_publish_flag(false);
      }
    }

    std::vector<std::string> modifiedHeaderVariables;
    for (const auto& key : header_keys) {
      auto var = header_variables.at(key).value();
      if (var.was_updated() || var.should_publish()) {
        modifiedHeaderVariables.push_back(key);
      }
      if (var.should_publish()) {
        var.set_metadata_publish_flag(false);
      }
    }

    // If nothing changed, we don't want to perform any writes
    if (modifiedVariables.empty() && modifiedHeaderVariables.empty()) {
      tensorstore::Future<void> err =
          tensorstore::MakeResult<tensorstore::Future<void>>(
              absl::InvalidArgumentError("No variables were modified."));
      return err;
    }

    // We need to update the entire .zmetadata file
    std::vector<nlohmann::json> json_vars;
    std::vector<std::shared_ptr<Variable<>>>
        vars;  // Keeps the Variables in memory using shared_ptr
    for (const auto& key : keys) {
      auto var = std::make_shared<Variable<>>(variables.at(key).value());
      vars.push_back(var);
      // Get the JSON, drop transform, and add attributes
      nlohmann::json json =
          var->get_store().spec().value().ToJson(IncludeDefaults{}).value();
      json.erase("transform");
      json.erase("dtype");
      json["metadata"].erase("filters");
      json["metadata"].erase("order");
      json["metadata"].erase("zarr_format");
      // On local file systems there is a trailing slash that needs to be
      // removed.
      std::string path = json["kvstore"]["path"].get<std::string>();
      path.pop_back();
      json["kvstore"]["path"] = path;
      nlohmann::json meta = var->getMetadata();
      if (meta.contains("coordinates")) {
        meta["attributes"]["coordinates"] = meta["coordinates"];
        meta.erase("coordinates");
      }
      if (meta.contains("dimension_names")) {
        meta["attributes"]["dimension_names"] = meta["dimension_names"];
        meta.erase("dimension_names");
      }
      if (meta.contains("long_name")) {
        meta["attributes"]["long_name"] = meta["long_name"];
        meta.erase("long_name");
      }
      if (meta.contains("metadata")) {
        if (meta["metadata"].contains("chunkGrid")) {
          meta["metadata"].erase("chunkGrid");  // We never serialize this
        }
        if (!meta.contains("attributes")) {
          meta["attributes"] = nlohmann::json::object();
        }
        meta["attributes"]["metadata"].merge_patch(meta["metadata"]);
        meta.erase("metadata");
      }
      json.update(meta);
      json_vars.emplace_back(json);
    }

    // Version detection mirrors write_zmetadata's rule (the first spec's
    // driver); a header-only dataset falls back to the first header's own
    // version.
    const bool v3_commit =
        !json_vars.empty()
            ? zarr::GetVersionFromSpec(json_vars.front()) ==
                  zarr::ZarrVersion::kV3
            : (!header_keys.empty() &&
               header_variables.at(header_keys.front())
                       .value()
                       .zarr_version() == zarr::ZarrVersion::kV3);
    const std::unordered_set<std::string> modified_header_names(
        modifiedHeaderVariables.begin(), modifiedHeaderVariables.end());

    for (const auto& key : header_keys) {
      // V3 single-writer rule: zarr::v3::WriteMetadata (inside
      // write_zmetadata below) rewrites EVERY header child zarr.json from
      // these commit specs, while PublishMetadata further down
      // read-modify-writes the same files for modified headers -- two
      // unsynchronized writers for one key whose final "attributes" content
      // depended on completion order. Excluding the modified headers here
      // leaves exactly one writer per modified child (PublishMetadata, whose
      // BuildPublishAttrs output is the current truth). V2 keeps every
      // header: the consolidated .zmetadata entries must carry the current
      // attributes, and .zattrs are distinct files there. Unmodified headers
      // are persisted idempotently: their commit specs carry exactly the
      // BuildPublishAttrs content PublishMetadata would write.
      if (v3_commit && modified_header_names.count(key) > 0) {
        continue;
      }
      json_vars.emplace_back(header_variables.at(key).value().ToCommitJson());
    }

    // The root write is decoupled from json_variables[0]: an explicit
    // version and store base are passed so a header-only commit whose every
    // header is modified (empty spec vector) still rewrites the root
    // metadata. No dummy specs and no all-modified fallback.
    zarr::ZarrVersion commit_version =
        v3_commit ? zarr::ZarrVersion::kV3 : zarr::ZarrVersion::kV2;
    std::string store_base;
    if (!json_vars.empty()) {
      auto store_base_result =
          internal::StoreBaseFromSpec(json_vars.front(), commit_version);
      if (!store_base_result.ok()) {
        tensorstore::Future<void> err =
            tensorstore::MakeResult<tensorstore::Future<void>>(
                store_base_result.status());
        return err;
      }
      store_base = store_base_result.value();
    } else if (!header_keys.empty()) {
      auto store_base_result = internal::StoreBaseFromSpec(
          header_variables.at(header_keys.front()).value().ToCommitJson(),
          commit_version);
      if (!store_base_result.ok()) {
        tensorstore::Future<void> err =
            tensorstore::MakeResult<tensorstore::Future<void>>(
                store_base_result.status());
        return err;
      }
      store_base = store_base_result.value();
    }

    // Now let's get the .zmetadata going.
    auto zmetadata_future = mdio::internal::write_zmetadata(
        commit_version, store_base, metadata, json_vars, context_);
    // Finally we can loop through the updated Variables and update them.

    std::vector<tensorstore::Future<tensorstore::TimestampedStorageGeneration>>
        variableFutures;
    std::vector<tensorstore::Promise<tensorstore::TimestampedStorageGeneration>>
        promises;
    std::vector<tensorstore::AnyFuture> futures;

    for (const auto& key : modifiedVariables) {
      auto pair = tensorstore::PromiseFuturePair<
          tensorstore::TimestampedStorageGeneration>::Make();
      auto var = std::make_shared<Variable<>>(variables.at(key).value());
      auto updateFuture = var->PublishMetadata();
      updateFuture.ExecuteWhenReady(
          [promise = std::move(pair.promise),
           var](tensorstore::ReadyFuture<
                tensorstore::TimestampedStorageGeneration>
                    readyFut) { promise.SetResult(readyFut.result()); });
      variableFutures.push_back(std::move(updateFuture));
      futures.push_back(std::move(pair.future));
    }

    for (const auto& key : modifiedHeaderVariables) {
      auto pair = tensorstore::PromiseFuturePair<
          tensorstore::TimestampedStorageGeneration>::Make();
      auto var =
          std::make_shared<HeaderVariable<>>(header_variables.at(key).value());
      auto updateFuture = var->PublishMetadata();
      updateFuture.ExecuteWhenReady(
          [promise = std::move(pair.promise),
           var](tensorstore::ReadyFuture<
                tensorstore::TimestampedStorageGeneration>
                    readyFut) { promise.SetResult(readyFut.result()); });
      variableFutures.push_back(std::move(updateFuture));
      futures.push_back(std::move(pair.future));
    }

    futures.push_back(zmetadata_future);

    auto all_done_future = tensorstore::WaitAllFuture(futures);

    auto pair = tensorstore::PromiseFuturePair<void>::Make();
    all_done_future.ExecuteWhenReady(
        [promise = std::move(pair.promise),
         updates = std::move(variableFutures), zmetadata = zmetadata_future](
            tensorstore::ReadyFuture<void> readyFut) {
          // The root metadata write is part of the commit contract: a
          // failure there must surface to the caller (no false success).
          if (!zmetadata.result().ok()) {
            promise.SetResult(zmetadata.result().status());
            return;
          }
          for (const auto& update : updates) {
            auto _update = update.result();
            if (!_update.ok()) {
              promise.SetResult(_update.status());
              return;
            }
          }
          promise.SetResult(absl::OkStatus());
          return;
        });
    return pair.future;
  }

  /**
   * @brief Gets the Dataset level metadata.
   * @return A const reference to the Dataset's metadata.
   */
  const nlohmann::json& getMetadata() const { return metadata; }

  /**
   * @brief Serializes the Dataset into the creation JSON consumed by
   * from_json().
   * @details \b Usage
   * @code
   *  MDIO_ASSIGN_OR_RETURN(auto creation_json, dataset.to_json());
   *  auto round_tripped = mdio::Dataset::from_json(
   *      creation_json, "path/to/copy", mdio::zarr::ZarrVersion::kV3,
   *      mdio::constants::kCreateClean);
   * @endcode
   * The output carries the logical schema: variable names, data types,
   * dimensions, chunk grids, compressors, long names, coordinates and the
   * stored user attributes ("statsV1"/"unitsV1"/"attributes"). It is
   * validated against the dataset creation schema before being returned, so
   * a successful result can be fed back to from_json().
   *
   * Header variables are fully preserved: each one is serialized into the
   * optional root "headerVariables" array (name, dataType from the U<n>/S<n>/
   * V240 families, dimension labels, longName when it differs from the name,
   * and the published attributes). Datasets without header variables omit
   * the key entirely, keeping the output byte-identical to header-free
   * serialization. Physical layout is deliberately not part of the v1
   * creation form: a discovered header's chunk grid, compressor and codecs
   * are not carried, so re-creating preserves name, dtype, shape and
   * attributes but not the storage layout.
   *
   * A header whose dtype is not representable in the v1 creation schema
   * (V3 fixed_length_ascii/string/variable-length/datetime families, or
   * fixed_length_utf32 whose length_bytes is not 4*n) makes to_json() fail
   * with an absl::InvalidArgumentError naming the header variable and dtype
   * -- never a silent drop.
   * @param defaults Whether to include default values in the underlying
   * spec serialization.
   * @return The creation JSON on success, or an error.
   */
  Result<nlohmann::json> to_json(
      IncludeDefaults defaults = IncludeDefaults{}) const {
    nlohmann::json out;
    out["metadata"] = metadata;
    out["variables"] = nlohmann::json::array();
    for (const auto& key : variables.get_iterable_accessor()) {
      auto var_result = variables.at(key);
      if (!var_result.ok()) {
        return var_result.status();
      }
      std::vector<std::string> var_coordinates;
      auto coordinate_it = coordinates.find(key);
      if (coordinate_it != coordinates.end()) {
        var_coordinates = coordinate_it->second;
      }
      MDIO_ASSIGN_OR_RETURN(const nlohmann::json entry,
                            internal::VariableToCreationJson(
                                var_result.value(), var_coordinates, defaults));
      out["variables"].push_back(entry);
    }

    const auto header_keys = header_variables.get_iterable_accessor();
    out["headerVariables"] = nlohmann::json::array();
    for (const auto& key : header_keys) {
      auto header_result = header_variables.at(key);
      if (!header_result.ok()) {
        return header_result.status();
      }
      MDIO_ASSIGN_OR_RETURN(
          const nlohmann::json entry,
          internal::HeaderVariableToCreationJson(header_result.value()));
      out["headerVariables"].push_back(entry);
    }
    if (out["headerVariables"].empty()) {
      // Header-free datasets keep the exact b1413b7 output shape: the
      // optional key is only present when it carries entries.
      out.erase("headerVariables");
    } else {
      // Emit the root "dimensions" catalog with ONLY the standalone
      // declarations the headers need: labels that no ordinary variable
      // embeds in object form (those sizes already flow through the
      // variables). Sizes come from the headers' resolved domains. Omitted
      // entirely when nothing needs declaration (never null or []).
      std::unordered_map<std::string, tensorstore::Index> declared_by_variables;
      for (const auto& entry : out["variables"]) {
        if (!entry.contains("dimensions") || !entry["dimensions"].is_array()) {
          continue;
        }
        for (const auto& dimension : entry["dimensions"]) {
          if (dimension.is_object() && dimension.contains("name") &&
              dimension["name"].is_string() && dimension.contains("size")) {
            declared_by_variables[dimension["name"].get<std::string>()] =
                dimension["size"].get<tensorstore::Index>();
          }
        }
      }
      nlohmann::json root_dimensions = nlohmann::json::array();
      std::unordered_map<std::string, tensorstore::Index> emitted;
      for (const auto& key : header_keys) {
        const auto& header = header_variables.at(key).value();
        auto dimensions_view = header.dimensions();
        auto label_it = dimensions_view.labels().begin();
        auto shape_it = dimensions_view.shape().begin();
        for (; label_it != dimensions_view.labels().end();
             ++label_it, ++shape_it) {
          const std::string label(*label_it);
          if (label.empty()) {
            continue;
          }
          const tensorstore::Index size = *shape_it;
          // The catalog resolves ONE size per label on re-input, so every
          // reference of the same label must agree: a header already
          // emitted, or an ordinary variable's object-form declaration. A
          // disagreement would be laundered into the first size seen and
          // silently reshape the other header on re-creation -- reject it
          // instead (same conflict rule as MergeRootDimensionCatalog).
          const auto emitted_it = emitted.find(label);
          if (emitted_it != emitted.end()) {
            if (emitted_it->second != size) {
              return absl::InvalidArgumentError(
                  "Dimension '" + label +
                  "' has conflicting header shapes: "
                  "the root catalog already declares " +
                  std::to_string(emitted_it->second) + " while header '" +
                  header.get_variable_name() + "' has shape " +
                  std::to_string(size) +
                  "; re-creation would silently "
                  "reshape the header.");
            }
            continue;
          }
          const auto declared_it = declared_by_variables.find(label);
          if (declared_it != declared_by_variables.end()) {
            if (declared_it->second != size) {
              return absl::InvalidArgumentError(
                  "Dimension '" + label +
                  "' has conflicting sizes: the "
                  "variables declare " +
                  std::to_string(declared_it->second) + " while header '" +
                  header.get_variable_name() + "' has shape " +
                  std::to_string(size) +
                  "; re-creation would silently "
                  "reshape the header.");
            }
            continue;
          }
          emitted.emplace(label, size);
          root_dimensions.push_back({{"name", label}, {"size", size}});
        }
      }
      if (!root_dimensions.empty()) {
        out["dimensions"] = root_dimensions;
      }
    }

    // The output must be consumable by from_json(); validate a copy because
    // validate_dataset normalizes legacy compressor keys in place.
    nlohmann::json validated = out;
    absl::Status validation = validate_dataset(validated);
    if (!validation.ok()) {
      return absl::Status(
          absl::StatusCode::kInvalidArgument,
          "to_json() produced a spec that fails creation validation: " +
              std::string(validation.message()));
    }
    return out;
  }

  /// variables contained in the dataset
  VariableCollection variables;

  /// metadata-only header variables (e.g. SEG-Y file header)
  HeaderVariableCollection header_variables;

  /// link a variable name to its coordinates via its name(s)
  coordinate_map coordinates;

  /// enumerate the dimensions
  tensorstore::IndexDomain<> domain;

  /**
   * @brief Gets the context used to open this Dataset.
   * @return The TensorStore context.
   */
  tensorstore::Context getContext() const { return context_; }

 private:
  /// the metadata associated with the dataset (root .zattrs)
  ::nlohmann::json metadata;

  /// the context used to open/create this dataset
  tensorstore::Context context_;
};
}  // namespace mdio
