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

#ifndef MDIO_IMPL_H_
#define MDIO_IMPL_H_
#include <atomic>
#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

#include "tensorstore/index_space/dimension_identifier.h"
#include "tensorstore/tensorstore.h"
#include "tensorstore/util/future.h"

/**
 * MDIO makes extensive use of the Tensorstore library.
 * Ideally the user should never know that Tensorstore is being used under the
 * hood. For that reason we have updated the namespaces that should be
 * user-facing to reflect the API conventions. It is not indended to be an
 * exhaustive namespacing of the internal usages, although the API should still
 * use these namespaces wherever possible.
 */

#define MDIO_ASSIGN_OR_RETURN(...) TENSORSTORE_ASSIGN_OR_RETURN(__VA_ARGS__)
#define MDIO_RETURN_IF_ERROR(...) TENSORSTORE_RETURN_IF_ERROR(__VA_ARGS__)

namespace mdio {

// External bleeds
using DimensionIdentifier = tensorstore::DimensionIdentifier;
using Index = tensorstore::Index;
using DimensionIndex = tensorstore::DimensionIndex;
using ReadWriteMode = tensorstore::ReadWriteMode;
using ArrayOriginKind = tensorstore::ArrayOriginKind;
template <typename T>
using Future = tensorstore::Future<T>;
using WriteFutures = tensorstore::WriteFutures;
template <long int Rank>  // NOLINT: This is a Tensorstore convention
using IndexDomainView = tensorstore::IndexDomainView<Rank>;
using DataType = tensorstore::DataType;
template <typename T>
using Result = tensorstore::Result<T>;
using Spec = tensorstore::Spec;
using MustAllocateConstraint = tensorstore::MustAllocateConstraint;
template <typename T, DimensionIndex R, ArrayOriginKind OriginKind>
using SharedArray =
    tensorstore::SharedArray<T, R, OriginKind, tensorstore::container>;
using TransactionalOpenOptions = tensorstore::TransactionalOpenOptions;
using IncludeDefaults = tensorstore::IncludeDefaults;
using Context = tensorstore::Context;

// Type bleeds
namespace dtypes {
using uint8_t = tensorstore::dtypes::uint8_t;
using uint16_t = tensorstore::dtypes::uint16_t;
using uint32_t = tensorstore::dtypes::uint32_t;
using uint64_t = tensorstore::dtypes::uint64_t;
using int8_t = tensorstore::dtypes::int8_t;
using int16_t = tensorstore::dtypes::int16_t;
using int32_t = tensorstore::dtypes::int32_t;
using int64_t = tensorstore::dtypes::int64_t;
using float_16_t =
    tensorstore::dtypes::float16_t;  // We seem to need to format float16 like
                                     // this for clean Clang compiling
using float32_t = tensorstore::dtypes::float32_t;
using float64_t = tensorstore::dtypes::float64_t;
using complex64_t = tensorstore::dtypes::complex64_t;
using complex128_t = tensorstore::dtypes::complex128_t;
using byte_t = tensorstore::dtypes::byte_t;
using bool_t = tensorstore::dtypes::bool_t;
}  // namespace dtypes

namespace units {
// Angle units
constexpr std::string_view kDegrees = "deg";
constexpr std::string_view kRadians = "rad";

// Density units
constexpr std::string_view kGramsPerCubicCentimeter = "g/cm**3";
constexpr std::string_view kKilogramsPerCubicMeter = "kg/m**3";
constexpr std::string_view kPoundsPerGallon = "lb/gal";

// Frequency units
constexpr std::string_view kHertz = "Hz";

// Length units
constexpr std::string_view kMillimeters = "mm";
constexpr std::string_view kCentimeters = "cm";
constexpr std::string_view kMeters = "m";
constexpr std::string_view kKilometers = "km";
constexpr std::string_view kInches = "in";
constexpr std::string_view kFeet = "ft";
constexpr std::string_view kYards = "yd";
constexpr std::string_view kMiles = "mi";

// Speed units
constexpr std::string_view kMetersPerSecond = "m/s";
constexpr std::string_view kFeetPerSecond = "ft/s";

// Time units
constexpr std::string_view kNanoseconds = "ns";
constexpr std::string_view kMicroseconds = "µs";
constexpr std::string_view kMilliseconds = "ms";
constexpr std::string_view kSeconds = "s";
constexpr std::string_view kMinutes = "min";
constexpr std::string_view kHours = "h";
constexpr std::string_view kDays = "d";

// Voltage units
constexpr std::string_view kMicrovolts = "µV";
constexpr std::string_view kMillivolts = "mV";
constexpr std::string_view kVolts = "V";
}  // namespace units

// Special constants bleeds
constexpr DimensionIndex dynamic_rank = tensorstore::dynamic_rank;
constexpr ArrayOriginKind zero_origin = tensorstore::zero_origin;
constexpr ArrayOriginKind offset_origin = tensorstore::offset_origin;

namespace ContiguousLayoutOrder {
// These are a 1 to 1 mapping of the Tensorstore enums to an MDIO namespace.
constexpr tensorstore::ContiguousLayoutOrder c =
    tensorstore::ContiguousLayoutOrder::c;
constexpr tensorstore::ContiguousLayoutOrder right =
    tensorstore::ContiguousLayoutOrder::right;
constexpr tensorstore::ContiguousLayoutOrder row_major =
    tensorstore::ContiguousLayoutOrder::row_major;
constexpr tensorstore::ContiguousLayoutOrder left =
    tensorstore::ContiguousLayoutOrder::left;
constexpr tensorstore::ContiguousLayoutOrder fortran =
    tensorstore::ContiguousLayoutOrder::fortran;
constexpr tensorstore::ContiguousLayoutOrder column_major =
    tensorstore::ContiguousLayoutOrder::column_major;
}  // namespace ContiguousLayoutOrder

/**
 * @brief A collection of frequently used constants when working with MDIO.
 * Currently it contains the following frequently used constants:
 * - OpenMode: Common operators for opening or creating a file.
 * - dtypes: Supported dtypes specifically called out by the MDIO V1.0
 * specification. These dtypes are intended for Variable type-checking and not
 * type-casting.
 */
namespace constants {
// Common open mode operators

/// Open a pre-existing file.
constexpr auto kOpen = tensorstore::OpenMode::open;
/// Create a new file and delete any existing file.
constexpr auto kCreateClean =
    (tensorstore::OpenMode::create | tensorstore::OpenMode::delete_existing);
/// Create a new file or error if it already exists.
constexpr auto kCreate = tensorstore::OpenMode::create;

/// Tensorstore appears to be imposing a max size of 0x3fffffffffffffff
constexpr uint64_t kMaxSize = 4611686018427387903;

// Supported dtypes
constexpr auto kBool = tensorstore::dtype_v<mdio::dtypes::bool_t>;
constexpr auto kInt8 = tensorstore::dtype_v<mdio::dtypes::int8_t>;
constexpr auto kInt16 = tensorstore::dtype_v<mdio::dtypes::int16_t>;
constexpr auto kInt32 = tensorstore::dtype_v<mdio::dtypes::int32_t>;
constexpr auto kInt64 = tensorstore::dtype_v<mdio::dtypes::int64_t>;
constexpr auto kUint8 = tensorstore::dtype_v<mdio::dtypes::uint8_t>;
constexpr auto kUint16 = tensorstore::dtype_v<mdio::dtypes::uint16_t>;
constexpr auto kUint32 = tensorstore::dtype_v<mdio::dtypes::uint32_t>;
constexpr auto kUint64 = tensorstore::dtype_v<mdio::dtypes::uint64_t>;
constexpr auto kFloat16 = tensorstore::dtype_v<mdio::dtypes::float_16_t>;
constexpr auto kFloat32 = tensorstore::dtype_v<mdio::dtypes::float32_t>;
constexpr auto kFloat64 = tensorstore::dtype_v<mdio::dtypes::float64_t>;
constexpr auto kComplex64 = tensorstore::dtype_v<mdio::dtypes::complex64_t>;
constexpr auto kComplex128 = tensorstore::dtype_v<mdio::dtypes::complex128_t>;
constexpr auto kByte = tensorstore::dtype_v<mdio::dtypes::byte_t>;
}  // namespace constants

namespace internal {
// Gets set by -DMAX_NUM_SLICES cmake flag or defaults to 32
constexpr std::size_t kMaxNumSlices = MAX_NUM_SLICES;
constexpr std::string_view kInertSliceKey =
    "MDIO_INERT_SLICE_KEY_CONSTANT_NO_USE";

/**
 * @brief Shared settle-all barrier state for WaitAllSettled.
 *
 * Each input future settles into its positional status slot and then
 * decrements a countdown that is pre-initialized with the total input count
 * BEFORE any callback can register, so an already-ready input (whose callback
 * fires inline) can never observe a partial count. The last input to settle
 * resolves the aggregate promise with the FIRST error in input order — the
 * positional order is the caller's root-first priority, not temporal error
 * arrival.
 *
 * Ownership: the shared_ptr held by every registered callback keeps the
 * promise alive until every input has settled, outliving the caller's scope.
 */
struct SettleAllBarrierState {
  SettleAllBarrierState(std::size_t num_inputs,
                        tensorstore::Promise<void> aggregate_promise)
      : remaining(num_inputs),
        statuses(num_inputs),
        promise(std::move(aggregate_promise)) {}

  // Records the settled status of input `slot` and resolves the promise once
  // every input has settled. The slot is written before the release-decrement;
  // the final decrement's acquire pairs with every earlier release in the
  // RMW chain, so the resolving thread observes all slots without a data
  // race.
  void Settle(std::size_t slot, absl::Status status) {
    statuses[slot] = std::move(status);
    if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      absl::Status first_error = absl::OkStatus();
      for (const auto& settled : statuses) {
        if (!settled.ok()) {
          first_error = settled;
          break;
        }
      }
      promise.SetResult(std::move(first_error));
    }
  }

  std::atomic<std::size_t> remaining;
  std::vector<absl::Status> statuses;
  tensorstore::Promise<void> promise;
};

/**
 * @brief A wait-all barrier that resolves only when EVERY input has settled.
 *
 * Unlike tensorstore::WaitAllFuture (LinkError/PropagateFirstErrorPolicy,
 * which resolves on the first error while siblings are still in flight), this
 * barrier keeps the aggregate future unresolved until every input future is
 * ready — success or error. The result is OkStatus, or the first error in
 * input order when the caller positions the root metadata write first.
 *
 * No cancellation, rollback, or error masking is performed: inputs continue
 * independently, but none may still be running once the returned future
 * resolves.
 *
 * @param futures The futures to wait for (type-erased).
 * @return A future resolving only after all inputs settled.
 */
inline Future<void> WaitAllSettled(
    std::vector<tensorstore::AnyFuture> futures) {
  auto pair = tensorstore::PromiseFuturePair<void>::Make();
  if (futures.empty()) {
    pair.promise.SetResult(absl::OkStatus());
    return pair.future;
  }
  auto state =
      std::make_shared<SettleAllBarrierState>(futures.size(), pair.promise);
  for (std::size_t slot = 0; slot < futures.size(); ++slot) {
    // The callback fires inline for already-ready inputs; the shared state
    // keeps the aggregate promise valid until the last input settles.
    futures[slot].UntypedExecuteWhenReady(
        [state, slot](tensorstore::AnyFuture ready) {
          state->Settle(slot, ready.status());
        });
  }
  return pair.future;
}

/**
 * @brief Typed settle-all barrier collecting per-input statuses.
 *
 * Same all-settled semantics as the AnyFuture overload, with the statuses of
 * the typed inputs collected into positional slots so the reported error is
 * the first error in INPUT ORDER (root-first priority), regardless of which
 * input failed first in time.
 *
 * @tparam T The inputs' result type.
 * @param futures The typed futures to wait for.
 * @return A future resolving only after all inputs settled, with the first
 *     in-order error (or OkStatus).
 */
template <typename T>
Future<void> WaitAllSettled(std::vector<tensorstore::Future<T>> futures) {
  auto pair = tensorstore::PromiseFuturePair<void>::Make();
  if (futures.empty()) {
    pair.promise.SetResult(absl::OkStatus());
    return pair.future;
  }
  auto state =
      std::make_shared<SettleAllBarrierState>(futures.size(), pair.promise);
  for (std::size_t slot = 0; slot < futures.size(); ++slot) {
    futures[slot].ExecuteWhenReady(
        [state, slot](tensorstore::ReadyFuture<T> ready) {
          state->Settle(slot, ready.status());
        });
  }
  return pair.future;
}

}  // namespace internal

}  // namespace mdio

#endif  // MDIO_IMPL_H_
