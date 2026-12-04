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

#include "mdio/dataset.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/initialize.h"
#include "absl/log/internal/log_sink_set.h"
#include "absl/log/log_sink.h"
#include "absl/log/scoped_mock_log.h"
#include "mdio/dataset_factory.h"
#include "mdio/zarr/zarr.h"
#include "tensorstore/driver/driver.h"
#include "tensorstore/driver/registry.h"
#include "tensorstore/index_space/dim_expression.h"
#include "tensorstore/index_space/index_domain_builder.h"
#include "tensorstore/kvstore/kvstore.h"
#include "tensorstore/kvstore/operations.h"
#include "tensorstore/open.h"
#include "tensorstore/tensorstore.h"
#include "tensorstore/util/future.h"
#include "tensorstore/util/status_testutil.h"

// clang-format off
#include <nlohmann/json.hpp>  // NOLINT
// clang-format on
namespace {

// Initialize Abseil logging before tests run: before InitializeLog() is
// called, log messages are directed only to stderr and registered LogSinks
// capture nothing (same pattern as gcs_test.cc).
struct AbslLogInit {
  AbslLogInit() { absl::InitializeLog(); }
};
static AbslLogInit absl_log_init;

/**
 * @brief Returns a string representation of the Zarr version for naming.
 */
std::string ZarrVersionToString(mdio::zarr::ZarrVersion version) {
  return version == mdio::zarr::ZarrVersion::kV3 ? "V3" : "V2";
}

/**
 * @brief Returns the base path for test data based on Zarr version.
 */
std::string GetBasePath(mdio::zarr::ZarrVersion version) {
  return version == mdio::zarr::ZarrVersion::kV3 ? "zarrs/dataset_test_v3"
                                                 : "zarrs/dataset_test";
}

/**
 * @brief Returns a schema exercising both scalar and struct-array variables.
 * Both V2 and V3 support the struct array (image_headers).
 */
::nlohmann::json GetToyExample() {
  std::string schema = R"(
        {
  "metadata": {
    "name": "campos_3d",
    "apiVersion": "1.0.0",
    "createdOn": "2023-12-12T15:02:06.413469-06:00",    
    "attributes": {
      "textHeader": [
        "C01 .......................... ",
        "C02 .......................... ",
        "C03 .......................... "
      ],
      "foo": "bar"
    }
  },
  "variables": [
    {
      "name": "image",
      "dataType": "float32",
      "dimensions": [
        {"name": "inline", "size": 256},
        {"name": "crossline", "size": 512},
        {"name": "depth", "size": 384}
      ],
      "metadata": {
        "chunkGrid": {
          "name": "regular",
          "configuration": { "chunkShape": [128, 128, 128] }
        },
        "statsV1": {
          "count": 100,
          "sum": 1215.1,
          "sumSquares": 125.12,
          "min": 5.61,
          "max": 10.84,
          "histogram": {"binCenters":  [1, 2], "counts":  [10, 15]}
        },
        "attributes": {
          "fizz": "buzz"
        }
    },
      "coordinates": ["inline", "crossline", "depth", "cdp-x", "cdp-y"],
      "compressor": {"name": "blosc", "algorithm": "zstd"}
    },
    {
      "name": "velocity",
      "dataType": "float16",
      "dimensions": ["inline", "crossline", "depth"],
      "metadata": {
        "chunkGrid": {
          "name": "regular",
          "configuration": { "chunkShape": [128, 128, 128] }
        },
        "unitsV1": {"speed": "m/s"}
      },
      "coordinates": ["inline", "crossline", "depth", "cdp-x", "cdp-y"]
    },
    {
      "name": "image_inline",
      "dataType": "float32",
      "dimensions": ["inline", "crossline", "depth"],
      "longName": "inline optimized version of 3d_stack",
      "compressor": {"name": "blosc", "algorithm": "zstd"},
      "metadata": {
        "chunkGrid": {
          "name": "regular",
          "configuration": { "chunkShape": [4, 512, 512] }
        }
      },
      "coordinates": ["inline", "crossline", "depth", "cdp-x", "cdp-y"]
    },
    {
      "name": "image_headers",
      "dataType": {
        "fields": [
          {"name": "cdp-x", "format": "int32"},
          {"name": "cdp-y", "format": "int32"},
          {"name": "elevation", "format": "float16"},
          {"name": "some_scalar", "format": "float16"}
        ]
      },
      "dimensions": ["inline", "crossline"],
      "metadata": {
        "chunkGrid": {
          "name": "regular",
          "configuration": { "chunkShape": [128, 128] }
        }
      },
      "coordinates": ["inline", "crossline", "cdp-x", "cdp-y"]
    },
    {
      "name": "inline",
      "dataType": "uint32",
      "dimensions": [{"name": "inline", "size": 256}]
    },
    {
      "name": "crossline",
      "dataType": "uint32",
      "dimensions": [{"name": "crossline", "size": 512}]
    },
    {
      "name": "depth",
      "dataType": "uint32",
      "dimensions": [{"name": "depth", "size": 384}],
      "metadata": {
        "unitsV1": { "length": "m" }
      }
    },
    {
      "name": "cdp-x",
      "dataType": "float32",
      "dimensions": [
        {"name": "inline", "size": 256},
        {"name": "crossline", "size": 512}
      ],
      "metadata": {
        "unitsV1": { "length": "m" }
      }
    },
    {
      "name": "cdp-y",
      "dataType": "float32",
      "dimensions": [
        {"name": "inline", "size": 256},
        {"name": "crossline", "size": 512}
      ],
      "metadata": {
        "unitsV1": { "length": "m" }
      }
    }
  ]
}
    )";
  return ::nlohmann::json::parse(schema);
}

::nlohmann::json base_variable = {
    {"driver", "zarr"},
    {"kvstore", {{"driver", "file"}, {"path", "name"}}},
    {"attributes",
     {
         {"long_name", "foooooo ....."},   // required
         {"dimension_names", {"x", "y"}},  // required
     }},
    {"metadata",
     {
         {"compressor", {{"id", "blosc"}}},
         {"dtype", "<i2"},
         {"shape", {500, 500}},
         {"dimension_separator", "/"},
     }}};

std::vector<::nlohmann::json> make_vars() {
  auto jvar1 = base_variable;
  jvar1["kvstore"]["path"] = "dataset/var1";
  jvar1["attributes"]["long_name"] = "variable_1";
  jvar1["metadata"]["shape"] = {100, 200, 300};
  jvar1["attributes"]["dimension_names"] = {"inline", "crossline", "sample"};
  jvar1["attributes"]["coordinates"] = {"var2"};

  auto jvar2 = base_variable;
  jvar2["kvstore"]["path"] = "dataset/var2";
  jvar2["attributes"]["long_name"] = "variable_2";
  jvar2["metadata"]["shape"] = {100, 200};
  jvar2["metadata"]["chunks"] = {20, 20};
  jvar2["attributes"]["dimension_names"] = {"inline", "crossline"};

  return {jvar1, jvar2};
}

mdio::Dataset make() {
  auto json_vars = make_vars();

  auto var1 =
      mdio::Variable<>::Open(json_vars[0], mdio::constants::kCreateClean)
          .value();

  auto var2 =
      mdio::Variable<>::Open(json_vars[1], mdio::constants::kCreateClean)
          .value();

  ::nlohmann::json metadata = {{"name", "my dataset"}};

  mdio::VariableCollection variables;
  variables.add("var1", var1);
  variables.add("var2", var2);

  mdio::coordinate_map coords = {
      {"var1", {"inline", "crossline", "sample"}},
      {"var2", {"inline", "crossline"}},
  };

  // there is an implied sorting for dimensions here.
  auto domain_result = tensorstore::IndexDomainBuilder<>(3)
                           .origin({0, 0, 0})
                           .shape({100, 200, 300})
                           .labels({"inline", "crossline", "sample"})
                           .Finalize();

  return {metadata, variables, coords, domain_result.value()};
}

mdio::Result<mdio::Dataset> makePopulated(const std::string& path) {
  std::string schema = R"(
{
  "metadata": {
    "name": "selTester",
    "apiVersion": "1.0.0",
    "createdOn": "2024-08-23T08:56:00.000000-06:00"
  },
  "variables": [
    {
      "name": "data",
      "dataType": "float32",
      "dimensions": [
        {"name": "inline", "size": 10},
        {"name": "crossline", "size": 15},
        {"name": "depth", "size": 20}
      ]
    },
    {
      "name": "inline",
      "dataType": "int32",
      "dimensions": [{"name": "inline", "size": 10}]
    },
    {
      "name": "crossline",
      "dataType": "int32",
      "dimensions": [{"name": "crossline", "size": 15}]
    },
    {
      "name": "depth",
      "dataType": "int32",
      "dimensions": [{"name": "depth", "size": 20}]
    }
  ]
})";
  nlohmann::json j = nlohmann::json::parse(schema);
  auto dsFut = mdio::Dataset::from_json(j, path, mdio::constants::kCreateClean);
  if (!dsFut.status().ok()) {
    return dsFut.status();
  }
  auto ds = dsFut.value();
  MDIO_ASSIGN_OR_RETURN(auto dataVar,
                        ds.variables.get<mdio::dtypes::float32_t>("data"));
  MDIO_ASSIGN_OR_RETURN(auto inlineVar,
                        ds.variables.get<mdio::dtypes::int32_t>("inline"));
  MDIO_ASSIGN_OR_RETURN(auto crosslineVar,
                        ds.variables.get<mdio::dtypes::int32_t>("crossline"));
  MDIO_ASSIGN_OR_RETURN(auto depthVar,
                        ds.variables.get<mdio::dtypes::int32_t>("depth"));

  MDIO_ASSIGN_OR_RETURN(auto dataData,
                        mdio::from_variable<mdio::dtypes::float32_t>(dataVar));
  MDIO_ASSIGN_OR_RETURN(auto inlineData,
                        mdio::from_variable<mdio::dtypes::int32_t>(inlineVar));
  MDIO_ASSIGN_OR_RETURN(
      auto crosslineData,
      mdio::from_variable<mdio::dtypes::int32_t>(crosslineVar));
  MDIO_ASSIGN_OR_RETURN(auto depthData,
                        mdio::from_variable<mdio::dtypes::int32_t>(depthVar));

  auto dataAccessor = dataData.get_data_accessor();
  auto inlineAccessor = inlineData.get_data_accessor();
  auto crosslineAccessor = crosslineData.get_data_accessor();
  auto depthAccessor = depthData.get_data_accessor();

  // Inline has some repeated values to show possible conditions for slicing
  std::vector<mdio::dtypes::int32_t> inlineCoords(
      {1, 2, 3, 4, 3, 5, 6, 7, 8, 8});

  for (int i = 0; i < 10; ++i) {
    inlineAccessor({i}) = inlineCoords[i];
  }

  // Assign some coordinate values
  for (int i = 0; i < 15; ++i) {
    crosslineAccessor({i}) = i + 18;
  }
  for (int i = 0; i < 20; ++i) {
    depthAccessor({i}) = i + 50;
  }

  auto inlineFut = inlineVar.Write(inlineData);
  auto crosslineFut = crosslineVar.Write(crosslineData);
  auto depthFut = depthVar.Write(depthData);

  // Assign some data to the data variable
  for (int i = 0; i < 10; ++i) {
    for (int j = 0; j < 15; ++j) {
      for (int k = 0; k < 20; ++k) {
        dataAccessor({i, j, k}) =
            static_cast<float>(inlineCoords[i]) +
            static_cast<float>(j) / 100;  // Do nothing special for depth
      }
    }
  }

  auto dataFut = dataVar.Write(dataData);

  if (!inlineFut.status().ok()) {
    return inlineFut.status();
  }
  if (!crosslineFut.status().ok()) {
    return crosslineFut.status();
  }
  if (!depthFut.status().ok()) {
    return depthFut.status();
  }
  if (!dataFut.status().ok()) {
    return dataFut.status();
  }

  return ds;
}

TEST(DatasetSpec, valid) {
  auto dataset = make();

  // Use the iterable accessor to get sorted keys
  auto keys = dataset.variables.get_iterable_accessor();
  ASSERT_TRUE(keys.size() == 2) << "Expected 2 variables in the dataset";
  EXPECT_TRUE(keys[0] == "var1") << "Expected first variable to be var1";
  EXPECT_TRUE(keys[1] == "var2") << "Expected second variable to be var2";

  auto result = dataset.variables.get("var1");
  ASSERT_TRUE(result.status().ok()) << result.status();
}

TEST(Dataset, isel) {
  auto json_vars = GetToyExample();

  auto dataset = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                          mdio::constants::kCreateClean)
                     .result();

  ASSERT_TRUE(dataset.ok());

  mdio::RangeDescriptor<mdio::Index> desc1 = {"inline", 0, 5, 1};

  auto slice = dataset->isel(desc1);

  ASSERT_TRUE(slice.ok());

  auto domain = slice->domain;

  ASSERT_EQ(domain.rank(), 3) << "Tensorstore should have 3 dimensions";

  // Check depth range
  auto depthRange = domain[1];
  EXPECT_EQ(depthRange.interval().inclusive_min(), 0)
      << "Depth range should start at 0";
  EXPECT_EQ(depthRange.interval().exclusive_max(), 384)
      << "Depth range should end at 384";

  // Check crossline range
  auto crosslineRange = domain[0];
  EXPECT_EQ(crosslineRange.interval().inclusive_min(), 0)
      << "Crossline range should start at 0";
  EXPECT_EQ(crosslineRange.interval().exclusive_max(), 512)
      << "Crossline range should end at 512";

  // Check inline range
  auto inlineRange = domain[2];
  EXPECT_EQ(inlineRange.interval().inclusive_min(), 0)
      << "Inline range should start at 0";
  EXPECT_EQ(inlineRange.interval().exclusive_max(), 5)
      << "Inline range should end at 5";
}

TEST(Dataset, iselWithStride) {
  // Tests the integrity of data that is written with a strided slice.
  std::string iselPath = "zarrs/acceptance";
  {  // Scoping the dataset creation to ensure the variables are cleaned up
     // before the testing.
    auto json_vars = GetToyExample();
    auto dataset = mdio::Dataset::from_json(json_vars, iselPath,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(dataset.status().ok()) << dataset.status();
    auto ds = dataset.value();

    mdio::RangeDescriptor<mdio::Index> desc1 = {"inline", 0, 256, 2};
    auto sliceRes = ds.isel(desc1);
    ASSERT_TRUE(sliceRes.status().ok()) << sliceRes.status();
    ds = sliceRes.value();

    auto ilVarRes = ds.variables.get<mdio::dtypes::uint32_t>("inline");
    ASSERT_TRUE(ilVarRes.status().ok()) << ilVarRes.status();
    auto ilVar = ilVarRes.value();

    auto ilDataRes = mdio::from_variable<mdio::dtypes::uint32_t>(ilVar);
    ASSERT_TRUE(ilDataRes.status().ok()) << ilDataRes.status();
    auto ilData = ilDataRes.value();

    auto ilAccessor = ilData.get_data_accessor().data();
    for (uint32_t i = 0; i < 128; i++) {
      ilAccessor[i] = i * 2;
    }

    auto ilFut = ilVar.Write(ilData);

    ASSERT_TRUE(ilFut.status().ok()) << ilFut.status();

    // --- Begin new QC data generation for the "image" variable (float32) ---
    auto imageVarRes = ds.variables.get<mdio::dtypes::float32_t>("image");
    ASSERT_TRUE(imageVarRes.status().ok()) << imageVarRes.status();
    auto imageVar = imageVarRes.value();

    auto imageDataRes = mdio::from_variable<mdio::dtypes::float32_t>(imageVar);
    ASSERT_TRUE(imageDataRes.status().ok()) << imageDataRes.status();
    auto imageData = imageDataRes.value();

    auto imageAccessor = imageData.get_data_accessor().data();
    for (uint32_t i = 0; i < 128; i++) {
      for (uint32_t j = 0; j < 512; j++) {
        for (uint32_t k = 0; k < 384; k++) {
          imageAccessor[i * (512 * 384) + j * 384 + k] =
              static_cast<float>(i * 2) + j * 0.1f + k * 0.01f;
        }
      }
    }

    auto imageWriteFut = imageVar.Write(imageData);
    ASSERT_TRUE(imageWriteFut.status().ok()) << imageWriteFut.status();
  }  // end of scoping the dataset creation to ensure the variables are cleaned
     // up before the testing.

  auto reopenedDsFut = mdio::Dataset::Open(iselPath, mdio::constants::kOpen);
  ASSERT_TRUE(reopenedDsFut.status().ok()) << reopenedDsFut.status();
  auto reopenedDs = reopenedDsFut.value();

  auto inlineVarRes =
      reopenedDs.variables.get<mdio::dtypes::uint32_t>("inline");
  ASSERT_TRUE(inlineVarRes.status().ok()) << inlineVarRes.status();
  auto inlineVar = inlineVarRes.value();

  auto inlineDataFut = inlineVar.Read();
  ASSERT_TRUE(inlineDataFut.status().ok()) << inlineDataFut.status();
  auto inlineData = inlineDataFut.value();
  auto inlineAccessor = inlineData.get_data_accessor().data();
  for (uint32_t i = 0; i < 256; i++) {
    if (i % 2 == 0) {
      ASSERT_EQ(inlineAccessor[i], i) << "Expected inline value to be " << i
                                      << " but got " << inlineAccessor[i];
    } else {
      // Unwritten (odd) indices hold the fill value, which for uint32 mirrors
      // mdio-python's type-max convention (4294967295).
      ASSERT_EQ(inlineAccessor[i], std::numeric_limits<uint32_t>::max())
          << "Expected inline value to be fill value "
          << std::numeric_limits<uint32_t>::max() << " but got "
          << inlineAccessor[i];
    }
  }

  auto imageVarResReopen =
      reopenedDs.variables.get<mdio::dtypes::float32_t>("image");
  ASSERT_TRUE(imageVarResReopen.status().ok()) << imageVarResReopen.status();
  auto imageVarReopen = imageVarResReopen.value();

  auto imageDataFut = imageVarReopen.Read();
  ASSERT_TRUE(imageDataFut.status().ok()) << imageDataFut.status();
  auto imageDataFull = imageDataFut.value();
  auto imageAccessorFull = imageDataFull.get_data_accessor().data();

  // Instead of checking all 256x512x384 elements (which can be very time
  // consuming), we check a few sample indices. For full "image" variable, for
  // every full inline index i: if (i % 2 == 0): the expected value is i +
  // j*0.1f + k*0.01f, otherwise NaN.
  std::vector<uint32_t> sample_i = {0, 1, 2,
                                    255};  // mix of even and odd indices
  std::vector<uint32_t> sample_j = {0, 256, 511};
  std::vector<uint32_t> sample_k = {0, 100, 383};

  for (auto i : sample_i) {
    for (auto j : sample_j) {
      for (auto k : sample_k) {
        size_t index = i * (512 * 384) + j * 384 + k;
        float actual = imageAccessorFull[index];

        if (i % 2 == 0) {
          // For even indices, we expect a specific value
          float expected = static_cast<float>(i) + j * 0.1f + k * 0.01f;
          ASSERT_FLOAT_EQ(actual, expected)
              << "QC mismatch in image variable at (" << i << ", " << j << ", "
              << k << ")";
        } else {
          // For odd indices, we expect NaN
          ASSERT_TRUE(std::isnan(actual))
              << "Expected NaN at (" << i << ", " << j << ", " << k
              << ") but got " << actual;
        }
      }
    }
  }
  // --- End new QC check for the "image" variable ---
}

TEST(Dataset, iselWithStrideAndExistingData) {
  std::string testPath = "zarrs/slice_scale_test";
  float scaleFactor = 2.5f;

  // --- Step 1: Initialize the entire image variable with QC values and Write
  // it ---
  {
    // Create a new dataset
    auto json_vars = GetToyExample();
    auto dataset = mdio::Dataset::from_json(json_vars, testPath,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(dataset.status().ok()) << dataset.status();
    auto ds = dataset.value();

    // Get the "image" variable (expected to be float32_t type)
    auto imageVarRes = ds.variables.get<mdio::dtypes::float32_t>("image");
    ASSERT_TRUE(imageVarRes.status().ok()) << imageVarRes.status();
    auto imageVar = imageVarRes.value();

    auto imageDataRes = mdio::from_variable<mdio::dtypes::float32_t>(imageVar);
    ASSERT_TRUE(imageDataRes.status().ok()) << imageDataRes.status();
    auto imageData = imageDataRes.value();
    auto imageAccessor = imageData.get_data_accessor().data();

    // Initialize the entire "image" variable with QC values.
    // For this test, we assume dimensions 256 x 512 x 384.
    for (uint32_t i = 0; i < 256; i++) {
      for (uint32_t j = 0; j < 512; j++) {
        for (uint32_t k = 0; k < 384; k++) {
          imageAccessor[i * (512 * 384) + j * 384 + k] =
              static_cast<float>(i) + j * 0.1f + k * 0.01f;
        }
      }
    }

    auto writeFut = imageVar.Write(imageData);
    ASSERT_TRUE(writeFut.status().ok()) << writeFut.status();
  }  // End of Step 1

  // --- Step 2: Slice with stride of 2 and scale the values of the "image"
  // variable ---
  {
    // Re-open the dataset for modifications.
    auto reopenedDsFut = mdio::Dataset::Open(testPath, mdio::constants::kOpen);
    ASSERT_TRUE(reopenedDsFut.status().ok()) << reopenedDsFut.status();
    auto ds = reopenedDsFut.value();

    // Slice the dataset along the "inline" dimension using a stride of 2.
    mdio::RangeDescriptor<mdio::Index> desc = {"inline", 0, 256, 2};
    auto sliceRes = ds.isel(desc);
    ASSERT_TRUE(sliceRes.status().ok()) << sliceRes.status();
    auto ds_slice = sliceRes.value();

    // Get the "image" variable from the sliced dataset.
    auto imageVarRes = ds_slice.variables.get<mdio::dtypes::float32_t>("image");
    ASSERT_TRUE(imageVarRes.status().ok()) << imageVarRes.status();
    auto imageVar = imageVarRes.value();

    auto imageDataFut = imageVar.Read();
    ASSERT_TRUE(imageDataFut.status().ok()) << imageDataFut.status();
    auto imageData = imageDataFut.value();
    auto imageAccessor = imageData.get_data_accessor().data();

    // The sliced "image" now has dimensions 128 x 512 x 384 because we selected
    // every 2nd index. Scale each element in the slice by 'scaleFactor'
    for (uint32_t ii = 0; ii < 128;
         ii++) {  // 'ii' corresponds to original index i = ii * 2.
      for (uint32_t j = 0; j < 512; j++) {
        for (uint32_t k = 0; k < 384; k++) {
          size_t index = ii * (512 * 384) + j * 384 + k;
          imageAccessor[index] *= scaleFactor;
        }
      }
    }
    // Write the updated (scaled) data back to the dataset.
    auto writeFut = imageVar.Write(imageData);
    ASSERT_TRUE(writeFut.status().ok()) << writeFut.status();
  }  // End of Step 2

  // --- Step 3: Read the entire image variable and validate QC values ---
  {
    // Re-open the dataset for the final validation.
    auto reopenedDsFut = mdio::Dataset::Open(testPath, mdio::constants::kOpen);
    ASSERT_TRUE(reopenedDsFut.status().ok()) << reopenedDsFut.status();
    auto ds = reopenedDsFut.value();

    auto imageVarRes = ds.variables.get<mdio::dtypes::float32_t>("image");
    ASSERT_TRUE(imageVarRes.status().ok()) << imageVarRes.status();
    auto imageVar = imageVarRes.value();

    auto imageReadFut = imageVar.Read();
    ASSERT_TRUE(imageReadFut.status().ok()) << imageReadFut.status();
    auto imageData = imageReadFut.value();
    auto imageAccessor = imageData.get_data_accessor().data();

    // Validate the values over the entire "image" variable.
    // For even inline indices (i % 2 == 0) we expect the initial QC value
    // scaled by 'scaleFactor'. For odd inline indices, the original QC values
    // should remain.
    for (uint32_t i = 0; i < 256; i++) {
      for (uint32_t j = 0; j < 512; j++) {
        for (uint32_t k = 0; k < 384; k++) {
          size_t index = i * (512 * 384) + j * 384 + k;
          float baseValue = static_cast<float>(i) + j * 0.1f + k * 0.01f;
          float expected = (i % 2 == 0) ? baseValue * scaleFactor : baseValue;
          auto val = imageAccessor[index];
          ASSERT_FLOAT_EQ(val, expected)
              << "Mismatch at (" << i << ", " << j << ", " << k
              << "): expected " << expected << ", but got " << val;
        }
      }
    }
  }  // End of Step 3
}

TEST(Dataset, selValue) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::ValueDescriptor<mdio::dtypes::int32_t> ilValue = {"inline", 1};

  auto sliceRes = ds.sel(ilValue);
  ASSERT_TRUE(sliceRes.ok()) << sliceRes.status();
  auto slicedDs = sliceRes.value();

  auto inlineVarRes = slicedDs.variables.at("inline");
  ASSERT_TRUE(inlineVarRes.status().ok()) << inlineVarRes.status();
  auto samples = inlineVarRes.value().num_samples();
  EXPECT_EQ(samples, 1) << "Expected 1 sample for inline but got " << samples;

  auto xlineVarRes = slicedDs.variables.at("crossline");
  ASSERT_TRUE(xlineVarRes.status().ok()) << xlineVarRes.status();
  samples = xlineVarRes.value().num_samples();
  EXPECT_EQ(samples, 15) << "Expected 15 samples for crossline but got "
                         << samples;

  auto depthVarRes = slicedDs.variables.at("depth");
  ASSERT_TRUE(depthVarRes.status().ok()) << depthVarRes.status();
  samples = depthVarRes.value().num_samples();
  EXPECT_EQ(samples, 20) << "Expected 20 samples for depth but got " << samples;

  auto dataVarRes = slicedDs.variables.at("data");
  ASSERT_TRUE(dataVarRes.status().ok()) << dataVarRes.status();
  samples = dataVarRes.value().num_samples();
  EXPECT_EQ(samples, 1 * 15 * 20)
      << "Expected 1*15*20 samples for data but got " << samples;
}

TEST(Dataset, selIndex) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  // Attempt to get the 0th dimension from the dataset (illegal)
  mdio::RangeDescriptor<mdio::dtypes::int32_t> ilRange = {0, 2, 5, 1};

  auto sliceRes = ds.sel(ilRange);
  ASSERT_FALSE(sliceRes.ok());
}

TEST(Dataset, selRepeatedValue) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::ValueDescriptor<mdio::dtypes::int32_t> ilValue = {"inline", 3};

  auto sliceRes = ds.sel(ilValue);
  ASSERT_TRUE(sliceRes.status().ok()) << sliceRes.status();
  auto slicedDs = sliceRes.value();

  auto inlineVarRes = slicedDs.variables.at("inline");
  ASSERT_TRUE(inlineVarRes.status().ok()) << inlineVarRes.status();
  auto samples = inlineVarRes.value().num_samples();
  EXPECT_EQ(samples, 2) << "Expected 1 sample for inline but got " << samples;

  auto xlineVarRes = slicedDs.variables.at("crossline");
  ASSERT_TRUE(xlineVarRes.status().ok()) << xlineVarRes.status();
  samples = xlineVarRes.value().num_samples();
  EXPECT_EQ(samples, 15) << "Expected 15 samples for crossline but got "
                         << samples;

  auto depthVarRes = slicedDs.variables.at("depth");
  ASSERT_TRUE(depthVarRes.status().ok()) << depthVarRes.status();
  samples = depthVarRes.value().num_samples();
  EXPECT_EQ(samples, 20) << "Expected 20 samples for depth but got " << samples;

  auto dataVarRes = slicedDs.variables.at("data");
  ASSERT_TRUE(dataVarRes.status().ok()) << dataVarRes.status();
  samples = dataVarRes.value().num_samples();
  EXPECT_EQ(samples, 2 * 15 * 20)
      << "Expected 2*15*20 samples for data but got " << samples;
}

TEST(Dataset, selMultipleValues) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::ValueDescriptor<mdio::dtypes::int32_t> ilValue = {"inline", 1};
  mdio::ValueDescriptor<mdio::dtypes::int32_t> xlValue = {"crossline", 20};

  auto sliceRes = ds.sel(ilValue, xlValue);
  ASSERT_TRUE(sliceRes.ok()) << sliceRes.status();
  auto slicedDs = sliceRes.value();

  auto inlineVarRes = slicedDs.variables.at("inline");
  ASSERT_TRUE(inlineVarRes.status().ok()) << inlineVarRes.status();
  auto samples = inlineVarRes.value().num_samples();
  EXPECT_EQ(samples, 1) << "Expected 1 sample for inline but got " << samples;

  auto xlineVarRes = slicedDs.variables.at("crossline");
  ASSERT_TRUE(xlineVarRes.status().ok()) << xlineVarRes.status();
  samples = xlineVarRes.value().num_samples();
  EXPECT_EQ(samples, 1) << "Expected 1 sample for crossline but got "
                        << samples;

  auto depthVarRes = slicedDs.variables.at("depth");
  ASSERT_TRUE(depthVarRes.status().ok()) << depthVarRes.status();
  samples = depthVarRes.value().num_samples();
  EXPECT_EQ(samples, 20) << "Expected 20 sample for depth but got " << samples;

  auto dataVarRes = slicedDs.variables.at("data");
  ASSERT_TRUE(dataVarRes.status().ok()) << dataVarRes.status();
  samples = dataVarRes.value().num_samples();
  EXPECT_EQ(samples, 1 * 1 * 20)
      << "Expected 1*1*20 samples for data but got " << samples;
}

TEST(Dataset, selRepeated) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::ValueDescriptor<mdio::dtypes::int32_t> ilValue1 = {"inline", 3};
  mdio::ValueDescriptor<mdio::dtypes::int32_t> ilValue2 = {"inline", 4};

  auto sliceRes = ds.sel(ilValue1, ilValue2);
  EXPECT_FALSE(sliceRes.status().ok())
      << "Descriptor with repeated labels are expressly forbidden, but passed "
         "anyway";
}

TEST(Dataset, selList) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  std::vector<mdio::dtypes::int32_t> selCoords = {2, 1, 5, 7};
  mdio::ListDescriptor<mdio::dtypes::int32_t> ilValues = {"inline", selCoords};

  auto sliceRes = ds.sel(ilValues);
  ASSERT_TRUE(sliceRes.ok()) << sliceRes.status();
}

TEST(Dataset, selListMissingCoord) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  std::vector<mdio::dtypes::int32_t> selCoords = {2, 1, 5, 7, 9};
  mdio::ListDescriptor<mdio::dtypes::int32_t> ilValues = {"inline", selCoords};

  auto sliceRes = ds.sel(ilValues);
  ASSERT_FALSE(sliceRes.ok()) << sliceRes.status();
}

TEST(Dataset, selRange) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::RangeDescriptor<mdio::dtypes::int32_t> ilRange = {"inline", 2, 5, 1};

  auto sliceRes = ds.sel(ilRange);
  ASSERT_TRUE(sliceRes.ok()) << sliceRes.status();
}

TEST(Dataset, legacySliceDescriptor) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::SliceDescriptor ilRange = {"inline", 2, 5, 1};

  // ds.sel does not, and will not, support the legacy slice descriptor
  auto sliceRes = ds.isel(ilRange);
  ASSERT_TRUE(sliceRes.ok()) << sliceRes.status();
}

TEST(Dataset, selRangeFlippedStartStop) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::RangeDescriptor<mdio::dtypes::int32_t> ilRange = {"inline", 5, 2, 1};

  auto sliceRes = ds.sel(ilRange);
  ASSERT_FALSE(sliceRes.status().ok());
}

TEST(Dataset, selRepeatedListSingleton) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::ListDescriptor<mdio::dtypes::int32_t> ilValues = {"inline", {3}};

  auto sliceRes = ds.sel(ilValues);
  ASSERT_FALSE(sliceRes.ok()) << sliceRes.status();
}

TEST(Dataset, selRepeatedListMulti) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::ListDescriptor<mdio::dtypes::int32_t> ilValues = {"inline", {3, 4, 5}};

  auto sliceRes = ds.sel(ilValues);
  ASSERT_FALSE(sliceRes.ok()) << sliceRes.status();
}

TEST(Dataset, selRepeatedRangeStart) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::RangeDescriptor<mdio::dtypes::int32_t> ilRange = {"inline", 3, 5, 1};

  auto sliceRes = ds.sel(ilRange);
  ASSERT_FALSE(sliceRes.status().ok());
}

TEST(Dataset, selRepeatedRangeStop) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::RangeDescriptor<mdio::dtypes::int32_t> ilRange = {"inline", 5, 3, 1};

  auto sliceRes = ds.sel(ilRange);
  ASSERT_FALSE(sliceRes.status().ok());
}

TEST(Dataset, selectField) {
  auto json_var = GetToyExample();

  auto dataset = mdio::Dataset::from_json(json_var, "zarrs/acceptance",
                                          mdio::constants::kCreateClean);

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
  auto ds = dataset.value();

  mdio::RangeDescriptor<mdio::Index> desc1 = {"inline", 0, 5, 1};
  mdio::RangeDescriptor<mdio::Index> desc2 = {"crossline", 0, 5, 1};
  mdio::RangeDescriptor<mdio::Index> desc3 = {"depth", 0, 5, 1};

  auto sliceRes = ds.isel(desc1, desc2, desc3);
  ASSERT_TRUE(sliceRes.status().ok()) << sliceRes.status();
  auto slicedDs = sliceRes.value();

  auto structImageHeadersRes =
      slicedDs.variables.get<mdio::dtypes::byte_t>("image_headers");
  ASSERT_TRUE(structImageHeadersRes.status().ok())
      << structImageHeadersRes.status();
  auto structImageHeaders = structImageHeadersRes.value();
  auto asdf = structImageHeaders.get_intervals();
  ASSERT_TRUE(asdf.status().ok()) << asdf.status();
  auto structIntervals = asdf.value();
  ASSERT_EQ(structIntervals.size(), 3);

  auto selectedVarFut =
      slicedDs.SelectField<mdio::dtypes::int32_t>("image_headers", "cdp-x");
  ASSERT_TRUE(selectedVarFut.status().ok()) << selectedVarFut.status();

  auto typedInervalsRes = selectedVarFut.value().get_intervals();
  ASSERT_TRUE(typedInervalsRes.status().ok()) << typedInervalsRes.status();
  auto typedIntervals = typedInervalsRes.value();
  ASSERT_EQ(typedIntervals.size(), 2);

  EXPECT_EQ(typedIntervals[0].label, structIntervals[0].label)
      << "Dimension 0 labels did not match";
  EXPECT_EQ(typedIntervals[1].label, structIntervals[1].label)
      << "Dimension 1 labels did not match";
  EXPECT_EQ(typedIntervals[0].inclusive_min, structIntervals[0].inclusive_min)
      << "Dimension 0 min did not match";
  EXPECT_EQ(typedIntervals[1].inclusive_min, structIntervals[1].inclusive_min)
      << "Dimension 1 min did not match";
  EXPECT_EQ(typedIntervals[0].exclusive_max, structIntervals[0].exclusive_max)
      << "Dimension 0 max did not match";
  EXPECT_EQ(typedIntervals[1].exclusive_max, structIntervals[1].exclusive_max)
      << "Dimension 1 max did not match";
}

TEST(Dataset, selectFieldName) {
  auto json_var = GetToyExample();

  auto dataset = mdio::Dataset::from_json(json_var, "zarrs/acceptance",
                                          mdio::constants::kCreateClean);

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
  auto ds = dataset.value();

  auto selectedVarFut =
      ds.SelectField<mdio::dtypes::int32_t>("image_headers", "cdp-x");
  ASSERT_TRUE(selectedVarFut.status().ok()) << selectedVarFut.status();
  EXPECT_EQ(selectedVarFut.value().get_variable_name(), "image_headers")
      << "Expected selected variable to be named image_headers";
}

TEST(Dataset, fromConsolidatedMeta) {
  auto json_vars = GetToyExample();

  auto dataset = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                          mdio::constants::kCreateClean)
                     .result();

  ASSERT_TRUE(dataset.ok());

  std::string dataset_path = "zarrs/acceptance/";

  auto new_dataset =
      mdio::Dataset::Open(dataset_path, mdio::constants::kOpen).result();
  ASSERT_TRUE(new_dataset.status().ok()) << new_dataset.status();
}

TEST(Dataset, open) {
  auto json_schema = GetToyExample();

  auto validated_schema = Construct(json_schema, "zarrs/acceptance");

  ASSERT_TRUE(validated_schema.ok());

  auto [metadata, json_vars] = validated_schema.value();

  auto result =
      mdio::Dataset::Open(metadata, json_vars, mdio::constants::kCreateClean)
          .result();

  ASSERT_TRUE(result.ok());
}

TEST(Dataset, openWithContext) {
  // tests the struct array on creation
  auto concurrency_json =
      ::nlohmann::json::parse(R"({"data_copy_concurrency": {"limit": 2}})");

  auto spec = mdio::Context::Spec::FromJson(concurrency_json);
  ASSERT_TRUE(spec.ok());

  auto context = mdio::Context(spec.value());

  auto json_schema = GetToyExample();

  auto validated_schema = Construct(json_schema, "zarrs/acceptance");

  ASSERT_TRUE(validated_schema.ok());

  auto [metadata, json_vars] = validated_schema.value();

  auto result = mdio::Dataset::Open(metadata, json_vars,
                                    mdio::constants::kCreateClean, context)
                    .result();

  ASSERT_TRUE(result.ok());
}

TEST(Dataset, fromJson) {
  auto json_vars = GetToyExample();

  auto dataset = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                          mdio::constants::kCreateClean)
                     .result();

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
}

TEST(Dataset, multiFuture) {
  auto json_vars = make_vars();

  std::vector<mdio::Future<mdio::Variable<>>> variables;
  std::vector<tensorstore::Promise<void>> promises;
  std::vector<tensorstore::AnyFuture> futures;

  for (const auto& json : json_vars) {
    auto pair = tensorstore::PromiseFuturePair<void>::Make();

    auto var = mdio::Variable<>::Open(json, mdio::constants::kCreateClean);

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

  auto all_done_future = tensorstore::WaitAllFuture(futures);

  // It may be the case that some futures become ready before this.
  // for (auto var : variables) {
  //   EXPECT_FALSE(var.ready());
  // }

  all_done_future.Wait();
  ASSERT_TRUE(all_done_future.result().status().ok())
      << all_done_future.result().status();

  for (auto var : variables) {
    ASSERT_TRUE(var.result().status().ok()) << var.result().status();
  }
}

TEST(Dataset, coordinates) {
  auto json_vars = GetToyExample();

  auto dataset = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                          mdio::constants::kCreateClean);

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
  EXPECT_TRUE(dataset.value().coordinates.size() > 0)
      << "Dataset expected to have coordinates but none were present!";

  std::string path = "zarrs/acceptance";
  auto dataset_open = mdio::Dataset::Open(path, mdio::constants::kOpen);
  ASSERT_TRUE(dataset_open.status().ok()) << dataset_open.status();
  EXPECT_TRUE(dataset_open.value().coordinates.size() > 0)
      << "Dataset expected to have coordinates but none were present!";
}

TEST(Dataset, noIntervals) {
  auto json_vars = GetToyExample();

  auto datasetFut = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetFut.status().ok()) << datasetFut.status();
  auto dataset = datasetFut.value();
  auto intervalRes = dataset.get_intervals();
  ASSERT_TRUE(intervalRes.ok()) << intervalRes.status();
  auto intervals = intervalRes.value();
  ASSERT_EQ(intervals.size(), 4);
  EXPECT_EQ(intervals[0].label, "inline");
  EXPECT_EQ(intervals[1].label, "crossline");
  EXPECT_EQ(intervals[2].label, "depth");
  EXPECT_EQ(intervals[3].label, "");
}

TEST(Dataset, oneInterval) {
  auto json_vars = GetToyExample();

  auto datasetFut = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetFut.status().ok()) << datasetFut.status();
  auto dataset = datasetFut.value();
  auto intervalRes = dataset.get_intervals("depth");
  ASSERT_TRUE(intervalRes.ok()) << intervalRes.status();
  auto intervals = intervalRes.value();
  ASSERT_EQ(intervals.size(), 1);
  EXPECT_EQ(intervals[0].label, "depth");
}

TEST(Dataset, mixedIntervals) {
  auto json_vars = GetToyExample();

  auto datasetFut = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetFut.status().ok()) << datasetFut.status();
  auto dataset = datasetFut.value();
  auto intervalRes = dataset.get_intervals("inline", "crossline", "time");
  ASSERT_TRUE(intervalRes.ok()) << intervalRes.status();
  auto intervals = intervalRes.value();
  ASSERT_EQ(intervals.size(), 2);
  EXPECT_EQ(intervals[0].label, "inline");
  EXPECT_EQ(intervals[1].label, "crossline");
}

TEST(Dataset, wrongIntervals) {
  auto json_vars = GetToyExample();

  auto datasetFut = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetFut.status().ok()) << datasetFut.status();
  auto dataset = datasetFut.value();
  auto intervalRes =
      dataset.get_intervals("offset", "azmiuth", "source_x", "source_y");
  ASSERT_FALSE(intervalRes.ok()) << intervalRes.status();
}

TEST(Dataset, slicedIntervals) {
  auto json_vars = GetToyExample();

  auto datasetFut = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetFut.status().ok()) << datasetFut.status();
  auto dataset = datasetFut.value();
  mdio::RangeDescriptor<mdio::Index> desc1 = {"inline", 0, 5, 1};
  mdio::RangeDescriptor<mdio::Index> desc2 = {"crossline", 0, 5, 1};
  auto sliceRes = dataset.isel(desc1, desc2);
  ASSERT_TRUE(sliceRes.ok()) << sliceRes.status();
  auto slice = sliceRes.value();
  auto intervalRes = slice.get_intervals();
  ASSERT_TRUE(intervalRes.ok()) << intervalRes.status();
  auto intervals = intervalRes.value();
  ASSERT_EQ(intervals.size(), 4);
  EXPECT_EQ(intervals[0].label, "inline");
  EXPECT_EQ(intervals[1].label, "crossline");
  EXPECT_EQ(intervals[2].label, "depth");
  EXPECT_EQ(intervals[3].label, "");
  EXPECT_EQ(intervals[0].inclusive_min, 0);
  EXPECT_EQ(intervals[0].exclusive_max, 5);
  EXPECT_EQ(intervals[1].inclusive_min, 0);
  EXPECT_EQ(intervals[1].exclusive_max, 5);
  EXPECT_EQ(intervals[2].inclusive_min, 0);
  EXPECT_EQ(intervals[2].exclusive_max, 384);
  EXPECT_EQ(intervals[3].inclusive_min, 0);
  EXPECT_EQ(intervals[3].exclusive_max, 12);
}

TEST(Dataset, create) {
  std::filesystem::remove_all("zarrs/acceptance");

  // Create with no pre-existing Dataset
  auto json_vars = GetToyExample();
  auto dataset = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                          mdio::constants::kCreate);
  ASSERT_TRUE(dataset.status().ok()) << dataset.status();

  // Create with pre-existing Dataset
  dataset = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                     mdio::constants::kCreateClean);
  ASSERT_TRUE(dataset.status().ok()) << dataset.status();

  // Simulate trying to create the same dataset but with slightly different
  // metadata
  json_vars["variables"][0]["metadata"]["statsV1"]["count"] = 222;
  json_vars["metadata"]["foo"] = "nobar";
  auto dataset_overwrite = mdio::Dataset::from_json(
      json_vars, "zarrs/acceptance", mdio::constants::kCreate);

  EXPECT_FALSE(dataset_overwrite.status().ok())
      << "Dataset successfully overwrote an existing dataset!";
}

TEST(Dataset, getVariableUnits) {
  const std::string path = "zarrs/acceptance";
  std::filesystem::remove_all("zarrs/acceptance");
  auto json_vars = GetToyExample();

  auto datasetRes =
      mdio::Dataset::from_json(json_vars, path, mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto dataset = datasetRes.value();

  auto imageRes = dataset.variables.at("velocity");
  ASSERT_TRUE(imageRes.ok()) << imageRes.status();
  auto image = imageRes.value();

  auto unitsRes = image.get_units();
  ASSERT_TRUE(unitsRes.status().ok()) << unitsRes.status();
  auto units = unitsRes.value();
  EXPECT_EQ(units.get<std::string>(), mdio::units::kMetersPerSecond);
}

TEST(Dataset, getVariableUnitsError) {
  const std::string path = "zarrs/acceptance";
  std::filesystem::remove_all("zarrs/acceptance");
  auto json_vars = GetToyExample();

  auto datasetRes =
      mdio::Dataset::from_json(json_vars, path, mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto dataset = datasetRes.value();

  auto imageRes = dataset.variables.at("image");
  ASSERT_TRUE(imageRes.ok()) << imageRes.status();
  auto image = imageRes.value();

  auto unitsRes = image.get_units();
  ASSERT_FALSE(unitsRes.status().ok()) << unitsRes.status();
  EXPECT_EQ(unitsRes.status().message(),
            "This Variable does not contain units");
}

TEST(Dataset, commitMetadata) {
  const std::string path = "zarrs/acceptance";
  std::filesystem::remove_all("zarrs/acceptance");
  auto json_vars = GetToyExample();

  auto datasetRes = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto dataset = datasetRes.value();

  auto imageRes = dataset.variables.at("image");
  ASSERT_TRUE(imageRes.ok()) << imageRes.status();
  auto image = imageRes.value();

  auto attrs = image.GetAttributes();
  attrs["statsV1"]["histogram"]["binCenters"] = {2, 4, 6};
  attrs["statsV1"]["histogram"]["counts"] = {10, 15, 20};
  auto attrsUpdateRes = image.UpdateAttributes<float>(attrs);
  ASSERT_TRUE(attrsUpdateRes.status().ok()) << attrsUpdateRes.status();

  auto commitRes = dataset.CommitMetadata();

  ASSERT_TRUE(commitRes.status().ok()) << commitRes.status();

  auto newDataset = mdio::Dataset::Open(path, mdio::constants::kOpen);
  ASSERT_TRUE(newDataset.status().ok()) << newDataset.status();

  auto newImageRes = newDataset.value().variables.at("image");
  ASSERT_TRUE(newImageRes.ok()) << newImageRes.status();

  nlohmann::json metadata = newImageRes.value().getMetadata();
  ASSERT_TRUE(metadata.contains("metadata")) << metadata;
  ASSERT_TRUE(metadata["metadata"].contains("statsV1"))
      << "Did not find statsV1 in metadata";
  ASSERT_TRUE(metadata["metadata"]["statsV1"].contains("histogram"))
      << "Did not find histogram in statsV1";
  ASSERT_TRUE(
      metadata["metadata"]["statsV1"]["histogram"].contains("binCenters"))
      << "Did not find binCenters in histogram";
  EXPECT_TRUE(metadata["metadata"]["statsV1"]["histogram"]["binCenters"] ==
              std::vector<float>({2, 4, 6}))
      << "Expected binCenters to be [2, 4, 6] but got "
      << metadata["metadata"]["statsV1"]["histogram"]["binCenters"];
  EXPECT_TRUE(metadata["metadata"]["statsV1"]["histogram"]["counts"] ==
              std::vector<float>({10, 15, 20}))
      << "Expected counts to be [10, 15, 20] but got "
      << metadata["metadata"]["statsV1"]["histogram"]["counts"];
}

TEST(Dataset, commitSlicedMetadata) {
  std::filesystem::remove_all("zarrs/acceptance");
  auto json_vars = GetToyExample();

  auto datasetRes = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto dataset = datasetRes.value();

  mdio::RangeDescriptor<mdio::Index> desc1 = {"inline", 0, 5, 1};
  mdio::RangeDescriptor<mdio::Index> desc2 = {"crossline", 0, 5, 1};

  auto sliceRes = dataset.isel(desc1, desc2);

  ASSERT_TRUE(sliceRes.status().ok()) << sliceRes.status();
  auto slice = sliceRes.value();

  auto imageRes = slice.variables.at("image");
  ASSERT_TRUE(imageRes.ok()) << imageRes.status();
  auto image = imageRes.value();

  auto attrs = image.GetAttributes();
  attrs["statsV1"]["histogram"]["binCenters"] = {2, 4, 6};
  attrs["statsV1"]["histogram"]["counts"] = {10, 15, 20};

  auto attrsUpdateRes = image.UpdateAttributes<float>(attrs);
  ASSERT_TRUE(attrsUpdateRes.status().ok()) << attrsUpdateRes.status();

  auto commitRes = dataset.CommitMetadata();

  EXPECT_TRUE(commitRes.status().ok()) << commitRes.status();
}

TEST(Dataset, openNonExistent) {
  auto json_vars = GetToyExample();

  auto datasetRes =
      mdio::Dataset::from_json(json_vars, "zarrs/DNE", mdio::constants::kOpen);
  ASSERT_FALSE(datasetRes.status().ok())
      << "Opened a non-existent dataset without error!";
}

// Opening a path with no store markers (zarr.json and .zgroup both absent)
// must report the missing store itself, not a .zmetadata parse error from
// the V2 fallback.
TEST(Dataset, openNonExistentPathReportsMissingStore) {
  std::string path = "zarrs/missing_store_test";
  auto datasetRes = mdio::Dataset::Open(path, mdio::constants::kOpen);
  ASSERT_FALSE(datasetRes.status().ok())
      << "Opened a non-existent dataset without error!";

  EXPECT_THAT(datasetRes.status().message(),
              testing::HasSubstr("not an MDIO store"));
  EXPECT_THAT(datasetRes.status().message(), testing::HasSubstr(path));
  EXPECT_THAT(datasetRes.status().message(),
              testing::Not(testing::HasSubstr(".zmetadata")));
}

// Rewrites the root zarr.json of a v3 store the way mdio-python 1.x leaves it
// after a fresh `to_mdio` write: `attributes` is an empty object and none of
// the dataset metadata fields (name/apiVersion/createdOn) are present.
void RewriteRootAsPythonWritten(const std::string& path) {
  nlohmann::json root = {{"zarr_format", 3},
                         {"node_type", "group"},
                         {"attributes", nlohmann::json::object()}};
  std::ofstream root_file(path + "/zarr.json");
  root_file << root.dump(4);
}

// Captures absl log messages while registered, so tests can assert on
// warnings emitted by the library.
class CapturingLogSink : public absl::LogSink {
 public:
  void Send(const absl::LogEntry& entry) override {
    if (entry.log_severity() >= absl::LogSeverity::kWarning) {
      warnings_.emplace_back(entry.text_message());
    }
  }

  // True when some captured WARNING-or-worse message contains `needle`.
  bool HasWarningContaining(const std::string& needle) const {
    for (const auto& message : warnings_) {
      if (message.find(needle) != std::string::npos) {
        return true;
      }
    }
    return false;
  }

 private:
  std::vector<std::string> warnings_;
};

// mdio-python 1.x `to_mdio` writes no name/apiVersion/createdOn in the root
// metadata. Opening such a store must succeed (lenient read path) and warn
// about the missing informational fields.
TEST(Dataset, openV3WithoutDatasetMetadata) {
  std::string path = "zarrs/py_written_v3";
  std::filesystem::remove_all(path);

  auto json_vars = GetToyExample();
  auto created =
      mdio::Dataset::from_json(json_vars, path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(created.status().ok()) << created.status();

  RewriteRootAsPythonWritten(path);

  CapturingLogSink sink;
  absl::log_internal::AddLogSink(&sink);
  auto reopened = mdio::Dataset::Open(path, mdio::constants::kOpen).result();
  absl::log_internal::RemoveLogSink(&sink);

  ASSERT_TRUE(reopened.status().ok()) << reopened.status();
  EXPECT_TRUE(sink.HasWarningContaining("missing dataset metadata"))
      << "expected a warning about the missing dataset metadata fields";
  EXPECT_TRUE(sink.HasWarningContaining(path));
  for (const auto& field : {"name", "apiVersion", "createdOn"}) {
    EXPECT_TRUE(sink.HasWarningContaining(field))
        << "warning should name the missing field '" << field << "'";
  }

  std::filesystem::remove_all(path);
}

// A store written by mdio-cpp carries the full dataset metadata; opening it
// must keep succeeding without the missing-metadata warning.
TEST(Dataset, openV3WithDatasetMetadata) {
  std::string path = "zarrs/cpp_written_v3";
  std::filesystem::remove_all(path);

  auto json_vars = GetToyExample();
  auto created =
      mdio::Dataset::from_json(json_vars, path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(created.status().ok()) << created.status();

  CapturingLogSink sink;
  absl::log_internal::AddLogSink(&sink);
  auto reopened = mdio::Dataset::Open(path, mdio::constants::kOpen).result();
  absl::log_internal::RemoveLogSink(&sink);

  ASSERT_TRUE(reopened.status().ok()) << reopened.status();
  EXPECT_FALSE(sink.HasWarningContaining("missing dataset metadata"))
      << "store has full metadata; no warning expected";

  std::filesystem::remove_all(path);
}

// The create path stays strict: a creation spec without the dataset metadata
// fields is rejected by `Construct`'s schema validation, as before.
TEST(Dataset, createSpecWithoutDatasetMetadataIsRejected) {
  auto json_vars = GetToyExample();
  json_vars["metadata"].erase("name");
  json_vars["metadata"].erase("apiVersion");
  json_vars["metadata"].erase("createdOn");

  auto created = mdio::Dataset::from_json(
      json_vars, "zarrs/creation_no_metadata", mdio::zarr::ZarrVersion::kV3,
      mdio::constants::kCreateClean);
  ASSERT_FALSE(created.status().ok())
      << "creation spec without dataset metadata must be rejected";
  EXPECT_THAT(created.status().message(),
              testing::HasSubstr("required property 'name' not found"));
}

TEST(Dataset, kCreateOverExisting) {
  auto json_vars = GetToyExample();

  auto datasetRes = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                             mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();

  datasetRes = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                        mdio::constants::kCreate);
  ASSERT_FALSE(datasetRes.status().ok())
      << "Created a dataset over an existing "
         "one without error!";
}

TEST(Dataset, mockV0) {
  // TODO(BriaMich): Update this test to do a full mock of the v0 dataset schema
  std::string path = "zarrs/acceptance";

  // Build a v1 Dataset on disk
  auto json_vars = GetToyExample();
  auto datasetRes =
      mdio::Dataset::from_json(json_vars, path, mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();

  auto dataset = datasetRes.value();

  // Update the api version metadata to follow the v0 standard
  const nlohmann::json& immutable_metadata = dataset.getMetadata();
  nlohmann::json& mutable_metadata =
      const_cast<nlohmann::json&>(immutable_metadata);
  mutable_metadata["api_version"] = "0.8.3";
  mutable_metadata.erase("apiVersion");

  // Do an on-disk manipulation of the v1 dataset
  // We also need to make an update to a Variable's metadata
  // This is an unsafe workaround to mutate the Dataset's metadata
  nlohmann::json attrs = {{"foo", "bar"}};
  auto varRes = dataset.get_variable("image");
  ASSERT_TRUE(varRes.ok()) << varRes.status();
  auto var = varRes.value();
  auto varUpdateRes = var.UpdateAttributes<>(attrs);
  ASSERT_TRUE(varUpdateRes.status().ok()) << varUpdateRes.status();

  auto commitFut = dataset.CommitMetadata();
  ASSERT_TRUE(commitFut.status().ok()) << commitFut.status();

  auto reopenedDsFut = mdio::Dataset::Open(path, mdio::constants::kOpen);
  ASSERT_FALSE(reopenedDsFut.status().ok())
      << "Opened a v0 dataset without error!" << std::endl
      << reopenedDsFut.value();
}

// ============================================================================
// Parameterized Dataset Tests for V2/V3
// ============================================================================

class DatasetVersionTest
    : public ::testing::TestWithParam<mdio::zarr::ZarrVersion> {
 protected:
  void SetUp() override {
    version_ = GetParam();
    base_path_ = GetBasePath(version_);
    std::filesystem::remove_all(base_path_);
  }

  void TearDown() override { std::filesystem::remove_all(base_path_); }

  mdio::zarr::ZarrVersion version_;
  std::string base_path_;
};

TEST_P(DatasetVersionTest, fromJson) {
  auto json_vars = GetToyExample();

  auto dataset = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                          mdio::constants::kCreateClean);

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();

  auto ds = dataset.value();
  EXPECT_EQ(ds.getMetadata()["name"], "campos_3d") << ds.getMetadata();

  std::vector<std::string> varList = ds.variables.get_keys();
  EXPECT_EQ(varList.size(), 9) << "Expected 9 variables";
}

TEST_P(DatasetVersionTest, fromJsonWithOptionalVersion) {
  auto json_vars = GetToyExample();

  auto dataset = mdio::Dataset::from_json(
      json_vars, base_path_, std::optional<mdio::zarr::ZarrVersion>(version_),
      mdio::constants::kCreateClean);

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
  EXPECT_EQ(dataset.value().getMetadata()["name"], "campos_3d");
}

TEST_P(DatasetVersionTest, readWrite) {
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto ds = datasetRes.value();

  // Get the image variable and write some values
  auto imageVarRes = ds.variables.get<mdio::dtypes::float32_t>("image");
  ASSERT_TRUE(imageVarRes.status().ok()) << imageVarRes.status();
  auto imageVar = imageVarRes.value();

  auto imageDataRes = imageVar.Read();
  ASSERT_TRUE(imageDataRes.status().ok()) << imageDataRes.status();
  auto imageData = imageDataRes.value();

  auto accessor = imageData.get_data_accessor().data();
  accessor[0] = 1.5f;
  accessor[1] = 2.5f;
  accessor[100] = 42.0f;

  auto writeFut = imageVar.Write(imageData);
  ASSERT_TRUE(writeFut.status().ok()) << writeFut.status();

  // Re-read and verify
  auto rereadFut = imageVar.Read();
  ASSERT_TRUE(rereadFut.status().ok()) << rereadFut.status();
  auto rereadData = rereadFut.value();
  auto rereadAccessor = rereadData.get_data_accessor().data();

  EXPECT_FLOAT_EQ(rereadAccessor[0], 1.5f);
  EXPECT_FLOAT_EQ(rereadAccessor[1], 2.5f);
  EXPECT_FLOAT_EQ(rereadAccessor[100], 42.0f);
}

TEST_P(DatasetVersionTest, isel) {
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto ds = datasetRes.value();

  mdio::RangeDescriptor<mdio::Index> desc1 = {"inline", 0, 10, 1};
  mdio::RangeDescriptor<mdio::Index> desc2 = {"crossline", 5, 20, 1};
  auto sliceRes = ds.isel(desc1, desc2);
  ASSERT_TRUE(sliceRes.status().ok()) << sliceRes.status();

  auto slice = sliceRes.value();
  EXPECT_EQ(slice.domain.rank(), 3);
}

TEST_P(DatasetVersionTest, openExisting) {
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();

  // Close and reopen
  auto reopenedDs = mdio::Dataset::Open(base_path_, mdio::constants::kOpen);
  ASSERT_TRUE(reopenedDs.status().ok()) << reopenedDs.status();

  EXPECT_EQ(reopenedDs.value().getMetadata()["name"], "campos_3d");
}

TEST_P(DatasetVersionTest, coordinates) {
  auto json_vars = GetToyExample();
  auto dataset = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                          mdio::constants::kCreateClean);

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
  EXPECT_TRUE(dataset.value().coordinates.size() > 0)
      << "Dataset expected to have coordinates but none were present!";
}

TEST_P(DatasetVersionTest, getIntervals) {
  auto json_vars = GetToyExample();
  auto datasetFut = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetFut.status().ok()) << datasetFut.status();
  auto dataset = datasetFut.value();
  auto intervalRes = dataset.get_intervals();
  ASSERT_TRUE(intervalRes.ok()) << intervalRes.status();
  auto intervals = intervalRes.value();
  EXPECT_GE(intervals.size(), 3);
}

TEST_P(DatasetVersionTest, commitMetadata) {
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);

  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto dataset = datasetRes.value();

  auto imageRes = dataset.variables.at("image");
  ASSERT_TRUE(imageRes.ok()) << imageRes.status();
  auto image = imageRes.value();

  auto attrs = image.GetAttributes();
  attrs["statsV1"]["histogram"]["binCenters"] = {2, 4, 6};
  attrs["statsV1"]["histogram"]["counts"] = {10, 15, 20};
  auto attrsUpdateRes = image.UpdateAttributes<float>(attrs);
  ASSERT_TRUE(attrsUpdateRes.status().ok()) << attrsUpdateRes.status();

  auto commitRes = dataset.CommitMetadata();
  ASSERT_TRUE(commitRes.status().ok()) << commitRes.status();

  auto newDataset = mdio::Dataset::Open(base_path_, mdio::constants::kOpen);
  ASSERT_TRUE(newDataset.status().ok()) << newDataset.status();

  auto newImageRes = newDataset.value().variables.at("image");
  ASSERT_TRUE(newImageRes.ok()) << newImageRes.status();

  nlohmann::json metadata = newImageRes.value().getMetadata();
  ASSERT_TRUE(metadata.contains("metadata")) << metadata;
  ASSERT_TRUE(metadata["metadata"].contains("statsV1"))
      << "Did not find statsV1 in metadata";
  ASSERT_TRUE(metadata["metadata"]["statsV1"].contains("histogram"))
      << "Did not find histogram in statsV1";
  EXPECT_TRUE(metadata["metadata"]["statsV1"]["histogram"]["binCenters"] ==
              std::vector<float>({2, 4, 6}))
      << "Expected binCenters to be [2, 4, 6] but got "
      << metadata["metadata"]["statsV1"]["histogram"]["binCenters"];
  EXPECT_TRUE(metadata["metadata"]["statsV1"]["histogram"]["counts"] ==
              std::vector<float>({10, 15, 20}))
      << "Expected counts to be [10, 15, 20] but got "
      << metadata["metadata"]["statsV1"]["histogram"]["counts"];
}

INSTANTIATE_TEST_SUITE_P(
    ZarrVersions, DatasetVersionTest,
    ::testing::Values(mdio::zarr::ZarrVersion::kV2,
                      mdio::zarr::ZarrVersion::kV3),
    [](const ::testing::TestParamInfo<mdio::zarr::ZarrVersion>& info) {
      return ZarrVersionToString(info.param);
    });

// Test nullopt version (should default to V2)
TEST(DatasetVersionNullopt, fromJsonWithNulloptVersion) {
  std::filesystem::remove_all("zarrs/nullopt_version");
  auto json_vars = GetToyExample();

  std::optional<mdio::zarr::ZarrVersion> version = std::nullopt;
  auto dataset =
      mdio::Dataset::from_json(json_vars, "zarrs/nullopt_version", version,
                               mdio::constants::kCreateClean);

  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
  EXPECT_EQ(dataset.value().getMetadata()["name"], "campos_3d");

  std::filesystem::remove_all("zarrs/nullopt_version");
}

TEST(Dataset, iselWithEmptySlicesVector) {
  auto json_vars = GetToyExample();
  auto dataset = mdio::Dataset::from_json(json_vars, "zarrs/acceptance",
                                          mdio::constants::kCreateClean);
  ASSERT_TRUE(dataset.status().ok()) << dataset.status();
  auto ds = dataset.value();

  std::vector<mdio::RangeDescriptor<mdio::Index>> emptySlices;
  auto sliceRes = ds.isel(emptySlices);
  ASSERT_FALSE(sliceRes.status().ok());
  EXPECT_THAT(sliceRes.status().message(),
              testing::HasSubstr("No slices provided"));
}

TEST(Dataset, selWithDimensionIndex) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  // Using an index instead of a dimension name should fail
  // The RangeDescriptor with index 0 instead of "inline"
  mdio::RangeDescriptor<mdio::dtypes::int32_t> indexDesc = {0, 2, 5, 1};

  auto sliceRes = ds.sel(indexDesc);
  ASSERT_FALSE(sliceRes.status().ok());
  EXPECT_THAT(sliceRes.status().message(), testing::HasSubstr("not found"));
}

TEST(Dataset, selWithRepeatedLabels) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  // Using the same label twice is invalid
  mdio::ValueDescriptor<mdio::dtypes::int32_t> desc1 = {"inline", 1};
  mdio::ValueDescriptor<mdio::dtypes::int32_t> desc2 = {"inline", 2};

  auto sliceRes = ds.sel(desc1, desc2);
  ASSERT_FALSE(sliceRes.status().ok());
  EXPECT_THAT(sliceRes.status().message(),
              testing::HasSubstr("not be repeated"));
}

TEST(Dataset, commitMetadataNoChanges) {
  const std::string path = "zarrs/acceptance_no_commit";
  std::filesystem::remove_all(path);
  auto json_vars = GetToyExample();

  auto datasetRes =
      mdio::Dataset::from_json(json_vars, path, mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto dataset = datasetRes.value();

  auto commitRes = dataset.CommitMetadata();
  ASSERT_FALSE(commitRes.status().ok());
  EXPECT_THAT(commitRes.status().message(),
              testing::HasSubstr("No variables were modified"));

  std::filesystem::remove_all(path);
}

TEST(Dataset, selRangeWithSameStartStop) {
  std::string path = "zarrs/selTester.mdio";
  auto dsRes = makePopulated(path);
  ASSERT_TRUE(dsRes.ok()) << dsRes.status();
  auto ds = dsRes.value();

  mdio::RangeDescriptor<mdio::dtypes::int32_t> rangeDesc = {"inline", 2, 2, 1};

  auto sliceRes = ds.sel(rangeDesc);
  ASSERT_FALSE(sliceRes.status().ok());
  EXPECT_THAT(sliceRes.status().message(),
              testing::HasSubstr("Start and stop values must be different"));
}

// ============================================================================
// Dataset::to_json — creation-schema serialization
// ============================================================================

/**
 * @brief Returns the variable entry with the given name from a creation JSON,
 * or a null JSON when absent.
 */
nlohmann::json FindVariableEntry(const nlohmann::json& creation_json,
                                 const std::string& name) {
  for (const auto& entry : creation_json.at("variables")) {
    if (entry.at("name") == name) {
      return entry;
    }
  }
  return nlohmann::json();
}

/**
 * @brief Returns the headerVariables entry with the given name from a
 * creation JSON, or a null JSON when absent.
 */
nlohmann::json FindHeaderEntry(const nlohmann::json& creation_json,
                               const std::string& name) {
  for (const auto& entry : creation_json.at("headerVariables")) {
    if (entry.at("name") == name) {
      return entry;
    }
  }
  return nlohmann::json();
}

TEST_P(DatasetVersionTest, toJsonRoundTrip) {
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto ds = datasetRes.value();

  auto jsonRes = ds.to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  // --- Sampling of the serialized logical schema. ---
  EXPECT_EQ(creation_json.at("metadata").at("name"), "campos_3d");
  EXPECT_TRUE(
      creation_json.at("metadata").at("attributes").contains("textHeader"));

  ASSERT_EQ(creation_json.at("variables").size(), 9);

  const nlohmann::json image = FindVariableEntry(creation_json, "image");
  ASSERT_FALSE(image.is_null());
  EXPECT_EQ(image.at("dataType"), "float32");
  EXPECT_EQ(image.at("dimensions"),
            nlohmann::json({"inline", "crossline", "depth"}));
  EXPECT_EQ(
      image.at("metadata").at("chunkGrid").at("configuration").at("chunkShape"),
      nlohmann::json({128, 128, 128}));
  EXPECT_EQ(image.at("compressor").at("cname"), "zstd");
  EXPECT_EQ(image.at("metadata").at("statsV1").at("count"), 100);
  EXPECT_EQ(image.at("metadata").at("attributes").at("fizz"), "buzz");
  EXPECT_EQ(image.at("coordinates"), nlohmann::json({"cdp-x", "cdp-y"}));

  const nlohmann::json velocity = FindVariableEntry(creation_json, "velocity");
  ASSERT_FALSE(velocity.is_null());
  EXPECT_EQ(velocity.at("dataType"), "float16");
  // unitsV1 must keep the stored object form; the in-memory flattened form
  // ("m/s") is rejected by the creation schema.
  EXPECT_EQ(velocity.at("metadata").at("unitsV1"),
            nlohmann::json({{"speed", "m/s"}}));

  const nlohmann::json image_inline =
      FindVariableEntry(creation_json, "image_inline");
  ASSERT_FALSE(image_inline.is_null());
  EXPECT_EQ(image_inline.at("longName"),
            "inline optimized version of 3d_stack");

  const nlohmann::json image_headers =
      FindVariableEntry(creation_json, "image_headers");
  ASSERT_FALSE(image_headers.is_null());
  EXPECT_EQ(image_headers.at("dimensions"),
            nlohmann::json({"inline", "crossline"}));
  const nlohmann::json fields = image_headers.at("dataType").at("fields");
  ASSERT_EQ(fields.size(), 4);
  EXPECT_EQ(fields.at(0).at("name"), "cdp-x");
  EXPECT_EQ(fields.at(0).at("format"), "int32");
  EXPECT_EQ(fields.at(3).at("name"), "some_scalar");
  EXPECT_EQ(fields.at(3).at("format"), "float16");

  const nlohmann::json inline_var = FindVariableEntry(creation_json, "inline");
  ASSERT_FALSE(inline_var.is_null());
  // Dimension coordinates use the object form so the create path registers
  // the dimension.
  const nlohmann::json inline_dimension = {{"name", "inline"}, {"size", 256}};
  EXPECT_EQ(inline_var.at("dimensions"),
            nlohmann::json::array({inline_dimension}));

  const nlohmann::json depth = FindVariableEntry(creation_json, "depth");
  ASSERT_FALSE(depth.is_null());
  EXPECT_EQ(depth.at("metadata").at("unitsV1"),
            nlohmann::json({{"length", "m"}}));

  // --- Round-trip: re-create the dataset from the serialized form. ---
  const std::string copy_path = base_path_ + "_to_json_roundtrip";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path, version_,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copy = copyRes.value();

    // get_iterable_accessor() is sorted; get_keys() order is unspecified.
    EXPECT_EQ(ds.variables.get_iterable_accessor(),
              copy.variables.get_iterable_accessor());

    // The copy serializes to the same creation JSON: the logical schema
    // survives the round-trip unchanged.
    auto copyJsonRes = copy.to_json();
    ASSERT_TRUE(copyJsonRes.status().ok()) << copyJsonRes.status();
    EXPECT_EQ(copyJsonRes.value(), creation_json);
  }
  // The copy is destroyed here so the kvstore releases its files before the
  // directory cleanup (NFS silly-rename otherwise keeps them busy).
  std::filesystem::remove_all(copy_path);
}

TEST_P(DatasetVersionTest, toJsonOutputPassesSchemaValidation) {
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();

  auto jsonRes = datasetRes.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();

  // to_json() validates internally; pin the contract explicitly against the
  // creation schema, the same check from_json() runs.
  nlohmann::json creation_json = jsonRes.value();
  auto validation = validate_schema(creation_json);
  EXPECT_TRUE(validation.ok()) << validation;
}

// Struct-array round-trip is covered by toJsonRoundTrip above (field-level
// assertions + creation-JSON equality). The plan's original gate premise
// ("spec derivation yields 'byte'") was refuted by the implementation:
// to_json derives dataType from the zarr dtype metadata, not the top-level
// spec. The remaining struct limitation is cross-tool (zarr-python write
// dialect, Issue 01) — not mdio-cpp round-trip.

TEST(Dataset, toJsonHeaderOnlyDatasetRoundTrips) {
  // Header variables can only be built through Dataset::Open with a
  // header-only spec; this fixture is the V3 scalar form (length_bytes 4,
  // i.e. the on-disk "<U1" equivalent).
  const nlohmann::json metadata = {
      {"name", "header_only"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json header_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {
      "driver": "file",
      "path": "zarrs/to_json_header_only/segy_file_header"
    },
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 4}
      },
      "attributes": {
        "textHeader": "C01 EXAMPLE"
      }
    }
  })");

  std::filesystem::remove_all("zarrs/to_json_header_only");
  auto dsRes = mdio::Dataset::Open(metadata, {header_spec},
                                   mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();
  ASSERT_EQ(ds.header_variables.get_iterable_accessor().size(), 1);
  ASSERT_TRUE(ds.variables.get_iterable_accessor().empty());

  auto jsonRes = ds.to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  // Header-only datasets keep "variables" present and empty, with the
  // header carried in the optional "headerVariables" array.
  EXPECT_EQ(creation_json.at("variables"), nlohmann::json::array());
  ASSERT_EQ(creation_json.at("headerVariables").size(), 1);
  const nlohmann::json& entry = creation_json.at("headerVariables").at(0);
  EXPECT_EQ(entry.at("name"), "segy_file_header");
  // length_bytes 4 -> the "U1" creation form.
  EXPECT_EQ(entry.at("dataType"), "U1");
  EXPECT_EQ(entry.at("dimensions"), nlohmann::json::array());
  EXPECT_FALSE(entry.contains("longName"));
  EXPECT_EQ(entry.at("metadata").at("attributes").at("textHeader"),
            "C01 EXAMPLE");

  const std::string copy_path = "zarrs/to_json_header_only_roundtrip";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path,
                                            mdio::zarr::ZarrVersion::kV3,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copy = copyRes.value();
    EXPECT_TRUE(copy.variables.get_iterable_accessor().empty());
    ASSERT_EQ(copy.header_variables.get_iterable_accessor().size(), 1);
    auto copied_header = copy.header_variables.at("segy_file_header");
    ASSERT_TRUE(copied_header.status().ok()) << copied_header.status();

    auto copyJsonRes = copy.to_json();
    ASSERT_TRUE(copyJsonRes.status().ok()) << copyJsonRes.status();
    EXPECT_EQ(copyJsonRes.value(), creation_json);
  }
  // The copy is destroyed here so the kvstore releases its files before the
  // directory cleanup (NFS silly-rename otherwise keeps them busy).
  std::filesystem::remove_all(copy_path);
  std::filesystem::remove_all("zarrs/to_json_header_only");
}

TEST(Dataset, toJsonHeaderOnlyDatasetRoundTripsV2) {
  // V2 counterpart of toJsonHeaderOnlyDatasetRoundTrips: a header-only
  // dataset created from the V2 spec form must round-trip through the
  // creation JSON with the consolidated .zmetadata path.
  const nlohmann::json metadata = {
      {"name", "header_only_v2"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json header_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr",
    "kvstore": {
      "driver": "file",
      "path": "zarrs/to_json_header_only_v2/segy_file_header"
    },
    "_mdio_zarray": {
      "zarr_format": 2,
      "shape": [],
      "chunks": [],
      "dtype": "<U40",
      "compressor": null,
      "fill_value": null,
      "order": "C",
      "filters": null,
      "dimension_separator": "/"
    },
    "_mdio_zattrs": {
      "textHeader": "C01 EXAMPLE"
    }
  })");

  std::filesystem::remove_all("zarrs/to_json_header_only_v2");
  auto dsRes = mdio::Dataset::Open(metadata, {header_spec},
                                   mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();
  ASSERT_EQ(ds.header_variables.get_iterable_accessor().size(), 1);
  ASSERT_TRUE(ds.variables.get_iterable_accessor().empty());

  auto jsonRes = ds.to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  EXPECT_EQ(creation_json.at("variables"), nlohmann::json::array());
  ASSERT_EQ(creation_json.at("headerVariables").size(), 1);
  const nlohmann::json& entry = creation_json.at("headerVariables").at(0);
  EXPECT_EQ(entry.at("name"), "segy_file_header");
  // "<U40" serializes to the "U40" creation form.
  EXPECT_EQ(entry.at("dataType"), "U40");
  EXPECT_EQ(entry.at("dimensions"), nlohmann::json::array());
  EXPECT_FALSE(entry.contains("longName"));
  EXPECT_EQ(entry.at("metadata").at("attributes").at("textHeader"),
            "C01 EXAMPLE");

  const std::string copy_path = "zarrs/to_json_header_only_v2_roundtrip";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path,
                                            mdio::zarr::ZarrVersion::kV2,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copy = copyRes.value();
    EXPECT_TRUE(copy.variables.get_iterable_accessor().empty());
    ASSERT_EQ(copy.header_variables.get_iterable_accessor().size(), 1);
    auto copied_header = copy.header_variables.at("segy_file_header");
    ASSERT_TRUE(copied_header.status().ok()) << copied_header.status();
    EXPECT_EQ(copied_header.value().get_dtype_name(), "<U40");

    // The re-created store carries the verbatim V2 .zarray and the attrs.
    std::ifstream in(copy_path + "/.zmetadata");
    ASSERT_TRUE(in.good());
    nlohmann::json zmetadata;
    in >> zmetadata;
    EXPECT_EQ(
        zmetadata.at("metadata").at("segy_file_header/.zarray").at("dtype"),
        "<U40");
    EXPECT_EQ(zmetadata.at("metadata").at("segy_file_header/.zattrs"),
              nlohmann::json({{"textHeader", "C01 EXAMPLE"}}));

    auto copyJsonRes = copy.to_json();
    ASSERT_TRUE(copyJsonRes.status().ok()) << copyJsonRes.status();
    EXPECT_EQ(copyJsonRes.value(), creation_json);
  }
  // The copy is destroyed here so the kvstore releases its files before the
  // directory cleanup (NFS silly-rename otherwise keeps them busy).
  std::filesystem::remove_all(copy_path);
  std::filesystem::remove_all("zarrs/to_json_header_only_v2");
}

TEST_P(DatasetVersionTest, toJsonMixedDatasetRoundTripsHeaderVariables) {
  auto json_vars = GetToyExample();
  auto validated = Construct(json_vars, base_path_, version_);
  ASSERT_TRUE(validated.status().ok()) << validated.status();
  auto [metadata, normal_specs] = validated.value();

  // Two header variables prove full preservation is not limited to one. The
  // specs must be shaped for the parametrized zarr version: V2 consolidated
  // metadata writes "_mdio_zarray" verbatim, while V3 persists the child
  // zarr.json from "_mdio_array_metadata".
  std::vector<nlohmann::json> specs = normal_specs;
  if (version_ == mdio::zarr::ZarrVersion::kV2) {
    specs.push_back(nlohmann::json::parse(R"({
      "_mdio_header_only": true,
      "driver": "zarr",
      "kvstore": {
        "driver": "file",
        "path": "zarrs/to_json_mixed/segy_file_header"
      },
      "_mdio_zarray": {
        "shape": [],
        "dtype": "<U40"
      },
      "_mdio_zattrs": {
        "textHeader": "C01 EXAMPLE"
      }
    })"));
    specs.push_back(nlohmann::json::parse(R"({
      "_mdio_header_only": true,
      "driver": "zarr",
      "kvstore": {
        "driver": "file",
        "path": "zarrs/to_json_mixed/segy_trace_header"
      },
      "_mdio_zarray": {
        "shape": [],
        "dtype": "<U40"
      },
      "_mdio_zattrs": {
        "traceHeader": "C02 EXAMPLE"
      }
    })"));
  } else {
    specs.push_back(nlohmann::json::parse(R"({
      "_mdio_header_only": true,
      "driver": "zarr3",
      "kvstore": {
        "driver": "file",
        "path": "zarrs/to_json_mixed/segy_file_header"
      },
      "_mdio_array_metadata": {
        "shape": [],
        "data_type": {
          "name": "fixed_length_utf32",
          "configuration": {"length_bytes": 4}
        },
        "attributes": {"textHeader": "C01 EXAMPLE"}
      }
    })"));
    specs.push_back(nlohmann::json::parse(R"({
      "_mdio_header_only": true,
      "driver": "zarr3",
      "kvstore": {
        "driver": "file",
        "path": "zarrs/to_json_mixed/segy_trace_header"
      },
      "_mdio_array_metadata": {
        "shape": [],
        "data_type": {
          "name": "fixed_length_utf32",
          "configuration": {"length_bytes": 4}
        },
        "attributes": {"traceHeader": "C02 EXAMPLE"}
      }
    })"));
  }

  auto dsRes =
      mdio::Dataset::Open(metadata, specs, mdio::constants::kCreateClean)
          .result();
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();
  ASSERT_EQ(ds.header_variables.get_iterable_accessor().size(), 2);
  ASSERT_EQ(ds.variables.get_iterable_accessor().size(), 9);

  // Full preservation emits no warning.
  absl::ScopedMockLog log(absl::MockLogDefault::kIgnoreUnexpected);
  EXPECT_CALL(log, Log(absl::LogSeverity::kWarning, testing::_, testing::_))
      .Times(0);
  log.StartCapturingLogs();

  auto jsonRes = ds.to_json();
  log.StopCapturingLogs();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  // Both collections are serialized.
  ASSERT_EQ(creation_json.at("variables").size(), 9);
  ASSERT_EQ(creation_json.at("headerVariables").size(), 2);
  const std::string expected_dtype =
      version_ == mdio::zarr::ZarrVersion::kV2 ? "U40" : "U1";
  const nlohmann::json file_header =
      FindHeaderEntry(creation_json, "segy_file_header");
  ASSERT_FALSE(file_header.is_null());
  EXPECT_EQ(file_header.at("dataType"), expected_dtype);
  EXPECT_EQ(file_header.at("dimensions"), nlohmann::json::array());
  EXPECT_EQ(file_header.at("metadata").at("attributes").at("textHeader"),
            "C01 EXAMPLE");
  const nlohmann::json trace_header =
      FindHeaderEntry(creation_json, "segy_trace_header");
  ASSERT_FALSE(trace_header.is_null());
  EXPECT_EQ(trace_header.at("dataType"), expected_dtype);
  EXPECT_EQ(trace_header.at("metadata").at("attributes").at("traceHeader"),
            "C02 EXAMPLE");

  // Full round-trip: both collections survive the re-create.
  const std::string copy_path = base_path_ + "_to_json_mixed_roundtrip";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path, version_,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copy = copyRes.value();

    EXPECT_EQ(ds.variables.get_iterable_accessor(),
              copy.variables.get_iterable_accessor());
    EXPECT_EQ(ds.header_variables.get_iterable_accessor(),
              copy.header_variables.get_iterable_accessor());

    // The copy serializes to the same creation JSON: the logical schema,
    // headers included, survives the round-trip unchanged.
    auto copyJsonRes = copy.to_json();
    ASSERT_TRUE(copyJsonRes.status().ok()) << copyJsonRes.status();
    EXPECT_EQ(copyJsonRes.value(), creation_json);
  }
  // The copy is destroyed here so the kvstore releases its files before the
  // directory cleanup (NFS silly-rename otherwise keeps them busy).
  std::filesystem::remove_all(copy_path);
}

TEST_P(DatasetVersionTest, toJsonWithoutHeaderVariablesEmitsNoWarning) {
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(json_vars, base_path_, version_,
                                             mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto ds = datasetRes.value();
  ASSERT_TRUE(ds.header_variables.get_iterable_accessor().empty());

  absl::ScopedMockLog log(absl::MockLogDefault::kIgnoreUnexpected);
  EXPECT_CALL(log, Log(absl::LogSeverity::kWarning, testing::_, testing::_))
      .Times(0);
  log.StartCapturingLogs();

  auto jsonRes = ds.to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();

  // Header-free output has no "headerVariables" key at all.
  EXPECT_FALSE(jsonRes.value().contains("headerVariables"));
}

TEST(Dataset, fromJsonCreatesEmptyDatasetWithoutVariablesOrHeaders) {
  // C7 (spec A4): a truly empty dataset (no variables, no headerVariables)
  // fails at Construct BEFORE any IO — no store directory is created.
  const std::string base_path = "zarrs/to_json_empty_dataset";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "empty_dataset",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": []
  })");

  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_FALSE(dsRes.status().ok())
      << "Empty dataset creation must fail before any IO.";
  EXPECT_FALSE(std::filesystem::exists(base_path))
      << "Empty dataset creation must not create a store.";
}

TEST(Dataset, fromJsonTreatsEmptyHeaderVariablesArrayAsAbsent) {
  // C7 (spec A4): "headerVariables": [] behaves like an absent key, so a
  // spec with neither variables nor headers is a truly empty dataset and
  // fails before any IO.
  const std::string base_path = "zarrs/to_json_empty_header_variables";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "empty_header_variables",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": []
  })");

  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_FALSE(dsRes.status().ok())
      << "Empty dataset creation must fail before any IO.";
  EXPECT_FALSE(std::filesystem::exists(base_path))
      << "Empty dataset creation must not create a store.";
}

// ============================================================================
// C7 — empty dataset boundary and scalar/shaped header-only creation
// ============================================================================

TEST(EmptyDatasetAndHeaderOnly, ShapedHeaderOnlyWithoutCatalogFailsLoudly) {
  // Regression coverage: a shaped header whose label nothing registers is
  // rejected with an actionable error (never a zero shape).
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_no_catalog",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_trace_header", "dataType": "U40",
       "dimensions": ["trace"]}
    ]
  })");
  const std::string base_path = "zarrs/hvab_no_catalog";
  std::filesystem::remove_all(base_path);
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_FALSE(dsRes.status().ok());
  EXPECT_THAT(dsRes.status().message(), testing::HasSubstr("trace"));
  EXPECT_FALSE(std::filesystem::exists(base_path));

  std::filesystem::remove_all(base_path);
}

TEST(EmptyDatasetAndHeaderOnly, ShapedHeaderOnlyWithCatalogCreates) {
  // The root catalog makes the shaped header-only dataset representable.
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_shaped_catalog",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_trace_header", "dataType": "U40",
       "dimensions": ["trace"],
       "metadata": {"attributes": {"jobId": 7}}}
    ],
    "dimensions": [{"name": "trace", "size": 8}]
  })");
  const std::string base_path = "zarrs/hvab_shaped_catalog";
  std::filesystem::remove_all(base_path);
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();
  ASSERT_EQ(ds.header_variables.get_iterable_accessor().size(), 1);
  auto header = ds.header_variables.at("segy_trace_header");
  ASSERT_TRUE(header.status().ok()) << header.status();
  EXPECT_EQ(header.value().rank(), 1);

  std::filesystem::remove_all(base_path);
}

// ============================================================================
// C4 — Dataset::Open name validation
// ============================================================================

TEST(OpenNameValidation, CrossKindCollisionFails) {
  // A header spec whose name equals an ordinary variable's name must fail
  // at Open (the collection add would otherwise silently coexist).
  const nlohmann::json metadata = {
      {"name", "hvab_open_crosskind"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json ordinary_spec = nlohmann::json::parse(R"({
    "driver": "zarr3",
    "kvstore": {
      "driver": "file",
      "path": "zarrs/hvab_open_crosskind/image"
    },
    "metadata": {
      "data_type": "float32",
      "shape": [4],
      "chunk_grid": {"name": "regular",
                     "configuration": {"chunk_shape": [4]}},
      "chunk_key_encoding": {"name": "default",
                             "configuration": {"separator": "/"}},
      "fill_value": 0.0,
      "codecs": [{"name": "bytes"}]
    },
    "attributes": {"long_name": "", "dimension_names": ["x"]}
  })");
  const nlohmann::json header_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {
      "driver": "file",
      "path": "zarrs/hvab_open_crosskind/image"
    },
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {"name": "fixed_length_utf32",
                    "configuration": {"length_bytes": 160}},
      "attributes": {"textHeader": "C01"}
    }
  })");

  std::filesystem::remove_all("zarrs/hvab_open_crosskind");
  auto dsRes = mdio::Dataset::Open(metadata, {ordinary_spec, header_spec},
                                   mdio::constants::kCreateClean);
  ASSERT_FALSE(dsRes.status().ok())
      << "Open must reject a header/variable name collision.";
  std::filesystem::remove_all("zarrs/hvab_open_crosskind");
}

TEST(OpenNameValidation, EmptyHeaderNameFails) {
  const nlohmann::json metadata = {
      {"name", "hvab_open_empty_header"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json header_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {
      "driver": "file",
      "path": "zarrs/hvab_open_empty_header/"
    },
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {"name": "fixed_length_utf32",
                    "configuration": {"length_bytes": 160}},
      "attributes": {"textHeader": "C01"}
    }
  })");

  std::filesystem::remove_all("zarrs/hvab_open_empty_header");
  auto dsRes = mdio::Dataset::Open(metadata, {header_spec},
                                   mdio::constants::kCreateClean);
  ASSERT_FALSE(dsRes.status().ok())
      << "Open must reject an empty header variable name.";
  std::filesystem::remove_all("zarrs/hvab_open_empty_header");
}

TEST(OpenNameValidation, EmptyOrdinaryVariableNameFails) {
  const nlohmann::json metadata = {
      {"name", "hvab_open_empty_var"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json ordinary_spec = nlohmann::json::parse(R"({
    "driver": "zarr3",
    "kvstore": {
      "driver": "file",
      "path": "zarrs/hvab_open_empty_var/"
    },
    "metadata": {
      "data_type": "float32",
      "shape": [4],
      "chunk_grid": {"name": "regular",
                     "configuration": {"chunk_shape": [4]}},
      "chunk_key_encoding": {"name": "default",
                             "configuration": {"separator": "/"}},
      "fill_value": 0.0,
      "codecs": [{"name": "bytes"}]
    },
    "attributes": {"long_name": "", "dimension_names": ["x"]}
  })");

  std::filesystem::remove_all("zarrs/hvab_open_empty_var");
  auto dsRes = mdio::Dataset::Open(metadata, {ordinary_spec},
                                   mdio::constants::kCreateClean);
  ASSERT_FALSE(dsRes.status().ok())
      << "Open must reject an empty variable name.";
  std::filesystem::remove_all("zarrs/hvab_open_empty_var");
}

TEST(OpenNameValidation, DuplicateHeaderNamesFail) {
  // Regression coverage of the existing duplicate-header guard.
  const nlohmann::json metadata = {
      {"name", "hvab_open_dup_headers"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json first = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {
      "driver": "file",
      "path": "zarrs/hvab_open_dup_headers/segy_file_header"
    },
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {"name": "fixed_length_utf32",
                    "configuration": {"length_bytes": 160}},
      "attributes": {"textHeader": "C01"}
    }
  })");
  nlohmann::json second = first;
  second["_mdio_array_metadata"]["attributes"] = {{"textHeader", "C02"}};

  std::filesystem::remove_all("zarrs/hvab_open_dup_headers");
  auto dsRes = mdio::Dataset::Open(metadata, {first, second},
                                   mdio::constants::kCreateClean);
  ASSERT_FALSE(dsRes.status().ok())
      << "Open must reject duplicate header variable names.";
  std::filesystem::remove_all("zarrs/hvab_open_dup_headers");
}

// ============================================================================
// C5 — created V3 headers: dtype-correct fill/config + physical children
// ============================================================================

/**
 * @brief One row of the created-header matrix: the case name, creation
 * dataType, dimension labels (empty for scalars) and the expected V3
 * data_type document.
 */
struct CreatedHeaderCase {
  std::string name;
  std::string creation_dtype;
  std::vector<std::string> labels;
  nlohmann::json expected_data_type;
  // Expected zarr.json "fill_value" (verified against zarr-python 3.1.3:
  // fixed_length_utf32 -> "", raw_bytes -> base64 of length NUL bytes).
  nlohmann::json expected_fill;
};

std::vector<CreatedHeaderCase> V3HeaderMatrix() {
  const nlohmann::json utf32_fill = "";  // mdio-python U-kind parity
  return {
      {"u1_scalar",
       "U1",
       {},
       {{"name", "fixed_length_utf32"},
        {"configuration", {{"length_bytes", 4}}}},
       utf32_fill},
      {"u16_shaped",
       "U16",
       {"trace"},
       {{"name", "fixed_length_utf32"},
        {"configuration", {{"length_bytes", 64}}}},
       utf32_fill},
      {"u40_scalar",
       "U40",
       {},
       {{"name", "fixed_length_utf32"},
        {"configuration", {{"length_bytes", 160}}}},
       utf32_fill},
      {"u40_shaped",
       "U40",
       {"trace"},
       {{"name", "fixed_length_utf32"},
        {"configuration", {{"length_bytes", 160}}}},
       utf32_fill},
      {"u80_shaped",
       "U80",
       {"trace"},
       {{"name", "fixed_length_utf32"},
        {"configuration", {{"length_bytes", 320}}}},
       utf32_fill},
      {"v240_scalar",
       "V240",
       {},
       {{"name", "raw_bytes"}, {"configuration", {{"length_bytes", 240}}}},
       // base64 of 240 NUL bytes (zarr-python's byte-string fill form).
       encode_base64(std::string(240, '\0'))},
  };
}

/**
 * @brief Builds a creation spec with one header variable per matrix case,
 * resolving every shaped case's "trace" label from the root catalog.
 */
nlohmann::json HeaderMatrixSpec(const std::vector<CreatedHeaderCase>& cases) {
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_reader_matrix",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [],
    "dimensions": [{"name": "trace", "size": 4}]
  })");
  for (const auto& c : cases) {
    spec["headerVariables"].push_back(
        {{"name", c.name},
         {"dataType", c.creation_dtype},
         {"dimensions", c.labels},
         {"metadata",
          {{"attributes",
            {{"longName", "matrix " + c.name}, {"jobId", 42}}}}}});
  }
  // Scalars declare no standalone labels; drop the catalog when no case
  // needs it so the omitempty path is exercised too.
  bool any_shaped = false;
  for (const auto& c : cases) {
    if (!c.labels.empty()) {
      any_shaped = true;
    }
  }
  if (!any_shaped) {
    spec.erase("dimensions");
  }
  return spec;
}

nlohmann::json ReadJsonFile(const std::string& path) {
  std::ifstream in(path);
  if (!in.good()) {
    return nlohmann::json();
  }
  nlohmann::json parsed;
  in >> parsed;
  return parsed;
}

TEST(CreatedHeaderV3, MatrixCreatesDtypeCorrectPhysicalChildren) {
  const std::string base_path = "zarrs/hvab_reader_matrix/v3";
  std::filesystem::remove_all(base_path);
  const auto cases = V3HeaderMatrix();
  nlohmann::json spec = HeaderMatrixSpec(cases);

  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();
  ASSERT_EQ(ds.header_variables.get_iterable_accessor().size(), cases.size());

  for (const auto& c : cases) {
    const std::string child_path = base_path + "/" + c.name + "/zarr.json";
    ASSERT_TRUE(std::filesystem::exists(child_path)) << child_path;
    const nlohmann::json meta = ReadJsonFile(child_path);
    ASSERT_FALSE(meta.is_null()) << child_path;

    // The dtype mapping: V240 -> raw_bytes with the 240-byte configuration.
    EXPECT_EQ(meta.at("data_type"), c.expected_data_type) << c.name;
    // The fill is dtype-correct and never null for these families.
    EXPECT_EQ(meta.at("fill_value"), c.expected_fill) << c.name;
    EXPECT_FALSE(meta.at("fill_value").is_null()) << c.name;
    // Structural conventions: dimension_names only for shaped headers.
    if (c.labels.empty()) {
      EXPECT_FALSE(meta.contains("dimension_names")) << c.name;
    } else {
      EXPECT_EQ(meta.at("dimension_names"), c.labels) << c.name;
    }
    // User attributes survive verbatim (no invented keys).
    EXPECT_EQ(meta.at("attributes").at("jobId"), 42) << c.name;
    EXPECT_EQ(meta.at("attributes").at("longName"), "matrix " + c.name)
        << c.name;
  }

  // The root group metadata exists and carries the group node type.
  const nlohmann::json root = ReadJsonFile(base_path + "/zarr.json");
  ASSERT_EQ(root.at("node_type"), "group");

  // Leave the store in place for the real-reader matrix when the wave gate
  // asks for it (HVAB_KEEP_STORE=1); otherwise clean up.
  if (std::getenv("HVAB_KEEP_STORE") == nullptr) {
    std::filesystem::remove_all(base_path);
  }
}

TEST(CreatedHeaderV3, MatrixRoundTripsThroughCreationJson) {
  const std::string base_path = "zarrs/hvab_reader_matrix/v3_roundtrip";
  std::filesystem::remove_all(base_path);
  const auto cases = V3HeaderMatrix();
  nlohmann::json spec = HeaderMatrixSpec(cases);

  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();

  auto jsonRes = dsRes.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  // Re-create from the serialized form and verify the logical schema.
  const std::string copy_path = base_path + "_copy";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path,
                                            mdio::zarr::ZarrVersion::kV3,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copy = copyRes.value();
    ASSERT_EQ(copy.header_variables.get_iterable_accessor().size(),
              cases.size());
    for (const auto& c : cases) {
      auto header = copy.header_variables.at(c.name);
      ASSERT_TRUE(header.status().ok()) << c.name;
      EXPECT_EQ(header.value().get_dtype_name(),
                c.expected_data_type.at("name").get<std::string>())
          << c.name;
      EXPECT_EQ(header.value().rank(), c.labels.size()) << c.name;
    }
    auto copyJsonRes = copy.to_json();
    ASSERT_TRUE(copyJsonRes.status().ok()) << copyJsonRes.status();
    EXPECT_EQ(copyJsonRes.value(), creation_json);
  }
  std::filesystem::remove_all(copy_path);
  std::filesystem::remove_all(base_path);
}

// ============================================================================
// C6 — created V2 headers: physical children + parity fill
// ============================================================================

/**
 * @brief One row of the V2 created-header matrix.
 */
struct CreatedHeaderV2Case {
  std::string name;
  std::string creation_dtype;  // "U16" / "U40"
  std::string v2_typestr;      // "<U16" / "<U40"
  std::vector<std::string> labels;
};

std::vector<CreatedHeaderV2Case> V2HeaderMatrix() {
  return {
      {"u16_scalar", "U16", "<U16", {}},
      {"u16_shaped", "U16", "<U16", {"trace"}},
      {"u40_scalar", "U40", "<U40", {}},
      {"u40_shaped", "U40", "<U40", {"trace"}},
  };
}

TEST(CreatedHeaderV2, MatrixCreatesPhysicalChildrenAndConsolidatedEntries) {
  const std::string base_path = "zarrs/hvab_reader_matrix/v2";
  std::filesystem::remove_all(base_path);

  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_reader_matrix_v2",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [],
    "dimensions": [{"name": "trace", "size": 4}]
  })");
  const auto cases = V2HeaderMatrix();
  for (const auto& c : cases) {
    spec["headerVariables"].push_back(
        {{"name", c.name},
         {"dataType", c.creation_dtype},
         {"dimensions", c.labels},
         {"metadata", {{"attributes", {{"jobId", 43}}}}}});
  }

  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV2,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();
  ASSERT_EQ(ds.header_variables.get_iterable_accessor().size(), cases.size());

  // Root consolidated files exist.
  ASSERT_TRUE(std::filesystem::exists(base_path + "/.zmetadata"));
  ASSERT_TRUE(std::filesystem::exists(base_path + "/.zgroup"));
  ASSERT_TRUE(std::filesystem::exists(base_path + "/.zattrs"));

  const nlohmann::json zmetadata = ReadJsonFile(base_path + "/.zmetadata");
  ASSERT_FALSE(zmetadata.is_null());

  for (const auto& c : cases) {
    // CPP-3: physical per-child files exist on disk, not only consolidated
    // entries.
    const std::string zarray_path = base_path + "/" + c.name + "/.zarray";
    const std::string zattrs_path = base_path + "/" + c.name + "/.zattrs";
    ASSERT_TRUE(std::filesystem::exists(zarray_path)) << zarray_path;
    ASSERT_TRUE(std::filesystem::exists(zattrs_path)) << zattrs_path;

    const nlohmann::json zarray = ReadJsonFile(zarray_path);
    ASSERT_FALSE(zarray.is_null()) << zarray_path;
    EXPECT_EQ(zarray.at("dtype"), c.v2_typestr) << c.name;
    // The set_fill_value rule set leaves the string families unmapped on
    // V2, persisting the schema-legal null (the form xarray itself writes
    // and reads back with the correct <Un dtype).
    EXPECT_TRUE(zarray.at("fill_value").is_null()) << c.name;
    EXPECT_EQ(zarray.at("shape"), c.labels.empty() ? nlohmann::json::array()
                                                   : nlohmann::json::array({4}))
        << c.name;

    const nlohmann::json zattrs = ReadJsonFile(zattrs_path);
    ASSERT_FALSE(zattrs.is_null()) << zattrs_path;
    EXPECT_EQ(zattrs.at("jobId"), 43) << c.name;
    // _ARRAY_DIMENSIONS only for shaped headers (scalar convention kept).
    if (c.labels.empty()) {
      EXPECT_FALSE(zattrs.contains("_ARRAY_DIMENSIONS")) << c.name;
    } else {
      EXPECT_EQ(zattrs.at("_ARRAY_DIMENSIONS"), c.labels) << c.name;
    }

    // The consolidated entries stay coherent with the physical files.
    EXPECT_EQ(zmetadata.at("metadata").at(c.name + "/.zarray"), zarray)
        << c.name;
    EXPECT_EQ(zmetadata.at("metadata").at(c.name + "/.zattrs"), zattrs)
        << c.name;
  }

  // Leave the store in place for the real-reader matrix when the wave gate
  // asks for it (HVAB_KEEP_STORE=1); otherwise clean up.
  if (std::getenv("HVAB_KEEP_STORE") == nullptr) {
    std::filesystem::remove_all(base_path);
  }
}

TEST(CreatedHeaderV2, ShapedOnlyStoreOpensInXarrayConvention) {
  // xarray requires _ARRAY_DIMENSIONS on every array of a V2 store. The
  // matrix store keeps the pinned scalar convention (no key), so this
  // shaped-only store carries the xarray-compatible layout for the
  // real-reader proof.
  const std::string base_path = "zarrs/hvab_reader_matrix/v2_xarray_shaped";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_reader_matrix_v2_shaped",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "trace_header", "dataType": "U16",
       "dimensions": ["trace"],
       "metadata": {"attributes": {"jobId": 44}}}
    ],
    "dimensions": [{"name": "trace", "size": 4}]
  })");
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV2,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  ASSERT_TRUE(std::filesystem::exists(base_path + "/trace_header/.zarray"));
  ASSERT_TRUE(std::filesystem::exists(base_path + "/trace_header/.zattrs"));

  if (std::getenv("HVAB_KEEP_STORE") == nullptr) {
    std::filesystem::remove_all(base_path);
  }
}

// ============================================================================
// C8 — commit ownership and root decoupling
// ============================================================================

TEST(CommitOwnership, AllHeadersModifiedV3KeepsSingleWriterSemantics) {
  // Every header modified: the commit must still rewrite the root group
  // metadata (no json_variables[0] dependency) and land exactly the
  // PublishMetadata attribute content in each child.
  const std::string base_path = "zarrs/hvab_commit_all_modified_v3";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_commit_all_modified",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_file_header", "dataType": "U40", "dimensions": [],
       "metadata": {"attributes": {"textHeader": "C01"}}},
      {"name": "segy_trace_header", "dataType": "V240", "dimensions": [],
       "metadata": {"attributes": {"traceMarker": "T01"}}}
    ]
  })");
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();

  // Modify BOTH headers.
  for (const char* name : {"segy_file_header", "segy_trace_header"}) {
    auto header = ds.header_variables.at(name);
    ASSERT_TRUE(header.status().ok()) << header.status();
    nlohmann::json attrs = header.value().GetAttributes();
    attrs["attributes"]["cppMarker"] = "modified";
    ASSERT_TRUE(header.value().UpdateAttributes(attrs).ok());
  }

  auto commit = ds.CommitMetadata();
  ASSERT_TRUE(commit.status().ok()) << commit.status();

  // Each child carries exactly the PublishMetadata content.
  for (const char* name : {"segy_file_header", "segy_trace_header"}) {
    const nlohmann::json meta =
        ReadJsonFile(base_path + "/" + name + "/zarr.json");
    ASSERT_FALSE(meta.is_null()) << name;
    EXPECT_EQ(meta.at("attributes").at("cppMarker"), "modified") << name;
  }
  // The root group metadata still exists after the commit.
  const nlohmann::json root = ReadJsonFile(base_path + "/zarr.json");
  ASSERT_EQ(root.at("node_type"), "group");

  // Reopen and verify the modifications are visible.
  auto reopened = mdio::Dataset::Open(base_path, mdio::constants::kOpen);
  ASSERT_TRUE(reopened.status().ok()) << reopened.status();
  EXPECT_EQ(reopened.value()
                .header_variables.at("segy_file_header")
                .value()
                .GetAttributes()["attributes"]["cppMarker"],
            "modified");

  std::filesystem::remove_all(base_path);
}

TEST(CommitOwnership, UnmodifiedHeadersAreNotChurned) {
  // Committing one modified header of two leaves the unmodified child's
  // on-disk metadata byte-identical.
  const std::string base_path = "zarrs/hvab_commit_unmodified_v3";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_commit_unmodified",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_file_header", "dataType": "U40", "dimensions": [],
       "metadata": {"attributes": {"textHeader": "C01"}}},
      {"name": "segy_trace_header", "dataType": "U16", "dimensions": [],
       "metadata": {"attributes": {"traceMarker": "T01"}}}
    ]
  })");
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();

  const nlohmann::json untouched_before =
      ReadJsonFile(base_path + "/segy_trace_header/zarr.json");
  ASSERT_FALSE(untouched_before.is_null());

  auto header = ds.header_variables.at("segy_file_header");
  ASSERT_TRUE(header.status().ok()) << header.status();
  nlohmann::json attrs = header.value().GetAttributes();
  attrs["attributes"]["cppMarker"] = "modified";
  ASSERT_TRUE(header.value().UpdateAttributes(attrs).ok());

  auto commit = ds.CommitMetadata();
  ASSERT_TRUE(commit.status().ok()) << commit.status();

  const nlohmann::json untouched_after =
      ReadJsonFile(base_path + "/segy_trace_header/zarr.json");
  EXPECT_EQ(untouched_after, untouched_before)
      << "An unmodified header's child metadata must not churn.";

  const nlohmann::json modified =
      ReadJsonFile(base_path + "/segy_file_header/zarr.json");
  EXPECT_EQ(modified.at("attributes").at("cppMarker"), "modified");

  std::filesystem::remove_all(base_path);
}

TEST(CommitOwnership, RootWriteFailurePropagatesToTheCaller) {
  // A failing root metadata write must fail the commit (no silent success).
  const std::string base_path = "zarrs/hvab_commit_root_failure_v3";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_commit_root_failure",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_file_header", "dataType": "U40", "dimensions": [],
       "metadata": {"attributes": {"textHeader": "C01"}}}
    ]
  })");
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();

  auto header = ds.header_variables.at("segy_file_header");
  ASSERT_TRUE(header.status().ok()) << header.status();
  nlohmann::json attrs = header.value().GetAttributes();
  attrs["attributes"]["cppMarker"] = "modified";
  ASSERT_TRUE(header.value().UpdateAttributes(attrs).ok());

  // Fault injection at an existing seam: replace the root zarr.json with a
  // directory so the kvstore write fails.
  ASSERT_TRUE(std::filesystem::remove(base_path + "/zarr.json"));
  ASSERT_TRUE(std::filesystem::create_directory(base_path + "/zarr.json"));

  auto commit = ds.CommitMetadata();
  EXPECT_FALSE(commit.status().ok())
      << "A root metadata write failure must propagate to the caller.";

  std::filesystem::remove_all(base_path);
}

TEST(CreateOwnership, RootWriteFailurePropagatesToTheCaller) {
  // The create path writes the root metadata through the same WaitAllFuture
  // the commit path uses: a failing root write must fail the Open future
  // instead of resolving a Dataset over a store whose creation did not
  // happen (spec A5 / edge 13, create side).
  const std::string base_path = "zarrs/hvab_create_root_failure_v3";
  std::filesystem::remove_all(base_path);
  ASSERT_TRUE(std::filesystem::create_directory(base_path));
  // Fault injection at the same seam as the commit test: the root zarr.json
  // path is a directory, so the kvstore write of the group metadata fails.
  ASSERT_TRUE(std::filesystem::create_directory(base_path + "/zarr.json"));
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_create_root_failure",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_file_header", "dataType": "U40", "dimensions": [],
       "metadata": {"attributes": {"textHeader": "C01"}}}
    ]
  })");
  auto created =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  EXPECT_FALSE(created.status().ok())
      << "A create-path root metadata write failure must propagate to the "
         "caller instead of resolving a Dataset.";
  std::filesystem::remove_all(base_path);
}

TEST(CreateOwnership, RootWriteFailurePropagatesToTheCallerV2) {
  // V2 fault: the consolidated .zmetadata write is the root write of the
  // create path; it must fail the Open future like the V3 root write does
  // (the error propagation lives in the shared Open continuation).
  const std::string base_path = "zarrs/hvab_create_root_failure_v2";
  std::filesystem::remove_all(base_path);
  ASSERT_TRUE(std::filesystem::create_directory(base_path));
  ASSERT_TRUE(std::filesystem::create_directory(base_path + "/.zmetadata"));
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_create_root_failure_v2",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_file_header", "dataType": "U40", "dimensions": [],
       "metadata": {"attributes": {"textHeader": "C01"}}}
    ]
  })");
  auto created =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV2,
                               mdio::constants::kCreateClean);
  EXPECT_FALSE(created.status().ok())
      << "A create-path consolidated metadata write failure must propagate "
         "to the caller instead of resolving a Dataset.";
  std::filesystem::remove_all(base_path);
}

TEST(CommitOwnership, ChildWriteFailurePropagatesToTheCaller) {
  // A missing child zarr.json makes PublishMetadata fail; the commit must
  // surface that failure instead of reporting success.
  const std::string base_path = "zarrs/hvab_commit_child_failure_v3";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_commit_child_failure",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_file_header", "dataType": "U40", "dimensions": [],
       "metadata": {"attributes": {"textHeader": "C01"}}}
    ]
  })");
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();

  auto header = ds.header_variables.at("segy_file_header");
  ASSERT_TRUE(header.status().ok()) << header.status();
  nlohmann::json attrs = header.value().GetAttributes();
  attrs["attributes"]["cppMarker"] = "modified";
  ASSERT_TRUE(header.value().UpdateAttributes(attrs).ok());

  // Fault injection at an existing seam: delete the child the commit must
  // read-modify-write.
  ASSERT_TRUE(
      std::filesystem::remove(base_path + "/segy_file_header/zarr.json"));

  auto commit = ds.CommitMetadata();
  EXPECT_FALSE(commit.status().ok())
      << "A child metadata write failure must propagate to the caller.";

  std::filesystem::remove_all(base_path);
}

// ============================================================================
// C9 — to_json root dimensions
// ============================================================================

TEST(ToJsonRootDimensions, StandaloneLabelsAreEmittedWithSizes) {
  // A shaped header-only dataset serializes the root "dimensions" catalog
  // with exactly the standalone declarations the headers need.
  const std::string base_path = "zarrs/hvab_to_json_root_dims";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_to_json_root_dims",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_trace_header", "dataType": "U40",
       "dimensions": ["trace", "channel"],
       "metadata": {"attributes": {"jobId": 7}}}
    ],
    "dimensions": [{"name": "trace", "size": 8},
                   {"name": "channel", "size": 3}]
  })");
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();

  auto jsonRes = dsRes.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  ASSERT_TRUE(creation_json.contains("dimensions"));
  EXPECT_EQ(creation_json.at("dimensions"),
            nlohmann::json::array({
                {{"name", "trace"}, {"size", 8}},
                {{"name", "channel"}, {"size", 3}},
            }));

  // Round-trip: the serialized form re-creates the same logical schema.
  const std::string copy_path = base_path + "_copy";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path,
                                            mdio::zarr::ZarrVersion::kV3,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copyJsonRes = copyRes.value().to_json();
    ASSERT_TRUE(copyJsonRes.status().ok()) << copyJsonRes.status();
    EXPECT_EQ(copyJsonRes.value(), creation_json);
  }
  std::filesystem::remove_all(copy_path);
  std::filesystem::remove_all(base_path);
}

TEST(ToJsonRootDimensions, HeaderFreeOutputHasNoDimensionsKey) {
  // Datasets without header variables keep the exact pre-change output
  // shape: no "dimensions" key at all.
  auto json_vars = GetToyExample();
  auto datasetRes = mdio::Dataset::from_json(
      json_vars, "zarrs/hvab_to_json_header_free", mdio::zarr::ZarrVersion::kV3,
      mdio::constants::kCreateClean);
  ASSERT_TRUE(datasetRes.status().ok()) << datasetRes.status();
  auto jsonRes = datasetRes.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  EXPECT_FALSE(jsonRes.value().contains("dimensions"));
  EXPECT_FALSE(jsonRes.value().contains("headerVariables"));
  std::filesystem::remove_all("zarrs/hvab_to_json_header_free");
}

TEST(ToJsonRootDimensions, ScalarHeaderOnlyOmitsTheCatalog) {
  // Scalar headers carry no dimension entries; when nothing needs
  // declaration the key is omitted (never null or []).
  const std::string base_path = "zarrs/hvab_to_json_scalar_only";
  std::filesystem::remove_all(base_path);
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_to_json_scalar_only",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [],
    "headerVariables": [
      {"name": "segy_file_header", "dataType": "U40", "dimensions": [],
       "metadata": {"attributes": {"textHeader": "C01"}}}
    ]
  })");
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto jsonRes = dsRes.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  EXPECT_FALSE(jsonRes.value().contains("dimensions"));
  ASSERT_EQ(jsonRes.value().at("headerVariables").size(), 1);
  std::filesystem::remove_all(base_path);
}

TEST(ToJsonRootDimensions, VariableDeclaredLabelsAreNotDuplicated) {
  // A header label that ordinary variables already declare in object form
  // must NOT appear in the root catalog.
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_to_json_shared_label",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [
      {"name": "image", "dataType": "float32",
       "dimensions": [{"name": "inline", "size": 4}]},
      {"name": "inline", "dataType": "uint32",
       "dimensions": [{"name": "inline", "size": 4}]}
    ],
    "headerVariables": [
      {"name": "segy_trace_header", "dataType": "U16",
       "dimensions": ["inline"]}
    ]
  })");
  const std::string base_path = "zarrs/hvab_to_json_shared_label";
  std::filesystem::remove_all(base_path);
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto jsonRes = dsRes.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  // "inline" is object-representable in variables: no root catalog needed.
  EXPECT_FALSE(jsonRes.value().contains("dimensions"));
  std::filesystem::remove_all(base_path);
}

TEST(ToJsonRootDimensions, ConflictingHeaderShapesShareLabelFails) {
  // Two shaped headers may share a standalone label only when their shapes
  // agree. The root catalog emits ONE size per label, so a conflict would
  // silently reshape the second header on re-creation (from_json resolves
  // both from the catalog map) -- to_json must reject it instead.
  const nlohmann::json metadata = {
      {"name", "hvab_conflicting_shapes"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json header_small = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "zarrs/hvab_conflicting_shapes/a"},
    "_mdio_array_metadata": {
      "shape": [2],
      "dimension_names": ["trace"],
      "data_type": {"name": "fixed_length_utf32",
                    "configuration": {"length_bytes": 160}},
      "attributes": {"textHeader": "C01"}
    }
  })");
  const nlohmann::json header_large = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "zarrs/hvab_conflicting_shapes/b"},
    "_mdio_array_metadata": {
      "shape": [3],
      "dimension_names": ["trace"],
      "data_type": {"name": "fixed_length_utf32",
                    "configuration": {"length_bytes": 160}},
      "attributes": {"textHeader": "C02"}
    }
  })");

  std::filesystem::remove_all("zarrs/hvab_conflicting_shapes");
  auto ds = mdio::Dataset::Open(metadata, {header_small, header_large},
                                mdio::constants::kOpen);
  ASSERT_TRUE(ds.status().ok()) << ds.status();
  auto jsonRes = ds.value().to_json();
  EXPECT_FALSE(jsonRes.status().ok())
      << "to_json must not launder conflicting header shapes into one root "
         "size.";
  if (!jsonRes.status().ok()) {
    EXPECT_THAT(jsonRes.status().message(), testing::HasSubstr("trace"));
    EXPECT_THAT(jsonRes.status().message(), testing::HasSubstr("2"));
    EXPECT_THAT(jsonRes.status().message(), testing::HasSubstr("3"));
  }
  std::filesystem::remove_all("zarrs/hvab_conflicting_shapes");
}

TEST(ToJsonRootDimensions, HeaderShapeConflictingWithVariableSizeFails) {
  // A header label that an ordinary variable declares in object form is
  // only catalog-free while the sizes agree; a disagreeing header shape
  // would be silently reshaped to the variable's size on re-creation. The
  // conflicting store is foreign by construction: creation rejects the
  // conflict, so the test edits the on-disk header shape after a
  // legitimate create and reopens (Open does not cross-check header
  // shapes).
  nlohmann::json spec = nlohmann::json::parse(R"({
    "metadata": {
      "name": "hvab_conflicting_variable_size",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [
      {"name": "image", "dataType": "float32",
       "dimensions": [{"name": "inline", "size": 4}]},
      {"name": "inline", "dataType": "uint32",
       "dimensions": [{"name": "inline", "size": 4}]}
    ],
    "headerVariables": [
      {"name": "segy_trace_header", "dataType": "U16",
       "dimensions": ["inline"]}
    ]
  })");
  const std::string base_path = "zarrs/hvab_conflicting_variable_size";
  std::filesystem::remove_all(base_path);
  auto dsRes =
      mdio::Dataset::from_json(spec, base_path, mdio::zarr::ZarrVersion::kV3,
                               mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();

  // Foreign-store fault: reshape the header child on disk.
  const std::string child_path = base_path + "/segy_trace_header/zarr.json";
  nlohmann::json child = ReadJsonFile(child_path);
  ASSERT_FALSE(child.is_null()) << child_path;
  ASSERT_EQ(child.at("shape"), nlohmann::json::array({4}));
  child["shape"] = nlohmann::json::array({9});
  {
    std::ofstream child_file(child_path, std::ios::trunc);
    ASSERT_TRUE(child_file.good());
    child_file << child.dump(4);
  }

  auto reopened = mdio::Dataset::Open(base_path, mdio::constants::kOpen);
  ASSERT_TRUE(reopened.status().ok()) << reopened.status();
  auto jsonRes = reopened.value().to_json();
  EXPECT_FALSE(jsonRes.status().ok())
      << "to_json must not drop a header shape that disagrees with the "
         "variable-declared size.";
  if (!jsonRes.status().ok()) {
    EXPECT_THAT(jsonRes.status().message(), testing::HasSubstr("inline"));
  }
  std::filesystem::remove_all(base_path);
}

TEST(ToJsonRootDimensions, SameSizeSharedLabelAcrossHeadersStillEmitsOneEntry) {
  // The legitimate case: two headers sharing a label with the SAME size
  // collapse into one root declaration and round-trip unchanged.
  const nlohmann::json metadata = {
      {"name", "hvab_same_size_shared"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  nlohmann::json header_small = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "zarrs/hvab_same_size_shared/a"},
    "_mdio_array_metadata": {
      "shape": [8],
      "dimension_names": ["trace"],
      "data_type": {"name": "fixed_length_utf32",
                    "configuration": {"length_bytes": 160}},
      "attributes": {"textHeader": "C01"}
    }
  })");
  nlohmann::json header_large = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "zarrs/hvab_same_size_shared/b"},
    "_mdio_array_metadata": {
      "shape": [8],
      "dimension_names": ["trace"],
      "data_type": {"name": "fixed_length_utf32",
                    "configuration": {"length_bytes": 160}},
      "attributes": {"textHeader": "C02"}
    }
  })");

  std::filesystem::remove_all("zarrs/hvab_same_size_shared");
  auto ds = mdio::Dataset::Open(metadata, {header_small, header_large},
                                mdio::constants::kOpen);
  ASSERT_TRUE(ds.status().ok()) << ds.status();
  auto jsonRes = ds.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json expected_dims = nlohmann::json::array();
  expected_dims.push_back(nlohmann::json{{"name", "trace"}, {"size", 8}});
  EXPECT_EQ(jsonRes.value().at("dimensions"), expected_dims);
  // Round-trip: both headers keep their shared-label shape.
  const std::string copy_path = "zarrs/hvab_same_size_shared_copy";
  std::filesystem::remove_all(copy_path);
  nlohmann::json creation_json = jsonRes.value();
  auto copyRes = mdio::Dataset::from_json(creation_json, copy_path,
                                          mdio::zarr::ZarrVersion::kV3,
                                          mdio::constants::kCreateClean);
  ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
  auto copy_json = copyRes.value().to_json();
  ASSERT_TRUE(copy_json.status().ok()) << copy_json.status();
  EXPECT_EQ(copy_json.value(), creation_json);
  std::filesystem::remove_all(copy_path);
}

}  // namespace
