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

TEST(Dataset, toJsonRejectsHeaderOnlyDatasetLoudly) {
  // Header variables can only be built through Dataset::Open with a
  // header-only spec; from_json() has no creation representation for them.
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

  auto dsRes =
      mdio::Dataset::Open(metadata, {header_spec}, mdio::constants::kOpen);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();
  ASSERT_EQ(ds.header_variables.get_iterable_accessor().size(), 1);
  ASSERT_TRUE(ds.variables.get_iterable_accessor().empty());

  auto jsonRes = ds.to_json();
  ASSERT_FALSE(jsonRes.status().ok());
  EXPECT_EQ(jsonRes.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(jsonRes.status().message(),
              testing::HasSubstr("no standard variables"));
  EXPECT_THAT(jsonRes.status().message(),
              testing::HasSubstr("header variables"));
}

TEST_P(DatasetVersionTest, toJsonMixedDatasetRoundTripsStandardVariablesOnly) {
  auto json_vars = GetToyExample();
  auto validated = Construct(json_vars, base_path_, version_);
  ASSERT_TRUE(validated.status().ok()) << validated.status();
  auto [metadata, normal_specs] = validated.value();

  // Two header variables prove the warning is a single aggregate, not one
  // per header variable. The specs must be shaped for the parametrized zarr
  // version: V2 consolidated metadata writes "_mdio_zarray" verbatim, while
  // V3 persists the child zarr.json from "_mdio_array_metadata".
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

  absl::ScopedMockLog log(absl::MockLogDefault::kIgnoreUnexpected);
  EXPECT_CALL(log, Log(absl::LogSeverity::kWarning, testing::_,
                       testing::AllOf(testing::HasSubstr("2 header variable"),
                                      testing::HasSubstr("partial"))))
      .Times(1);
  log.StartCapturingLogs();

  auto jsonRes = ds.to_json();
  log.StopCapturingLogs();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  // Only the standard variables are serialized.
  ASSERT_EQ(creation_json.at("variables").size(), 9);
  EXPECT_TRUE(FindVariableEntry(creation_json, "segy_file_header").is_null());
  EXPECT_TRUE(FindVariableEntry(creation_json, "segy_trace_header").is_null());

  // Partial round-trip: the standard variables are preserved; the header
  // variables are intentionally absent from the re-created dataset (the
  // creation schema cannot represent them yet).
  const std::string copy_path = base_path_ + "_to_json_mixed_roundtrip";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path, version_,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copy = copyRes.value();

    EXPECT_EQ(ds.variables.get_iterable_accessor(),
              copy.variables.get_iterable_accessor());
    EXPECT_TRUE(copy.header_variables.get_iterable_accessor().empty());

    // The copy has no header variables, so its serialization reproduces the
    // partial output of the original exactly.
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
}

// ============================================================================
// Metadata write settlement — fault injection at the root/child write seams
// ============================================================================

// Counts regular files carrying the tensorstore file-driver lock suffix under
// a store root. Lock files must never outlive a resolved Dataset future.
std::size_t CountLockFiles(const std::string& base_path) {
  std::size_t count = 0;
  const std::string kLockSuffix = ".__lock";
  for (const auto& entry :
       std::filesystem::recursive_directory_iterator(base_path)) {
    const std::string name = entry.path().filename().string();
    if (entry.is_regular_file() && name.size() > kLockSuffix.size() &&
        name.compare(name.size() - kLockSuffix.size(), kLockSuffix.size(),
                     kLockSuffix) == 0) {
      ++count;
    }
  }
  return count;
}

// Reads and parses a JSON file; a null json means absent or unparseable.
nlohmann::json ReadJsonFile(const std::string& path) {
  std::ifstream file(path);
  if (!file.good()) {
    return nlohmann::json();
  }
  auto parsed = nlohmann::json::parse(file, nullptr, false);
  if (parsed.is_discarded()) {
    return nlohmann::json();
  }
  return parsed;
}

// The metadata file a child publish writes for the given version: V3 arrays
// carry zarr.json, V2 arrays carry .zattrs.
std::string VariableMetadataPath(const std::string& base_path,
                                 const std::string& variable_name,
                                 mdio::zarr::ZarrVersion version) {
  return version == mdio::zarr::ZarrVersion::kV3
             ? base_path + "/" + variable_name + "/zarr.json"
             : base_path + "/" + variable_name + "/.zattrs";
}

// Builds a header-variable spec shaped for the parametrized zarr version
// (V2 consolidated metadata consumes _mdio_zarray/_mdio_zattrs verbatim,
// V3 persists the child zarr.json from _mdio_array_metadata).
nlohmann::json MakeHeaderSpec(const std::string& base_path,
                              mdio::zarr::ZarrVersion version) {
  const std::string var_path = base_path + "/segy_file_header";
  nlohmann::json spec;
  spec["_mdio_header_only"] = true;
  spec["driver"] = version == mdio::zarr::ZarrVersion::kV3 ? "zarr3" : "zarr";
  spec["kvstore"] = {{"driver", "file"}, {"path", var_path}};
  if (version == mdio::zarr::ZarrVersion::kV2) {
    spec["_mdio_zarray"] = {{"shape", nlohmann::json::array()},
                            {"dtype", "<U40"}};
    spec["_mdio_zattrs"] = {{"textHeader", "C01 EXAMPLE"}};
  } else {
    spec["_mdio_array_metadata"] = {
        {"shape", nlohmann::json::array()},
        {"data_type",
         {{"name", "fixed_length_utf32"},
          {"configuration", {{"length_bytes", 4}}}}},
        {"attributes", {{"textHeader", "C01 EXAMPLE"}}}};
  }
  return spec;
}

// Turns the root metadata file of a store into a directory so the kvstore
// write of that file fails with EISDIR at the rename seam.
void FaultRootMetadataPath(const std::string& base_path,
                           mdio::zarr::ZarrVersion version) {
  const std::string root_file = version == mdio::zarr::ZarrVersion::kV3
                                    ? base_path + "/zarr.json"
                                    : base_path + "/.zmetadata";
  if (std::filesystem::exists(root_file)) {
    ASSERT_TRUE(std::filesystem::remove(root_file));
  }
  ASSERT_TRUE(std::filesystem::create_directory(root_file));
}

// Documents the tensorstore primitive the settlement defect came from:
// WaitAllFuture resolves on the FIRST error while a sibling input is still
// pending (LinkError / PropagateFirstErrorPolicy in the pinned dependency).
// Product code must not rely on it for all-settled semantics.
TEST(WaitAllFutureWitness, FirstErrorResolvesBeforeSiblingSettles) {
  auto error_pair = tensorstore::PromiseFuturePair<void>::Make();
  auto pending_pair = tensorstore::PromiseFuturePair<void>::Make();
  error_pair.promise.SetResult(absl::InternalError("injected root failure"));

  auto witness =
      tensorstore::WaitAllFuture(error_pair.future, pending_pair.future);
  EXPECT_TRUE(witness.ready())
      << "WaitAllFuture resolved on the first error while a sibling was "
         "still pending (documented first-error semantics).";
  EXPECT_FALSE(pending_pair.future.ready());

  pending_pair.promise.SetResult(absl::OkStatus());
  EXPECT_TRUE(pending_pair.future.ready());
  EXPECT_FALSE(witness.status().ok());
}

// The settle-all barrier stays unresolved while any input is pending, even
// when another input already carries an error.
TEST(WaitAllSettled, ResolvesOnlyAfterEveryInputSettles) {
  auto settled_pair = tensorstore::PromiseFuturePair<void>::Make();
  auto pending_pair = tensorstore::PromiseFuturePair<void>::Make();
  settled_pair.promise.SetResult(absl::InternalError("injected failure"));

  std::vector<tensorstore::AnyFuture> inputs;
  inputs.push_back(settled_pair.future);
  inputs.push_back(pending_pair.future);
  auto barrier = mdio::internal::WaitAllSettled(std::move(inputs));

  EXPECT_FALSE(barrier.ready())
      << "The barrier resolved while an input was still pending.";
  pending_pair.promise.SetResult(absl::OkStatus());
  EXPECT_TRUE(barrier.ready());
  EXPECT_FALSE(barrier.status().ok());
  EXPECT_EQ(barrier.status().message(), "injected failure");
}

// An empty barrier is immediately ready with a success result.
TEST(WaitAllSettled, EmptyVectorIsImmediatelyReady) {
  std::vector<tensorstore::AnyFuture> inputs;
  auto barrier = mdio::internal::WaitAllSettled(std::move(inputs));
  EXPECT_TRUE(barrier.ready());
  EXPECT_TRUE(barrier.status().ok());
}

// The typed barrier collects per-input statuses and reports the first error
// in INPUT order: a root error wins over an earlier child error, and the
// barrier stays unresolved until the pending root input settles.
TEST(WaitAllSettled, TypedVariantReportsRootErrorOverEarlierChildError) {
  auto root_pair = tensorstore::PromiseFuturePair<
      tensorstore::TimestampedStorageGeneration>::Make();
  auto child_pair = tensorstore::PromiseFuturePair<
      tensorstore::TimestampedStorageGeneration>::Make();

  std::vector<tensorstore::Future<tensorstore::TimestampedStorageGeneration>>
      inputs;
  inputs.push_back(root_pair.future);
  inputs.push_back(child_pair.future);
  auto barrier = mdio::internal::WaitAllSettled(std::move(inputs));

  // The child fails first in time; the barrier must stay pending on the root.
  child_pair.promise.SetResult(
      absl::InternalError("child failure (earlier in time)"));
  EXPECT_FALSE(barrier.ready())
      << "The barrier resolved while the root input was still pending.";

  root_pair.promise.SetResult(absl::InternalError("root failure"));
  EXPECT_TRUE(barrier.ready());
  EXPECT_EQ(barrier.status().message(), "root failure");
}

// The typed barrier propagates a child error when the root succeeds.
TEST(WaitAllSettled, TypedVariantPropagatesChildErrorWhenRootSucceeds) {
  auto root_pair = tensorstore::PromiseFuturePair<
      tensorstore::TimestampedStorageGeneration>::Make();
  auto child_pair = tensorstore::PromiseFuturePair<
      tensorstore::TimestampedStorageGeneration>::Make();

  std::vector<tensorstore::Future<tensorstore::TimestampedStorageGeneration>>
      inputs;
  inputs.push_back(root_pair.future);
  inputs.push_back(child_pair.future);
  auto barrier = mdio::internal::WaitAllSettled(std::move(inputs));

  root_pair.promise.SetResult(tensorstore::TimestampedStorageGeneration());
  child_pair.promise.SetResult(absl::InternalError("child failure"));
  EXPECT_TRUE(barrier.ready());
  EXPECT_EQ(barrier.status().message(), "child failure");
}

// Create path: a root metadata write failure must fail the Open future (no
// silent success), and every writer the create started must have finished
// before the future resolves — child metadata files on disk, no lock files.
TEST_P(DatasetVersionTest, createFailsAndSettlesWritersWhenRootWriteFails) {
  // Dataset::Open with explicit specs (not from_json/Construct, which strips
  // the header-only markers) so the create also starts the V3 header child
  // zarr.json write inside WriteMetadata.
  auto json_vars = GetToyExample();
  auto validated = Construct(json_vars, base_path_, version_);
  ASSERT_TRUE(validated.status().ok()) << validated.status();
  auto [metadata, normal_specs] = validated.value();
  std::vector<nlohmann::json> specs = normal_specs;
  specs.push_back(MakeHeaderSpec(base_path_, version_));

  // Fault before create: the root metadata path is a directory, so the root
  // consolidated/group metadata write fails with EISDIR.
  std::filesystem::create_directories(base_path_);
  FaultRootMetadataPath(base_path_, version_);

  auto created =
      mdio::Dataset::Open(metadata, specs, mdio::constants::kCreateClean);
  EXPECT_FALSE(created.status().ok())
      << "A root metadata write failure must fail the create future.";

  // Settle-all contract: the variables' own metadata writes have finished and
  // no writer still holds a lock file once the caller sees the future.
  const std::string var_meta =
      VariableMetadataPath(base_path_, "velocity", version_);
  EXPECT_TRUE(std::filesystem::exists(var_meta))
      << "A variable metadata write was still in flight after the create "
         "resolved.";
  if (version_ == mdio::zarr::ZarrVersion::kV3) {
    // V3 WriteMetadata persists header-only children internally; that write
    // must have settled too. (V2 consolidated metadata embeds header entries
    // in .zmetadata and writes no per-variable child files.)
    EXPECT_TRUE(std::filesystem::exists(
        VariableMetadataPath(base_path_, "segy_file_header", version_)))
        << "The header child zarr.json write was still in flight after the "
           "create resolved.";
  }
  EXPECT_EQ(CountLockFiles(base_path_), 0u)
      << "No lock file may outlive the resolved create future.";

  std::filesystem::remove_all(base_path_);
}

// Commit path: a root zmetadata write failure must propagate to the caller,
// the child publish must settle before the commit resolves, and no lock file
// may outlive the resolved future.
TEST_P(DatasetVersionTest, commitPropagatesRootFailureAndSettlesChildren) {
  auto json_vars = GetToyExample();
  auto validated = Construct(json_vars, base_path_, version_);
  ASSERT_TRUE(validated.status().ok()) << validated.status();
  auto [metadata, normal_specs] = validated.value();
  std::vector<nlohmann::json> specs = normal_specs;
  specs.push_back(MakeHeaderSpec(base_path_, version_));

  auto dsRes =
      mdio::Dataset::Open(metadata, specs, mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();

  auto header = ds.header_variables.at("segy_file_header");
  ASSERT_TRUE(header.status().ok()) << header.status();
  nlohmann::json attrs = header.value().GetAttributes();
  attrs["attributes"]["commitMarker"] = "settlement";
  ASSERT_TRUE(header.value().UpdateAttributes(attrs).ok());

  FaultRootMetadataPath(base_path_, version_);

  auto commit = ds.CommitMetadata();
  EXPECT_FALSE(commit.status().ok())
      << "A root metadata write failure must propagate to the caller.";

  // Settle-all contract: the child publish finished (its marker landed on
  // disk — failed commits still leave independent child writes in place) and
  // no writer holds a lock file.
  const nlohmann::json child = ReadJsonFile(
      VariableMetadataPath(base_path_, "segy_file_header", version_));
  ASSERT_FALSE(child.is_null())
      << "The child publish was still in flight after the commit resolved.";
  const nlohmann::json& child_attrs =
      version_ == mdio::zarr::ZarrVersion::kV3 ? child.at("attributes") : child;
  EXPECT_EQ(child_attrs.at("commitMarker"), "settlement");
  EXPECT_EQ(CountLockFiles(base_path_), 0u)
      << "No lock file may outlive the resolved commit future.";
}

// A child publish failure must still propagate when the root write succeeds
// (root-first priority must not turn every failure into a root error).
TEST_P(DatasetVersionTest, commitPropagatesChildFailureWhenRootSucceeds) {
  auto json_vars = GetToyExample();
  auto validated = Construct(json_vars, base_path_, version_);
  ASSERT_TRUE(validated.status().ok()) << validated.status();
  auto [metadata, normal_specs] = validated.value();
  std::vector<nlohmann::json> specs = normal_specs;
  specs.push_back(MakeHeaderSpec(base_path_, version_));

  auto dsRes =
      mdio::Dataset::Open(metadata, specs, mdio::constants::kCreateClean);
  ASSERT_TRUE(dsRes.status().ok()) << dsRes.status();
  auto ds = dsRes.value();

  auto header = ds.header_variables.at("segy_file_header");
  ASSERT_TRUE(header.status().ok()) << header.status();
  nlohmann::json attrs = header.value().GetAttributes();
  attrs["attributes"]["commitMarker"] = "child_failure";
  ASSERT_TRUE(header.value().UpdateAttributes(attrs).ok());

  // Fault the child publish seam: the header variable's own metadata file
  // becomes a directory while the root metadata file stays writable.
  const std::string child_meta =
      VariableMetadataPath(base_path_, "segy_file_header", version_);
  std::filesystem::remove(child_meta);  // no-op when absent (V2)
  ASSERT_TRUE(std::filesystem::create_directories(child_meta));

  auto commit = ds.CommitMetadata();
  EXPECT_FALSE(commit.status().ok())
      << "A child metadata write failure must propagate when the root write "
         "succeeds.";
}

// Create path: a variable's own creation failure (its dimension labeling,
// which runs after the variable's store exists but while the sibling
// attribute write is still in flight) must propagate that component's error —
// not a root zmetadata error — and the sibling publish must have settled
// before the create future resolves, leaving no lock files behind.
TEST_P(DatasetVersionTest,
       createPropagatesVariableFailureAndSettlesSiblingPublish) {
  auto json_vars = GetToyExample();
  auto validated = Construct(json_vars, base_path_, version_);
  ASSERT_TRUE(validated.status().ok()) << validated.status();
  auto [metadata, normal_specs] = validated.value();

  // The velocity spec gets one dimension name more than its store rank: the
  // variable's own build step (dimension labeling) fails after the store was
  // created, while the sibling attribute write is still in flight.
  bool mutated = false;
  for (auto& spec : normal_specs) {
    if (spec["kvstore"]["path"].get<std::string>().find("velocity") !=
        std::string::npos) {
      spec["attributes"]["dimension_names"].push_back(
          "__settlement_extra_dim__");
      mutated = true;
    }
  }
  ASSERT_TRUE(mutated) << "The toy example has no velocity variable.";

  auto created = mdio::Dataset::Open(metadata, normal_specs,
                                     mdio::constants::kCreateClean);
  EXPECT_FALSE(created.status().ok())
      << "A variable's own creation failure must fail the create future.";
  EXPECT_THAT(created.status().message(),
              testing::HasSubstr("Dimension index 3 is outside valid range"))
      << "The variable's own component error must propagate, not a root "
         "zmetadata error.";

  // Settle-all contract: the sibling attribute write finished before the
  // caller sees the future — its on-disk signature is present — and no
  // writer still holds a lock file.
  const std::string var_meta =
      VariableMetadataPath(base_path_, "velocity", version_);
  if (version_ == mdio::zarr::ZarrVersion::kV2) {
    // V2's publish writes .zattrs; the store creation does not.
    const nlohmann::json attrs = ReadJsonFile(var_meta);
    EXPECT_FALSE(attrs.is_null())
        << "The velocity attribute write was still in flight after the "
           "create resolved.";
    EXPECT_TRUE(attrs.contains("_ARRAY_DIMENSIONS"))
        << "The velocity .zattrs write did not complete.";
  } else {
    // V3's publish merges the user attributes into zarr.json; the store
    // creation writes zarr.json without an attributes member.
    const nlohmann::json zarr_json = ReadJsonFile(var_meta);
    EXPECT_TRUE(zarr_json.contains("attributes"))
        << "The velocity attribute write was still in flight after the "
           "create resolved.";
  }
  EXPECT_EQ(CountLockFiles(base_path_), 0u)
      << "No lock file may outlive the resolved create future.";
}

// Pins the CreateVariable aggregation contract this leaf closes: the
// forwarded variable promise must not settle while the sibling attribute
// write is pending, and the variable's own creation error keeps priority even
// when the sibling write failed earlier in time. Deferred promises stand in
// for the two children so the ordering is deterministic (the public create
// path cannot make the sibling fail first in time).
TEST(CreateVariableSettlement, VariableErrorWinsOverEarlierSiblingError) {
  auto variable_pair = tensorstore::PromiseFuturePair<mdio::Variable<>>::Make();
  auto sibling_pair = tensorstore::PromiseFuturePair<
      tensorstore::TimestampedStorageGeneration>::Make();

  auto join =
      mdio::internal::WaitAllSettled(std::vector<tensorstore::AnyFuture>{
          variable_pair.future, sibling_pair.future});
  auto forwarded = tensorstore::PromiseFuturePair<mdio::Variable<>>::Make();
  join.ExecuteWhenReady(
      [promise = forwarded.promise, variable_future = variable_pair.future,
       sibling_future = sibling_pair.future](tensorstore::ReadyFuture<void>) {
        // Root-first priority: the variable's own creation failure wins over
        // the sibling attribute-write failure. Both reads sit behind the
        // settled barrier, so neither blocks.
        auto variable_result = variable_future.result();
        if (!variable_result.ok()) {
          promise.SetResult(mdio::internal::CheckMissingDriverStatus(
              variable_result.status()));
          return;
        }
        auto sibling_status = sibling_future.status();
        if (!sibling_status.ok()) {
          promise.SetResult(
              mdio::internal::CheckMissingDriverStatus(sibling_status));
          return;
        }
        promise.SetResult(variable_result);
      });

  // The sibling attribute write fails FIRST in time while the variable's own
  // creation is still pending: the forwarded promise must stay unresolved.
  sibling_pair.promise.SetResult(
      absl::InternalError("sibling attribute write failed"));
  EXPECT_FALSE(forwarded.future.ready())
      << "The variable promise resolved while its creation future was still "
         "pending.";

  // The variable's own creation then fails: its error must win (root
  // priority) over the temporally earlier sibling error.
  variable_pair.promise.SetResult(
      absl::InternalError("variable creation failed"));
  ASSERT_TRUE(forwarded.future.ready());
  EXPECT_EQ(forwarded.future.status().message(), "variable creation failed");
}

}  // namespace
