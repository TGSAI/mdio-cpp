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

#include "mdio/header_variable.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>

#include "mdio/dataset.h"

namespace {

TEST(HeaderVariableTest, FromSpecV3Scalar) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {
      "driver": "file",
      "path": "/tmp/dataset/segy_file_header"
    },
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 4}
      },
      "attributes": {
        "textHeader": "C01 EXAMPLE",
        "binaryHeader": {"job_id": 1}
      }
    }
  })");

  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();
  EXPECT_EQ(header->get_variable_name(), "segy_file_header");
  EXPECT_EQ(header->rank(), 0);
  EXPECT_EQ(header->get_dtype_name(), "fixed_length_utf32");
  EXPECT_TRUE(header->GetAttributes()["attributes"].contains("textHeader"));
}

TEST(HeaderVariableTest, FromSpecV2Scalar) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr",
    "kvstore": {
      "driver": "file",
      "path": "/tmp/dataset/segy_file_header"
    },
    "_mdio_zarray": {
      "shape": [],
      "dtype": "<U1"
    },
    "_mdio_zattrs": {
      "textHeader": "C01 EXAMPLE"
    }
  })");

  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();
  EXPECT_EQ(header->get_variable_name(), "segy_file_header");
  EXPECT_EQ(header->get_dtype_name(), "<U1");
}

TEST(HeaderVariableTest, ArrayReadWriteUnsupported) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": "string",
      "attributes": {"textHeader": "C01"}
    }
  })");

  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();

  auto read_future = header->Read();
  EXPECT_FALSE(read_future.status().ok());
}

TEST(HeaderVariableTest, UpdateAttributes) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": "string",
      "attributes": {"textHeader": "C01"}
    }
  })");

  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();
  EXPECT_FALSE(header->was_updated());

  nlohmann::json updated = header->GetAttributes();
  updated["attributes"]["marker"] = "updated";
  ASSERT_TRUE(header->UpdateAttributes(updated).ok());
  EXPECT_TRUE(header->was_updated());
  EXPECT_EQ(header->GetAttributes()["attributes"]["marker"], "updated");
}

TEST(HeaderVariableTest, OperatorPrint) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": "string",
      "attributes": {"textHeader": "C01"}
    }
  })");

  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();

  std::stringstream ss;
  ss << header.value();
  EXPECT_THAT(ss.str(), ::testing::HasSubstr("segy_file_header"));
}

class DatasetMetadataOnlyOpenTest
    : public ::testing::TestWithParam<mdio::zarr::ZarrVersion> {
 protected:
  static constexpr const char* kHeaderName = "segy_file_header";

  void SetUp() override {
    version_ = GetParam();
    base_path_ = version_ == mdio::zarr::ZarrVersion::kV3
                     ? "zarrs/header_open_v3"
                     : "zarrs/header_open_v2";
    std::filesystem::remove_all(base_path_);
  }

  void TearDown() override { std::filesystem::remove_all(base_path_); }

  static nlohmann::json HeaderAttrs() {
    return {{"textHeader", "C01 EXAMPLE"}, {"binaryHeader", {{"job_id", 1}}}};
  }

  static void WriteJsonFile(const std::string& path,
                            const nlohmann::json& json) {
    std::filesystem::create_directories(
        std::filesystem::path(path).parent_path());
    std::ofstream out(path);
    out << json.dump(4);
  }

  nlohmann::json SimpleSchema() const {
    return nlohmann::json::parse(R"({
      "metadata": {
        "name": "header_open_test",
        "apiVersion": "1.0.0",
        "createdOn": "2023-12-12T15:02:06.413469-06:00"
      },
      "variables": [
        {
          "name": "data",
          "dataType": "float32",
          "dimensions": [
            {"name": "x", "size": 8},
            {"name": "y", "size": 8}
          ],
          "metadata": {
            "chunkGrid": {
              "name": "regular",
              "configuration": { "chunkShape": [8, 8] }
            }
          }
        },
        {
          "name": "x",
          "dataType": "int32",
          "dimensions": [{"name": "x", "size": 8}]
        },
        {
          "name": "y",
          "dataType": "int32",
          "dimensions": [{"name": "y", "size": 8}]
        }
      ]
    })");
  }

  void InjectUnsupportedVariable() {
    if (version_ == mdio::zarr::ZarrVersion::kV3) {
      nlohmann::json zarr_json = {
          {"zarr_format", 3},
          {"node_type", "array"},
          {"shape", nlohmann::json::array()},
          {"data_type",
           {{"name", "fixed_length_utf32"},
            {"configuration", {{"length_bytes", 4}}}}},
          {"chunk_grid",
           {{"name", "regular"},
            {"configuration", {{"chunk_shape", nlohmann::json::array()}}}}},
          {"chunk_key_encoding",
           {{"name", "default"}, {"configuration", {{"separator", "/"}}}}},
          {"fill_value", nullptr},
          {"codecs", nlohmann::json::array({{{"name", "bytes"}}})},
          {"attributes", HeaderAttrs()}};
      WriteJsonFile(base_path_ + "/" + kHeaderName + "/zarr.json", zarr_json);
      return;
    }

    nlohmann::json zarray = {{"zarr_format", 2},
                             {"shape", nlohmann::json::array()},
                             {"chunks", nlohmann::json::array()},
                             {"dtype", "<U1"},
                             {"compressor", nullptr},
                             {"fill_value", ""},
                             {"order", "C"},
                             {"filters", nullptr},
                             {"dimension_separator", "/"}};

    const std::string zmetadata_path = base_path_ + "/.zmetadata";
    nlohmann::json zmetadata;
    {
      std::ifstream in(zmetadata_path);
      in >> zmetadata;
    }
    zmetadata.at("metadata")[std::string(kHeaderName) + "/.zarray"] = zarray;
    zmetadata.at("metadata")[std::string(kHeaderName) + "/.zattrs"] =
        HeaderAttrs();
    WriteJsonFile(zmetadata_path, zmetadata);
  }

  mdio::zarr::ZarrVersion version_;
  std::string base_path_;
};

TEST_P(DatasetMetadataOnlyOpenTest, OpenKeepsUnsupportedVariableAsMetadata) {
  auto schema = SimpleSchema();
  auto created = mdio::Dataset::from_json(schema, base_path_, version_,
                                          mdio::constants::kCreateClean);
  ASSERT_TRUE(created.status().ok()) << created.status();

  InjectUnsupportedVariable();

  auto opened = mdio::Dataset::Open(base_path_, mdio::constants::kOpen);
  ASSERT_TRUE(opened.status().ok()) << opened.status();
  auto dataset = opened.value();

  EXPECT_TRUE(dataset.variables.contains_key("data"));
  EXPECT_FALSE(dataset.variables.contains_key(kHeaderName));
  ASSERT_TRUE(dataset.header_variables.contains_key(kHeaderName));

  auto data = dataset.variables.get<mdio::dtypes::float32_t>("data");
  ASSERT_TRUE(data.status().ok()) << data.status();
  auto data_read = data.value().Read();
  ASSERT_TRUE(data_read.status().ok()) << data_read.status();

  auto header = dataset.get_header_variable(kHeaderName);
  ASSERT_TRUE(header.status().ok()) << header.status();
  EXPECT_EQ(header.value().get_variable_name(), kHeaderName);
  EXPECT_EQ(header.value().rank(), 0);
  EXPECT_FALSE(header.value().Read().status().ok());
  EXPECT_EQ(header.value().GetAttributes()["attributes"]["textHeader"],
            "C01 EXAMPLE");

  std::stringstream printed;
  printed << dataset;
  EXPECT_THAT(printed.str(),
              ::testing::HasSubstr("Header Variable: segy_file_header"));

  nlohmann::json updated = header.value().GetAttributes();
  updated["attributes"]["testMarker"] = "cpp-mdio";
  ASSERT_TRUE(header.value().UpdateAttributes(updated).ok());
  auto commit = dataset.CommitMetadata();
  ASSERT_TRUE(commit.status().ok()) << commit.status();

  auto reopened = mdio::Dataset::Open(base_path_, mdio::constants::kOpen);
  ASSERT_TRUE(reopened.status().ok()) << reopened.status();
  auto reopened_header = reopened.value().get_header_variable(kHeaderName);
  ASSERT_TRUE(reopened_header.status().ok()) << reopened_header.status();
  EXPECT_EQ(reopened_header.value().GetAttributes()["attributes"]["testMarker"],
            "cpp-mdio");
}

TEST_P(DatasetMetadataOnlyOpenTest,
       CreationJsonRoundTripPreservesOnDiskHeaderMetadata) {
  auto schema = SimpleSchema();
  auto created = mdio::Dataset::from_json(schema, base_path_, version_,
                                          mdio::constants::kCreateClean);
  ASSERT_TRUE(created.status().ok()) << created.status();

  InjectUnsupportedVariable();

  auto opened = mdio::Dataset::Open(base_path_, mdio::constants::kOpen);
  ASSERT_TRUE(opened.status().ok()) << opened.status();

  auto jsonRes = opened.value().to_json();
  ASSERT_TRUE(jsonRes.status().ok()) << jsonRes.status();
  nlohmann::json creation_json = jsonRes.value();

  ASSERT_EQ(creation_json.at("headerVariables").size(), 1);
  const nlohmann::json& entry = creation_json.at("headerVariables").at(0);
  EXPECT_EQ(entry.at("name"), kHeaderName);
  // length_bytes 4 and "<U1" both serialize to the "U1" creation form.
  EXPECT_EQ(entry.at("dataType"), "U1");
  EXPECT_EQ(entry.at("dimensions"), nlohmann::json::array());
  EXPECT_FALSE(entry.contains("longName"));
  EXPECT_EQ(entry.at("metadata").at("attributes"), HeaderAttrs());

  const std::string copy_path = base_path_ + "_creation_roundtrip";
  std::filesystem::remove_all(copy_path);
  {
    auto copyRes = mdio::Dataset::from_json(creation_json, copy_path, version_,
                                            mdio::constants::kCreateClean);
    ASSERT_TRUE(copyRes.status().ok()) << copyRes.status();
    auto copy = copyRes.value();
    ASSERT_TRUE(copy.header_variables.contains_key(kHeaderName));

    if (version_ == mdio::zarr::ZarrVersion::kV3) {
      std::ifstream in(copy_path + "/" + kHeaderName + "/zarr.json");
      ASSERT_TRUE(in.good());
      nlohmann::json zarr_json;
      in >> zarr_json;
      EXPECT_EQ(zarr_json.at("data_type"),
                nlohmann::json({{"name", "fixed_length_utf32"},
                                {"configuration", {{"length_bytes", 4}}}}));
      EXPECT_EQ(zarr_json.at("attributes"), HeaderAttrs());
      EXPECT_EQ(zarr_json.at("shape"), nlohmann::json::array());
    } else {
      std::ifstream in(copy_path + "/.zmetadata");
      ASSERT_TRUE(in.good());
      nlohmann::json zmetadata;
      in >> zmetadata;
      const nlohmann::json& zarray =
          zmetadata.at("metadata").at(std::string(kHeaderName) + "/.zarray");
      EXPECT_EQ(zarray.at("dtype"), "<U1");
      const nlohmann::json& zattrs =
          zmetadata.at("metadata").at(std::string(kHeaderName) + "/.zattrs");
      EXPECT_EQ(zattrs, HeaderAttrs());
    }

    // The re-created store serializes back to the same creation JSON.
    auto copyJsonRes = copy.to_json();
    ASSERT_TRUE(copyJsonRes.status().ok()) << copyJsonRes.status();
    EXPECT_EQ(copyJsonRes.value(), creation_json);
  }
  // The copy is destroyed here so the kvstore releases its files before the
  // directory cleanup (NFS silly-rename otherwise keeps them busy).
  std::filesystem::remove_all(copy_path);
}

INSTANTIATE_TEST_SUITE_P(
    ZarrVersions, DatasetMetadataOnlyOpenTest,
    ::testing::Values(mdio::zarr::ZarrVersion::kV2,
                      mdio::zarr::ZarrVersion::kV3),
    [](const ::testing::TestParamInfo<mdio::zarr::ZarrVersion>& info) {
      return info.param == mdio::zarr::ZarrVersion::kV3 ? "V3" : "V2";
    });

// ==========================================================================
// Header dtype mapping table (creation <-> on-disk)
// ==========================================================================

TEST(HeaderDataTypeTest, V2CreationDtypeRoundTrips) {
  // Forwarding lambdas keep the production default arguments.
  auto to_creation = [](const std::string& dtype, mdio::zarr::ZarrVersion v,
                        std::optional<uint64_t> length = std::nullopt) {
    return mdio::internal::HeaderDataTypeToCreation(dtype, v, length);
  };
  auto from_creation = [](const std::string& dtype, mdio::zarr::ZarrVersion v) {
    return mdio::internal::HeaderDataTypeFromCreation(dtype, v);
  };
  // Canonical written forms round-trip byte-exactly ("<U<n>" and "|S<n>":
  // U strings are little-endian on write, S strings carry no byte order).
  for (const std::string& typestr : {"<U1", "<U40", "|S8"}) {
    auto creation = to_creation(typestr, mdio::zarr::ZarrVersion::kV2);
    ASSERT_TRUE(creation.ok()) << creation.status();
    EXPECT_TRUE(creation->is_string());
    auto back = from_creation(creation->get<std::string>(),
                              mdio::zarr::ZarrVersion::kV2);
    ASSERT_TRUE(back.ok()) << back.status();
    EXPECT_EQ(back.value(), typestr);
  }
  // Read-direction tolerances: byte-order prefixes are stripped; the
  // canonical write-back form is "<U<n>"/"|S<n>".
  EXPECT_EQ(to_creation(">U40", mdio::zarr::ZarrVersion::kV2).value(),
            nlohmann::json("U40"));
  EXPECT_EQ(to_creation("|U4", mdio::zarr::ZarrVersion::kV2).value(),
            nlohmann::json("U4"));
  EXPECT_EQ(to_creation("=S2", mdio::zarr::ZarrVersion::kV2).value(),
            nlohmann::json("S2"));
  EXPECT_EQ(to_creation("<S16", mdio::zarr::ZarrVersion::kV2).value(),
            nlohmann::json("S16"));
  // Write-direction forms.
  EXPECT_EQ(from_creation("U32", mdio::zarr::ZarrVersion::kV2).value(),
            nlohmann::json("<U32"));
  EXPECT_EQ(from_creation("S8", mdio::zarr::ZarrVersion::kV2).value(),
            nlohmann::json("|S8"));
}

TEST(HeaderDataTypeTest, V3CreationDtypeRoundTrips) {
  auto to_creation = [](const std::string& dtype, mdio::zarr::ZarrVersion v,
                        std::optional<uint64_t> length = std::nullopt) {
    return mdio::internal::HeaderDataTypeToCreation(dtype, v, length);
  };
  auto from_creation = [](const std::string& dtype, mdio::zarr::ZarrVersion v) {
    return mdio::internal::HeaderDataTypeFromCreation(dtype, v);
  };
  // fixed_length_utf32 with length_bytes = 4*n round-trips exactly.
  const nlohmann::json utf32 = {{"name", "fixed_length_utf32"},
                                {"configuration", {{"length_bytes", 4}}}};
  auto creation =
      to_creation("fixed_length_utf32", mdio::zarr::ZarrVersion::kV3, 4);
  ASSERT_TRUE(creation.ok()) << creation.status();
  EXPECT_EQ(creation.value(), nlohmann::json("U1"));
  auto back = from_creation("U1", mdio::zarr::ZarrVersion::kV3);
  ASSERT_TRUE(back.ok()) << back.status();
  EXPECT_EQ(back.value(), utf32);

  // length_bytes 128 -> U32 -> back 128.
  EXPECT_EQ(to_creation("fixed_length_utf32", mdio::zarr::ZarrVersion::kV3, 128)
                .value(),
            nlohmann::json("U32"));
  EXPECT_EQ(from_creation("U32", mdio::zarr::ZarrVersion::kV3).value(),
            nlohmann::json({{"name", "fixed_length_utf32"},
                            {"configuration", {{"length_bytes", 128}}}}));

  // raw_bytes <-> V240.
  EXPECT_EQ(to_creation("raw_bytes", mdio::zarr::ZarrVersion::kV3).value(),
            nlohmann::json("V240"));
  EXPECT_EQ(from_creation("V240", mdio::zarr::ZarrVersion::kV3).value(),
            nlohmann::json({{"name", "raw_bytes"}}));
}

TEST(HeaderDataTypeTest, UnsupportedDtypesErrorLoudly) {
  auto to_creation = [](const std::string& dtype, mdio::zarr::ZarrVersion v,
                        std::optional<uint64_t> length = std::nullopt) {
    return mdio::internal::HeaderDataTypeToCreation(dtype, v, length);
  };
  auto from_creation = [](const std::string& dtype, mdio::zarr::ZarrVersion v) {
    return mdio::internal::HeaderDataTypeFromCreation(dtype, v);
  };

  // V3 names without a v1 creation representation.
  for (const std::string& name :
       {"fixed_length_ascii", "string", "variable_length_utf8",
        "null_terminated_bytes", "variable_length_bytes", "numpy.datetime64",
        "numpy.timedelta64"}) {
    auto result = to_creation(name, mdio::zarr::ZarrVersion::kV3);
    ASSERT_FALSE(result.ok()) << name;
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  }
  // fixed_length_utf32 needs length_bytes = 4*n exactly.
  EXPECT_FALSE(
      to_creation("fixed_length_utf32", mdio::zarr::ZarrVersion::kV3).ok());
  EXPECT_FALSE(
      to_creation("fixed_length_utf32", mdio::zarr::ZarrVersion::kV3, 5).ok());
  EXPECT_FALSE(
      to_creation("fixed_length_utf32", mdio::zarr::ZarrVersion::kV3, 0).ok());
  // V2 dtypes outside the U/S families are unrepresentable.
  for (const std::string& typestr :
       {"|O", "<M8[ns]", "<f4", "V240", "<U", "<U0"}) {
    auto result = to_creation(typestr, mdio::zarr::ZarrVersion::kV2);
    ASSERT_FALSE(result.ok()) << typestr;
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  }
  // Creation dtypes with no mapping for the target version.
  EXPECT_FALSE(from_creation("float32", mdio::zarr::ZarrVersion::kV3).ok());
  EXPECT_FALSE(from_creation("float32", mdio::zarr::ZarrVersion::kV2).ok());
  EXPECT_FALSE(from_creation("U0", mdio::zarr::ZarrVersion::kV3).ok());
  EXPECT_FALSE(from_creation("U01", mdio::zarr::ZarrVersion::kV2).ok());
  // S<n> cannot be created on V3 (no on-disk pin for fixed_length_ascii).
  auto s_on_v3 = from_creation("S8", mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(s_on_v3.ok());
  EXPECT_EQ(s_on_v3.status().code(), absl::StatusCode::kInvalidArgument);
  // V240 cannot be created on V2 (raw_bytes is a V3 feature).
  auto v240_on_v2 = from_creation("V240", mdio::zarr::ZarrVersion::kV2);
  ASSERT_FALSE(v240_on_v2.ok());
  EXPECT_EQ(v240_on_v2.status().code(), absl::StatusCode::kInvalidArgument);
}

// ==========================================================================
// HeaderVariableToCreationJson — serializer
// ==========================================================================

TEST(HeaderVariableCreationJsonTest, SerializesV3ScalarFixture) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 4}
      },
      "attributes": {
        "textHeader": "C01 EXAMPLE",
        "binaryHeader": {"job_id": 1}
      }
    }
  })");
  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();

  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_TRUE(entry.ok()) << entry.status();
  EXPECT_EQ(entry->at("name"), "segy_file_header");
  EXPECT_EQ(entry->at("dataType"), "U1");
  EXPECT_EQ(entry->at("dimensions"), nlohmann::json::array());
  // The stored long_name defaults to the variable name, so longName is
  // omitted (emitting the default would corrupt the identity round trip).
  EXPECT_FALSE(entry->contains("longName"));
  // Store-only keys are never emitted.
  EXPECT_FALSE(entry->contains("kvstore"));
  EXPECT_FALSE(entry->contains("driver"));
  EXPECT_FALSE(entry->contains("_mdio_header_only"));
  EXPECT_FALSE(entry->contains("_mdio_array_metadata"));
  EXPECT_EQ(entry->at("metadata").at("attributes"),
            nlohmann::json({{"textHeader", "C01 EXAMPLE"},
                            {"binaryHeader", {{"job_id", 1}}}}));
}

TEST(HeaderVariableCreationJsonTest, SerializesV2ScalarFixture) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_zarray": {
      "shape": [],
      "dtype": "<U1"
    },
    "_mdio_zattrs": {
      "textHeader": "C01 EXAMPLE"
    }
  })");
  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();

  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_TRUE(entry.ok()) << entry.status();
  EXPECT_EQ(entry->at("name"), "segy_file_header");
  EXPECT_EQ(entry->at("dataType"), "U1");
  EXPECT_EQ(entry->at("metadata").at("attributes"),
            nlohmann::json({{"textHeader", "C01 EXAMPLE"}}));
  EXPECT_FALSE(entry->contains("kvstore"));
  EXPECT_FALSE(entry->contains("_mdio_zarray"));
}

TEST(HeaderVariableCreationJsonTest, SerializesShapedHeaderWithDimensions) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/trace_header"},
    "_mdio_zarray": {
      "shape": [4, 4],
      "dtype": "<U16"
    },
    "_mdio_zattrs": {
      "traceHeader": "C02 EXAMPLE",
      "_ARRAY_DIMENSIONS": ["inline", "crossline"]
    }
  })");
  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();

  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_TRUE(entry.ok()) << entry.status();
  EXPECT_EQ(entry->at("name"), "trace_header");
  EXPECT_EQ(entry->at("dataType"), "U16");
  EXPECT_EQ(entry->at("dimensions"), nlohmann::json({"inline", "crossline"}));
  // _ARRAY_DIMENSIONS is re-injected for stores that carried it, and
  // dimension_names rides along exactly when the reduced metadata has it.
  EXPECT_EQ(entry->at("metadata").at("attributes"),
            nlohmann::json({{"traceHeader", "C02 EXAMPLE"},
                            {"_ARRAY_DIMENSIONS", {"inline", "crossline"}},
                            {"dimension_names", {"inline", "crossline"}}}));
}

TEST(HeaderVariableCreationJsonTest, EmitsLongNameOnlyWhenDifferentFromName) {
  auto named_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 4}
      },
      "attributes": {"long_name": "SEG-Y file header"}
    }
  })");
  auto named = mdio::HeaderVariable<>::FromSpec(named_spec);
  ASSERT_TRUE(named.ok()) << named.status();
  auto named_entry =
      mdio::internal::HeaderVariableToCreationJson(named.value());
  ASSERT_TRUE(named_entry.ok()) << named_entry.status();
  EXPECT_EQ(named_entry->at("longName"), "SEG-Y file header");

  // A stored long_name equal to the variable name is the FromSpec default:
  // it is omitted so the identity round trip is not corrupted.
  auto defaulted_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_zarray": {
      "shape": [],
      "dtype": "<U1"
    },
    "_mdio_zattrs": {
      "long_name": "segy_file_header"
    }
  })");
  auto defaulted = mdio::HeaderVariable<>::FromSpec(defaulted_spec);
  ASSERT_TRUE(defaulted.ok()) << defaulted.status();
  auto defaulted_entry =
      mdio::internal::HeaderVariableToCreationJson(defaulted.value());
  ASSERT_TRUE(defaulted_entry.ok()) << defaulted_entry.status();
  EXPECT_FALSE(defaulted_entry->contains("longName"));
  // metadata.attributes is always present, even when empty.
  EXPECT_EQ(defaulted_entry->at("metadata").at("attributes"),
            nlohmann::json::object());
}

TEST(HeaderVariableCreationJsonTest, UnrepresentableDtypeFailsLoudly) {
  auto spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": "fixed_length_ascii",
      "attributes": {"textHeader": "C01"}
    }
  })");
  auto header = mdio::HeaderVariable<>::FromSpec(spec);
  ASSERT_TRUE(header.ok()) << header.status();

  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_FALSE(entry.ok());
  EXPECT_EQ(entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("segy_file_header"));
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("fixed_length_ascii"));
}

// ==========================================================================
// Creation-JSON malformed input (Construct-level)
// ==========================================================================

namespace {

/**
 * @brief A schema-valid dataset spec with dimension coordinates, ready to
 * carry headerVariables entries for the malformed-input tests.
 */
nlohmann::json CreationSpecWithCoordinates() {
  return nlohmann::json::parse(R"({
    "metadata": {
      "name": "creation_json",
      "apiVersion": "1.0.0",
      "createdOn": "2023-12-12T15:02:06.413469-06:00"
    },
    "variables": [
      {
        "name": "image",
        "dataType": "float32",
        "dimensions": [
          {"name": "x", "size": 4},
          {"name": "y", "size": 4}
        ],
        "metadata": {
          "chunkGrid": {
            "name": "regular",
            "configuration": { "chunkShape": [4, 4] }
          }
        }
      },
      {"name": "x", "dataType": "int32", "dimensions": [{"name": "x", "size": 4}]},
      {"name": "y", "dataType": "int32", "dimensions": [{"name": "y", "size": 4}]}
    ]
  })");
}

}  // namespace

TEST(HeaderVariableCreationJsonTest,
     MissingRequiredFieldsFailSchemaValidation) {
  const std::string path = "zarrs/header_creation_malformed";
  auto spec = CreationSpecWithCoordinates();
  spec["headerVariables"] = nlohmann::json::array(
      {{{"dataType", "U1"}, {"dimensions", nlohmann::json::array()}}});
  auto result = Construct(spec, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(result.status().ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(result.status().message(),
              ::testing::HasSubstr("Validation failed"));

  auto missing_dtype = CreationSpecWithCoordinates();
  missing_dtype["headerVariables"] =
      nlohmann::json::array({{{"name", "segy_file_header"},
                              {"dimensions", nlohmann::json::array()}}});
  auto result2 = Construct(missing_dtype, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(result2.status().ok());

  auto missing_dims = CreationSpecWithCoordinates();
  missing_dims["headerVariables"] = nlohmann::json::array(
      {{{"name", "segy_file_header"}, {"dataType", "U1"}}});
  auto result3 = Construct(missing_dims, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(result3.status().ok());
}

TEST(HeaderVariableCreationJsonTest, UnregisteredDimensionLabelFailsLoudly) {
  const std::string path = "zarrs/header_creation_malformed";
  auto spec = CreationSpecWithCoordinates();
  // "inline" is not registered by the variables (x and y are).
  spec["headerVariables"] =
      nlohmann::json::array({{{"name", "trace_header"},
                              {"dataType", "U16"},
                              {"dimensions", {"inline", "crossline"}}}});
  auto result = Construct(spec, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(result.status().ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(result.status().message(), ::testing::HasSubstr("inline"));
  EXPECT_THAT(result.status().message(),
              ::testing::HasSubstr("not registered"));
}

TEST(HeaderVariableCreationJsonTest, NameCollisionsFailLoudly) {
  const std::string path = "zarrs/header_creation_malformed";
  // Header vs. variable collision.
  auto spec = CreationSpecWithCoordinates();
  spec["headerVariables"] = nlohmann::json::array(
      {{{"name", "image"}, {"dataType", "U16"}, {"dimensions", {"x", "y"}}}});
  auto result = Construct(spec, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(result.status().ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(result.status().message(), ::testing::HasSubstr("image"));
  EXPECT_THAT(result.status().message(), ::testing::HasSubstr("collides"));

  // Header vs. header collision.
  auto spec2 = CreationSpecWithCoordinates();
  spec2["headerVariables"] =
      nlohmann::json::array({{{"name", "segy_file_header"},
                              {"dataType", "U16"},
                              {"dimensions", {"x", "y"}}},
                             {{"name", "segy_file_header"},
                              {"dataType", "U1"},
                              {"dimensions", nlohmann::json::array()}}});
  auto result2 = Construct(spec2, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(result2.status().ok());
  EXPECT_EQ(result2.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(result2.status().message(), ::testing::HasSubstr("collides"));
}

}  // namespace
