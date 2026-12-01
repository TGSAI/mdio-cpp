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

TEST_P(DatasetMetadataOnlyOpenTest, CommitPreservesLongNameAndLayoutKeys) {
  // Python-written stores carry long_name inside the header attributes (V2
  // .zattrs; the V3 zarr.json "attributes" member). PublishMetadata replaces
  // the whole persisted attributes object, so a commit on an edited header
  // used to drop long_name. After the fix the persisted attrs must carry it,
  // and for V3 each modified child zarr.json must have exactly one writer
  // (deterministic final content).
  auto schema = SimpleSchema();
  auto created = mdio::Dataset::from_json(schema, base_path_, version_,
                                          mdio::constants::kCreateClean);
  ASSERT_TRUE(created.status().ok()) << created.status();

  const std::string long_name_value = "SEG-Y file header";
  if (version_ == mdio::zarr::ZarrVersion::kV3) {
    nlohmann::json zarr_json = {
        {"zarr_format", 3},
        {"node_type", "array"},
        {"shape", {4, 4}},
        {"data_type",
         {{"name", "fixed_length_utf32"},
          {"configuration", {{"length_bytes", 64}}}}},
        {"chunk_grid",
         {{"name", "regular"}, {"configuration", {{"chunk_shape", {4, 4}}}}}},
        {"chunk_key_encoding",
         {{"name", "default"}, {"configuration", {{"separator", "/"}}}}},
        {"fill_value", nullptr},
        {"codecs", nlohmann::json::array({{{"name", "bytes"}}})},
        {"dimension_names", {"inline", "crossline"}},
        {"attributes",
         {{"textHeader", "C01 EXAMPLE"}, {"long_name", long_name_value}}}};
    WriteJsonFile(base_path_ + "/" + kHeaderName + "/zarr.json", zarr_json);
  } else {
    nlohmann::json zarray = {{"zarr_format", 2},
                             {"shape", {4, 4}},
                             {"chunks", {4, 4}},
                             {"dtype", "<U16"},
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
    zmetadata.at("metadata")[std::string(kHeaderName) + "/.zattrs"] = {
        {"textHeader", "C01 EXAMPLE"},
        {"long_name", long_name_value},
        {"_ARRAY_DIMENSIONS", {"inline", "crossline"}}};
    WriteJsonFile(zmetadata_path, zmetadata);
  }

  auto opened = mdio::Dataset::Open(base_path_, mdio::constants::kOpen);
  ASSERT_TRUE(opened.status().ok()) << opened.status();
  auto dataset = opened.value();
  auto header = dataset.get_header_variable(kHeaderName);
  ASSERT_TRUE(header.status().ok()) << header.status();
  ASSERT_EQ(header.value().rank(), 2);
  EXPECT_EQ(header.value().get_long_name(), long_name_value);

  nlohmann::json updated = header.value().GetAttributes();
  updated["attributes"]["testMarker"] = "cpp-mdio";
  ASSERT_TRUE(header.value().UpdateAttributes(updated).ok());
  auto commit = dataset.CommitMetadata();
  ASSERT_TRUE(commit.status().ok()) << commit.status();

  if (version_ == mdio::zarr::ZarrVersion::kV3) {
    // Single-writer proof: the persisted attributes are deterministic. Writer
    // A (commit specs) injected dimension_names into the attributes object;
    // the surviving PublishMetadata output must not.
    std::ifstream in(base_path_ + "/" + kHeaderName + "/zarr.json");
    ASSERT_TRUE(in.good());
    nlohmann::json zarr_json;
    in >> zarr_json;
    EXPECT_EQ(zarr_json.at("attributes"),
              nlohmann::json({{"textHeader", "C01 EXAMPLE"},
                              {"testMarker", "cpp-mdio"},
                              {"long_name", long_name_value}}));
    EXPECT_EQ(zarr_json.at("dimension_names"),
              nlohmann::json({"inline", "crossline"}));
  } else {
    std::ifstream in(base_path_ + "/" + kHeaderName + "/.zattrs");
    ASSERT_TRUE(in.good());
    nlohmann::json zattrs;
    in >> zattrs;
    EXPECT_EQ(zattrs,
              nlohmann::json({{"textHeader", "C01 EXAMPLE"},
                              {"testMarker", "cpp-mdio"},
                              {"long_name", long_name_value},
                              {"_ARRAY_DIMENSIONS", {"inline", "crossline"}}}));
    // The consolidated entry carries the long name too.
    std::ifstream zmetadata_in(base_path_ + "/.zmetadata");
    ASSERT_TRUE(zmetadata_in.good());
    nlohmann::json zmetadata;
    zmetadata_in >> zmetadata;
    EXPECT_EQ(zmetadata.at("metadata")
                  .at(std::string(kHeaderName) + "/.zattrs")
                  .at("long_name"),
              long_name_value);
  }

  auto reopened = mdio::Dataset::Open(base_path_, mdio::constants::kOpen);
  ASSERT_TRUE(reopened.status().ok()) << reopened.status();
  auto reopened_header = reopened.value().get_header_variable(kHeaderName);
  ASSERT_TRUE(reopened_header.status().ok()) << reopened_header.status();
  EXPECT_EQ(reopened_header.value().get_long_name(), long_name_value);
  EXPECT_EQ(reopened_header.value().GetAttributes()["attributes"]["testMarker"],
            "cpp-mdio");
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

  // raw_bytes <-> V240. The creation form carries the 240-byte
  // configuration so zarr-python parses the data_type (spec A1).
  EXPECT_EQ(to_creation("raw_bytes", mdio::zarr::ZarrVersion::kV3).value(),
            nlohmann::json("V240"));
  EXPECT_EQ(from_creation("V240", mdio::zarr::ZarrVersion::kV3).value(),
            nlohmann::json({{"name", "raw_bytes"},
                            {"configuration", {{"length_bytes", 240}}}}));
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
  // The first-class longName key stays omitted when the stored long name
  // equals the variable name (identity rule), but the attributes blob
  // faithfully carries it: BuildPublishAttrs re-injects long_name whenever
  // the original on-disk attributes had it, so a publish+commit can no
  // longer strip the key from the store.
  EXPECT_EQ(defaulted_entry->at("metadata").at("attributes"),
            nlohmann::json({{"long_name", "segy_file_header"}}));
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

namespace {

/**
 * @brief A V3 scalar header spec whose fixed_length_utf32 data type carries
 * the given JSON value as "length_bytes" (the on-disk configuration the
 * serializer must treat as external input).
 */
nlohmann::json V3HeaderSpecWithLengthBytes(const nlohmann::json& length_bytes) {
  nlohmann::json spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 4}
      },
      "attributes": {"textHeader": "C01"}
    }
  })");
  spec["_mdio_array_metadata"]["data_type"]["configuration"]["length_bytes"] =
      length_bytes;
  return spec;
}

}  // namespace

TEST(HeaderVariableCreationJsonTest, StringLengthBytesFailsAsResult) {
  // Store metadata is external input: a string length_bytes must surface as
  // a Result error, never an uncaught nlohmann get<uint64_t> throw (spec
  // edge 5: no JSON get<> throw out of a Result API).
  auto header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json("16")));
  ASSERT_TRUE(header.ok()) << header.status();
  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_FALSE(entry.ok());
  EXPECT_EQ(entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("segy_file_header"));
  EXPECT_THAT(entry.status().message(), ::testing::HasSubstr("length_bytes"));
}

TEST(HeaderVariableCreationJsonTest, BooleanLengthBytesFailsAsResult) {
  auto header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(true)));
  ASSERT_TRUE(header.ok()) << header.status();
  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_FALSE(entry.ok());
  EXPECT_EQ(entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("segy_file_header"));
}

TEST(HeaderVariableCreationJsonTest, NullLengthBytesFailsAsResult) {
  auto header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(nullptr)));
  ASSERT_TRUE(header.ok()) << header.status();
  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_FALSE(entry.ok());
  EXPECT_EQ(entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("segy_file_header"));
}

TEST(HeaderVariableCreationJsonTest, FractionalLengthBytesIsNotTruncated) {
  // 8.5 silently truncating to 8 would serialize "U2" and re-create a
  // different dtype width (spec edge 5: no truncation). The strict-integer
  // rule matches the root-catalog reader (8.0 is a float, not an integer).
  auto header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(8.5)));
  ASSERT_TRUE(header.ok()) << header.status();
  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_FALSE(entry.ok());
  EXPECT_EQ(entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("segy_file_header"));

  auto float_header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(8.0)));
  ASSERT_TRUE(float_header.ok()) << float_header.status();
  auto float_entry =
      mdio::internal::HeaderVariableToCreationJson(float_header.value());
  ASSERT_FALSE(float_entry.ok());
  EXPECT_EQ(float_entry.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(HeaderVariableCreationJsonTest, NegativeLengthBytesDoesNotWrapUnsigned) {
  // -8 must not reinterpret as a huge unsigned count (2^64-8).
  auto header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(-8)));
  ASSERT_TRUE(header.ok()) << header.status();
  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_FALSE(entry.ok());
  EXPECT_EQ(entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("segy_file_header"));
}

TEST(HeaderVariableCreationJsonTest, ZeroLengthBytesFailsAsResult) {
  auto header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(0)));
  ASSERT_TRUE(header.ok()) << header.status();
  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_FALSE(entry.ok());
  EXPECT_EQ(entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(entry.status().message(),
              ::testing::HasSubstr("segy_file_header"));
}

TEST(HeaderVariableCreationJsonTest, PositiveIntegerLengthBytesStillMaps) {
  // The guard must not over-reject: valid integer counts keep their
  // mapping (8 -> "U2", and the raw-bytes partner 240 -> "U60" through the
  // same fixed_length_utf32 rule set).
  auto header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(8)));
  ASSERT_TRUE(header.ok()) << header.status();
  auto entry = mdio::internal::HeaderVariableToCreationJson(header.value());
  ASSERT_TRUE(entry.ok()) << entry.status();
  EXPECT_EQ(entry->at("dataType"), "U2");

  auto wide_header = mdio::HeaderVariable<>::FromSpec(
      V3HeaderSpecWithLengthBytes(nlohmann::json(240)));
  ASSERT_TRUE(wide_header.ok()) << wide_header.status();
  auto wide_entry =
      mdio::internal::HeaderVariableToCreationJson(wide_header.value());
  ASSERT_TRUE(wide_entry.ok()) << wide_entry.status();
  EXPECT_EQ(wide_entry->at("dataType"), "U60");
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

TEST(HeaderDataTypeTest, GiantCreationDtypeCountsAreRejectedLoudly) {
  // Both counts pass the creation schema pattern (^[SU][1-9][0-9]*$) and the
  // ValidateHeaderCreationDtype re-check, so the mapping must fail with a
  // Result error -- never an uncaught std::out_of_range and never a silent
  // wraparound to length_bytes 0.
  auto huge_parse = mdio::internal::HeaderDataTypeFromCreation(
      "U99999999999999999999999", mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(huge_parse.ok());
  EXPECT_EQ(huge_parse.status().code(), absl::StatusCode::kInvalidArgument);

  // 2^62 * 4 == 2^64: the multiply previously wrapped to length_bytes 0.
  auto multiply_overflow = mdio::internal::HeaderDataTypeFromCreation(
      "U4611686018427387904", mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(multiply_overflow.ok());
  EXPECT_EQ(multiply_overflow.status().code(),
            absl::StatusCode::kInvalidArgument);

  // The largest representable count still maps exactly.
  auto max_representable = mdio::internal::HeaderDataTypeFromCreation(
      "U4611686018427387903", mdio::zarr::ZarrVersion::kV3);
  ASSERT_TRUE(max_representable.ok()) << max_representable.status();
  EXPECT_EQ(max_representable.value(),
            nlohmann::json({{"name", "fixed_length_utf32"},
                            {"configuration",
                             {{"length_bytes", 18446744073709551612ULL}}}}));
}

TEST(HeaderDataTypeTest, V2GiantCountsKeepTheSupportedTable) {
  // V2 has no multiply: the typestring is carried verbatim (U1..U<n> table
  // preserved); only the V3 length_bytes computation can overflow.
  auto giant = mdio::internal::HeaderDataTypeFromCreation(
      "U99999999999999999999999", mdio::zarr::ZarrVersion::kV2);
  ASSERT_TRUE(giant.ok()) << giant.status();
  EXPECT_EQ(giant.value(), nlohmann::json("<U99999999999999999999999"));
}

TEST(HeaderVariableCreationJsonTest,
     GiantDtypeCountsFailConstructWithoutThrowing) {
  const std::string path = "zarrs/header_creation_overflow";
  auto wrap_spec = CreationSpecWithCoordinates();
  wrap_spec["headerVariables"] =
      nlohmann::json::array({{{"name", "segy_file_header"},
                              {"dataType", "U4611686018427387904"},
                              {"dimensions", nlohmann::json::array()}}});
  auto wrap_result = Construct(wrap_spec, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(wrap_result.status().ok());
  EXPECT_EQ(wrap_result.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(wrap_result.status().message(),
              ::testing::HasSubstr("segy_file_header"));
  EXPECT_THAT(wrap_result.status().message(),
              ::testing::HasSubstr("4611686018427387904"));

  auto parse_spec = CreationSpecWithCoordinates();
  parse_spec["headerVariables"] =
      nlohmann::json::array({{{"name", "segy_file_header"},
                              {"dataType", "U99999999999999999999999"},
                              {"dimensions", nlohmann::json::array()}}});
  auto parse_result = Construct(parse_spec, path, mdio::zarr::ZarrVersion::kV3);
  ASSERT_FALSE(parse_result.status().ok());
  EXPECT_EQ(parse_result.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(HeaderVariableCreationJsonTest, UnlabeledShapedHeaderFailsLoudly) {
  // A shaped header without dimension labels serializes today into an entry
  // the reader rejects (unknown label "") or, worse, a lower-rank entry.
  // to_json must fail loudly instead of emitting it.
  auto v2_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/trace_header"},
    "_mdio_zarray": {"shape": [4, 4], "dtype": "<U16"},
    "_mdio_zattrs": {"traceHeader": "C02 EXAMPLE"}
  })");
  auto v2_header = mdio::HeaderVariable<>::FromSpec(v2_spec);
  ASSERT_TRUE(v2_header.ok()) << v2_header.status();
  ASSERT_EQ(v2_header.value().rank(), 2);
  auto v2_entry =
      mdio::internal::HeaderVariableToCreationJson(v2_header.value());
  ASSERT_FALSE(v2_entry.ok());
  EXPECT_EQ(v2_entry.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(v2_entry.status().message(),
              ::testing::HasSubstr("trace_header"));

  auto v3_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/trace_header"},
    "_mdio_array_metadata": {
      "shape": [4, 8],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 64}
      },
      "attributes": {"traceHeader": "C02 EXAMPLE"}
    }
  })");
  auto v3_header = mdio::HeaderVariable<>::FromSpec(v3_spec);
  ASSERT_TRUE(v3_header.ok()) << v3_header.status();
  ASSERT_EQ(v3_header.value().rank(), 2);
  auto v3_entry =
      mdio::internal::HeaderVariableToCreationJson(v3_header.value());
  ASSERT_FALSE(v3_entry.ok());
  EXPECT_EQ(v3_entry.status().code(), absl::StatusCode::kInvalidArgument);

  // Scalar headers keep serializing with the empty label list.
  auto scalar_spec = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/dataset/segy_file_header"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 4}
      },
      "attributes": {}
    }
  })");
  auto scalar_header = mdio::HeaderVariable<>::FromSpec(scalar_spec);
  ASSERT_TRUE(scalar_header.ok()) << scalar_header.status();
  auto scalar_entry =
      mdio::internal::HeaderVariableToCreationJson(scalar_header.value());
  ASSERT_TRUE(scalar_entry.ok()) << scalar_entry.status();
  EXPECT_EQ(scalar_entry->at("dimensions"), nlohmann::json::array());
}

TEST(HeaderVariableTest, FromSpecRejectsCorruptMetadata) {
  // Every case below used to reach a nlohmann get<>() that throws on type
  // mismatch; each must now come back as an InvalidArgumentError.
  auto expect_invalid = [](const char* label, const nlohmann::json& spec) {
    auto result = mdio::HeaderVariable<>::FromSpec(spec);
    ASSERT_FALSE(result.ok()) << label;
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument)
        << label << ": " << result.status().message();
  };

  // V2 attrs blob with a non-object type.
  expect_invalid("v2_zattrs_string", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_zarray": {"shape": [], "dtype": "<U1"},
    "_mdio_zattrs": "corrupt"
  })"));
  // V2 zarray blob with a non-object type.
  expect_invalid("v2_zarray_string", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_zarray": "corrupt",
    "_mdio_zattrs": {}
  })"));
  // V3 array metadata with a non-object type.
  expect_invalid("v3_array_metadata_string", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_array_metadata": "corrupt"
  })"));
  // V3 attributes member with a non-object type.
  expect_invalid("v3_attributes_string", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_array_metadata": {
      "shape": [], "attributes": "corrupt"
    }
  })"));
  // Non-string kvstore path.
  expect_invalid("kvstore_path_number", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr3",
    "kvstore": {"driver": "file", "path": 42},
    "_mdio_array_metadata": {"shape": []}
  })"));
  // Non-string driver.
  expect_invalid("driver_number", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": 3,
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_array_metadata": {"shape": []}
  })"));
  // Non-integer shape entry.
  expect_invalid("shape_string_entry", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_array_metadata": {"shape": [4, "8"]}
  })"));
  // Non-string dimension label (V3 top-level dimension_names).
  expect_invalid("dimension_names_number_entry", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_array_metadata": {
      "shape": [4], "dimension_names": [7]
    }
  })"));
  // Non-string _ARRAY_DIMENSIONS entry (V2 attrs).
  expect_invalid("array_dimensions_number_entry", nlohmann::json::parse(R"({
    "_mdio_header_only": true, "driver": "zarr",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_zarray": {"shape": [4], "dtype": "<U16"},
    "_mdio_zattrs": {"_ARRAY_DIMENSIONS": [7]}
  })"));
  // Non-boolean header flag: not a header spec, rejected without throwing.
  expect_invalid("header_flag_string", nlohmann::json::parse(R"({
    "_mdio_header_only": "true", "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "/tmp/d/h"},
    "_mdio_array_metadata": {"shape": []}
  })"));
}

TEST(DatasetOpenSpecTest, OpenRejectsDuplicateHeaderNames) {
  // Dataset::Open is public and accepts arbitrary spec vectors; two header
  // specs deriving the same name (kvstore path last component) must fail
  // loudly instead of silently overwriting the first.
  const nlohmann::json metadata = {
      {"name", "duplicate_headers"},
      {"apiVersion", "1.0.0"},
      {"createdOn", "2023-12-12T15:02:06.413469-06:00"}};
  const nlohmann::json first = nlohmann::json::parse(R"({
    "_mdio_header_only": true,
    "driver": "zarr3",
    "kvstore": {"driver": "file", "path": "zarrs/dup/a/hdr"},
    "_mdio_array_metadata": {
      "shape": [],
      "data_type": {
        "name": "fixed_length_utf32",
        "configuration": {"length_bytes": 4}
      },
      "attributes": {"textHeader": "FIRST"}
    }
  })");
  nlohmann::json second = first;
  second["kvstore"]["path"] = "zarrs/dup/b/hdr";
  second["_mdio_array_metadata"]["attributes"] = {{"textHeader", "SECOND"}};

  auto opened =
      mdio::Dataset::Open(metadata, std::vector<nlohmann::json>{first, second},
                          mdio::constants::kOpen)
          .result();
  ASSERT_FALSE(opened.status().ok()) << opened.status();
  EXPECT_EQ(opened.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(opened.status().message(),
              ::testing::HasSubstr("Duplicate header variable name 'hdr'"));

  // A single spec still opens fine (no on-disk store needed for headers).
  auto single =
      mdio::Dataset::Open(metadata, std::vector<nlohmann::json>{first},
                          mdio::constants::kOpen)
          .result();
  ASSERT_TRUE(single.status().ok()) << single.status();
  EXPECT_TRUE(single.value().header_variables.contains_key("hdr"));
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
