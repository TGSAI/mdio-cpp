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

#ifndef MDIO_DATASET_SCHEMA_H_
#define MDIO_DATASET_SCHEMA_H_

#include <string>

/*
Note before progressing beyond here:
This string is a direct copy of the MDIO Dataset model schema as emitted by
mdio-python v1.2.3 (Dataset.model_json_schema()).
https://mdio-python.readthedocs.io/en/stable/data_models/version_1.html

It should NOT be modified unless the MDIO Dataset model schema is updated.

DELIBERATE C++ EXTENSION (creation-JSON header variables): the root
"headerVariables" property, the root "dimensions" catalog property, and the
"$defs/HeaderVariable" / "$defs/HeaderVariableMetadata" definitions below go
beyond mdio-python v1.2.3's model, whose Dataset Pydantic class has no such
fields (its extra="forbid" rejects creation JSONs carrying the keys). The
extension tracks the upstream issue for Python-side acceptance; the next
schema regeneration from Python MUST re-derive these additions, otherwise
they are silently dropped. kSchemaVersion is not bumped (Python is still
1.2.3).

NOTE: The kDatasetSchema raw string literal below is wrapped in
"clang-format off/on" guards. Running "clang-format -i" will otherwise reflow
the JSON inside the raw string literal and corrupt it. Do not remove the guards.

NOTE: The raw string uses the R"JSON( ... )JSON" delimiter (not a bare R"( )").
A schema description contains the substring )" (e.g. "...(integer 0-9)"), which
would prematurely terminate a bare R"( )" literal. Keep the JSON delimiter.
*/

/*NOLINT*/ static const std::string kSchemaVersion = "1.2.3";

// TODO(BrianMichell): Cleanup NOLINT
// clang-format off
/*NOLINT*/ static const std::string kDatasetSchema = R"JSON(
{
   "title": "Dataset",
   "description": "Represents an MDIO v1 dataset.\n\nA dataset consists of variables and metadata.",
   "type": "object",
   "properties": {
      "variables": {
         "description": "Variables in MDIO dataset",
         "items": {
            "$ref": "#/$defs/Variable"
         },
         "title": "Variables",
         "type": "array"
      },
      "metadata": {
         "$ref": "#/$defs/DatasetMetadata",
         "description": "Dataset metadata."
      },
      "headerVariables": {
         "description": "Metadata-only header variables of the MDIO dataset.",
         "items": {
            "$ref": "#/$defs/HeaderVariable"
         },
         "title": "HeaderVariables",
         "type": "array"
      },
      "dimensions": {
         "description": "Standalone dimension declarations needed by header variables (labels that no ordinary variable embeds in object form).",
         "items": {
            "$ref": "#/$defs/NamedDimension"
         },
         "title": "Dimensions",
         "type": "array"
      }
   },
   "$defs": {
      "AngleUnitEnum": {
         "description": "Enum class representing units of angle.",
         "enum": [
            "deg",
            "rad"
         ],
         "title": "AngleUnitEnum",
         "type": "string"
      },
      "AngleUnitModel": {
         "additionalProperties": false,
         "description": "Model representing units of angle.",
         "properties": {
            "angle": {
               "$ref": "#/$defs/AngleUnitEnum",
               "description": "Unit of angle."
            }
         },
         "required": [
            "angle"
         ],
         "title": "AngleUnitModel",
         "type": "object"
      },
      "Blosc": {
         "additionalProperties": false,
         "description": "Data Model for Blosc options.",
         "properties": {
            "name": {
               "default": "blosc",
               "description": "Name of the compressor.",
               "title": "Name",
               "type": "string"
            },
            "cname": {
               "$ref": "#/$defs/BloscCname",
               "default": "zstd",
               "description": "Compression algorithm name."
            },
            "clevel": {
               "default": 5,
               "description": "Compression level (integer 0–9)",
               "maximum": 9,
               "minimum": 0,
               "title": "Clevel",
               "type": "integer"
            },
            "shuffle": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/BloscShuffle"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Shuffling mode before compression."
            },
            "typesize": {
               "anyOf": [
                  {
                     "type": "integer"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "The size in bytes that the shuffle is performed over.",
               "title": "Typesize"
            },
            "blocksize": {
               "default": 0,
               "description": "The size (in bytes) of blocks to divide data before compression.",
               "title": "Blocksize",
               "type": "integer"
            }
         },
         "title": "Blosc",
         "type": "object"
      },
      "BloscCname": {
         "description": "Supported Blosc compression algorithms.",
         "enum": [
            "lz4",
            "lz4hc",
            "blosclz",
            "snappy",
            "zlib",
            "zstd"
         ],
         "title": "BloscCname",
         "type": "string"
      },
      "BloscShuffle": {
         "description": "Supported Blosc shuffle modes.",
         "enum": [
            "noshuffle",
            "shuffle",
            "bitshuffle"
         ],
         "title": "BloscShuffle",
         "type": "string"
      },
      "CenteredBinHistogram": {
         "additionalProperties": false,
         "description": "Class representing a center bin histogram.",
         "properties": {
            "counts": {
               "description": "Count of each each bin.",
               "items": {
                  "type": "integer"
               },
               "title": "Counts",
               "type": "array"
            },
            "binCenters": {
               "description": "List of bin centers.",
               "items": {
                  "anyOf": [
                     {
                        "type": "number"
                     },
                     {
                        "type": "integer"
                     }
                  ]
               },
               "title": "Bincenters",
               "type": "array"
            }
         },
         "required": [
            "counts",
            "binCenters"
         ],
         "title": "CenteredBinHistogram",
         "type": "object"
      },
      "Coordinate": {
         "additionalProperties": false,
         "description": "A simple MDIO Coordinate array with metadata.\n\nFor large or complex Coordinates, define a Variable instead.",
         "properties": {
            "dataType": {
               "$ref": "#/$defs/ScalarType",
               "description": "Data type of Coordinate."
            },
            "dimensions": {
               "anyOf": [
                  {
                     "items": {
                        "$ref": "#/$defs/NamedDimension"
                     },
                     "type": "array"
                  },
                  {
                     "items": {
                        "type": "string"
                     },
                     "type": "array"
                  }
               ],
               "description": "List of Dimension collection or reference to dimension names.",
               "title": "Dimensions"
            },
            "compressor": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/Blosc"
                  },
                  {
                     "$ref": "#/$defs/ZFP"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Compression settings.",
               "title": "Compressor"
            },
            "name": {
               "description": "Name of the array.",
               "title": "Name",
               "type": "string"
            },
            "longName": {
               "anyOf": [
                  {
                     "type": "string"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Fully descriptive name.",
               "title": "Longname"
            },
            "metadata": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/CoordinateMetadata"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Coordinate Metadata."
            }
         },
         "required": [
            "dataType",
            "dimensions",
            "name"
         ],
         "title": "Coordinate",
         "type": "object"
      },
      "CoordinateMetadata": {
         "additionalProperties": false,
         "description": "Reduced Metadata, perfect for simple Coordinates.",
         "properties": {
            "unitsV1": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/LengthUnitModel"
                  },
                  {
                     "$ref": "#/$defs/TimeUnitModel"
                  },
                  {
                     "$ref": "#/$defs/AngleUnitModel"
                  },
                  {
                     "$ref": "#/$defs/DensityUnitModel"
                  },
                  {
                     "$ref": "#/$defs/SpeedUnitModel"
                  },
                  {
                     "$ref": "#/$defs/FrequencyUnitModel"
                  },
                  {
                     "$ref": "#/$defs/VoltageUnitModel"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "title": "Unitsv1"
            },
            "attributes": {
               "anyOf": [
                  {
                     "additionalProperties": true,
                     "type": "object"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "title": "Attributes"
            }
         },
         "title": "CoordinateMetadata",
         "type": "object"
      },
      "DatasetMetadata": {
         "additionalProperties": false,
         "description": "Contains information about a dataset.",
         "properties": {
            "name": {
               "description": "Name or identifier for the dataset.",
               "title": "Name",
               "type": "string"
            },
            "apiVersion": {
               "description": "The version of the MDIO API that the dataset complies with.",
               "title": "Apiversion",
               "type": "string"
            },
            "createdOn": {
               "description": "The timestamp indicating when the dataset was first created, including timezone information. Expressed in ISO 8601 format.",
               "format": "date-time",
               "title": "Createdon",
               "type": "string"
            },
            "attributes": {
               "anyOf": [
                  {
                     "additionalProperties": true,
                     "type": "object"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "User defined attributes as key/value pairs.",
               "title": "Attributes"
            },
            "crs": {
               "anyOf": [
                  {
                     "type": "string"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Optional coordinate reference system identifier, e.g. 'EPSG:32610'.",
               "title": "Crs"
            }
         },
         "required": [
            "name",
            "apiVersion",
            "createdOn"
         ],
         "title": "DatasetMetadata",
         "type": "object"
      },
      "DensityUnitEnum": {
         "description": "Enum class representing units of density.",
         "enum": [
            "g/cm**3",
            "kg/m**3",
            "lb/gal"
         ],
         "title": "DensityUnitEnum",
         "type": "string"
      },
      "DensityUnitModel": {
         "additionalProperties": false,
         "description": "Model representing units of density.",
         "properties": {
            "density": {
               "$ref": "#/$defs/DensityUnitEnum",
               "description": "Unit of density."
            }
         },
         "required": [
            "density"
         ],
         "title": "DensityUnitModel",
         "type": "object"
      },
      "EdgeDefinedHistogram": {
         "additionalProperties": false,
         "description": "A class representing an edge-defined histogram.",
         "properties": {
            "counts": {
               "description": "Count of each each bin.",
               "items": {
                  "type": "integer"
               },
               "title": "Counts",
               "type": "array"
            },
            "binEdges": {
               "description": "The left edges of the histogram bins.",
               "items": {
                  "anyOf": [
                     {
                        "type": "number"
                     },
                     {
                        "type": "integer"
                     }
                  ]
               },
               "title": "Binedges",
               "type": "array"
            },
            "binWidths": {
               "description": "The widths of the histogram bins.",
               "items": {
                  "anyOf": [
                     {
                        "type": "number"
                     },
                     {
                        "type": "integer"
                     }
                  ]
               },
               "title": "Binwidths",
               "type": "array"
            }
         },
         "required": [
            "counts",
            "binEdges",
            "binWidths"
         ],
         "title": "EdgeDefinedHistogram",
         "type": "object"
      },
      "FrequencyUnitEnum": {
         "description": "Enum class representing units of frequency.",
         "enum": [
            "Hz"
         ],
         "title": "FrequencyUnitEnum",
         "type": "string"
      },
      "FrequencyUnitModel": {
         "additionalProperties": false,
         "description": "Model representing units of frequency.",
         "properties": {
            "frequency": {
               "$ref": "#/$defs/FrequencyUnitEnum",
               "description": "Unit of frequency."
            }
         },
         "required": [
            "frequency"
         ],
         "title": "FrequencyUnitModel",
         "type": "object"
      },
      "HeaderVariable": {
         "additionalProperties": false,
         "description": "A metadata-only variable whose content lives in attributes.",
         "properties": {
            "dataType": {
               "anyOf": [
                  {
                     "enum": [
                        "V240"
                     ],
                     "title": "V240",
                     "type": "string"
                  },
                  {
                     "pattern": "^[SU][1-9][0-9]*$",
                     "type": "string"
                  }
               ],
               "description": "Type of the header (string/bytes families).",
               "title": "Datatype"
            },
            "dimensions": {
               "description": "Dimension labels; empty for a scalar header.",
               "items": {
                  "type": "string"
               },
               "title": "Dimensions",
               "type": "array"
            },
            "longName": {
               "anyOf": [
                  {
                     "type": "string"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Fully descriptive name.",
               "title": "Longname"
            },
            "metadata": {
               "$ref": "#/$defs/HeaderVariableMetadata",
               "description": "Header variable metadata.",
               "default": null
            },
            "name": {
               "description": "Name of the header variable.",
               "title": "Name",
               "type": "string"
            }
         },
         "required": [
            "dataType",
            "dimensions",
            "name"
         ],
         "title": "HeaderVariable",
         "type": "object"
      },
      "HeaderVariableMetadata": {
         "additionalProperties": false,
         "description": "Metadata for header variables.",
         "properties": {
            "attributes": {
               "additionalProperties": true,
               "description": "User attributes.",
               "title": "Attributes",
               "type": "object"
            }
         },
         "title": "HeaderVariableMetadata",
         "type": "object"
      },
      "Histogram": {
         "anyOf": [
            {
               "$ref": "#/$defs/CenteredBinHistogram"
            },
            {
               "$ref": "#/$defs/EdgeDefinedHistogram"
            }
         ]
      },
      "LengthUnitEnum": {
         "description": "Enum class representing metric units of length.",
         "enum": [
            "mm",
            "cm",
            "m",
            "km",
            "in",
            "ft",
            "yd",
            "mi"
         ],
         "title": "LengthUnitEnum",
         "type": "string"
      },
      "LengthUnitModel": {
         "additionalProperties": false,
         "description": "Model representing units of length.",
         "properties": {
            "length": {
               "$ref": "#/$defs/LengthUnitEnum",
               "description": "Unit of length."
            }
         },
         "required": [
            "length"
         ],
         "title": "LengthUnitModel",
         "type": "object"
      },
      "NamedDimension": {
         "additionalProperties": false,
         "description": "Represents a single dimension with a name and size.",
         "properties": {
            "name": {
               "description": "Unique identifier for the dimension.",
               "title": "Name",
               "type": "string"
            },
            "size": {
               "description": "Total size of the dimension.",
               "exclusiveMinimum": 0,
               "title": "Size",
               "type": "integer"
            }
         },
         "required": [
            "name",
            "size"
         ],
         "title": "NamedDimension",
         "type": "object"
      },
      "RectilinearChunkGrid": {
         "additionalProperties": false,
         "description": "Represents a rectangular and irregularly spaced chunk grid.",
         "properties": {
            "name": {
               "default": "rectilinear",
               "description": "The name of the chunk grid.",
               "title": "Name",
               "type": "string"
            },
            "configuration": {
               "$ref": "#/$defs/RectilinearChunkShape",
               "description": "Configuration of the irregular chunk grid."
            }
         },
         "required": [
            "configuration"
         ],
         "title": "RectilinearChunkGrid",
         "type": "object"
      },
      "RectilinearChunkShape": {
         "additionalProperties": false,
         "description": "Represents irregular chunk sizes along each dimension.",
         "properties": {
            "chunkShape": {
               "description": "Lengths of the chunk along each dimension of the array.",
               "items": {
                  "items": {
                     "type": "integer"
                  },
                  "type": "array"
               },
               "title": "Chunkshape",
               "type": "array"
            }
         },
         "required": [
            "chunkShape"
         ],
         "title": "RectilinearChunkShape",
         "type": "object"
      },
      "RegularChunkGrid": {
         "additionalProperties": false,
         "description": "Represents a rectangular and regularly spaced chunk grid.",
         "properties": {
            "name": {
               "default": "regular",
               "description": "The name of the chunk grid.",
               "title": "Name",
               "type": "string"
            },
            "configuration": {
               "$ref": "#/$defs/RegularChunkShape",
               "description": "Configuration of the regular chunk grid."
            }
         },
         "required": [
            "configuration"
         ],
         "title": "RegularChunkGrid",
         "type": "object"
      },
      "RegularChunkShape": {
         "additionalProperties": false,
         "description": "Represents regular chunk sizes along each dimension.",
         "properties": {
            "chunkShape": {
               "description": "Lengths of the chunk along each dimension of the array.",
               "items": {
                  "type": "integer"
               },
               "title": "Chunkshape",
               "type": "array"
            }
         },
         "required": [
            "chunkShape"
         ],
         "title": "RegularChunkShape",
         "type": "object"
      },
      "ScalarType": {
         "description": "Scalar array data type.",
         "enum": [
            "bool",
            "int8",
            "int16",
            "int32",
            "int64",
            "uint8",
            "uint16",
            "uint32",
            "uint64",
            "float16",
            "float32",
            "float64",
            "float128",
            "complex64",
            "complex128",
            "complex256",
            "V240"
         ],
         "title": "ScalarType",
         "type": "string"
      },
      "SpeedUnitEnum": {
         "description": "Enum class representing units of speed.",
         "enum": [
            "m/s",
            "ft/s"
         ],
         "title": "SpeedUnitEnum",
         "type": "string"
      },
      "SpeedUnitModel": {
         "additionalProperties": false,
         "description": "Model representing units of speed.",
         "properties": {
            "speed": {
               "$ref": "#/$defs/SpeedUnitEnum",
               "description": "Unit of speed."
            }
         },
         "required": [
            "speed"
         ],
         "title": "SpeedUnitModel",
         "type": "object"
      },
      "StructuredField": {
         "additionalProperties": false,
         "description": "Structured array field with name, format.",
         "properties": {
            "format": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/ScalarType"
                  },
                  {
                     "pattern": "^[SU][1-9][0-9]*$",
                     "type": "string"
                  }
               ],
               "title": "Format"
            },
            "name": {
               "title": "Name",
               "type": "string"
            }
         },
         "required": [
            "format",
            "name"
         ],
         "title": "StructuredField",
         "type": "object"
      },
      "StructuredType": {
         "additionalProperties": false,
         "description": "Structured array type with packed fields.",
         "properties": {
            "fields": {
               "items": {
                  "$ref": "#/$defs/StructuredField"
               },
               "title": "Fields",
               "type": "array"
            }
         },
         "required": [
            "fields"
         ],
         "title": "StructuredType",
         "type": "object"
      },
      "SummaryStatistics": {
         "additionalProperties": false,
         "description": "Data model for some statistics in MDIO v1 arrays.",
         "properties": {
            "count": {
               "description": "The number of data points.",
               "title": "Count",
               "type": "integer"
            },
            "sum": {
               "description": "The total of all data values.",
               "title": "Sum",
               "type": "number"
            },
            "sumSquares": {
               "description": "The total of all data values squared.",
               "title": "Sumsquares",
               "type": "number"
            },
            "min": {
               "description": "The smallest value in the variable.",
               "title": "Min",
               "type": "number"
            },
            "max": {
               "description": "The largest value in the variable.",
               "title": "Max",
               "type": "number"
            },
            "histogram": {
               "$ref": "#/$defs/Histogram",
               "description": "Binned frequency distribution."
            }
         },
         "required": [
            "count",
            "sum",
            "sumSquares",
            "min",
            "max",
            "histogram"
         ],
         "title": "SummaryStatistics",
         "type": "object"
      },
      "TimeUnitEnum": {
         "description": "Enum class representing units of time.",
         "enum": [
            "ns",
            "μs",
            "ms",
            "s",
            "min",
            "h",
            "d"
         ],
         "title": "TimeUnitEnum",
         "type": "string"
      },
      "TimeUnitModel": {
         "additionalProperties": false,
         "description": "Model representing units of time.",
         "properties": {
            "time": {
               "$ref": "#/$defs/TimeUnitEnum",
               "description": "Unit of time."
            }
         },
         "required": [
            "time"
         ],
         "title": "TimeUnitModel",
         "type": "object"
      },
      "Variable": {
         "additionalProperties": false,
         "description": "An MDIO Variable that has coordinates and metadata.",
         "properties": {
            "dataType": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/ScalarType"
                  },
                  {
                     "pattern": "^[SU][1-9][0-9]*$",
                     "type": "string"
                  },
                  {
                     "$ref": "#/$defs/StructuredType"
                  }
               ],
               "description": "Type of the array.",
               "title": "Datatype"
            },
            "dimensions": {
               "anyOf": [
                  {
                     "items": {
                        "$ref": "#/$defs/NamedDimension"
                     },
                     "type": "array"
                  },
                  {
                     "items": {
                        "type": "string"
                     },
                     "type": "array"
                  }
               ],
               "description": "List of Dimension collection or reference to dimension names.",
               "title": "Dimensions"
            },
            "compressor": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/Blosc"
                  },
                  {
                     "$ref": "#/$defs/ZFP"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Compression settings.",
               "title": "Compressor"
            },
            "name": {
               "description": "Name of the array.",
               "title": "Name",
               "type": "string"
            },
            "longName": {
               "anyOf": [
                  {
                     "type": "string"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Fully descriptive name.",
               "title": "Longname"
            },
            "coordinates": {
               "anyOf": [
                  {
                     "items": {
                        "$ref": "#/$defs/Coordinate"
                     },
                     "type": "array"
                  },
                  {
                     "items": {
                        "type": "string"
                     },
                     "type": "array"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Coordinates of the MDIO Variable dimensions.",
               "title": "Coordinates"
            },
            "metadata": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/VariableMetadata"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Variable Metadata."
            }
         },
         "required": [
            "dataType",
            "dimensions",
            "name"
         ],
         "title": "Variable",
         "type": "object"
      },
      "VariableMetadata": {
         "additionalProperties": false,
         "description": "Complete Metadata for Variables and complex or large Coordinates.",
         "properties": {
            "unitsV1": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/LengthUnitModel"
                  },
                  {
                     "$ref": "#/$defs/TimeUnitModel"
                  },
                  {
                     "$ref": "#/$defs/AngleUnitModel"
                  },
                  {
                     "$ref": "#/$defs/DensityUnitModel"
                  },
                  {
                     "$ref": "#/$defs/SpeedUnitModel"
                  },
                  {
                     "$ref": "#/$defs/FrequencyUnitModel"
                  },
                  {
                     "$ref": "#/$defs/VoltageUnitModel"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "title": "Unitsv1"
            },
            "attributes": {
               "anyOf": [
                  {
                     "additionalProperties": true,
                     "type": "object"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "title": "Attributes"
            },
            "chunkGrid": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/RegularChunkGrid"
                  },
                  {
                     "$ref": "#/$defs/RectilinearChunkGrid"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Chunk grid specification for the array.",
               "title": "Chunkgrid"
            },
            "statsV1": {
               "anyOf": [
                  {
                     "$ref": "#/$defs/SummaryStatistics"
                  },
                  {
                     "items": {
                        "$ref": "#/$defs/SummaryStatistics"
                     },
                     "type": "array"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Minimal summary statistics.",
               "title": "Statsv1"
            }
         },
         "title": "VariableMetadata",
         "type": "object"
      },
      "VoltageUnitEnum": {
         "description": "Enum class representing units of voltage.",
         "enum": [
            "μV",
            "mV",
            "V"
         ],
         "title": "VoltageUnitEnum",
         "type": "string"
      },
      "VoltageUnitModel": {
         "additionalProperties": false,
         "description": "Model representing units of voltage.",
         "properties": {
            "voltage": {
               "$ref": "#/$defs/VoltageUnitEnum",
               "description": "Unit of voltage."
            }
         },
         "required": [
            "voltage"
         ],
         "title": "VoltageUnitModel",
         "type": "object"
      },
      "ZFP": {
         "additionalProperties": false,
         "description": "Data Model for ZFP options.",
         "properties": {
            "name": {
               "default": "zfp",
               "description": "Name of the compressor.",
               "title": "Name",
               "type": "string"
            },
            "mode": {
               "$ref": "#/$defs/ZFPMode"
            },
            "tolerance": {
               "anyOf": [
                  {
                     "type": "number"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Fixed accuracy in terms of absolute error tolerance.",
               "title": "Tolerance"
            },
            "rate": {
               "anyOf": [
                  {
                     "type": "number"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Fixed rate in terms of number of compressed bits per value.",
               "title": "Rate"
            },
            "precision": {
               "anyOf": [
                  {
                     "type": "integer"
                  },
                  {
                     "type": "null"
                  }
               ],
               "default": null,
               "description": "Fixed precision in terms of number of uncompressed bits per value.",
               "title": "Precision"
            }
         },
         "required": [
            "mode"
         ],
         "title": "ZFP",
         "type": "object"
      },
      "ZFPMode": {
         "description": "Enum for ZFP algorithm modes.",
         "enum": [
            "fixed_rate",
            "fixed_precision",
            "fixed_accuracy",
            "reversible"
         ],
         "title": "ZFPMode",
         "type": "string"
      }
   },
   "$schema": "https://json-schema.org/draft/2020-12/schema",
   "additionalProperties": false,
   "required": [
      "variables",
      "metadata"
   ]
}
)JSON";
// clang-format on

#endif  // MDIO_DATASET_SCHEMA_H_
