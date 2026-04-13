# Description

Tool for converting an XML Schema Document (XSD) conforming to the UCI Style and Design Specification (OAC-SPC-001) into a [JSON schema](http://json-schema.org/draft-07/schema) which validates JSON with respect to the OMS JSON format described in the LA-CAL Specification (OMSC-SPC-013).

# Requirements

- Java Runtime Environment (JRE) or Java Development Kit (JDK) version 1.8 or later

# Usage

This tool takes two command line arguments. The `schema file` provided must conform to the UCI Style and Design Specification. If the `output file` is omitted, the schema is created in the current directory with the default file name, which is the `schema file` name with the file extension replaced with `json`.

## Linux

	./bin/xsd2jsons <schema file> [output file]

## Windows

	.\bin\xsd2jsons.bat <schema file> [output file]

## Example

	.\bin\xsd2jsons.bat schema.xsd

	./bin/xsd2jsons schema.xsd /path/to/output/file.json
