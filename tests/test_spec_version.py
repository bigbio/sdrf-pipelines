"""Warnings for SDRF files that declare a specification or backbone template version older than v2.0.0."""

import io
import logging

import pandas as pd
import pytest

from sdrf_pipelines.sdrf.schemas import SchemaRegistry, SchemaValidator
from sdrf_pipelines.sdrf.sdrf import read_sdrf
from sdrf_pipelines.utils.error_codes import ErrorCode

VERSION_CODES = (ErrorCode.SPEC_VERSION_OUTDATED, ErrorCode.TEMPLATE_VERSION_OUTDATED)


def _validate(columns: dict[str, str]):
    """Validate a one-row SDRF built from ``columns`` against ms-proteomics."""
    header = ["source name", "assay name", *columns.keys()]
    row = ["sample 1", "run 1", *columns.values()]
    sdrf = read_sdrf(io.StringIO("\t".join(header) + "\n" + "\t".join(row) + "\n"))
    return SchemaValidator(SchemaRegistry()).validate(sdrf, "ms-proteomics", skip_ontology=True)


def _codes(errors, code):
    return [e for e in errors if e.error_code == code]


@pytest.mark.parametrize("version", ["v1.1.0", "v1.2.0"])
def test_spec_prerelease_versions_warn(version):
    found = _codes(_validate({"comment[sdrf version]": version}), ErrorCode.SPEC_VERSION_OUTDATED)
    assert len(found) == 1
    assert found[0].error_type == logging.WARNING
    assert "pre-release of v2.0.0" in found[0].message


def test_spec_v100_warns_legacy():
    found = _codes(_validate({"comment[sdrf version]": "v1.0.0"}), ErrorCode.SPEC_VERSION_OUTDATED)
    assert len(found) == 1
    assert found[0].error_type == logging.WARNING
    assert "legacy 1.0" in found[0].message


@pytest.mark.parametrize("version", ["v2.0.0", "v2.0.0-dev"])
def test_spec_v2_no_warning(version):
    assert not _codes(_validate({"comment[sdrf version]": version}), ErrorCode.SPEC_VERSION_OUTDATED)


def test_no_version_column_no_warning():
    errors = _validate({"comment[label]": "label free sample"})
    assert not [e for e in errors if e.error_code in VERSION_CODES]


def test_empty_version_value_no_warning():
    assert not _codes(_validate({"comment[sdrf version]": ""}), ErrorCode.SPEC_VERSION_OUTDATED)


@pytest.mark.parametrize(
    "declaration",
    [
        "NT=ms-proteomics;VV=v1.2.0",
        "ms-proteomics v1.1.0",
        "NT=base;version=v1.1.0",
        "NT=sample-metadata;VV=v1.0.0",
    ],
)
def test_template_declared_outdated_formats(declaration):
    found = _codes(_validate({"comment[sdrf template]": declaration}), ErrorCode.TEMPLATE_VERSION_OUTDATED)
    assert len(found) == 1
    assert found[0].error_type == logging.WARNING


def test_template_declared_current_no_warning():
    errors = _validate({"comment[sdrf template]": "NT=ms-proteomics;VV=v2.0.0"})
    assert not _codes(errors, ErrorCode.TEMPLATE_VERSION_OUTDATED)


def test_template_declared_child_not_flagged():
    errors = _validate({"comment[sdrf template]": "NT=human;VV=v1.1.0"})
    assert not _codes(errors, ErrorCode.TEMPLATE_VERSION_OUTDATED)


def test_template_unparseable_ignored():
    errors = _validate({"comment[sdrf template]": "ms-proteomics"})
    assert not _codes(errors, ErrorCode.TEMPLATE_VERSION_OUTDATED)


def test_plain_dataframe_skips_version_checks():
    df = pd.DataFrame({"source name": ["s1"], "assay name": ["r1"], "comment[sdrf version]": ["v1.1.0"]})
    errors = SchemaValidator(SchemaRegistry()).validate(df, "ms-proteomics", skip_ontology=True)
    assert not [e for e in errors if e.error_code in VERSION_CODES]


def test_template_declared_in_legacy_header_outdated():
    text = "#template=ms-proteomics;version=v1.1.0\nsource name\tassay name\nsample 1\trun 1\n"
    sdrf = read_sdrf(io.StringIO(text))
    errors = SchemaValidator(SchemaRegistry()).validate(sdrf, "ms-proteomics", skip_ontology=True)
    found = _codes(errors, ErrorCode.TEMPLATE_VERSION_OUTDATED)
    assert len(found) == 1
    assert found[0].value == "v1.1.0"
