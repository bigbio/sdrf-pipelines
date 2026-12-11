# Tests for issue #384: validator gaps against SDRF-Proteomics v2.0.0.
#   - templates declared in comment[sdrf template] are used when no template is given
#   - a warning when the file does not declare its versions
#   - reserved words must be lowercase; key=value cells list NT first, then AC
#   - exact ontology synonyms are accepted with a warning; offline parent checks say they are unverified
#   - templates are read without YAML 1.1 base-60 numbers, and pattern examples match their patterns

import glob
import io
import logging
import os
import re
from typing import Any

import pandas as pd
import pytest
import yaml
from click.testing import CliRunner

from sdrf_pipelines.parse_sdrf import cli
from sdrf_pipelines.sdrf.schemas import SchemaRegistry, resolve_templates
from sdrf_pipelines.sdrf.schemas.registry import TemplateLoader, default_schema_dir
from sdrf_pipelines.sdrf.schemas.validator import validate_cell_conventions
from sdrf_pipelines.sdrf.sdrf import SDRFDataFrame, read_sdrf
from sdrf_pipelines.utils.error_codes import ErrorCode

HUMAN_COLUMNS = [
    "source name",
    "characteristics[organism]",
    "characteristics[organism part]",
    "characteristics[disease]",
    "characteristics[cell type]",
    "characteristics[biological replicate]",
    "assay name",
    "technology type",
    "comment[data file]",
]
HUMAN_ROW = [
    "s1",
    "homo sapiens",
    "liver",
    "normal",
    "hepatocyte",
    "1",
    "run 1",
    "proteomic profiling by mass spectrometry",
    "a.raw",
]


def _sdrf(columns: list[str], row: list[str], extra: dict[str, str] | None = None) -> SDRFDataFrame:
    columns, row = list(columns), list(row)
    for name, value in (extra or {}).items():
        columns.append(name.split("#")[0])
        row.append(value)
    return read_sdrf(io.StringIO("\t".join(columns) + "\n" + "\t".join(row) + "\n"))


def _codes(errors: list[Any]) -> list[ErrorCode]:
    return [e.error_code for e in errors]


@pytest.fixture(scope="module")
def registry() -> SchemaRegistry:
    return SchemaRegistry()


# Declared templates


def test_declared_templates_are_used_without_requested_templates(registry: SchemaRegistry) -> None:
    sdrf = _sdrf(
        HUMAN_COLUMNS,
        HUMAN_ROW,
        {"comment[sdrf template]#1": "NT=ms-proteomics;VV=v2.0.0", "comment[sdrf template]#2": "human v1.1.0"},
    )
    templates, warnings = resolve_templates(sdrf, registry)
    assert templates == ["ms-proteomics", "human"]
    assert warnings == []


def test_requested_templates_win_and_a_mismatch_is_reported(registry: SchemaRegistry) -> None:
    sdrf = _sdrf(HUMAN_COLUMNS, HUMAN_ROW, {"comment[sdrf template]": "NT=human;VV=v1.1.0"})
    templates, warnings = resolve_templates(sdrf, registry, ("ms-proteomics",))
    assert templates == ["ms-proteomics"]
    assert _codes(warnings) == [ErrorCode.TEMPLATE_DECLARATION_MISMATCH]
    assert "human" in warnings[0].message


def test_unknown_declared_template_warns_and_falls_back(registry: SchemaRegistry) -> None:
    sdrf = _sdrf(HUMAN_COLUMNS, HUMAN_ROW, {"comment[sdrf template]": "NT=no-such-template;VV=v1.0.0"})
    templates, warnings = resolve_templates(sdrf, registry)
    assert templates == ["ms-proteomics"]
    assert _codes(warnings) == [ErrorCode.UNKNOWN_DECLARED_TEMPLATE]


def test_no_declaration_uses_ms_proteomics(registry: SchemaRegistry) -> None:
    templates, warnings = resolve_templates(_sdrf(HUMAN_COLUMNS, HUMAN_ROW), registry)
    assert (templates, warnings) == (["ms-proteomics"], [])
    # A DataFrame that was not read from a file has no declarations to use
    templates, _ = resolve_templates(pd.DataFrame({"source name": ["s1"]}), registry)
    assert templates == ["ms-proteomics"]


def test_cli_validates_against_the_declared_template(tmp_path: Any) -> None:
    """Issue #384 repro: a file declaring 'human' without characteristics[age] fails without -t."""
    path = tmp_path / "declared.sdrf.tsv"
    columns = HUMAN_COLUMNS + ["comment[sdrf version]", "comment[sdrf template]"]
    path.write_text("\t".join(columns) + "\n" + "\t".join(HUMAN_ROW + ["v2.0.0", "NT=human;VV=v1.1.0"]) + "\n")
    result = CliRunner().invoke(cli, ["validate-sdrf", "-s", str(path), "--skip-ontology"])
    assert result.exit_code == 1, result.output
    assert "Required column 'characteristics[age]' is missing" in result.output


def test_programmatic_validation_uses_the_declared_template() -> None:
    sdrf = _sdrf(HUMAN_COLUMNS, HUMAN_ROW, {"comment[sdrf template]": "NT=human;VV=v1.1.0"})
    errors = sdrf.validate_sdrf(skip_ontology=True)
    assert any(e.error_code == ErrorCode.MISSING_REQUIRED_COLUMN and e.column == "characteristics[age]" for e in errors)


# Missing declarations


def test_programmatic_validation_keeps_each_location() -> None:
    row = [value + " " if value in ("liver", "hepatocyte") else value for value in HUMAN_ROW]
    sdrf = _sdrf(HUMAN_COLUMNS, row)
    errors = sdrf.validate_sdrf(template="ms-proteomics", skip_ontology=True)
    trailing = [e for e in errors if "railing whitespace" in e.message]
    assert {e.column for e in trailing} == {"characteristics[organism part]", "characteristics[cell type]"}


def _declaration_warnings(sdrf: SDRFDataFrame) -> list[Any]:
    errors = sdrf.validate_sdrf(template="ms-proteomics", skip_ontology=True)
    return [e for e in errors if e.error_code == ErrorCode.MISSING_VERSION_DECLARATION]


def test_missing_declarations_warn() -> None:
    warnings = _declaration_warnings(_sdrf(HUMAN_COLUMNS, HUMAN_ROW))
    assert sorted(w.column for w in warnings) == ["comment[sdrf template]", "comment[sdrf version]"]
    assert all(w.error_type == logging.WARNING for w in warnings)


def test_declared_versions_do_not_warn() -> None:
    sdrf = _sdrf(
        HUMAN_COLUMNS,
        HUMAN_ROW,
        {"comment[sdrf version]": "v2.0.0", "comment[sdrf template]": "NT=ms-proteomics;VV=v2.0.0"},
    )
    assert _declaration_warnings(sdrf) == []


# Cell conventions


def _frame(column: str, values: list[str]) -> pd.DataFrame:
    return pd.DataFrame({column: values})


@pytest.mark.parametrize("value", ["Not Available", "Not applicable", "POOLED", "Anonymized"])
def test_reserved_words_must_be_lowercase(value: str) -> None:
    errors = validate_cell_conventions(_frame("characteristics[age]", [value]))
    assert _codes(errors) == [ErrorCode.RESERVED_WORD_CASE]
    assert errors[0].error_type == logging.ERROR
    assert f"use '{value.lower()}'" in errors[0].message


def test_lowercase_reserved_words_pass() -> None:
    assert validate_cell_conventions(_frame("characteristics[age]", ["not available", "pooled", "30Y"])) == []


@pytest.mark.parametrize(
    "value",
    ["MT=Variable;NT=Oxidation;TA=M;AC=Unimod:35", "AC=UNIMOD:35;NT=Oxidation", "NT=Oxidation;TA=M;AC=UNIMOD:35"],
)
def test_key_value_order_warns(value: str) -> None:
    errors = validate_cell_conventions(_frame("comment[modification parameters]", [value]))
    assert _codes(errors) == [ErrorCode.KEY_VALUE_ORDER]
    assert errors[0].error_type == logging.WARNING


@pytest.mark.parametrize(
    "value", ["NT=Oxidation;AC=UNIMOD:35;TA=M;MT=Variable", "NT=Oxidation;MT=Variable", "NT=human;VV=v1.1.0", "TA=M"]
)
def test_key_value_order_passes(value: str) -> None:
    assert validate_cell_conventions(_frame("comment[modification parameters]", [value])) == []


def test_repeated_columns_are_reported_under_their_header() -> None:
    sdrf = read_sdrf(
        io.StringIO(
            "source name\tcomment[cleavage agent details]\tcomment[cleavage agent details]\n"
            "s1\tNT=Trypsin;AC=MS:1001251\tAC=MS:1001309;NT=Lys-C\n"
        )
    )
    errors = validate_cell_conventions(sdrf)
    assert [(e.column, e.value) for e in errors] == [("comment[cleavage agent details]", "AC=MS:1001309;NT=Lys-C")]


# Ontology synonyms and offline parent checks


def test_exact_synonym_is_accepted_with_a_warning() -> None:
    pytest.importorskip("requests")
    from sdrf_pipelines.ols.ols import OlsClient
    from sdrf_pipelines.sdrf.validators import OntologyValidator

    hits = {
        "dda": [{"label": "Data-dependent acquisition", "obo_id": "PRIDE:0000627", "exact_synonyms": ["DDA"]}],
        "cervix": [{"label": "uterine cervix", "obo_id": "UBERON:0000002", "broad_synonyms": ["cervix"]}],
    }
    client = OlsClient.__new__(OlsClient)
    client.use_cache = False
    client.search = lambda term, **kwargs: hits.get(term.lower(), [])  # type: ignore[method-assign]
    validator = OntologyValidator(params={"ontologies": ["pride", "uberon"], "error_level": "error"}, client=client)

    errors = validator.validate(pd.Series(["DDA"]), column_name="comment[proteomics data acquisition method]")
    assert _codes(errors) == [ErrorCode.ONTOLOGY_SYNONYM_USED]
    assert errors[0].error_type == logging.WARNING
    assert "'Data-dependent acquisition' (PRIDE:0000627)" in errors[0].message

    # A broad synonym is not accepted, but the message names the term it may mean
    errors = validator.validate(pd.Series(["cervix"]), column_name="characteristics[organism part]")
    assert _codes(errors) == [ErrorCode.ONTOLOGY_TERM_NOT_FOUND]
    assert errors[0].error_type == logging.ERROR
    assert "'uterine cervix' (UBERON:0000002)" in errors[0].message


# Template loading


def test_template_loader_keeps_ratios_as_strings() -> None:
    data = yaml.load("values: [50:1, 100:1, 1_000, 30, 2.5, 1e3, 0x1f, true]", Loader=TemplateLoader)  # nosec B506
    assert data["values"] == ["50:1", "100:1", "1_000", 30, 2.5, 1000.0, 31, True]


def test_template_loader_keeps_zero_padded_numbers_as_strings() -> None:
    data = yaml.load("values: [09, 010, 0, -5, 0o17]", Loader=TemplateLoader)  # nosec B506
    assert data["values"] == ["09", "010", 0, -5, 15]


def test_crosslinking_ratio_examples_load_as_strings(registry: SchemaRegistry) -> None:
    raw = registry.raw_schema_data["crosslinking"]
    examples = [
        example
        for column in raw.get("columns", [])
        for validator in column.get("validators", []) or []
        for example in (validator.get("params") or {}).get("examples", []) or []
    ]
    assert "50:1" in examples
    assert all(not isinstance(example, int) or example < 1000 for example in examples)


# Known template defects, to be fixed in bigbio/sdrf-templates (see #384 and bigbio/sdrf-templates#85)
KNOWN_PATTERN_EXAMPLE_MISMATCHES = {("soil", "characteristics[soil texture]", "silty clay loam")}
RESERVED = {"not available", "not applicable", "anonymized", "pooled"}


def test_template_pattern_examples_match_their_patterns() -> None:
    mismatches = set()
    for path in glob.glob(os.path.join(default_schema_dir(), "*", "*", "*.yaml")):
        with open(path, encoding="utf-8") as handle:
            template = yaml.load(handle, Loader=TemplateLoader)  # nosec B506
        if not isinstance(template, dict):
            continue
        for column in template.get("columns", []) or []:
            for validator in column.get("validators", []) or []:
                params = validator.get("params") or {}
                if validator.get("validator_name") != "pattern" or not params.get("examples"):
                    continue
                flags = 0 if params.get("case_sensitive") else re.IGNORECASE
                for example in params["examples"]:
                    if str(example).lower() in RESERVED:
                        continue
                    if not re.match(params["pattern"], str(example), flags):
                        mismatches.add(
                            (os.path.basename(os.path.dirname(os.path.dirname(path))), column["name"], str(example))
                        )
    assert mismatches <= KNOWN_PATTERN_EXAMPLE_MISMATCHES, mismatches - KNOWN_PATTERN_EXAMPLE_MISMATCHES
