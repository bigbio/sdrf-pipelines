# Templates used together: exclusions (#333), overridden duplicate checks (#354), and empty cells in
# columns that are not required (#239).

import io
import logging

import pytest
from click.testing import CliRunner

from sdrf_pipelines.parse_sdrf import cli
from sdrf_pipelines.sdrf.schemas import SchemaRegistry, SchemaValidator
from sdrf_pipelines.sdrf.sdrf import read_sdrf
from sdrf_pipelines.utils.error_codes import ErrorCode


@pytest.fixture(scope="module")
def registry() -> SchemaRegistry:
    return SchemaRegistry()


def _required(schema) -> set[str]:
    return {c.name for c in schema.columns if c.requirement.value == "required"}


def test_template_metadata_survives_inheritance(registry: SchemaRegistry) -> None:
    meta = registry.get_schema("metaproteomics")
    ms = registry.get_schema("ms-proteomics")
    assert meta is not None and ms is not None
    assert meta.excludes == {"templates": ["sample-metadata"]}
    assert meta.layer == "sample"
    assert "human" in meta.mutually_exclusive_with
    assert ms.usable_alone is True


def test_metaproteomics_excludes_sample_metadata_columns(registry: SchemaRegistry) -> None:
    """#333: ms-proteomics + metaproteomics does not require organism or organism part."""
    effective = registry.effective_schemas(["ms-proteomics", "metaproteomics"])
    required = _required(effective["ms-proteomics"])
    assert "characteristics[organism]" not in required
    assert "characteristics[organism part]" not in required
    # ms-proteomics' own and base columns stay
    assert {"comment[instrument]", "comment[label]", "source name", "assay name"} <= required


def test_single_template_is_unchanged(registry: SchemaRegistry) -> None:
    effective = registry.effective_schemas(["ms-proteomics"])
    assert effective["ms-proteomics"] == registry.get_schema("ms-proteomics")


def _duplicate_check(schema):
    return next(v for v in schema.validators if v.validator_name == "combination_of_columns_no_duplicate_validator")


def test_inherited_duplicate_check_is_replaced_by_the_overriding_template(registry: SchemaRegistry) -> None:
    """#354: human and cell-lines inherit base's source+assay check; ms-proteomics adds comment[label]."""
    effective = registry.effective_schemas(["ms-proteomics", "human", "cell-lines"])
    for name in ("human", "cell-lines"):
        assert _duplicate_check(effective[name]) == _duplicate_check(effective["ms-proteomics"])
    assert "comment[label]" in _duplicate_check(effective["human"]).params["column_name"]


SILAC = (
    "source name\tcharacteristics[organism]\tcharacteristics[organism part]\tcharacteristics[disease]\t"
    "characteristics[cell type]\tcharacteristics[cell line]\tcharacteristics[biological replicate]\t"
    "assay name\ttechnology type\tcomment[data file]\tcomment[label]\n"
    "s1\thomo sapiens\tcervix\tnormal\tepithelial cell\tHeLa\t1\trun1\tproteomic profiling by mass spectrometry"
    "\ta.raw\tSILAC light\n"
    "s1\thomo sapiens\tcervix\tnormal\tepithelial cell\tHeLa\t1\trun1\tproteomic profiling by mass spectrometry"
    "\ta.raw\tSILAC heavy\n"
)


def test_silac_channels_sharing_source_and_assay_are_not_errors(registry: SchemaRegistry) -> None:
    sdrf = read_sdrf(io.StringIO(SILAC))
    errors = SchemaValidator(registry).validate_templates(
        sdrf, ["ms-proteomics", "human", "cell-lines"], skip_ontology=True
    )
    duplicates = [e for e in errors if e.error_code == ErrorCode.DUPLICATE_COMBINATION]
    assert duplicates
    assert all(e.error_type == logging.WARNING for e in duplicates)


def test_simple_cli_applies_declared_templates_together(tmp_path) -> None:
    lines = SILAC.strip("\n").split("\n")
    declarations = ["NT=ms-proteomics;VV=v2.0.0", "NT=human;VV=v2.0.0", "NT=cell-lines;VV=v2.0.0"]
    text = "\t".join([lines[0]] + ["comment[sdrf template]"] * 3) + "\n"
    text += "".join("\t".join([line] + declarations) + "\n" for line in lines[1:])
    path = tmp_path / "silac.sdrf.tsv"
    path.write_text(text)
    result = CliRunner().invoke(cli, ["validate-sdrf-simple", str(path), "--skip-ontology"])
    assert "WARNING: Combination" in result.output
    assert "ERROR: Combination" not in result.output
    assert result.output.count("WARNING: Combination") == 1


def test_empty_cells_in_optional_columns_warn(registry: SchemaRegistry) -> None:
    """#239: an empty tolerance passes validation but makes quantms fail; warn about it."""
    sdrf = read_sdrf(
        io.StringIO(
            "source name\tcharacteristics[organism]\tassay name\tcomment[precursor mass tolerance]\n"
            "s1\thomo sapiens\trun1\t\ns2\thomo sapiens\trun2\t10 ppm\n"
        )
    )
    errors = SchemaValidator(registry).validate(sdrf, "ms-proteomics", skip_ontology=True)
    empty = [e for e in errors if e.error_code == ErrorCode.EMPTY_CELLS_IN_COLUMN]
    assert [(e.column, e.error_type) for e in empty] == [("comment[precursor mass tolerance]", logging.WARNING)]
    assert "1 empty cell" in empty[0].message


def test_empty_cells_are_counted_across_repeated_headers(registry: SchemaRegistry) -> None:
    sdrf = read_sdrf(
        io.StringIO(
            "source name\tcharacteristics[organism]\tassay name\t"
            "comment[precursor mass tolerance]\tcomment[precursor mass tolerance]\n"
            "s1\thomo sapiens\trun1\t\t10 ppm\ns2\thomo sapiens\trun2\t10 ppm\t\n"
        )
    )
    errors = SchemaValidator(registry).validate(sdrf, "ms-proteomics", skip_ontology=True)
    empty = [e for e in errors if e.error_code == ErrorCode.EMPTY_CELLS_IN_COLUMN]
    assert len(empty) == 1
    assert "has 2 empty cell" in empty[0].message
