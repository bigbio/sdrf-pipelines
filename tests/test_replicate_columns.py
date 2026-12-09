"""Replicate columns are RECOMMENDED since v2.0.0: absent columns give a warning, never an error."""

import io
import logging
from pathlib import Path

from sdrf_pipelines.converters.base import TECHNICAL_REPLICATE_UNKNOWN
from sdrf_pipelines.converters.diann.diann import DiaNN
from sdrf_pipelines.converters.msstats.msstats import Msstats
from sdrf_pipelines.converters.openms.openms import OpenMS
from sdrf_pipelines.sdrf.schemas import SchemaRegistry, SchemaValidator
from sdrf_pipelines.sdrf.schemas.models import RequirementLevel
from sdrf_pipelines.sdrf.sdrf import read_sdrf
from sdrf_pipelines.utils.error_codes import ErrorCode

DATA = Path(__file__).parent / "data"
BIO = "characteristics[biological replicate]"
TECH = "comment[technical replicate]"


def _validate(columns: dict[str, str], template: str = "ms-proteomics"):
    header = ["source name", "assay name", *columns.keys()]
    row = ["sample 1", "run 1", *columns.values()]
    sdrf = read_sdrf(io.StringIO("\t".join(header) + "\n" + "\t".join(row) + "\n"))
    return SchemaValidator(SchemaRegistry()).validate(sdrf, template, skip_ontology=True)


def _replicate_warnings(errors):
    return [e for e in errors if e.error_code == ErrorCode.MISSING_RECOMMENDED_REPLICATE_COLUMN]


def test_both_missing_two_warnings():
    errors = _validate({"comment[label]": "label free sample"})
    warnings = _replicate_warnings(errors)
    assert {w.column for w in warnings} == {BIO, TECH}
    assert len(warnings) == 2
    assert all(w.error_type == logging.WARNING for w in warnings)
    assert "do not use '1' as a placeholder" in warnings[0].message
    missing_required = {e.column for e in errors if e.error_code == ErrorCode.MISSING_REQUIRED_COLUMN}
    assert BIO not in missing_required and TECH not in missing_required


def test_present_no_warning():
    assert not _replicate_warnings(_validate({BIO: "1", TECH: "1"}))


def test_not_available_value_unchanged():
    errors = _validate({BIO: "not available", TECH: "1"})
    assert not _replicate_warnings(errors)
    assert any(e.error_code == ErrorCode.NOT_AVAILABLE_NOT_ALLOWED and e.column == BIO for e in errors)


def test_affinity_schema_also_warns():
    warnings = _replicate_warnings(_validate({}, template="affinity-proteomics"))
    assert {w.column for w in warnings} == {BIO, TECH}


def _strip_column(src: Path, dest: Path, column: str) -> Path:
    """Copy an SDRF as raw text without ``column`` (header and cells)."""
    lines = src.read_text().splitlines()
    idx = lines[0].split("\t").index(column)
    out = ["\t".join(c for i, c in enumerate(line.split("\t")) if i != idx) for line in lines]
    dest.write_text("\n".join(out) + "\n")
    return dest


def test_converters_without_replicate_columns(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sdrf = str(_strip_column(DATA / "PXD001819/PXD001819.sdrf.tsv", tmp_path / "no_rep.sdrf.tsv", TECH))
    OpenMS().openms_convert(sdrf)
    Msstats().convert_msstats_annotation(sdrf, None, str(tmp_path / "msstats.csv"), False, False)
    # label_free.sdrf.tsv carries no replicate columns at all
    DiaNN().diann_convert(str(DATA / "diann/label_free.sdrf.tsv"))
    assert (tmp_path / "msstats.csv").exists()


def test_openms_and_msstats_warn_when_technical_replicate_absent(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    sdrf = str(_strip_column(DATA / "PXD001819/PXD001819.sdrf.tsv", tmp_path / "no_rep.sdrf.tsv", TECH))
    openms = OpenMS()
    openms.openms_convert(sdrf)
    assert TECHNICAL_REPLICATE_UNKNOWN in openms.warnings
    capsys.readouterr()  # drop the OpenMS output; check that MSstats prints its own warning
    # the technical replicate 1 fallback is written in the Experiment column, i.e. only for MaxQuant output
    msstats = Msstats()
    msstats.convert_msstats_annotation(sdrf, None, str(tmp_path / "msstats.csv"), False, True)
    assert TECHNICAL_REPLICATE_UNKNOWN in msstats.warnings
    assert TECHNICAL_REPLICATE_UNKNOWN in capsys.readouterr().out


def test_msstats_no_replicate_warning_without_experiment_column(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    sdrf = str(_strip_column(DATA / "PXD001819/PXD001819.sdrf.tsv", tmp_path / "no_rep.sdrf.tsv", TECH))
    msstats = Msstats()
    msstats.convert_msstats_annotation(sdrf, None, str(tmp_path / "msstats.csv"), False, False)
    assert TECHNICAL_REPLICATE_UNKNOWN not in msstats.warnings


def test_openms_no_warning_when_technical_replicate_present(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    openms = OpenMS()
    openms.openms_convert(str(DATA / "PXD001819/PXD001819.sdrf.tsv"))
    assert TECHNICAL_REPLICATE_UNKNOWN not in openms.warnings


def _empty_cell_errors(errors, column):
    return [e for e in errors if e.error_code == ErrorCode.EMPTY_CELL and e.column == column]


def _validate_rows(header: list[str], rows: list[list[str]]):
    text = "\n".join("\t".join(r) for r in [header, *rows]) + "\n"
    return SchemaValidator(SchemaRegistry()).validate(read_sdrf(io.StringIO(text)), "ms-proteomics", skip_ontology=True)


def test_present_but_empty_replicate_column_is_an_error():
    header = ["source name", "assay name", "comment[label]", BIO, TECH]
    rows = [[f"sample {i}", f"run {i}", "label free sample", "", "1"] for i in (1, 2)]
    errors = _validate_rows(header, rows)
    assert len(_empty_cell_errors(errors, BIO)) == 2
    assert all(e.error_type == logging.ERROR for e in _empty_cell_errors(errors, BIO))
    assert not _empty_cell_errors(errors, TECH)


def test_one_blank_replicate_cell_is_an_error():
    header = ["source name", "assay name", "comment[label]", BIO, TECH]
    rows = [
        ["sample 1", "run 1", "label free sample", "1", "1"],
        ["sample 2", "run 2", "label free sample", "2", ""],
        ["sample 3", "run 3", "label free sample", "3", "1"],
    ]
    errors = _validate_rows(header, rows)
    assert len(_empty_cell_errors(errors, TECH)) == 1
    assert not _empty_cell_errors(errors, BIO)


MINIMAL_VALUES = {
    "technology type": "proteomic profiling by mass spectrometry",
    "characteristics[organism]": "homo sapiens",
    "characteristics[organism part]": "liver",
    "characteristics[disease]": "normal",
    "characteristics[cell type]": "not applicable",
    "comment[proteomics data acquisition method]": "NT=Data-dependent acquisition;AC=PRIDE:0000627",
    "comment[label]": "NT=label free sample;AC=MS:1002038",
    "comment[instrument]": "NT=Q Exactive;AC=MS:1001911",
    "comment[cleavage agent details]": "NT=Trypsin;AC=MS:1001251",
    "comment[fraction identifier]": "1",
    "comment[data file]": "run1.raw",
}


def _column_order(name: str) -> tuple[int, str]:
    if name == "source name":
        return (0, name)
    if name.startswith("characteristics["):
        return (1, name)
    if name == "assay name":
        return (2, name)
    if name == "technology type":
        return (3, name)
    return (5, name)


def test_minimal_valid_sdrf_without_replicates_has_no_errors():
    """Every required column, no replicate columns: two replicate warnings and nothing blocking."""
    registry = SchemaRegistry()
    schema = registry.get_schema("ms-proteomics")
    required = sorted((c.name for c in schema.columns if c.requirement == RequirementLevel.REQUIRED), key=_column_order)
    assert BIO not in required and TECH not in required
    values = [
        MINIMAL_VALUES.get(c, "sample 1" if c in ("source name", "assay name") else "not available") for c in required
    ]
    sdrf = read_sdrf(io.StringIO("\t".join(required) + "\n" + "\t".join(values) + "\n"))
    errors = SchemaValidator(registry).validate(sdrf, "ms-proteomics", skip_ontology=True)
    assert [e for e in errors if e.error_type == logging.ERROR] == []
    assert len(_replicate_warnings(errors)) == 2
