"""Tests for the single-cell cross-column validators (bigbio/sdrf-annotated-datasets#6793)."""

import logging

import pandas as pd

from sdrf_pipelines.sdrf.schemas.registry import SchemaRegistry
from sdrf_pipelines.sdrf.schemas.validator import SchemaValidator
from sdrf_pipelines.sdrf.validators import get_validator
from sdrf_pipelines.utils.error_codes import ErrorCategory, ErrorCode

TYPE = "characteristics[sample type]"
CELLS = "characteristics[cells per well]"
ORGANISM = "characteristics[organism]"
CELL_TYPE = "characteristics[cell type]"
CELL_LINE = "characteristics[cell line]"


def frame(columns, rows):
    return pd.DataFrame(rows, columns=columns)


class TestSingleCellCountValidator:
    def setup_method(self):
        cls = get_validator("single_cell_count")
        assert cls is not None, "single_cell_count validator not registered"
        self.cls = cls

    def test_single_cell_with_many_cells_is_an_error(self):
        # Reviewed cases: 1000 cells (PXD015175), 40 cells (PXD045500), 32 cells (PXD054440).
        df = frame(
            ["source name", TYPE, CELLS],
            [["s1", "single cell", "1000"], ["s2", "single cell", "40"], ["s3", "single cell", "1"]],
        )
        errors = self.cls().validate(df)
        assert [e.error_code for e in errors] == [ErrorCode.SINGLE_CELL_COUNT_MISMATCH] * 2
        assert {e.row for e in errors} == {1, 2}
        assert all(e.error_type == logging.ERROR for e in errors)
        assert "s1" in errors[0].message and "1000" in errors[0].message
        assert ErrorCode.SINGLE_CELL_COUNT_MISMATCH.category == ErrorCategory.CONSTRAINT

    def test_other_roles_and_missing_values_pass(self):
        df = frame(
            ["source name", TYPE, CELLS],
            [
                ["pool", "pooled", "40"],
                ["carrier", "carrier", "200"],
                ["na", "single cell", "not available"],
                ["empty", "single cell", ""],
                ["text", "single cell", "about 5"],
                ["zero", "single cell", "0"],
            ],
        )
        assert self.cls().validate(df) == []

    def test_absent_columns_pass(self):
        assert self.cls().validate(frame(["source name", TYPE], [["s1", "single cell"]])) == []
        assert self.cls().validate(frame(["source name", CELLS], [["s1", "40"]])) == []

    def test_multiplexed_channel_rows_pass(self):
        # One row per TMT channel: single-cell channels report one cell, the carrier reports its own count.
        df = frame(
            ["source name", TYPE, CELLS, "comment[label]"],
            [
                ["c1", "single cell", "1", "TMT127N"],
                ["c2", "single cell", "1", "TMT127C"],
                ["carrier", "carrier", "100", "TMT126"],
            ],
        )
        assert self.cls().validate(df) == []

    def test_spaced_key_value_term(self):
        # The key-value parser accepts spaces around "=", so the check must too.
        df = frame(
            ["source name", TYPE, CELLS],
            [["s1", "NT = single cell;AC=PRIDE:0000000", "NT= 40"]],
        )
        errors = self.cls().validate(df)
        assert len(errors) == 1
        assert "'single cell'" in errors[0].message and "40" in errors[0].message

    def test_duplicate_index_labels_report_each_row(self):
        # Concatenated frames without ignore_index have repeated labels. Rows are read by position.
        df = pd.concat(
            [
                frame(["source name", TYPE, CELLS], [["a", "single cell", "40"]]),
                frame(["source name", TYPE, CELLS], [["b", "single cell", "50"]]),
            ]
        )
        errors = self.cls().validate(df)
        assert [e.row for e in errors] == [1, 2]
        assert "'a'" in errors[0].message and "'b'" in errors[1].message

    def test_params(self):
        df = frame(["source name", TYPE, CELLS], [["s1", "SC", "2"], ["s2", "SC", "3"]])
        errors = self.cls(params={"single_cell_values": ["sc"], "max_cells": 2, "error_level": "warning"}).validate(df)
        assert len(errors) == 1
        assert errors[0].error_type == logging.WARNING


class TestOrganismIdentityConsistencyValidator:
    def setup_method(self):
        cls = get_validator("organism_identity_consistency")
        assert cls is not None, "organism_identity_consistency validator not registered"
        self.cls = cls

    def test_cell_type_names_another_organism_of_the_file(self):
        # Reviewed case PXD063566: HeLa digest rows kept the frog cell type.
        df = frame(
            ["source name", ORGANISM, CELL_TYPE],
            [
                ["frog", "Xenopus laevis", "Xenopus laevis blastomere (D1 lineage)"],
                ["hela", "Homo sapiens", "Xenopus laevis blastomere (D1 lineage)"],
            ],
        )
        errors = self.cls().validate(df)
        assert len(errors) == 1
        assert errors[0].error_code == ErrorCode.ORGANISM_IDENTITY_MISMATCH
        assert errors[0].row == 2
        assert errors[0].error_type == logging.WARNING
        assert "xenopus laevis" in errors[0].message and "Homo sapiens" in errors[0].message

    def test_taxa_param_and_term_encoding(self):
        df = frame(
            ["source name", ORGANISM, CELL_LINE],
            [["s1", "NT=Homo sapiens;AC=NCBITaxon:9606", "NT=Mus musculus macrophage line;AC=CLO:0000000"]],
        )
        assert self.cls().validate(df) == []
        errors = self.cls(params={"taxa": ["Mus musculus"], "error_level": "error"}).validate(df)
        assert len(errors) == 1
        assert errors[0].error_type == logging.ERROR

    def test_agreeing_reserved_and_unnamed_values_pass(self):
        df = frame(
            ["source name", ORGANISM, CELL_TYPE, CELL_LINE],
            [
                ["a", "Homo sapiens", "Homo sapiens neuron", "HeLa"],
                ["b", "Bacillus subtilis subsp. subtilis str. 168", "Bacillus subtilis cell", "not applicable"],
                ["c", "not applicable", "Homo sapiens neuron", "not applicable"],
                ["d", "Mus musculus", "macrophage", "RAW 264.7"],
                # A taxon name inside a longer word is not a match.
                ["e", "Mus musculus", "Homo sapiensis cell", "not applicable"],
            ],
        )
        assert self.cls().validate(df) == []

    def test_duplicate_index_labels_report_each_row(self):
        rows = [["a", "Homo sapiens", "Xenopus laevis blastomere"], ["b", "Homo sapiens", "Xenopus laevis oocyte"]]
        df = pd.concat(
            [
                frame(["source name", ORGANISM, CELL_TYPE], rows[:1]),
                frame(["source name", ORGANISM, CELL_TYPE], rows[1:]),
                frame(["source name", ORGANISM, CELL_TYPE], [["c", "Xenopus laevis", "oocyte"]]),
            ]
        )
        errors = self.cls().validate(df)
        assert [e.row for e in errors] == [1, 2]
        assert "'a'" in errors[0].message and "'b'" in errors[1].message

    def test_absent_organism_column_passes(self):
        assert self.cls().validate(frame(["source name", CELL_TYPE], [["a", "Homo sapiens neuron"]])) == []


def test_validators_run_as_schema_level_validators():
    registry = SchemaRegistry()
    registry.add_schema(
        "single-cell-checks",
        {
            "name": "single-cell-checks",
            "description": "Test schema with the single-cell cross-column validators",
            "validators": [
                {"validator_name": "single_cell_count", "params": {}},
                {"validator_name": "organism_identity_consistency", "params": {}},
            ],
            "columns": [],
        },
    )
    df = frame(
        ["source name", ORGANISM, CELL_TYPE, TYPE, CELLS],
        [
            ["frog", "Xenopus laevis", "Xenopus laevis blastomere", "single cell", "1"],
            ["hela", "Homo sapiens", "Xenopus laevis blastomere", "single cell", "1"],
            ["pool", "Xenopus laevis", "Xenopus laevis blastomere", "single cell", "40"],
        ],
    )
    errors = SchemaValidator(registry).validate(df, "single-cell-checks", skip_ontology=True)
    assert sorted(e.error_code.value for e in errors) == ["ORGANISM_IDENTITY_MISMATCH", "SINGLE_CELL_COUNT_MISMATCH"]
