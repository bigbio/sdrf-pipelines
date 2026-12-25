"""Tests for the NormalyzerDE design converter."""

import pandas as pd
import pytest

from sdrf_pipelines.converters.normalyzerde.normalyzerde import NormalyzerDE

HEADER = ["source name", "characteristics[organism]", "comment[data file]", "factor value[spiked compound]"]


def _groups(tmp_path, factors: list[str]) -> list[str]:
    rows = [[f"Sample {i}", "yeast", f"run{i}.raw", factor] for i, factor in enumerate(factors, 1)]
    sdrf_file = tmp_path / "test.sdrf.tsv"
    pd.DataFrame(rows, columns=HEADER).to_csv(sdrf_file, sep="\t", index=False)
    design_file = tmp_path / "design.tsv"
    NormalyzerDE().convert_normalyzerde_design(str(sdrf_file), None, str(design_file), "", "")
    return pd.read_csv(design_file, sep="\t")["group"].tolist()


@pytest.mark.parametrize(
    "template",
    [
        "CT=mixture;QY={};CN=UPS1",  # QY followed by another key
        "CT=mixture;CN=UPS1;QY={}",  # QY as the last key
        "QY={}",  # QY as the only key
    ],
)
def test_group_is_shortened_to_qy(tmp_path, template):
    factors = [template.format("125 amol"), template.format("250 amol")]
    assert _groups(tmp_path, factors) == ["125.amol", "250.amol"]


def test_group_without_qy_keeps_the_condition(tmp_path):
    assert _groups(tmp_path, ["CT=mixture;CN=UPS1", "CT=mixture;CN=UPS2"]) == [
        "CT=mixture;CN=UPS1",
        "CT=mixture;CN=UPS2",
    ]
