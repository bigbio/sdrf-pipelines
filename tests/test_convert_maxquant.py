"""MaxQuant conversion of SDRF modification parameters and SILAC labels."""

import pandas as pd
import pytest

from sdrf_pipelines.converters.maxquant.maxquant import Maxquant


def mq_mods(*cells: str) -> list[str]:
    out = Maxquant().maxquant_ify_mods(list(cells), None)
    return out.split(",") if out else []


@pytest.mark.parametrize(
    "cell",
    [
        "NT=Acetyl;AC=UNIMOD:1;PP=Protein N-term;MT=Variable",  # position only
        "NT=Acetyl;AC=UNIMOD:1;TA=N-term;PP=Protein N-term;MT=Variable",  # Unimod site N-term at the protein N-terminus
        "NT=Acetyl;AC=UNIMOD:1;TA=Protein N-term;MT=Variable",  # legacy: the position written in TA=
        "NT=Acetyl;AC=UNIMOD:1;TA=protein N-term;MT=Variable",
    ],
)
def test_protein_n_terminal_acetylation(cell):
    assert mq_mods(cell) == ["Acetyl (Protein N-term)"]


def test_site_n_term_without_a_position_is_any_n_terminus():
    assert mq_mods("NT=Acetyl;AC=UNIMOD:1;TA=N-term;MT=Variable") == ["Acetyl (N-term)"]


def test_any_n_term_position_in_ta_is_read_as_the_position():
    assert mq_mods("NT=Acetyl;AC=UNIMOD:1;TA=Any N-term;MT=Variable") == ["Acetyl (N-term)"]


def test_residue_and_position_in_ta_give_both_modifications():
    assert sorted(mq_mods("NT=Acetyl;AC=UNIMOD:1;TA=K,Protein N-term;MT=Variable")) == [
        "Acetyl (K)",
        "Acetyl (Protein N-term)",
    ]


def test_lysine_acetylation_matches_the_not_c_terminal_definition():
    # MaxQuant defines Acetyl (K) as notCterm; an SDRF residue without a position means anywhere
    assert mq_mods("NT=Acetyl;AC=UNIMOD:1;TA=K;MT=Variable") == ["Acetyl (K)"]


def test_protein_c_terminal_amidation():
    assert mq_mods("NT=Amidated;AC=UNIMOD:2;TA=C-term;PP=Protein C-term;MT=Variable") == ["Amidated (Protein C-term)"]


def test_unchanged_modifications():
    assert mq_mods(
        "NT=Oxidation;AC=UNIMOD:35;TA=M;MT=Variable",
        "NT=Phospho;AC=UNIMOD:21;TA=S,T,Y;MT=Variable",
        "NT=Gln->pyro-Glu;AC=UNIMOD:28;TA=Q;PP=Any N-term;MT=Variable",
    ) == ["Oxidation (M)", "Phospho (STY)", "Gln->pyro-Glu"]


def silac_sdrf(tmp_path):
    rows = []
    for raw in ("a.raw", "b.raw"):
        for label, sample in (("SILAC light", "s1"), ("SILAC heavy", "s2")):
            rows.append(
                {
                    "source name": sample,
                    "characteristics[organism]": "Saccharomyces cerevisiae",
                    "assay name": raw[:-4],
                    "comment[label]": label,
                    "comment[data file]": raw,
                    "comment[fraction identifier]": "1",
                    "comment[technical replicate]": "1",
                    "comment[instrument]": "NT=Q Exactive;AC=MS:1001911",
                    "comment[cleavage agent details]": "NT=Trypsin;AC=MS:1001251",
                    "comment[modification parameters]": "NT=Carbamidomethyl;AC=UNIMOD:4;TA=C;MT=Fixed",
                    "comment[modification parameters].1": "NT=Label:13C(6)15N(2);AC=UNIMOD:259;TA=K;MT=Variable",
                    "comment[fragment mass tolerance]": "0.5 Da",
                    "comment[precursor mass tolerance]": "4.5 ppm",
                    "characteristics[biological replicate]": "1",
                    "factor value[organism]": "Saccharomyces cerevisiae",
                }
            )
    p = tmp_path / "silac.sdrf.tsv"
    df = pd.DataFrame(rows)
    df.columns = [c.split(".")[0] for c in df.columns]
    df.to_csv(p, sep="\t", index=False)
    return p


def test_silac_conversion_runs_with_copy_on_write(tmp_path):
    p = silac_sdrf(tmp_path)
    out = tmp_path / "mqpar.xml"
    with pd.option_context("mode.copy_on_write", True):
        Maxquant().maxquant_convert(str(p), "db.fasta", None, "TRUE", 0.01, 0.01, str(tmp_path), "raw", 1, str(out))
    xml = out.read_text()
    assert "<string>Lys8</string>" in xml and "Arg10" not in xml
