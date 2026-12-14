# History of changes for sdrf-pipelines

## Unreleased

### Bug fixes
- MaxQuant converter: `TA=` is read as the site (residues, or `N-term`/`C-term`) and `PP=` as the position, the way the OpenMS converter reads them. `TA=N-term;PP=Protein N-term` now gives `Acetyl (Protein N-term)` instead of `Acetyl (N-term)`, and `TA=C-term;PP=Protein C-term` gives `Amidated (Protein C-term)`.
- MaxQuant converter: a position written in `TA=` (`TA=Protein N-term`, `TA=K,Protein N-term`, any case) is read as the position of a terminal site instead of being skipped. About 1,100 files in bigbio/sdrf-annotated-datasets use this form for protein N-terminal acetylation.
- MaxQuant converter: a residue modification without a position (e.g. `NT=Acetyl;TA=K`) matches MaxQuant's not-C-terminal or not-N-terminal definition (`Acetyl (K)`) when there is no definition for anywhere, instead of being skipped.
- MaxQuant converter: SILAC files no longer fail with "assignment destination is read-only" under pandas copy-on-write.

## Version 2.0.0 (changes since 0.1.7)

From this release, the major version of sdrf-pipelines follows the major version of the SDRF-Proteomics specification it implements: sdrf-pipelines 2.x implements SDRF-Proteomics 2.x. Minor and patch versions are independent of the specification.

### Specification support
- Validate against SDRF-Proteomics v2.0.0 by default: the `sdrf-templates` submodule points at the v2.0.0 templates, so `characteristics[biological replicate]` and `comment[technical replicate]` are no longer reported as missing required columns (#378).
- New warning `MISSING_RECOMMENDED_REPLICATE_COLUMN`, one per absent replicate column where the template marks it `recommended` (#378).
- New warnings `SPEC_VERSION_OUTDATED` (`comment[sdrf version]` below v2.0.0) and `TEMPLATE_VERSION_OUTDATED` (`base`, `sample-metadata` or `ms-proteomics` declared below v2.0.0). Files that declare older versions are still validated against the current templates and stay valid (#378).
- The legacy template header `#template=ms-proteomics;version=v1.1.0` is parsed into a template name and version, so `TEMPLATE_VERSION_OUTDATED` also fires for it (#382).
- `validate-sdrf`, `validate-sdrf-simple` and `SDRFDataFrame.validate_sdrf()` without a template validate against the templates the file declares in `comment[sdrf template]`; `ms-proteomics` is used only when the file declares none. Templates given with `-t` still win, with a `TEMPLATE_DECLARATION_MISMATCH` warning when they differ from the declared ones, and `UNKNOWN_DECLARED_TEMPLATE` warns for a declared template that does not exist. Declared versions are not used to choose older template files: the latest templates apply, and `TEMPLATE_VERSION_OUTDATED` reports an older declaration (#384).
- New warning `MISSING_VERSION_DECLARATION` when a file has no `comment[sdrf version]` or no `comment[sdrf template]` (#384).
- New error `RESERVED_WORD_CASE`: reserved words (`not available`, `not applicable`, `anonymized`, `pooled`) must be lowercase (#384).
- New warning `KEY_VALUE_ORDER`: key=value cells must list `NT` first, then `AC`, then any other keys. It is a warning, not an error, because about 13% of the files in sdrf-annotated-datasets write `AC=` first (#384).
- Ontology terms: a value that is an exact synonym of a term (e.g. `DDA` for `Data-dependent acquisition`) is accepted, with an `ONTOLOGY_SYNONYM_USED` warning to use the label. A related or broad synonym (e.g. `cervix` for `uterine cervix`) is still not found, and the message names the term it may mean (#384).

### New features
- `validate-sdrf --strict-ontology` (and `SchemaValidator.validate(..., strict_ontology=True)`): report every term that is not found in the column's ontologies as an error, also where the template sets a warning level or where `--use_ols_cache_only` would downgrade a miss to a warning. Off by default. Checks that could not be done without a live lookup stay warnings, and when there are only warnings the final summary says how many ontology checks could not be verified (#374).
- Two schema-level cross-column validators for single-cell files (bigbio/sdrf-annotated-datasets#6793): `single_cell_count` (a `single cell` row must not report more than one cell per well) and `organism_identity_consistency` (the organism of a row must agree with a taxon that its cell type or cell line names). Templates enable them in their `validators` list (#383).
- DIA-NN converter: `comment[scan window lower limit]` / `comment[scan window upper limit]` (the DIA m/z range of the dia-acquisition template) set `MS1MinMz`/`MS1MaxMz` and `--min-pr-mz`/`--max-pr-mz`, taking precedence over the MS1 acquisition range, with a warning when both are present and differ (#368, #369).

### Bug fixes
- `SchemaRegistry` raises `TemplatesNotFoundError` (a `FileNotFoundError`) when the bundled templates are missing, e.g. after a clone without `--recurse-submodules`, instead of failing later with "Schema 'ms-proteomics' not found in registry" (#373).
- Column order validator: a column's type is read from the start of its name, so `comment[characteristics source]` and `factor value[comment]` are no longer reported as misplaced (#365).
- DIA-NN converter: no longer crashes with a `TypeError` when a DIA scan window is annotated together with only one MS1 bound (#382).
- MSstats converter: the "every run is written as technical replicate 1" warning is printed only when that value is written, i.e. with `maxqtomsstats` (#382).
- With `--use_ols_cache_only`, a parent-term check that cannot be done offline is reported as `ONTOLOGY_PARENT_UNVERIFIED` ("could not check ... without a live ontology lookup") instead of claiming that the accession is not under the parent, e.g. for `PRIDE:0000627` under `PRIDE:0000659` (#384).
- Templates used together are each applied as they stand in the combination. Columns that come only from a template another one excludes are not required, so `ms-proteomics` + `metaproteomics` no longer requires `characteristics[organism]` (#333). A template's own `excludes`, `layer`, `mutually_exclusive_with` and `usable_alone` are no longer lost when it extends another template. A schema-level check one template overrides is not reapplied in its inherited form by another: with `ms-proteomics` + `human` + `cell-lines`, SILAC channels that share `source name` and `assay name` get the `ms-proteomics` warning instead of the base error (#354).
- New warning `EMPTY_CELLS_IN_COLUMN`, once per column, for empty cells in columns that are not required (e.g. `comment[precursor mass tolerance]`, which makes quantms fail). Write `not available` or `not applicable` instead (#239).
- Templates are read without YAML 1.1 base-60 numbers, so a value such as `50:1` stays a string instead of becoming `3001`. A test checks that every example of a `pattern` column matches its pattern (#384).
- OpenMS converter: a modification that is not in Unimod is left out of the OpenMS parameters with a warning, as the MaxQuant converter does, instead of stopping the conversion with "only UNIMOD modifications supported" (#258).
- Ontology cache: a build that is not a release downloads the parquet files from the commit it was built from, not from `main`, so a later change on `main` no longer breaks its hash check. The commit is recorded at build time in `sdrf_pipelines/_build_info.py` by a hatch build hook. A source checkout copies the files in its `data/ontologies` into the cache when they have the registered hash, without downloading (#371).

### Chores
- CI: the `sdrf-templates` sync workflow opens its PR against `dev`.

## Changes from 0.0.32 to 0.1.7

### Development
- GitHub action workflow set to use python 3.10 and add mypy and verification of conda recipe into the test suite
- GitHub action workflow remove python 3.9 from testing
- Add isort and mypy into pre-commit hooks
- Package build with hatchling, version from git tags with hatch-vcs

### Major Changes
- Add yaml-defined schemas for validation and schema inheritance with improve support for multiple ontologies
- SchemaRegistry can be used to programmatically use to access all the built-in schemas as well as adding custom schemas
- Remove usage of deprecated pkg_resources
- Add validate-sdrf-simple command to quickly validate a sdrf file
- Add cryptographic proof generation to the `validate-sdrf` command.
- Add new options to several commands, including `convert-openms`, `convert-maxquant`, and `validate-sdrf`.
- Add two schema-level cross-column validators for single-cell files (bigbio/sdrf-annotated-datasets#6793): `single_cell_count` (a `single cell` row must not report more than one cell per well) and `organism_identity_consistency` (the organism of a row must agree with a taxon that its cell type or cell line names). Templates enable them in their `validators` list.

### Performance
- The ontology cache backend no longer builds a Python dict of every term when an ontology is loaded (NCBITaxon has ~2.7M): labels are indexed lazily with pandas, so `validate-sdrf` startup is about 4x faster
- `validate-sdrf` reuses its schema registry for the validation proof instead of loading all templates a second time

### Bug Fixes (from v0.0.33)
- `validate-sdrf --strict-ontology` (and `SchemaValidator.validate(..., strict_ontology=True)`): report every term that is not found in the column's ontologies as an error, also where the template sets a warning level or where `--use_ols_cache_only` would downgrade a miss to a warning. Off by default, so existing behaviour is unchanged. Checks that could not be done without a live lookup (e.g. accession agreement offline) stay warnings, and when there are only warnings, the final summary says how many ontology checks could not be verified instead of "Most seems to be fine" (#370)
- DIA-NN converter: `comment[scan window lower limit]` / `comment[scan window upper limit]` (the DIA m/z range of the dia-acquisition template) were ignored, so DIA SDRFs annotated with the template gave DIA-NN no precursor m/z limits. They now set `MS1MinMz`/`MS1MaxMz` and `--min-pr-mz`/`--max-pr-mz`, taking precedence over the MS1 acquisition range, with a warning when both are present and differ (#368)
- Fixed Unimod modification matching bugs in OpenMS module
- Added fallback to match modifications by name when accession lookup fails
- Added `get_by_name()` method to UnimodDatabase for name-based modification lookup
- Updated unimod.xml
- Fixed modification validation in openms_ify_mods method
- Removed debug print statements from OpenMS module
- DIA-NN converter (`converters/diann/modifications.py`): correctly handle modifications that target
  multiple residues. DIA-NN keeps only the first residue of a comma-separated site list and
  de-duplicates `--var-mod`/`--fixed-mod` entries by name, so the previous output silently dropped
  every residue except the first (e.g. all hydroxyproline `Oxidation` on `P`, and all `pT`/`pY`
  phosphosites). Sites declared in a single SDRF cell (`TA=S,T,Y`) are now concatenated into one
  DIA-NN site string (`Phospho,79.966331,STY`), and the same modification (same name + mass)
  declared across several SDRF cells (`Oxidation` on `M` and on `P`) is merged into a single entry
  (`Oxidation,15.994915,MP`).
- MHCquant converter: support LTQ Orbitrap Elite/Velos instruments (mapped to the `qe` presets; e.g. PXD012083, PXD004746).
- MHCquant converter: map PSI-MS dissociation method terms to `ActivationMethod` by accession, then by name (e.g. `beam-type collision-induced dissociation` → `HCD`; e.g. PXD007203, PXD029882). Methods that OpenMS CometAdapter does not support (e.g. EThcD) fall back to `ALL`. A missing dissociation method keeps the default preset's `MS2PIPModel` instead of leaving it empty. ([#355](https://github.com/bigbio/sdrf-pipelines/pull/355))

### Chores
- Update the `sdrf-templates` submodule to the latest `main`.
- Bump `idna` to 3.18 in `uv.lock` (supersedes Dependabot #304, which targeted 3.15).
- CI: fix the Conda Build workflow — install `conda-build`/`conda-verify` into the `base` env and invoke
  via `conda run -n base`, so the `conda build` subcommand is registered (was failing with
  `conda: error: argument COMMAND: invalid choice: 'build'`).
