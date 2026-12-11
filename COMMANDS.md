# CLI Commands Reference

> **Note**: This documentation is auto-generated from `parse_sdrf --help`.
> Do not edit manually - changes will be overwritten.

## Overview

```
Usage: parse_sdrf [OPTIONS] COMMAND [ARGS]...

  This tool validates SDRF files and can convert them for use in data analysis
  pipelines.

Options:
  --version   Show the version and exit.
  -h, --help  Show this message and exit.

Commands:
  build-index-ontology  Convert an ontology file to an index file
  convert-diann         convert sdrf to DIA-NN configuration files
  convert-maxquant      convert sdrf to maxquant parameters file and generate
                        an experimental design file
  convert-mhcquant      convert sdrf to mhcquant samplesheet and search
                        presets
  convert-msstats       convert sdrf to msstats annotation file
  convert-normalyzerde  convert sdrf to NormalyzerDE design file
  convert-openms        convert sdrf to openms file output
  convert-relink        convert sdrf to relink XL-MS pipeline config
  download-cache        Download ontology cache files from GitHub
  list-templates        List all available SDRF templates with their versions
  split-sdrf            Command to split the sdrf file
  validate-sdrf         Command to validate the sdrf file
  validate-sdrf-simple  Simple command to validate the sdrf file.
  validate-sdrf-update  Validate preservation when replacing an existing SDRF
```

## Validate SDRF

Command to validate the SDRF file. The validation is based on the template
provided by the user. User can select one or more templates to be used for
validation. When several ``--template`` values are provided, each template's
rules are applied as they stand in the combination: columns that come only
from a template another one excludes are not required, and a check a
template overrides is not reapplied in its inherited form. If no template is
provided, the templates declared in the file's comment[sdrf template]
columns are used, or ms-proteomics when the file declares none.
@param sdrf_file: SDRF file to be validated @param templates: one or more
templates to be used for validation @param use_ols_cache_only: flag to use
the OLS cache for validation of the terms and not OLS internet service
@param skip_ontology: flag to skip ontology term validation @param
strict_ontology: flag to report terms not found in the column's ontologies
as errors @param out: Output file to write the validation results to
(default: stdout)

```bash
parse_sdrf validate-sdrf [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-s, --sdrf_file TEXT` | SDRF file to be validated |
| `-t, --template TEXT` | Template(s) to validate the SDRF against. May be given multiple times; each template's rules are then applied as they stand in the combination: columns that come only from a template another one excludes are not required, and a check a template overrides is not reapplied in its inherited form. Default: the templates the file declares in comment[sdrf template], or ms-proteomics when it declares none. |
| `--use_ols_cache_only` | Use ols cache for validation of the terms and not OLS internet service |
| `--skip-ontology` | Skip ontology term validation (useful when ontology dependencies are not installed) |
| `--strict-ontology` | Report terms that are not found in the column's ontologies as errors instead of warnings, including with --use_ols_cache_only (a term newer than the bundled snapshot then fails too) |
| `-o, --out TEXT` | Output file to write the validation results to (default: stdout) |
| `-po, --proof_out TEXT` | Output file to write the validation proof |
| `--generate_proof` | Generate cryptographic proof of validation |
| `--proof_salt TEXT` | Optional user-provided salt for proof generation |
| `-h, --help` | Show this message and exit. |

## Validate SDRF Update

Compare a candidate SDRF with the existing BASE SDRF and flag destructive
changes.

```bash
parse_sdrf validate-sdrf-update [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `--base FILE` | [required] |
| `--candidate FILE` | [required] |
| `-o, --out FILE` |  |
| `-h, --help` | Show this message and exit. |

## Convert to OpenMS

```bash
parse_sdrf convert-openms [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-s, --sdrf TEXT` | SDRF file |
| `-l, --legacy / -m, --modern` | legacy=Create artificial sample column not needed in OpenMS 2.6. |
| `-t1, --onetable / -t2, --twotables` | Create one-table or two-tables format. |
| `-v, --verbose / -q, --quiet` | Output debug information. |
| `-c, --conditionsfromcolumns TEXT` | Create conditions from provided (e.g., factor) columns. |
| `-e, --extension_convert TEXT` | convert extensions of files from one type to other 'raw:mzML,mzml:MZML,d:d'. The original extensions are case insensitive |
| `-h, --help` | Show this message and exit. |

## Convert to MaxQuant

```bash
parse_sdrf convert-maxquant [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-s, --sdrf TEXT` | SDRF file  [required] |
| `-f, --fastafilepath TEXT` | protein database file path  [required] |
| `-mcf, --mqconfdir TEXT` | MaxQuant default configure path |
| `-m, --matchbetweenruns TEXT` | via matching between runs to boosts number of identifications |
| `-pef, --peptidefdr FLOAT` | posterior error probability calculation based on target-decoy search |
| `-prf, --proteinfdr FLOAT` | protein score = product of peptide PEPs (one for each sequence) |
| `-t, --tempfolder TEXT` | temporary folder: place on SSD (if possible) for faster search |
| `-r, --raw_folder TEXT` | spectrum raw data folder  [required] |
| `-n, --numthreads INTEGER` | each thread needs at least 2 GB of RAM,number of threads should be ≤ number of logical cores available (otherwise, MaxQuant can crash) |
| `-o1, --output1 TEXT` | parameters .xml file  output file path |
| `-o2, --output2 TEXT` | maxquant experimental design .txt file |
| `-h, --help` | Show this message and exit. |

## Convert to MSstats

```bash
parse_sdrf convert-msstats [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-s, --sdrf TEXT` | SDRF file  [required] |
| `-c, --conditionsfromcolumns TEXT` | Create conditions from provided (e.g., factor) columns. |
| `-o, --outpath TEXT` | annotation out file path  [required] |
| `-swath, --openswathtomsstats BOOLEAN` | from openswathtomsstats output to msstats |
| `-mq, --maxqtomsstats BOOLEAN` | from maxquant output to msstats |
| `-h, --help` | Show this message and exit. |

## Convert to NormalyzerDE

```bash
parse_sdrf convert-normalyzerde [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-s, --sdrf TEXT` | SDRF file  [required] |
| `-c, --conditionsfromcolumns TEXT` | Create conditions from provided (e.g., factor) columns. |
| `-o, --outpath TEXT` | annotation out file path  [required] |
| `-oc, --outpathcomparisons TEXT` | out file path for comparisons |
| `-mq, --maxquant_exp_design_file TEXT` | Path to maxquant experimental design file for mapping MQ sample names |
| `-h, --help` | Show this message and exit. |

## Convert to MHCquant

```bash
parse_sdrf convert-mhcquant [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-s, --sdrf TEXT` | SDRF file  [required] |
| `-os, --output_samplesheet TEXT` | Output samplesheet file path |
| `-op, --output_presets TEXT` | Output search presets file path |
| `-d, --default_presets_file TEXT` | Custom default presets TSV file (overrides built-in defaults) |
| `-h, --help` | Show this message and exit. |

## Split SDRF

```bash
parse_sdrf split-sdrf [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-s, --sdrf_file TEXT` | SDRF file to be split  [required] |
| `-a, --attribute TEXT` | property to split, Multiple attributes are separated by commas  [required] |
| `-p, --prefix TEXT` | file prefix to be added to the sdrf file name |
| `-h, --help` | Show this message and exit. |

## Download Ontology Cache

Download ontology cache files from GitHub for offline validation.
By default, ontology cache files are automatically downloaded on first use
during validation. Use this command to pre-download all or specific ontology
files.
Examples:     parse_sdrf download-cache                    # Download all
ontologies     parse_sdrf download-cache -o efo,cl          # Download only
EFO and CL     parse_sdrf download-cache --show-info        # Show cache
information     parse_sdrf download-cache -f                 # Force re-
download all files

```bash
parse_sdrf download-cache [OPTIONS]
```

| Option | Description |
|--------|-------------|
| `-o, --ontology TEXT` | Comma-separated list of specific ontologies to download (e.g., 'efo,cl'). If not specified, downloads all ontologies. |
| `-d, --cache-dir TEXT` | Override the default cache directory location |
| `-i, --show-info` | Show cache information (location, available ontologies, download URLs) without downloading |
| `-f, --force` | Force re-download even if files already exist in cache |
| `-h, --help` | Show this message and exit. |
