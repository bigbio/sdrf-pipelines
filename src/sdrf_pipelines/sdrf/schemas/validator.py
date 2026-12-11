"""Schema validator for validating SDRF data against schema definitions."""

import logging
import re
from typing import Any

import pandas as pd

from sdrf_pipelines.ols.ols import OLS_AVAILABLE
from sdrf_pipelines.sdrf.schemas.models import (
    ColumnDefinition,
    RequirementLevel,
    SchemaDefinition,
    ValidatorConfig,
)
from sdrf_pipelines.sdrf.schemas.registry import SchemaRegistry, _parse_version_tuple
from sdrf_pipelines.sdrf.sdrf import SDRFDataFrame
from sdrf_pipelines.sdrf.specification import ANONYMIZED, NOT_APPLICABLE, NOT_AVAILABLE, POOLED
from sdrf_pipelines.sdrf.validators import SDRFValidator, get_validator
from sdrf_pipelines.utils.error_codes import ErrorCode
from sdrf_pipelines.utils.exceptions import LogicError

CURRENT_SPEC_VERSION = (2, 0, 0)
BACKBONE_TEMPLATES = ("base", "sample-metadata", "ms-proteomics")
REPLICATE_COLUMNS = ("characteristics[biological replicate]", "comment[technical replicate]")
DEFAULT_TEMPLATE = "ms-proteomics"
RESERVED_WORDS = (NOT_AVAILABLE, NOT_APPLICABLE, ANONYMIZED, POOLED)
# A key=value cell: two-letter keys separated by ';' (NT=Oxidation;AC=UNIMOD:35;TA=M)
_KEY_VALUE_CELL = re.compile(r"^\s*[A-Za-z]{2}\s*=")


def _declared_version(value: str | None) -> tuple[int, ...] | None:
    """Parse a declared version such as 'v1.1.0' or '2.0.0-dev'; None if absent or unparseable."""
    if not value:
        return None
    version = _parse_version_tuple(value.strip().lstrip("vV"))
    return None if version == (0,) else version


def declared_template_names(df: pd.DataFrame | SDRFDataFrame) -> list[str]:
    """Template names declared in comment[sdrf template] (or the legacy #template header), in file order."""
    if not isinstance(df, SDRFDataFrame) or df.metadata is None:
        return []
    names: list[str] = []
    for declared in df.metadata.get_templates():
        name = str(declared.get("template") or "").strip().lower()
        if name and name not in names:
            names.append(name)
    return names


def resolve_templates(
    df: pd.DataFrame | SDRFDataFrame, registry: SchemaRegistry, requested: list[str] | tuple[str, ...] | None = None
) -> tuple[list[str], list[LogicError]]:
    """Choose the templates to validate a file against."""
    # Templates given by the caller are used as they are. Otherwise the templates the file declares in
    # comment[sdrf template] are used, and ms-proteomics when the file declares none that are available.
    # Also returns warnings for declared templates that are not available or that differ from the
    # templates given by the caller.
    declared = declared_template_names(df)
    available = set(registry.get_schema_names())
    warnings = [
        LogicError.from_code(
            ErrorCode.UNKNOWN_DECLARED_TEMPLATE,
            column="comment[sdrf template]",
            error_type=logging.WARNING,
            template=name,
            suggestion="Run 'parse_sdrf list-templates' to see the available templates.",
        )
        for name in declared
        if name not in available
    ]
    known = [name for name in declared if name in available]
    if requested:
        templates = list(dict.fromkeys(requested))
        if known and set(known) != set(templates):
            warnings.append(
                LogicError.from_code(
                    ErrorCode.TEMPLATE_DECLARATION_MISMATCH,
                    column="comment[sdrf template]",
                    error_type=logging.WARNING,
                    declared=", ".join(known),
                    used=", ".join(templates),
                )
            )
        return templates, warnings
    return (known or [DEFAULT_TEMPLATE]), warnings


def _columns(df: pd.DataFrame | SDRFDataFrame) -> list[tuple[str, pd.Series]]:
    """(name, values) of every column, repeated columns included."""
    frame = df.df if isinstance(df, SDRFDataFrame) else df
    if frame is None:
        return []
    # pandas renames repeated columns 'name.1', 'name.2'; report them under the header the file uses
    return [(re.sub(r"\]\.\d+$", "]", str(frame.columns[i])), frame.iloc[:, i]) for i in range(frame.shape[1])]


def validate_cell_conventions(df: pd.DataFrame | SDRFDataFrame) -> list[LogicError]:
    """Check the cell conventions every SDRF follows, whatever its templates."""
    # - Reserved words (not available, not applicable, anonymized, pooled) MUST be lowercase: an error.
    # - Key=value cells MUST list NT first, then AC, then any other keys: a warning, because many
    #   existing files write AC= first and every consumer reads the keys by name.
    errors: list[LogicError] = []
    for column, values in _columns(df):
        cells = values.dropna().astype(str).str.strip()
        cells = cells[cells != ""].drop_duplicates()
        lowered = cells.str.lower()
        for cell in cells[lowered.isin(RESERVED_WORDS) & (cells != lowered)]:
            errors.append(
                LogicError.from_code(
                    ErrorCode.RESERVED_WORD_CASE,
                    column=column,
                    value=cell,
                    error_type=logging.ERROR,
                    expected=cell.lower(),
                )
            )
        unordered = [cell for cell in cells if _KEY_VALUE_CELL.match(cell) and not _keys_in_order(cell)]
        if unordered:
            suggestion = "Write the cell as NT=<name>;AC=<accession>;<other keys>."
            if len(unordered) > 1:
                suggestion += f" {len(unordered)} distinct values in this column have this problem."
            errors.append(
                LogicError.from_code(
                    ErrorCode.KEY_VALUE_ORDER,
                    column=column,
                    value=unordered[0],
                    error_type=logging.WARNING,
                    suggestion=suggestion,
                )
            )
    return errors


def _keys_in_order(cell: str) -> bool:
    """True unless the cell has an NT key that is not first, or an AC key that does not follow NT."""
    keys = [part.split("=", 1)[0].strip().upper() for part in cell.split(";") if "=" in part]
    if "NT" not in keys:
        return True
    return keys[0] == "NT" and ("AC" not in keys or keys[1] == "AC")


class SchemaValidator:
    """Class for validating SDRF data against schemas."""

    def __init__(self, registry: SchemaRegistry):
        """Initialize the validator with a schema registry.

        Args:
            registry: SchemaRegistry instance containing loaded schemas
        """
        self.registry = registry

    def _create_validator_instance(
        self, validator_config: ValidatorConfig, skip_ontology: bool = False
    ) -> SDRFValidator | None:
        """Create a validator instance from a configuration.

        Args:
            validator_config: The validator configuration
            skip_ontology: If True, skip ontology validators

        Returns:
            A validator instance or None if skipped/unavailable
        """
        validator_name = validator_config.validator_name
        validator_params = validator_config.params

        if skip_ontology and validator_name == "ontology":
            logging.debug("Skipping ontology validator as requested by skip_ontology flag")
            return None

        validator_class = get_validator(validator_name)
        if not validator_class:
            if validator_name == "ontology" and not OLS_AVAILABLE:
                logging.warning(
                    "Ontology validator '%s' is not available because OLS dependencies are not installed. "
                    "Install them with: pip install sdrf-pipelines[ontology]",
                    validator_name,
                )
            else:
                logging.warning("Validator type '%s' not found in registry", validator_name)
            return None

        return validator_class(params=validator_params)

    def _apply_global_validators(
        self,
        df: pd.DataFrame | SDRFDataFrame,
        schema: SchemaDefinition,
        use_ols_cache_only: bool,
        skip_ontology: bool,
    ) -> list[LogicError]:
        """Apply global (schema-level) validators."""
        errors = []
        required_columns = [col.name for col in schema.columns if col.requirement == RequirementLevel.REQUIRED]
        # A replicate column may be left out, but once present every row needs a value
        required_columns += [col for col in REPLICATE_COLUMNS if col in df.columns and col not in required_columns]

        for validator_config in schema.validators:
            # Copy params to avoid mutating the original configuration
            params = {**validator_config.params, "use_ols_cache_only": use_ols_cache_only}
            if validator_config.validator_name == "empty_cells":
                params["required_columns"] = required_columns
                params["optional_columns"] = [col for col in df.columns if col not in required_columns]
            temp_config = ValidatorConfig(validator_name=validator_config.validator_name, params=params)
            validator = self._create_validator_instance(temp_config, skip_ontology=skip_ontology)
            if validator:
                errors.extend(validator.validate(df, column_name=None))
        return errors

    def _validate_required_columns(
        self, df: pd.DataFrame | SDRFDataFrame, schema: SchemaDefinition
    ) -> list[LogicError]:
        """Validate that all required columns are present."""
        errors = []
        required_columns = [col.name for col in schema.columns if col.requirement == RequirementLevel.REQUIRED]
        for col_name in required_columns:
            if col_name not in df.columns:
                errors.append(
                    LogicError.from_code(
                        ErrorCode.MISSING_REQUIRED_COLUMN,
                        column=col_name,
                        error_type=logging.ERROR,
                        suggestion=f"Add the column '{col_name}' to your SDRF file with appropriate values.",
                    )
                )
        return errors

    def _validate_replicate_columns(
        self, df: pd.DataFrame | SDRFDataFrame, schema: SchemaDefinition
    ) -> list[LogicError]:
        """Warn for each recommended replicate column that is absent from the file."""
        return [
            LogicError.from_code(
                ErrorCode.MISSING_RECOMMENDED_REPLICATE_COLUMN,
                column=col.name,
                error_type=logging.WARNING,
            )
            for col in schema.columns
            if col.name in REPLICATE_COLUMNS
            and col.requirement == RequirementLevel.RECOMMENDED
            and col.name not in df.columns
        ]

    def _validate_declared_versions(self, df: pd.DataFrame | SDRFDataFrame) -> list[LogicError]:
        """Warn when the file declares no versions, or a spec or backbone template version older than v2.0.0."""
        if not isinstance(df, SDRFDataFrame) or not df.metadata:
            return []
        errors: list[LogicError] = []
        spec_value = df.metadata.get_version()
        if not spec_value:
            errors.append(self._missing_declaration("comment[sdrf version]", "v2.0.0"))
        if not df.metadata.get_templates():
            errors.append(self._missing_declaration("comment[sdrf template]", "NT=ms-proteomics;VV=v2.0.0"))
        spec_version = _declared_version(spec_value)
        if spec_version and spec_version < CURRENT_SPEC_VERSION:
            detail = "legacy 1.0 format" if spec_version[:2] == (1, 0) else "pre-release of v2.0.0"
            errors.append(
                LogicError.from_code(
                    ErrorCode.SPEC_VERSION_OUTDATED,
                    column="comment[sdrf version]",
                    value=spec_value,
                    error_type=logging.WARNING,
                    detail=detail,
                )
            )
        seen: set[tuple[str, str]] = set()
        for declared in df.metadata.get_templates():
            name, value = declared.get("template"), declared.get("version")
            if name not in BACKBONE_TEMPLATES or not value or (name, value) in seen:
                continue
            seen.add((name, value))
            version = _declared_version(value)
            if version and version < CURRENT_SPEC_VERSION:
                errors.append(
                    LogicError.from_code(
                        ErrorCode.TEMPLATE_VERSION_OUTDATED,
                        column="comment[sdrf template]",
                        value=value,
                        error_type=logging.WARNING,
                        template=name,
                    )
                )
        return errors

    @staticmethod
    def _missing_declaration(column: str, example: str) -> LogicError:
        return LogicError.from_code(
            ErrorCode.MISSING_VERSION_DECLARATION,
            column=column,
            error_type=logging.WARNING,
            suggestion=f"Add the column '{column}', e.g. '{example}'.",
        )

    def _apply_column_validators(
        self,
        column_series: pd.Series,
        column_def: ColumnDefinition,
        use_ols_cache_only: bool,
        skip_ontology: bool,
    ) -> list[LogicError]:
        """Apply validators to a specific column."""
        errors = []
        for validator_config in column_def.validators:
            # Copy params to avoid mutating the original configuration
            params = {
                **validator_config.params,
                "use_ols_cache_only": use_ols_cache_only,
                "allow_not_applicable": column_def.allow_not_applicable,
                "allow_not_available": column_def.allow_not_available,
                "allow_pooled": column_def.allow_pooled,
                "allow_anonymized": column_def.allow_anonymized,
            }
            temp_config = ValidatorConfig(validator_name=validator_config.validator_name, params=params)
            validator = self._create_validator_instance(temp_config, skip_ontology=skip_ontology)
            if validator:
                col_errors = validator.validate(column_series, column_name=column_def.name)
                errors.extend(col_errors)
        return errors

    def _validate_not_applicable_values(
        self, column_series: pd.Series, column_def: ColumnDefinition
    ) -> list[LogicError]:
        """Validate that 'not applicable' values are allowed for this column."""
        errors = []
        if not column_def.allow_not_applicable:
            str_series = column_series.fillna("").astype(str)
            not_applicable_values = str_series[str_series.str.strip().str.lower() == NOT_APPLICABLE]
            if not not_applicable_values.empty:
                errors.append(
                    LogicError.from_code(
                        ErrorCode.NOT_APPLICABLE_NOT_ALLOWED,
                        column=column_def.name,
                        error_type=logging.ERROR,
                        suggestion=(
                            "This column requires a real value. If the information is truly not applicable, "
                            "consider using a different template or contact the data submitters."
                        ),
                    )
                )
        return errors

    def _validate_not_available_values(
        self, column_series: pd.Series, column_def: ColumnDefinition
    ) -> list[LogicError]:
        """Validate that 'not available' values are allowed for this column."""
        errors = []
        if not column_def.allow_not_available:
            str_series = column_series.fillna("").astype(str)
            not_available_values = str_series[str_series.str.strip().str.lower() == NOT_AVAILABLE]
            if not not_available_values.empty:
                errors.append(
                    LogicError.from_code(
                        ErrorCode.NOT_AVAILABLE_NOT_ALLOWED,
                        column=column_def.name,
                        error_type=logging.ERROR,
                        suggestion=(
                            "Please provide actual values for this column. 'Not available' is not accepted. "
                            "If the data is truly unavailable, contact the data submitters."
                        ),
                    )
                )
        return errors

    def _process_column_validation(
        self,
        df: pd.DataFrame | SDRFDataFrame,
        column_def: ColumnDefinition,
        use_ols_cache_only: bool,
        skip_ontology: bool,
    ) -> list[LogicError]:
        """Process validation for a single column."""
        errors: list[LogicError] = []
        if column_def.name in df.columns:
            column_data = df[column_def.name]
            # Ensure we have a Series, not a DataFrame (can happen with duplicate column names)
            column_series: pd.Series = column_data if isinstance(column_data, pd.Series) else column_data.iloc[:, 0]

            errors.extend(self._apply_column_validators(column_series, column_def, use_ols_cache_only, skip_ontology))
            errors.extend(self._validate_not_applicable_values(column_series, column_def))
            errors.extend(self._validate_not_available_values(column_series, column_def))

        return errors

    def validate(
        self,
        df: pd.DataFrame | SDRFDataFrame,
        schema_name: str,
        use_ols_cache_only: bool = False,
        skip_ontology: bool = False,
        strict_ontology: bool = False,
    ) -> list[LogicError]:
        """Validate a DataFrame against a schema.

        Args:
            df: The DataFrame to validate
            schema_name: Name of the schema to validate against
            use_ols_cache_only: If True, use only cached OLS data
            skip_ontology: If True, skip ontology term validation
            strict_ontology: If True, report every term that is not found in the column's ontologies as an
                error, also where the template or an offline lookup (use_ols_cache_only) would report a warning
        Returns:
            List of validation errors
        """
        schema = self.registry.get_schema(schema_name)
        if not schema:
            raise ValueError(f"Schema '{schema_name}' not found in registry")
        return self.validate_schema(df, schema, use_ols_cache_only, skip_ontology, strict_ontology)

    def validate_templates(
        self,
        df: pd.DataFrame | SDRFDataFrame,
        schema_names: list[str] | tuple[str, ...],
        use_ols_cache_only: bool = False,
        skip_ontology: bool = False,
        strict_ontology: bool = False,
    ) -> list[LogicError]:
        """Validate a DataFrame against several schemas used together, and return all their findings.

        Each schema is applied as it stands in the combination (see SchemaRegistry.effective_schemas):
        exclusions between templates are honoured, and a duplicate check one template relaxes is not
        reapplied in its stricter inherited form by another.
        """
        errors: list[LogicError] = []
        for schema in self.registry.effective_schemas(list(schema_names)).values():
            errors.extend(self.validate_schema(df, schema, use_ols_cache_only, skip_ontology, strict_ontology))
        return errors

    def validate_schema(
        self,
        df: pd.DataFrame | SDRFDataFrame,
        schema: SchemaDefinition,
        use_ols_cache_only: bool = False,
        skip_ontology: bool = False,
        strict_ontology: bool = False,
    ) -> list[LogicError]:
        """Validate a DataFrame against a schema definition (see validate)."""
        errors: list[LogicError] = []

        errors.extend(self._apply_global_validators(df, schema, use_ols_cache_only, skip_ontology))
        errors.extend(self._validate_required_columns(df, schema))
        errors.extend(self._validate_declared_versions(df))
        errors.extend(validate_cell_conventions(df))
        errors.extend(self._validate_replicate_columns(df, schema))

        for column_def in schema.columns:
            errors.extend(self._process_column_validation(df, column_def, use_ols_cache_only, skip_ontology))

        if strict_ontology:
            for error in errors:
                if error.error_code == ErrorCode.ONTOLOGY_TERM_NOT_FOUND:
                    error.error_type = logging.ERROR

        return errors

    def validate_with_multiple_schemas(self, df: pd.DataFrame, schema_names: list[str]) -> dict[str, list[LogicError]]:
        """Validate a DataFrame against multiple schemas.

        Args:
            df: The DataFrame to validate
            schema_names: List of schema names to validate against

        Returns:
            Dict mapping schema names to their validation errors
        """
        results = {}
        for schema_name in schema_names:
            try:
                errors = self.validate(df, schema_name)
                results[schema_name] = errors
            except Exception as e:
                logging.error("Error validating against schema '%s': %s", schema_name, e)
                results[schema_name] = [
                    LogicError.from_code(
                        ErrorCode.VALIDATION_ERROR,
                        message=str(e),
                        error_type=logging.ERROR,
                    )
                ]

        return results

    def validate_with_best_schema(self, df: pd.DataFrame) -> dict[str, Any]:
        """Validate a DataFrame and determine the best matching schema.

        Args:
            df: The DataFrame to validate

        Returns:
            Dict with 'best_schema', 'errors', and 'all_results'
        """
        all_results = {}
        schema_scores = {}

        for schema_name in self.registry.get_schema_names():
            errors = self.validate(df, schema_name)
            all_results[schema_name] = errors
            schema_scores[schema_name] = len(errors)

        if not schema_scores:
            return {"best_schema": None, "errors": [], "all_results": {}}

        best_schema = min(schema_scores.items(), key=lambda x: x[1])[0]

        return {
            "best_schema": best_schema,
            "errors": all_results[best_schema],
            "all_results": all_results,
        }
