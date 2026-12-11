"""Schema registry for loading and managing SDRF schema definitions."""

import copy
import json
import logging
import os
import re
from collections import OrderedDict
from typing import Any

import yaml

from sdrf_pipelines.sdrf.schemas.models import (
    ColumnDefinition,
    MergeStrategy,
    SchemaDefinition,
    ValidatorConfig,
)
from sdrf_pipelines.sdrf.schemas.utils import merge_column_defs

_YAML_INT = "tag:yaml.org,2002:int"
_YAML_FLOAT = "tag:yaml.org,2002:float"


class TemplateLoader(yaml.SafeLoader):  # pylint: disable=too-many-ancestors
    """Safe YAML loader that reads plain numbers the YAML 1.2 way."""

    # PyYAML follows YAML 1.1, where ``50:1`` is a base-60 integer (3001) and ``1_000`` is 1000. Template
    # values such as cross-linker ratios must stay strings, so only decimal, octal (0o) and hex (0x)
    # integers and plain decimal floats are resolved as numbers. Zero-padded integers such as ``09`` or
    # ``010`` stay strings: YAML 1.1 would read them as octal, or fail on ``09``.


TemplateLoader.yaml_implicit_resolvers = {
    first: [(tag, regexp) for tag, regexp in resolvers if tag not in (_YAML_INT, _YAML_FLOAT)]
    for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
TemplateLoader.add_implicit_resolver(
    _YAML_INT, re.compile(r"^(?:[-+]?(?:0|[1-9][0-9]*)|0o[0-7]+|0x[0-9a-fA-F]+)$"), list("-+0123456789")
)
TemplateLoader.add_implicit_resolver(
    _YAML_FLOAT,
    re.compile(
        r"^(?:[-+]?(?:\.[0-9]+|[0-9]+\.[0-9]*)(?:[eE][-+]?[0-9]+)?|[-+]?[0-9]+[eE][-+]?[0-9]+"
        r"|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$"
    ),
    list("-+0123456789."),
)


def parse_extends(extends_value: str | None) -> tuple[str | None, str | None]:
    """Parse an extends field into (template_name, version_constraint).

    Supports:
      - "ms-proteomics"                     -> ("ms-proteomics", None)               # latest
      - "ms-proteomics@1.1.0"              -> ("ms-proteomics", "1.1.0")             # exact
      - "ms-proteomics@>=1.1.0"            -> ("ms-proteomics", ">=1.1.0")           # lower bound
      - "ms-proteomics@>=1.1.0,<2.0.0"    -> ("ms-proteomics", ">=1.1.0,<2.0.0")   # range
    """
    if not extends_value:
        return None, None
    if "@" in extends_value:
        name, constraint = extends_value.split("@", 1)
        return name.strip(), constraint.strip()
    return extends_value.strip(), None


def _parse_version_tuple(version_str: str) -> tuple[int, ...]:
    """Parse a version string like '1.1.0' into a tuple of ints for comparison."""
    parts = re.match(r"^(\d+)(?:\.(\d+))?(?:\.(\d+))?", version_str)
    if not parts:
        return (0,)
    return tuple(int(p) for p in parts.groups() if p is not None)


def _parse_range_constraint(constraint: str) -> tuple[tuple[int, ...], tuple[int, ...] | None] | None:
    """Parse a range constraint into (lower_bound, upper_bound).

    Supports:
      - '>=1.1.0'          -> lower bound only (no upper limit)
      - '>=1.1.0,<2.0.0'  -> lower and upper bound

    Returns:
        Tuple of (lower_bound_inclusive, upper_bound_exclusive_or_None),
        or None if the constraint is not a valid range.
    """
    parts = [p.strip() for p in constraint.split(",")]
    lower = None
    upper = None
    for part in parts:
        if part.startswith(">="):
            lower = _parse_version_tuple(part[2:])
        elif part.startswith("<"):
            upper = _parse_version_tuple(part[1:])
    if lower is not None:
        return lower, upper
    return None


def resolve_version_constraint(constraint: str, available_versions: list[str]) -> str | None:
    """Resolve a version constraint against available versions.

    Args:
        constraint: Version constraint string:
            - "1.1.0"              -> exact match
            - ">=1.1.0"           -> lower bound only (latest >= 1.1.0)
            - ">=1.1.0,<2.0.0"   -> range (>= lower, < upper)
        available_versions: List of available version strings

    Returns:
        Best matching version string, or None if no match.
    """
    if not available_versions:
        return None

    range_bounds = _parse_range_constraint(constraint)
    if range_bounds:
        lower, upper = range_bounds
        candidates = []
        for v in available_versions:
            v_parts = _parse_version_tuple(v)
            if v_parts >= lower and (upper is None or v_parts < upper):
                candidates.append((v_parts, v))

        if candidates:
            candidates.sort(reverse=True)
            return candidates[0][1]
        return None
    else:
        # Exact match
        if constraint in available_versions:
            return constraint
        return None


def default_schema_dir() -> str:
    """Return the location of the bundled templates (the sdrf-templates submodule)."""
    current_dir = os.path.dirname(os.path.abspath(__file__))
    # Go up one level from schemas/ to sdrf/, then into sdrf-templates
    return os.path.join(os.path.dirname(current_dir), "sdrf-templates")


class TemplatesNotFoundError(FileNotFoundError):
    """Raised when the bundled SDRF templates (sdrf-templates submodule) are missing or empty."""


def _templates_not_found_message(schema_dir: str) -> str:
    return (
        f"No SDRF templates found in {schema_dir}. The templates are provided by the sdrf-templates "
        "git submodule; if you are working from a git checkout, clone it with "
        "'git clone --recurse-submodules' or run 'git submodule update --init' and reinstall the package."
    )


class SchemaRegistry:
    """Registry for SDRF schema definitions.

    Loads schemas from the sdrf-templates submodule by default. The templates
    follow a versioned directory structure: {template_name}/{version}/{template_name}.yaml
    """

    def __init__(
        self,
        schema_dir: str | None = None,
        use_versioned: bool = True,
        template_versions: dict[str, str] | None = None,
    ):
        """Initialize the schema registry.

        Args:
            schema_dir: Path to schema directory. If None, uses default location (sdrf-templates submodule).
            use_versioned: If True (default), load from versioned sdrf-templates structure.
            template_versions: Dict mapping template names to specific versions.
                             If None, uses latest versions from templates.yaml manifest.
        """
        self.schemas: dict[str, SchemaDefinition] = {}
        self.raw_schema_data: dict[str, dict[str, Any]] = {}
        self.use_versioned = use_versioned
        self.template_versions = template_versions or {}
        self.manifest: dict[str, Any] = {}
        self._available_versions: dict[str, list[str]] = {}

        self._uses_default_dir = schema_dir is None
        if schema_dir is None:
            schema_dir = default_schema_dir()
            if not use_versioned:
                logging.warning(
                    "use_versioned=False is deprecated. "
                    "Templates are now loaded from sdrf-templates submodule by default."
                )
        self.schema_dir = schema_dir

        if schema_dir:
            self.load_schemas()

    def _load_schema_file(self, schema_path: str) -> dict[str, Any]:
        """Load a schema file and return the raw data."""
        with open(schema_path, encoding="utf-8") as f:
            if schema_path.endswith(".json"):
                data = json.load(f)
            else:
                data = yaml.load(f, Loader=TemplateLoader)  # nosec B506 - TemplateLoader is a SafeLoader
        self._normalize_validator_params(data)
        return data

    def _normalize_validator_params(self, obj: Any) -> None:
        """Normalize validators with null params to use an empty dict."""
        if isinstance(obj, dict):
            if "validator_name" in obj and obj.get("params") is None:
                obj["params"] = {}
            for value in obj.values():
                self._normalize_validator_params(value)
        elif isinstance(obj, list):
            for item in obj:
                self._normalize_validator_params(item)

    def _load_manifest(self) -> dict[str, Any]:
        """Load the templates.yaml manifest file."""
        manifest_path = os.path.join(self.schema_dir, "templates.yaml")
        if os.path.exists(manifest_path):
            return self._load_schema_file(manifest_path)
        return {}

    def _get_template_version(self, template_name: str, constraint: str | None = None) -> str | None:
        """Get the version to use for a template.

        Args:
            template_name: Name of the template.
            constraint: Optional version constraint (e.g., "1.1.0", "~1.1").
                       If None, uses user-specified version or manifest latest.
        """
        if constraint:
            available = self._available_versions.get(template_name, [])
            resolved = resolve_version_constraint(constraint, available)
            if resolved:
                return resolved
            logging.warning(
                "Version constraint '%s' for template '%s' matched no available version. "
                "Available: %s. Falling back to latest.",
                constraint,
                template_name,
                available,
            )

        if template_name in self.template_versions:
            return self.template_versions[template_name]

        if self.manifest and "templates" in self.manifest:
            template_info = self.manifest["templates"].get(template_name, {})
            return template_info.get("latest")

        return None

    def _scan_available_versions(self) -> dict[str, list[str]]:
        """Scan the schema directory and return available versions per template."""
        available: dict[str, list[str]] = {}
        for template_name in os.listdir(self.schema_dir):
            template_dir = os.path.join(self.schema_dir, template_name)
            if not os.path.isdir(template_dir) or template_name.startswith(".") or template_name == "scripts":
                continue
            version_dirs = [d for d in os.listdir(template_dir) if os.path.isdir(os.path.join(template_dir, d))]
            if version_dirs:
                available[template_name] = sorted(version_dirs)
        return available

    def _load_versioned_schemas(self):
        """Load schemas from versioned directory structure (sdrf-templates format)."""
        self.manifest = self._load_manifest()
        self._available_versions = self._scan_available_versions()

        for template_name, versions in self._available_versions.items():
            version = self._get_template_version(template_name)
            if version is None:
                version = versions[-1] if versions else None
            if version is None:
                continue

            template_dir = os.path.join(self.schema_dir, template_name)
            version_dir = os.path.join(template_dir, version)
            schema_file = os.path.join(version_dir, f"{template_name}.yaml")

            if os.path.exists(schema_file):
                self.raw_schema_data[template_name] = self._load_schema_file(schema_file)
                logging.info("Loaded template '%s' version '%s'", template_name, version)

    def _load_flat_schemas(self):
        """Load schemas from flat directory structure (original format)."""
        for filename in os.listdir(self.schema_dir):
            if filename.endswith((".json", ".yaml", ".yml")):
                schema_name = os.path.splitext(filename)[0]
                schema_path = os.path.join(self.schema_dir, filename)
                self.raw_schema_data[schema_name] = self._load_schema_file(schema_path)

    def load_schemas(self):
        """Load all schemas from the schema directory."""
        if not os.path.exists(self.schema_dir):
            if self._uses_default_dir:
                raise TemplatesNotFoundError(_templates_not_found_message(self.schema_dir))
            raise FileNotFoundError(f"Schema directory not found: {self.schema_dir}")

        if self.use_versioned:
            self._load_versioned_schemas()
        else:
            self._load_flat_schemas()

        # A custom schema_dir may legitimately be empty (schemas can be added with add_schema), but the
        # bundled templates directory is only empty when the git submodule was not checked out.
        if self._uses_default_dir and not self.raw_schema_data:
            raise TemplatesNotFoundError(_templates_not_found_message(self.schema_dir))

        for schema_name, raw_data in self.raw_schema_data.items():
            processed_schema = self._process_schema_inheritance(schema_name, raw_data)
            schema = SchemaDefinition(**processed_schema)
            self.schemas[schema_name] = schema
            logging.info("Added schema '%s' to registry", schema_name)

    def _process_schema_inheritance(self, schema_name: str, schema_data: dict[str, Any]) -> dict[str, Any]:
        """Process schema inheritance by merging with parent schemas.

        The extends field supports version constraints:
          - "ms-proteomics"                   -> use the already-loaded version (latest)
          - "ms-proteomics@1.1.0"             -> require exact version 1.1.0
          - "ms-proteomics@>=1.1.0"           -> require version >= 1.1.0
          - "ms-proteomics@>=1.1.0,<2.0.0"   -> require version in range [1.1.0, 2.0.0)

        When a version constraint is specified and the loaded version doesn't match,
        the correct version is loaded on demand.
        """
        processed_data = schema_data.copy()

        extends_raw = schema_data.get("extends")
        if extends_raw:
            parent_name, version_constraint = parse_extends(extends_raw)
            if parent_name is None:
                raise ValueError(f"Schema '{schema_name}' has invalid extends value: '{extends_raw}'")

            # If a version constraint is specified, we may need to load a specific version
            if version_constraint and self.use_versioned:
                resolved_version = self._get_template_version(parent_name, version_constraint)
                if resolved_version:
                    self._ensure_template_loaded(parent_name, resolved_version)

            if parent_name not in self.raw_schema_data:
                raise ValueError(f"Schema '{schema_name}' extends non-existent schema '{parent_name}'")

            parent_schema = self._process_schema_inheritance(parent_name, self.raw_schema_data[parent_name])
            processed_data = self._merge_schemas(parent_schema, processed_data)

        return processed_data

    def _ensure_template_loaded(self, template_name: str, version: str) -> None:
        """Load a specific version of a template if not already loaded."""
        template_dir = os.path.join(self.schema_dir, template_name)
        version_dir = os.path.join(template_dir, version)
        schema_file = os.path.join(version_dir, f"{template_name}.yaml")

        if os.path.exists(schema_file):
            self.raw_schema_data[template_name] = self._load_schema_file(schema_file)
            logging.info("Loaded template '%s' version '%s' (version-pinned)", template_name, version)

    def _merge_basic_properties(self, result: dict[str, Any], child_schema: dict[str, Any]) -> None:
        """Merge basic properties from child schema."""
        # The template's own metadata (excludes, layer, ...) must survive inheritance: without it,
        # metaproteomics lost its exclusion of sample-metadata (#333).
        for key in ["name", "description", "version", "usable_alone", "layer", "mutually_exclusive_with", "excludes"]:
            if key in child_schema:
                result[key] = child_schema[key]

    def _merge_schema_validators(self, result: dict[str, Any], child_schema: dict[str, Any]) -> None:
        """Merge validators from child schema, replacing validators with the same name."""
        if "validators" not in child_schema:
            return

        existing_validators = {}
        for i, v in enumerate(result.get("validators", [])):
            existing_validators[v["validator_name"]] = i

        for child_validator in child_schema["validators"]:
            validator_name = child_validator["validator_name"]
            if validator_name in existing_validators:
                idx = existing_validators[validator_name]
                result["validators"][idx] = child_validator
            else:
                result["validators"].append(child_validator)
                existing_validators[validator_name] = len(result["validators"]) - 1

    def _ensure_column_defaults(self, columns: list[dict[str, Any]]) -> None:
        """Ensure columns have default values for allow_not_applicable and allow_not_available."""
        for col in columns:
            if "allow_not_applicable" not in col:
                col["allow_not_applicable"] = False
            if "allow_not_available" not in col:
                col["allow_not_available"] = False

    def _merge_column_validators(
        self, merged_col: dict[str, Any], parent_col: dict[str, Any], child_col: dict[str, Any]
    ) -> None:
        """Merge validators for a single column.

        If the child defines validators, they fully replace the parent's validators
        for that column. The child is intentionally overriding validation behavior.
        """
        if "validators" in child_col:
            merged_col["validators"] = list(child_col["validators"])

    def _merge_single_column(self, parent_col: dict[str, Any], child_col: dict[str, Any]) -> dict[str, Any]:
        """Merge a single column definition from parent and child."""
        merged_col = parent_col.copy()
        merged_col.update(child_col)

        for key in ["allow_not_applicable", "allow_not_available"]:
            if key in child_col:
                merged_col[key] = child_col[key]

        self._merge_column_validators(merged_col, parent_col, child_col)
        return merged_col

    def _merge_columns(self, result: dict[str, Any], child_schema: dict[str, Any]) -> None:
        """Merge columns from child schema into result."""
        self._ensure_column_defaults(result["columns"])

        if "columns" not in child_schema:
            return

        if "columns" not in result:
            result["columns"] = []

        parent_columns_by_name = {col["name"]: (i, col) for i, col in enumerate(result["columns"])}

        for child_col in child_schema["columns"]:
            col_name = child_col["name"]
            if col_name in parent_columns_by_name:
                idx, parent_col = parent_columns_by_name[col_name]
                merged_col = self._merge_single_column(parent_col, child_col)
                result["columns"][idx] = merged_col
            else:
                result["columns"].append(child_col)

    def _merge_schemas(self, parent_schema: dict[str, Any], child_schema: dict[str, Any]) -> dict[str, Any]:
        """Merge parent and child schemas."""
        result = copy.deepcopy(parent_schema)

        self._merge_basic_properties(result, child_schema)
        self._merge_schema_validators(result, child_schema)
        self._merge_columns(result, child_schema)

        result["extends"] = child_schema.get("extends")
        return result

    def add_schema(self, schema_name: str, schema_data: dict[str, Any]):
        """Add a schema to the registry from a dictionary."""
        self.raw_schema_data[schema_name] = schema_data
        processed_data = self._process_schema_inheritance(schema_name, schema_data)
        schema = SchemaDefinition(**processed_data)
        self.schemas[schema_name] = schema
        logging.info("Added schema '%s' to registry", schema_name)

    def get_schema(self, schema_name: str) -> SchemaDefinition | None:
        """Get a schema by name."""
        return self.schemas.get(schema_name)

    def get_schema_names(self) -> list[str]:
        """Get all schema names in the registry."""
        return list(self.schemas.keys())

    def _categorize_column(self, col_name: str, col: ColumnDefinition, sections: dict[str, OrderedDict]) -> None:
        """Categorize a column into the appropriate section."""
        if col_name.startswith("characteristics["):
            section = "characteristics"
        elif col_name.startswith("comment["):
            section = "comment"
        elif col_name.startswith("factor value["):
            section = "factor value"
        elif col_name.startswith("source name"):
            section = "source name"
        else:
            section = "special"

        if col_name not in sections[section]:
            sections[section][col_name] = []
        sections[section][col_name].append(col)

    def _collect_columns_from_schemas(self, schema_names: list[str], sections: dict[str, OrderedDict]) -> None:
        """Collect columns from all schemas into sections."""
        seen_columns = set()
        for schema_name in schema_names:
            schema = self.get_schema(schema_name)
            if schema:
                for col in schema.columns:
                    if col.name not in seen_columns:
                        seen_columns.add(col.name)
                        self._categorize_column(col.name, col, sections)

    def _merge_section_columns(self, sections: dict[str, OrderedDict], strategy: MergeStrategy) -> None:
        """Merge columns within each section."""
        for section in sections:
            if sections[section]:
                for col_name in sections[section]:
                    if len(sections[section][col_name]) == 1:
                        sections[section][col_name] = sections[section][col_name][0]
                    else:
                        merged_col = merge_column_defs(sections[section][col_name], strategy=strategy)
                        sections[section][col_name] = merged_col

    def _build_ordered_columns(self, sections: dict[str, OrderedDict]) -> list[str]:
        """Build an ordered list of column names from sections."""
        ordered_columns = []
        for section in ["source name", "characteristics", "special", "comment", "factor value"]:
            for col_name in sections[section]:
                ordered_columns.append(col_name)
        return ordered_columns

    def _get_excluded_templates(self, schema_names: list[str]) -> set[str]:
        """Get all templates that should be excluded based on the schemas being combined.

        Args:
            schema_names: List of schema names being combined

        Returns:
            Set of excluded template names
        """
        excluded = set()
        for schema_name in schema_names:
            schema = self.get_schema(schema_name)
            if schema and schema.excludes:
                # The excludes field contains a dict with 'templates' key that lists excluded templates
                templates_to_exclude = schema.excludes.get("templates", [])
                if isinstance(templates_to_exclude, list):
                    excluded.update(templates_to_exclude)
        return excluded

    def _get_template_columns(self, template_name: str) -> set[str]:
        """Get all column names defined in a template (including inherited columns).

        Args:
            template_name: Name of the template

        Returns:
            Set of column names defined in this template
        """
        if template_name not in self.raw_schema_data:
            return set()

        # Get the raw schema data (before inheritance processing)
        raw_schema = self.raw_schema_data[template_name]
        columns = set()

        # Collect columns from this template
        if "columns" in raw_schema:
            for col_def in raw_schema["columns"]:
                if "name" in col_def:
                    columns.add(col_def["name"])

        # Also collect columns from parent templates
        extends = raw_schema.get("extends")
        if extends:
            parent_name, _ = parse_extends(extends)
            if parent_name:
                parent_columns = self._get_template_columns(parent_name)
                columns.update(parent_columns)

        return columns

    def template_chain(self, template_name: str) -> list[str]:
        """The template and its ancestors, nearest first (e.g. ['human', 'sample-metadata', 'base'])."""
        chain: list[str] = []
        name: str | None = template_name
        while name and name in self.raw_schema_data and name not in chain:
            chain.append(name)
            name, _ = parse_extends(self.raw_schema_data[name].get("extends"))
        return chain

    def _own_columns(self, template_name: str) -> set[str]:
        raw = self.raw_schema_data.get(template_name, {})
        return {col["name"] for col in raw.get("columns", []) or [] if isinstance(col, dict) and "name" in col}

    def _own_validator_names(self, template_name: str) -> set[str]:
        raw = self.raw_schema_data.get(template_name, {})
        return {v["validator_name"] for v in raw.get("validators", []) or [] if isinstance(v, dict)}

    def effective_schemas(self, schema_names: list[str]) -> dict[str, SchemaDefinition]:
        """Each schema as it applies when the given schemas are used together."""
        # - Columns that come only from a template another schema excludes (``excludes.templates``) are
        #   dropped (#333): ms-proteomics + metaproteomics does not require sample-metadata's columns.
        # - A schema-level validator inherited from a shared ancestor is replaced by the version a schema in
        #   the set declares closer to itself (#354): ms-proteomics' duplicate check, which adds
        #   comment[label], applies instead of the base check that human and cell-lines inherit.
        #
        # With one schema, or none of these situations, the schemas are returned unchanged.
        schemas = {name: self.get_schema(name) for name in schema_names}
        missing = [name for name, schema in schemas.items() if schema is None]
        if missing:
            raise ValueError(f"Schema '{missing[0]}' not found in registry")
        if len(schema_names) < 2:
            return {name: schema for name, schema in schemas.items() if schema is not None}

        excluded = self._get_excluded_templates(schema_names) - set(schema_names)
        allowed: set[str] = set()
        for name in schema_names:
            for ancestor in self.template_chain(name):
                if ancestor in excluded:
                    break
                allowed |= self._own_columns(ancestor)
        dropped: set[str] = set()
        for name in excluded:
            for ancestor in self.template_chain(name):
                dropped |= self._own_columns(ancestor)
        dropped -= allowed

        # For each validator name, the schema that declares it nearest to itself
        nearest: dict[str, tuple[int, ValidatorConfig]] = {}
        for name in schema_names:
            chain = self.template_chain(name)
            schema = schemas[name]
            assert schema is not None  # nosec B101 - checked above
            for validator in schema.validators:
                depth = next(
                    (i for i, t in enumerate(chain) if validator.validator_name in self._own_validator_names(t)),
                    len(chain),
                )
                current = nearest.get(validator.validator_name)
                if current is None or depth < current[0]:
                    nearest[validator.validator_name] = (depth, validator)

        result: dict[str, SchemaDefinition] = {}
        for name, schema in schemas.items():
            assert schema is not None  # nosec B101 - checked above
            chain = self.template_chain(name)
            validators = []
            for validator in schema.validators:
                own_depth = next(
                    (i for i, t in enumerate(chain) if validator.validator_name in self._own_validator_names(t)),
                    len(chain),
                )
                depth, nearest_validator = nearest[validator.validator_name]
                validators.append(nearest_validator if depth < own_depth else validator)
            columns = [col for col in schema.columns if col.name not in dropped]
            result[name] = schema.model_copy(update={"validators": validators, "columns": columns})
        return result

    def compile_columns_from_schemas(
        self, schema_names: list[str], strategy: MergeStrategy = MergeStrategy.COMBINE
    ) -> tuple[list[str], dict[str, OrderedDict[str, ColumnDefinition]]]:
        """Compile a unique list of columns from multiple schemas.

        Args:
            schema_names: List of schema names to compile columns from
            strategy: Strategy for merging column definitions

        Returns:
            Tuple of (ordered list of column names, dict of sections with column definitions)
        """
        sections: dict[str, Any] = {
            "source name": OrderedDict(),
            "characteristics": OrderedDict(),
            "special": OrderedDict(),
            "comment": OrderedDict(),
            "factor value": OrderedDict(),
        }

        self._collect_columns_from_schemas(schema_names, sections)
        self._merge_section_columns(sections, strategy)
        ordered_columns = self._build_ordered_columns(sections)

        return ordered_columns, sections

    def combine_schemas(
        self, schema_names: list[str], strategy: MergeStrategy = MergeStrategy.COMBINE
    ) -> SchemaDefinition:
        """Combine multiple schemas into one, merging columns and validators.

        Args:
            schema_names: List of schema names to combine
            strategy: Strategy for merging column definitions

        Returns:
            Combined SchemaDefinition
        """
        if not schema_names:
            raise ValueError("No schema names provided for combination")

        base_schema = self.get_schema(schema_names[0])
        if not base_schema:
            raise ValueError(f"Schema '{schema_names[0]}' not found in registry")

        combined_schema = SchemaDefinition(
            name="CombinedSchema",
            description="Combined schema from: " + ", ".join(schema_names),
            validators=[],
            columns=[],
        )

        existing_validators = {}
        for schema_name in schema_names:
            schema = self.get_schema(schema_name)
            if schema:
                for v in schema.validators:
                    if v.validator_name not in existing_validators:
                        existing_validators[v.validator_name] = v
                        combined_schema.validators.append(v)
            else:
                raise ValueError(f"Schema '{schema_name}' not found in registry")

        # Get all columns from combined schemas
        _, merge_column_definitions = self.compile_columns_from_schemas(schema_names, strategy)

        # Get all templates that should be excluded
        excluded_templates = self._get_excluded_templates(schema_names)

        # Collect columns that should be excluded
        excluded_columns = set()
        for excluded_template in excluded_templates:
            excluded_columns.update(self._get_template_columns(excluded_template))

        # Build final columns list, excluding columns from excluded templates
        columns = []
        for section in ["source name", "characteristics", "special", "comment", "factor value"]:
            for col_name in merge_column_definitions[section]:
                if col_name not in excluded_columns:
                    columns.append(merge_column_definitions[section][col_name])

        combined_schema.columns = columns

        return combined_schema
