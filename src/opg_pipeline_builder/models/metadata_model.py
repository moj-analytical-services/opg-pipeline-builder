import json
from collections import Counter
from logging import getLogger
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationInfo,
    field_validator,
    model_validator,
)

from opg_pipeline_builder.constants import (
    ALLOWED_DATA_TYPES,
    ALLOWED_ETL_STAGES,
    ALLOWED_FILE_FORMATS,
    ALLOWED_SEMANTIC_TYPES,
    ALLOWED_VALUE_FORMATS,
)
from opg_pipeline_builder.logging.log import ModuleLogger
from opg_pipeline_builder.models import modelling_exceptions as exc
from opg_pipeline_builder.models.utils import field_name, table_name
from opg_pipeline_builder.validation.validators import is_valid_identifier

log = ModuleLogger(logger=getLogger(__name__), process="Metadata validation")


class Column(BaseModel):
    """Pydantic model representing a column that exists in the metadata for a specific table."""

    model_config = ConfigDict(extra="forbid")

    column_name: str = Field(validation_alias=AliasChoices("column_name", "name"))
    description: str = ""
    semantic_type: str
    etl_stages: list[str]
    sensitive: bool = True
    is_composite_key: bool = False
    is_partition: bool = False
    input_data_type: Any
    output_data_type: Any
    input_value_format: str = ""
    output_value_format: str = ""
    regex_pattern: str = ""
    nullable: bool = False
    allowed_values: list[Any] | None = None
    default_value: Any | None = None

    _table_name: str = PrivateAttr(default="")

    @field_validator("column_name")
    @classmethod
    def _validate_column_name(cls, value: str, info: ValidationInfo) -> str:
        """Validate that the column name is a valid SQL/Athena identifier."""
        err = is_valid_identifier(value)
        if err:
            err = f"Column name '{value}' is not a valid SQL/Athena identifier: {err}"
            log.error(err, table=table_name(info), field=field_name(info))
            raise exc.InvalidColumnNameError(err)

        return value

    @field_validator("semantic_type")
    @classmethod
    def _validate_semantic_type(cls, value: str, info: ValidationInfo) -> str:
        """Check the provided semantic type is valid."""
        if value in ALLOWED_SEMANTIC_TYPES:
            return value

        err = f"Semantic type '{value}' is not in the ALLOWED_SEMANTIC_TYPES constant"
        log.error(err, table=table_name(info), field=field_name(info))
        raise exc.InvalidSemanticTypeError(err)

    @field_validator("etl_stages")
    @classmethod
    def _validate_etl_stage(cls, value: list[str], info: ValidationInfo) -> list[str]:
        """Check the provided ETL stage is valid and not empty."""
        if not value:
            err = "ETL stages list cannot be empty"
            log.error(err, table=table_name(info), field=field_name(info))
            raise exc.InvalidStageError(err)

        for stage in value:
            if stage not in ALLOWED_ETL_STAGES:
                err = f"ETL stage '{stage}' is not in the ALLOWED_ETL_STAGES constant"
                log.error(err, table=table_name(info), field=field_name(info))
                raise exc.InvalidStageError(err)
        return value

    @field_validator("input_data_type", "output_data_type", mode="before")
    @classmethod
    def _validate_data_type(cls, value: str, info: ValidationInfo) -> Any:
        """Convert supported JSON type names to Python type objects."""
        data_type = ALLOWED_DATA_TYPES.get(value, None)
        if data_type is None:
            err = f"Data type '{value}' is not in the ALLOWED_DATA_TYPES constant"
            log.error(err, table=table_name(info), field=field_name(info))
            raise exc.InvalidTypeError(err)
        return data_type

    @field_validator("input_value_format", "output_value_format")
    @classmethod
    def _validate_value_format(cls, value: str, info: ValidationInfo) -> str:
        """Check the provided value format is valid."""
        if value == "" or value in ALLOWED_VALUE_FORMATS:
            return value

        err = f"Value format '{value}' is not in the ALLOWED_VALUE_FORMATS constant"
        log.error(err, table=table_name(info), field=field_name(info))
        raise exc.InvalidFormatError(err)

    @model_validator(mode="after")
    def set_table_name(self, info: ValidationInfo) -> "Column":
        """Set the table name from context, preserving it during nested revalidation."""
        tbl_name = table_name(info) if info.context is not None else self._table_name
        if not tbl_name:
            err = "Table name is not provided in the context"
            log.error(err, table=table_name(info), field="table_name")
            raise exc.MissingTableNameError(err)
        self._table_name = tbl_name
        return self

    @model_validator(mode="after")
    def _partition_and_composite_keys_not_nullable(
        self,
    ) -> "Column":
        """Ensure that partition and composite key columns are not nullable."""
        if (self.is_composite_key or self.is_partition) and self.nullable:
            err = f"Column '{self.column_name}' is part of a composite key or partition and cannot be nullable"
            log.error(err, table=self._table_name, field="nullable")
            raise exc.InvalidColumnError(err)
        return self

    @model_validator(mode="after")
    def _allowed_values_match_input_data_type(self) -> "Column":
        """Ensure that allowed values match the input data type."""
        if self.allowed_values:
            if self.input_data_type in (str, int):
                for value in self.allowed_values:
                    if not isinstance(value, self.input_data_type):
                        err = f"Allowed value '{value}' with type '{type(value)}' does not match the input data type '{self.input_data_type}'"
                        log.error(err, table=self._table_name, field="allowed_values")
                        raise exc.InvalidTypeError(err)
            else:
                msg = f"Only checks allowed values for 'str' and 'int' input data types. Skipping check for '{self.column_name}'"
                log.info(msg, table=self._table_name, field="allowed_values")
        return self

    @model_validator(mode="after")
    def _default_values_match_input_data_type(self) -> "Column":
        """Ensure that default values match the input data type."""
        if self.default_value is not None:
            if self.input_data_type in (str, int):
                if not isinstance(self.default_value, self.input_data_type):
                    err = f"Default value '{self.default_value}' with type '{type(self.default_value)}' does not match the input data type '{self.input_data_type}'"
                    log.error(err, table=self._table_name, field="default_value")
                    raise exc.InvalidTypeError(err)
            else:
                msg = f"Only checks default values for 'str' and 'int' input data types. Skipping check for '{self.column_name}'"
                log.info(msg, table=self._table_name, field="default_value")
        return self

    def exists_in_stage(self, stage_name: str) -> bool:
        """Return True if the column is configured for a specified stage.

        Args:
            stage_name (str): Name of stage to check if column is configured for.

        Returns:
            bool: Whether the column is configured for the stage
        """
        return stage_name in self.etl_stages

    def value_is_allowed(self, value: Any) -> bool:
        """Return True if the provided value is allowed for the column.

        Args:
            value (Any): The value to check against the allowed values.

        Returns:
            bool: Whether the value is allowed for the column.
        """
        if self.allowed_values:
            return value in self.allowed_values

        log.info(
            "Skipping allowed values check for '%s' as no allowed values are configured.",
            self.column_name,
            table=self._table_name,
            field="allowed_values",
            process="Check value is allowed",
        )
        return False


class FileFormat(BaseModel):
    """Pydantic model representing the file format data is stored in for each ETL stage."""

    model_config = ConfigDict(extra="forbid")

    stage: str
    format: str

    @field_validator("stage")
    @classmethod
    def validate_stage(cls, value: str, info: ValidationInfo) -> str:
        """Check the provided ETL stage name is valid."""
        if value in ALLOWED_ETL_STAGES:
            return value

        err = f"ETL stage '{value}' is not in the ALLOWED_ETL_STAGES constant"
        log.error(err, table=table_name(info), field=field_name(info))
        raise exc.InvalidStageError(err)

    @field_validator("format")
    @classmethod
    def validate_file_format(cls, value: str, info: ValidationInfo) -> str:
        """Check the provided file format is valid."""
        if value in ALLOWED_FILE_FORMATS:
            return value

        err = f"File format '{value}' is not in the ALLOWED_FILE_FORMATS constant"
        log.error(err, table=table_name(info), field=field_name(info))
        raise exc.InvalidFormatError(err)


class ValidationConfig(BaseModel):
    """Pydantic model representing the validation configuration for the pipeline."""

    model_config = ConfigDict(extra="forbid")

    expect_headers: bool


class TableMetaData(BaseModel):
    """Pydantic model representing a metadata entry for a specific table."""

    model_config = ConfigDict(extra="forbid")

    table_name: str
    description: str
    file_formats: list[FileFormat]
    columns: list[Column]

    @model_validator(mode="after")
    def validate_all_fields_unique(self) -> "TableMetaData":
        """Check if any columns have the same name."""
        column_counts = Counter(column.column_name for column in self.columns)
        duplicate = False

        for column, count in column_counts.items():
            if count > 1:
                duplicate = True
                err = f"Duplicate column name found: '{column}'"
                log.error(err, field=column)
        if duplicate:
            err = "One or more columns are defined twice for the same table"
            log.error(err, table=self.table_name)
            raise exc.DuplicateFieldsError(err)
        return self

    @model_validator(mode="after")
    def validate_all_file_format_stages_unique(self) -> "TableMetaData":
        """Check if any file format stages are defined more than once."""
        stage_counts = Counter(format_obj.stage for format_obj in self.file_formats)
        duplicate = False

        for stage, count in stage_counts.items():
            if count > 1:
                duplicate = True
                err = f"Duplicate file format stage found: '{stage}'"
                log.error(err, table=self.table_name)
        if duplicate:
            err = "One or more file format stages are defined twice for the same table"
            log.error(err, table=self.table_name)
            raise exc.DuplicateFileFormatStagesError(err)
        return self

    @model_validator(mode="after")
    def validate_column_stages_match_file_format_stages(self) -> "TableMetaData":
        """Check that all stages defined for columns have a corresponding file format."""
        unreconciled_format_stages = [
            format_obj.stage for format_obj in self.file_formats
        ]
        unreconciled_column_stages: list[str] = []
        reconciled_stages: list[str] = []

        for column in self.columns:
            for stage in column.etl_stages:
                if stage in unreconciled_format_stages:
                    unreconciled_format_stages.remove(stage)
                    reconciled_stages.append(stage)
                elif (
                    stage not in reconciled_stages
                    and stage not in unreconciled_column_stages
                ):
                    unreconciled_column_stages.append(stage)

        if unreconciled_format_stages:
            for stage in unreconciled_format_stages:
                err = f"ETL stage '{stage}' is defined in the file formats, but not for any columns"
                log.error(err, table=self.table_name, field="file_format")
        if unreconciled_column_stages:
            for stage in unreconciled_column_stages:
                err = f"ETL stage '{stage}' is defined for columns, but not in the file formats"
                log.error(err, table=self.table_name, field="etl_stages")

        if unreconciled_format_stages or unreconciled_column_stages:
            err = f"The following ETL stages are defined for columns, but not in the file formats: [{', '.join(unreconciled_column_stages)}]."
            err += f" The following ETL stages are defined for file formats, but not for any columns: [{', '.join(unreconciled_format_stages)}]."
            raise exc.InvalidStageError(err)

        return self

    @property
    def etl_stages(self) -> list[str]:
        """Return a list of all ETL stages defined for this table."""
        return [format_obj.stage for format_obj in self.file_formats]

    @property
    def contains_sensitive_data(self) -> bool:
        """Return True if any column in this table contains sensitive data."""
        return any(column.sensitive for column in self.columns)

    @property
    def composite_key(self) -> list[Column]:
        """Return a list of columns that make up the composite key for this table."""
        return [column for column in self.columns if column.is_composite_key]

    @property
    def partition_key(self) -> list[Column]:
        """Return a list of columns that make up the partition key for this table."""
        return [column for column in self.columns if column.is_partition]

    def get_file_format_for_stage(self, stage_name: str) -> FileFormat:
        """Return the file format for a specific ETL stage.

        Args:
            stage_name (str): The ETL stage that is running (as defined from airflow)

        Returns:
            FileFormat: The file format of this table's data for this ETL stage

        Raises:
            InvalidStageError: The given stage is not configured for the file format attribute

        """
        for format_obj in self.file_formats:
            if format_obj.stage == stage_name:
                return format_obj

        err = f"No file format metadata is configured for stage '{stage_name}' for table '{self.table_name}'"
        log.error(
            err, process="Get file format", table=self.table_name, field="file_format"
        )
        raise exc.InvalidStageError(err)

    def get_columns_for_stage(self, stage_name: str) -> list[Column]:
        """Return all of the column definitions for a specific ETL stage.

        Args:
            stage_name (str): The ETL stage that is running (as defined from airflow)

        Returns:
            list[Column]: A list of column objects containing all columns that exist for this ETL stage

        """
        return [column for column in self.columns if column.exists_in_stage(stage_name)]

    def get_column(self, name: str) -> Column:
        """Get the definition of a specific column from the metadata.

        Args:
            name (str): The name of the column to be returned

        Returns:
            Column: The column object
        """
        for column in self.columns:
            if column.column_name == name:
                return column

        err = f"Column '{name}' was not found in the metadata for table '{self.table_name}'."
        log.error(err, process="Get column", table=self.table_name, field=name)
        raise exc.InvalidColumnError(err)

    def get_sensitive_columns(self) -> list[Column]:
        """Return a list of columns that are marked as sensitive for this table."""
        return [column for column in self.columns if column.sensitive]


class MetaData(BaseModel):
    """Metadata for the entire pipeline, including tables and their columns."""

    model_config = ConfigDict(extra="forbid")

    pipeline: str
    tables: dict[str, TableMetaData]

    def get_table_metadata(self, table: str) -> TableMetaData:
        """Retrieve the TableMetaData object for a specific table.

        Args:
            table (str): Table to retrieve

        Returns:
            TableMetaData: The TableMetaData object

        """
        ret_table = self.tables.get(table, None)

        if not ret_table:
            err = f"Table '{table}' is not configured in the metadata for '{self.pipeline}'"
            log.error(err, process="Get table", table=table)
            raise exc.InvalidTableError(err)

        return ret_table

    def create_reference_table_for_tables(self) -> list[pl.DataFrame]:
        """Create reference tables for all tables in the metadata.

        Returns:
            list[pl.DataFrame]: A list of Polars DataFrames representing reference tables for each table.

        """
        reference_tables: list[pl.DataFrame] = []

        for table in self.tables.values():
            reference_tables.append(
                pl.DataFrame(
                    {
                        "pipeline_name": [self.pipeline],
                        "table_name": [table.table_name],
                        "description": [table.description],
                    }
                )
            )

        return reference_tables

    def create_reference_table_for_columns(self) -> list[pl.DataFrame]:
        """Create reference tables for all columns in all tables in the metadata.

        Returns:
            list[pl.DataFrame]: A list of Polars DataFrames representing reference tables for each column.

        """
        reference_tables: list[pl.DataFrame] = []

        for table in self.tables.values():
            for column in table.columns:
                reference_tables.append(
                    pl.DataFrame(
                        {
                            "pipeline_name": [self.pipeline],
                            "table_name": [table.table_name],
                            "column_name": [column.column_name],
                            "description": [column.description],
                            "data_type": [column.output_data_type],
                            "semantic_type": [column.semantic_type],
                            "format": [column.output_value_format],
                            "allowed_values": [column.allowed_values],
                            "default_value": [column.default_value],
                            "pattern": [column.regex_pattern],
                            "nullable": [column.nullable],
                            "sensitive": [column.sensitive],
                        }
                    )
                )

        return reference_tables

    def output_opg_metadata_format(self) -> pd.DataFrame:
        """Combine the metadata for each table into a single dataframe.

        This is specifically to provide the metadata in a format required by OPG.

        Returns:
            pd.DataFrame: Combined metadata as adataframe
        """
        output_dfs: list[pd.DataFrame] = []

        for table in self.tables.values():
            data: list[dict[str, Any]] = []
            for column in table.columns:
                if column.exists_in_stage("curated"):
                    data.append(
                        {
                            "System": self.pipeline,
                            "Dataset": self.pipeline,
                            "Data Table": table.table_name,
                            "Data Field": column.column_name,
                            "Description": "",
                            "Data Type": column.output_data_type,
                            "Nullable": column.nullable,
                        }
                    )
            output_dfs.append(pd.DataFrame(data=data))

        return pd.concat(output_dfs)


def load_metadata(metadata_path: Path, pipeline: str) -> MetaData:
    """Load a metadata file and convert it into the Pydantic model.

    Args:
        pipeline (str): The name of the pipeline to load metadata for
        metadata_path (Path): The base path where metadata files are stored

    Returns:
        MetaData: The Metadata object
    """
    log.info("Loading '%s' metadata", pipeline, process="Load metadata", stage="Start")

    pipeline_metadata_files = list((metadata_path / pipeline).glob("*.json"))

    if not pipeline_metadata_files:
        err = f"No metadata was found for pipeline: '{pipeline}'."
        log.error(err, process="Load metadata", stage="End")
        raise FileNotFoundError(err)

    pipeline_metadata: dict[str, Any] = {}

    for table in pipeline_metadata_files:
        with (
            log.with_table(table.stem),
            (table).open(encoding="utf-8", mode="r") as json_file,
        ):
            log.info(
                "Validating '%s' metadata",
                table,
                process="Validating metadata",
                stage="Start",
            )

            metadata_file: dict[str, Any] = json.load(json_file)
            metadata_file["table_name"] = table.stem
            pipeline_metadata[table.stem] = TableMetaData.model_validate(metadata_file)

            log.info(
                "Finished validating '%s' metadata",
                table,
                process="Validating metadata",
                stage="End",
            )

    log.info(
        "Finished loading '%s' metadata", pipeline, process="Load metadata", stage="End"
    )
    return MetaData(pipeline=pipeline, tables=pipeline_metadata)


def output_metadata_as_csv(
    metadata_path: Path, metadata_files: list[str], output_path: Path
) -> None:
    """Output metadata for all pipelines as a single CSV file.

    Args:
        metadata_path (Path): The folder path containing all the pipeline specific metadata folders
        metadata_files (list[str]): Folder names within the metadata path to be output
        output_path (Path): The folder to write them metadata to

    Returns:
        None
    """
    metadata_dfs: list[pd.DataFrame] = []

    for pipeline_name in metadata_files:
        metadata = load_metadata(metadata_path, pipeline_name)
        metadata_dfs.append(metadata.output_opg_metadata_format())

    metadata_df = pd.concat(metadata_dfs)

    metadata_df.to_csv(output_path / "metadata.csv", index=False)
