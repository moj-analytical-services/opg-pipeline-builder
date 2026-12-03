import os
from pathlib import Path
from typing import Any, Literal

import pytest
import yaml

from opg_pipeline_builder.logging.log import CustomLogFields
from opg_pipeline_builder.models import metadata_model as m
from opg_pipeline_builder.models.pipeline_config import PipelineConfig
from opg_pipeline_builder.models.run_config import RunConfig
from opg_pipeline_builder.models.settings_config import SettingsConfig


##################################
# CREATE METADATA CONFIG OBJECTS #
##################################
def create_column(
    name: str = "id",
    description: str = "description",
    semantic_type: str = "generic_string",
    etl_stages: list[str] | None = None,
    sensitive: bool = False,
    is_composite_key: bool = False,
    is_partition: bool = False,
    input_data_type: Any = "str",
    output_data_type: Any = "str",
    input_value_format: str = "",
    output_value_format: str = "",
    regex_pattern: str = "",
    nullable: bool = False,
    allowed_values: list[str | int] | None = None,
    default_value: str | int | None = "default",
    **extra_fields: Any,
) -> m.Column:
    """Create a Column instance with the given parameters."""
    allowed_values = allowed_values or []
    if etl_stages is None:
        etl_stages = ["raw", "curated"]

    return m.Column.model_validate(
        {
            "column_name": name,
            "description": description,
            "semantic_type": semantic_type,
            "etl_stages": etl_stages,
            "sensitive": sensitive,
            "is_composite_key": is_composite_key,
            "is_partition": is_partition,
            "input_data_type": input_data_type,
            "output_data_type": output_data_type,
            "input_value_format": input_value_format,
            "output_value_format": output_value_format,
            "regex_pattern": regex_pattern,
            "nullable": nullable,
            "allowed_values": allowed_values,
            "default_value": default_value,
            **extra_fields,
        },
        context={"table_name": "test_table"},
    )


def create_file_format(
    stage: str = "raw", file_format: str = "parquet"
) -> m.FileFormat:
    """Create a FileFormat instance with the given stage and format."""
    return m.FileFormat.model_validate(
        {"stage": stage, "format": file_format},
    )


def create_table_metadata(
    table_name: str,
    file_formats: list[m.FileFormat],
    columns: list[m.Column],
    description: str = "description",
    **extra_fields: Any,
) -> m.TableMetaData:
    """Create a TableMetaData instance with the given parameters."""
    return m.TableMetaData.model_validate(
        {
            "table_name": table_name,
            "description": description,
            "file_formats": file_formats,
            "columns": columns,
            **extra_fields,
        },
        context={"table_name": table_name},
    )


##########################
# CREATE SETTINGS CONFIG #
##########################


def create_settings_config() -> SettingsConfig:
    """Create a SettingsConfig instance with default or provided values."""
    return SettingsConfig()


##########################
# CREATE PIPELINE CONFIG #
##########################


def create_pipeline_config(
    name: str = "test_pipeline",
    description: str = "description",
    land_path: str = "s3://bucket-name/{{ env }}/{{ db }}/land/table-name",
    archive_path: str = "s3://bucket-name/{{ env }}/{{ db }}/archive/table-name",
    curated_path: str = "s3://bucket-name/{{ env }}/{{ db }}/curated/table-name",
    github_repo: str = "https://github.com/user/repo",
    data_cadence: str = "daily",
) -> PipelineConfig:
    """Create a PipelineConfig instance with default or provided values."""
    return PipelineConfig(
        name=name,
        description=description,
        land_path=land_path,
        archive_path=archive_path,
        curated_path=curated_path,
        github_repo=github_repo,
        data_cadence=data_cadence,
    )


#####################
# CREATE RUN CONFIG #
#####################


def create_run_config(
    pipeline_name: str = "test_pipeline",
    land_path: str = "s3://bucket-name/{{ env }}/{{ db }}/land/table-name",
    archive_path: str = "s3://bucket-name/{{ env }}/{{ db }}/archive/table-name",
    curated_path: str = "s3://bucket-name/{{ env }}/{{ db }}/curated/table-name",
) -> RunConfig:
    """Create a RunConfig instance with default or provided values."""
    return RunConfig(
        env=os.environ.get("ENV", "test"),
        name=pipeline_name,
        land_path=land_path,
        archive_path=archive_path,
        curated_path=curated_path,
    )


##############################
# TEST DATA OUTPUT FUNCTIONS #
##############################


def output_yaml_data(filepath: Path, data: dict[Any, Any]) -> None:
    """Output test yaml data to the specified location."""
    with filepath.open("w", encoding="utf-8") as config_file:
        yaml.safe_dump(data, config_file, sort_keys=False)


#################################
# ASSERT LOG CONTENTS FUNCTIONS #
#################################
def assert_log_record(
    caplog: pytest.LogCaptureFixture,
    message: str,
    process: str,
    table: str = "",
    field: str = "",
    stage: Literal["Start", "Processing", "End"] = "Processing",
) -> None:
    """Assert that a log message has the expected structured metadata."""
    record = next(record for record in caplog.records if record.getMessage() == message)
    if not record:
        err = f"Log message '{message}' not found"
        raise AssertionError(err)
    assert record.__dict__["custom_fields"] == CustomLogFields(
        process=process,
        table=table,
        field=field,
        process_stage=stage,
    )
