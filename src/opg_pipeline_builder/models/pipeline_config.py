from logging import getLogger
from pathlib import Path

import polars as pl
import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    ValidationInfo,
    field_validator,
)

from opg_pipeline_builder.logging import ModuleLogger
from opg_pipeline_builder.models import modelling_exceptions as m_exc
from opg_pipeline_builder.models.utils import field_name
from opg_pipeline_builder.validation.validators import (
    is_valid_identifier,
    is_valid_s3_path_template,
)

log = ModuleLogger(
    logger=getLogger(__name__),
    table="pipeline config",
    process="Load pipeline config",
)


class PipelineConfig(BaseModel):
    """Pydantic model representing the pipeline configuration.

    See design doc `designs/reference_data` on the documentation site for more details.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    description: str = ""
    land_path: str
    archive_path: str
    curated_path: str
    github_repo: str
    data_cadence: str

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str, info: ValidationInfo) -> str:
        """Validate the pipeline name is a valid SQL/Athena identifier."""
        err = is_valid_identifier(value)
        if err:
            err = f"Pipeline name '{value}' is invalid: {err}"
            log.error(err, field=field_name(info), process="Validating pipeline config")
            raise m_exc.InvalidPipelineNameError(err)

        return value

    @field_validator("land_path", "archive_path", "curated_path")
    @classmethod
    def validate_s3_paths(cls, value: str, info: ValidationInfo) -> str:
        """Validate the land, archive, and curated paths."""
        err = is_valid_s3_path_template(value, field_name(info))
        if err:
            err = f"S3 path for field '{field_name(info)}' is invalid: {err}"
            log.error(err, field=field_name(info), process="Validating pipeline config")
            raise m_exc.InvalidPathError(err)

        return value

    def create_reference_table(self) -> pl.DataFrame:
        """Create a reference table for the pipeline configuration."""
        return pl.DataFrame(
            {
                "pipeline_name": [self.name],
                "description": [self.description],
                "github_repo": [self.github_repo],
                "data_cadence": [self.data_cadence],
            }
        )


def load_pipeline_config(configs_folder: Path, name: str) -> PipelineConfig:
    """Load the configuration for the specified pipeline.

    Args:
        configs_folder (Path): The path to the folder containing the pipeline configuration files.
        name (str): The name of the pipeline being run

    Returns:
        PipelineConfig: The loaded configuration for the pipeline.

    Raises:
        FileNotFoundError: If the configuration file for the specified pipeline is not found.
        yaml.YAMLError: If there is an error parsing the YAML configuration file.
    """
    log.info("Loading '%s' pipeline configuration", name, stage="Start")

    if not (configs_folder / f"{name}.yml").exists():
        err = f"Configuration for pipeline '{name}' not found in {configs_folder}"
        log.error(err)
        raise FileNotFoundError(err)

    try:
        with (configs_folder / f"{name}.yml").open(encoding="utf-8") as config_file:
            config = yaml.safe_load(config_file)
    except yaml.YAMLError as exc:
        log.error("Failed to parse '%s' pipeline configuration: %s", name, exc)
        raise

    pipeline_config = PipelineConfig(**config)

    log.info("Loaded '%s' pipeline configuration", name, stage="End")
    return pipeline_config
