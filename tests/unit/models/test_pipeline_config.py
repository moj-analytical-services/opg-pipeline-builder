import re
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from pydantic import ValidationError

from opg_pipeline_builder.models import modelling_exceptions as exc
from opg_pipeline_builder.models.pipeline_config import load_pipeline_config
from tests.test_utils import assert_log_record, create_pipeline_config, output_yaml_data


class TestPipelineConfig:
    """Test suite for the PipelineConfig model."""

    def test_validate_name_valid(self) -> None:
        """Test the validation of a valid pipeline name."""
        with patch(
            "opg_pipeline_builder.models.pipeline_config.is_valid_identifier",
            return_value="",
        ) as mock_valid:
            config = create_pipeline_config()

        assert config.name == "test_pipeline"
        assert mock_valid.call_count == 1

    def test_validate_name_invalid(self, caplog: pytest.LogCaptureFixture) -> None:
        """Test the validation of an invalid pipeline name."""
        with (
            patch(
                "opg_pipeline_builder.models.pipeline_config.is_valid_identifier",
                return_value="Invalid identifier",
            ) as mock_valid,
            pytest.raises(
                exc.InvalidPipelineNameError,
                match=re.escape(
                    "Pipeline name '1_invalid_name' is invalid: Invalid identifier"
                ),
            ),
        ):
            create_pipeline_config(name="1_invalid_name")

        assert mock_valid.call_count == 1
        assert_log_record(
            caplog,
            message="Pipeline name '1_invalid_name' is invalid: Invalid identifier",
            process="Validating pipeline config",
            table="pipeline_config",
            field="name",
            stage="Processing",
        )

    def test_validate_s3_paths_valid(self) -> None:
        """Test the validation of valid S3 paths."""
        with patch(
            "opg_pipeline_builder.models.pipeline_config.is_valid_s3_path_template",
            return_value="",
        ) as mock_valid:
            config = create_pipeline_config()
            assert (
                config.land_path
                == "s3://bucket-name/{{ env }}/{{ db }}/land/table-name"
            )
            assert (
                config.archive_path
                == "s3://bucket-name/{{ env }}/{{ db }}/archive/table-name"
            )
            assert (
                config.curated_path
                == "s3://bucket-name/{{ env }}/{{ db }}/curated/table-name"
            )
        assert mock_valid.call_count == 3

    def test_validate_s3_paths_invalid(self, caplog: pytest.LogCaptureFixture) -> None:
        """Test the validation of invalid S3 paths."""
        with (
            patch(
                "opg_pipeline_builder.models.pipeline_config.is_valid_s3_path_template",
                return_value="Error found",
            ) as mock_valid,
            pytest.raises(
                exc.InvalidPathError,
                match=re.escape(
                    "S3 path for field 'land_path' is invalid: Error found"
                ),
            ),
        ):
            create_pipeline_config(land_path="invalid_land_path")
        assert mock_valid.call_count == 1
        assert_log_record(
            caplog,
            message="S3 path for field 'land_path' is invalid: Error found",
            process="Validating pipeline config",
            table="pipeline_config",
            field="land_path",
            stage="Processing",
        )

    def test_create_reference_table(self) -> None:
        """Test the creation of the reference table for the pipeline configuration."""
        config = create_pipeline_config()
        reference_table = config.create_reference_table()
        assert reference_table.shape[0] == 1
        assert reference_table.shape[1] == 4
        row = reference_table.row(0, named=True)
        assert row["pipeline_name"] == config.name
        assert row["description"] == config.description
        assert row["github_repo"] == config.github_repo
        assert row["data_cadence"] == config.data_cadence


def test_load_pipeline_config_success(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that the pipeline configuration is loaded successfully."""
    pipeline_config = create_pipeline_config()
    config_path = tmp_path / f"{pipeline_config.name}.yml"
    output_yaml_data(config_path, pipeline_config.model_dump(mode="json"))

    assert load_pipeline_config(tmp_path, pipeline_config.name) == pipeline_config
    assert_log_record(
        caplog,
        f"Loading '{pipeline_config.name}' pipeline configuration",
        table="pipeline_config",
        process="Load pipeline config",
        stage="Start",
    )
    assert_log_record(
        caplog,
        f"Loaded '{pipeline_config.name}' pipeline configuration",
        table="pipeline_config",
        process="Load pipeline config",
        stage="End",
    )


def test_load_pipeline_config_file_not_found(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that loading a non-existent pipeline configuration raises FileNotFoundError."""
    pipeline_name = "non_existent_pipeline"

    with pytest.raises(FileNotFoundError):
        load_pipeline_config(tmp_path, pipeline_name)

    assert_log_record(
        caplog,
        f"Loading '{pipeline_name}' pipeline configuration",
        process="Load pipeline config",
        table="pipeline_config",
        stage="Start",
    )
    assert_log_record(
        caplog,
        f"Configuration for pipeline '{pipeline_name}' not found in {tmp_path}",
        table="pipeline_config",
        process="Load pipeline config",
    )


def test_load_pipeline_config_yaml_error(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that loading a pipeline configuration with YAML errors raises yaml.YAMLError."""
    pipeline_config = create_pipeline_config()
    config_path = tmp_path / f"{pipeline_config.name}.yml"
    output_yaml_data(config_path, pipeline_config.model_dump(mode="json"))

    with (
        patch("yaml.safe_load", side_effect=yaml.YAMLError("mocked error")),
        pytest.raises(yaml.YAMLError, match="mocked error"),
    ):
        load_pipeline_config(tmp_path, pipeline_config.name)

    assert_log_record(
        caplog,
        f"Loading '{pipeline_config.name}' pipeline configuration",
        table="pipeline_config",
        process="Load pipeline config",
        stage="Start",
    )
    assert_log_record(
        caplog,
        f"Failed to parse '{pipeline_config.name}' pipeline configuration: mocked error",
        table="pipeline_config",
        process="Load pipeline config",
    )


def test_load_pipeline_config_invalid_model(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that valid YAML missing required configuration raises ValidationError."""
    pipeline_name = "test_pipeline"
    config_path = tmp_path / f"{pipeline_name}.yml"
    output_yaml_data(config_path, {"name": pipeline_name})

    with pytest.raises(ValidationError):
        load_pipeline_config(tmp_path, pipeline_name)

    assert_log_record(
        caplog,
        f"Loading '{pipeline_name}' pipeline configuration",
        table="pipeline_config",
        process="Load pipeline config",
        stage="Start",
    )
