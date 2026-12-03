from pathlib import Path
from unittest.mock import call, patch

import pytest

from opg_pipeline_builder.setup.setup_configs import (
    setup_run_config,
)
from tests.test_utils import (
    assert_log_record,
    create_pipeline_config,
    create_run_config,
    create_settings_config,
)


def test_setup_run_config(caplog: pytest.LogCaptureFixture) -> None:
    """Test that a RunConfig object is set up correctly and returned."""
    with (
        patch(
            "opg_pipeline_builder.setup.setup_configs.create_settings_config",
            return_value=create_settings_config(),
        ) as mock_settings,
        patch(
            "opg_pipeline_builder.setup.setup_configs.load_pipeline_config",
            return_value=create_pipeline_config(),
        ) as mock_pipeline,
        patch(
            "opg_pipeline_builder.setup.setup_configs.create_run_config",
            return_value=create_run_config(),
        ) as mock_run,
    ):
        run_config = setup_run_config(config_dir=Path("fake/path"))

    assert run_config.env == "test"
    assert run_config.name == "test_pipeline"
    assert (
        run_config.land_path
        == "s3://bucket-name/{{ env }}/{{ db }}/land/table-name"
    )
    assert (
        run_config.archive_path
        == "s3://bucket-name/{{ env }}/{{ db }}/archive/table-name"
    )
    assert (
        run_config.curated_path
        == "s3://bucket-name/{{ env }}/{{ db }}/curated/table-name"
    )
    assert mock_pipeline.call_args_list == [
        call(config_dir=Path("fake/path"), name="test_pipeline")
    ]
    assert mock_run.call_args_list == [
        call(pipeline=mock_pipeline.return_value, settings=mock_settings.return_value)
    ]
    assert_log_record(
        caplog,
        "Beginning configuration",
        process="Configure pipeline run",
        stage="Start",
    )
    assert_log_record(
        caplog,
        "Running 'test_pipeline' pipeline in test",
        process="Configure pipeline run",
        stage="Processing",
    )
    assert_log_record(
        caplog,
        "Run configuration completed",
        process="Configure pipeline run",
        stage="End",
    )
