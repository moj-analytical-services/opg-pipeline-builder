from pathlib import Path
from unittest.mock import patch

import pytest

from opg_pipeline_builder.setup.load_configs import (
    setup_run_config,
)
from tests.test_utils import assert_log_record, create_pipeline_config


def test_setup_run_config(caplog: pytest.LogCaptureFixture) -> None:
    """Test that a RunConfig object is set up correctly and returned."""
    with patch(
        "opg_pipeline_builder.setup.load_configs.load_pipeline_config",
        return_value=create_pipeline_config(),
    ):
        run_config = setup_run_config(config_dir=Path())

    assert run_config.env == "test"
    assert run_config.name == "test_pipeline"
    assert "{{ db }}" not in run_config.land_path
    assert "{{ env }}" not in run_config.archive_path
    assert "test" in run_config.curated_path
    assert_log_record(
        caplog,
        "Beginning configuration",
        process="Configure pipeline run",
        stage="Start",
    )
    assert_log_record(
        caplog,
        "Loading DAG settings",
        process="Configure pipeline run",
        table="settings",
        stage="Processing",
    )
    assert_log_record(
        caplog,
        "Loaded DAG settings",
        process="Configure pipeline run",
        table="settings",
        stage="Processing",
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
