import pytest

from opg_pipeline_builder.models.run_config import create_run_config
from opg_pipeline_builder.models.settings_config import SettingsConfig
from tests.test_utils import assert_log_record, create_pipeline_config


def test_create_run_config(caplog: pytest.LogCaptureFixture) -> None:
    """Test the creation of a RunConfig instance."""
    pipeline = create_pipeline_config()
    settings = SettingsConfig(ENV="test", PIPELINE="test_pipeline")
    run_config = create_run_config(pipeline=pipeline, settings=settings)

    assert run_config.env == "test"
    assert run_config.name == "test_pipeline"
    assert run_config.land_path == "s3://bucket-name/test/test_pipeline/land/table-name"
    assert (
        run_config.archive_path
        == "s3://bucket-name/test/test_pipeline/archive/table-name"
    )
    assert (
        run_config.curated_path
        == "s3://bucket-name/test/test_pipeline/curated/table-name"
    )
    assert_log_record(
        caplog,
        "Creating run config",
        process="Create run config",
        table="run_config",
        stage="Start",
    )
    assert_log_record(
        caplog,
        "Rendering S3 land path",
        process="Create run config",
        table="run_config",
        field="land_path",
        stage="Processing",
    )
    assert_log_record(
        caplog,
        "Rendering S3 archive path",
        process="Create run config",
        table="run_config",
        field="archive_path",
        stage="Processing",
    )
    assert_log_record(
        caplog,
        "Rendering S3 curated path",
        process="Create run config",
        table="run_config",
        field="curated_path",
        stage="Processing",
    )
    assert_log_record(
        caplog,
        "Run config created",
        process="Create run config",
        table="run_config",
        stage="End",
    )


def test_create_run_config_mismatched_pipeline_name(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test that creating a RunConfig with mismatched pipeline name raises an error."""
    pipeline = create_pipeline_config(name="wrong_pipeline")
    settings = SettingsConfig(ENV="test", PIPELINE="test_pipeline")
    with pytest.raises(
        ValueError,
        match="Configured pipeline name 'wrong_pipeline' does not match settings PIPELINE 'test_pipeline'",
    ):
        create_run_config(pipeline=pipeline, settings=settings)

    assert_log_record(
        caplog,
        "Creating run config",
        process="Create run config",
        table="run_config",
        stage="Start",
    )
    assert_log_record(
        caplog,
        "Configured pipeline name 'wrong_pipeline' does not match settings PIPELINE 'test_pipeline'",
        process="Create run config",
        table="run_config",
        stage="Processing",
    )
