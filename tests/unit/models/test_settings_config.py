import os

import pytest

from opg_pipeline_builder.constants import ALLOWED_ENVS
from opg_pipeline_builder.models.modelling_exceptions import InvalidEnvironmentError
from opg_pipeline_builder.models.settings_config import (
    SettingsConfig,
    create_settings_config,
)
from tests.test_utils import assert_log_record


@pytest.mark.parametrize("env", ["test", "preprod", "prod"])
def test_settings_config_env_valid(env: str) -> None:
    """Test that the environment setting in the settings config is valid."""
    os.environ["ENV"] = env
    os.environ["PIPELINE"] = "test_pipeline"
    config = SettingsConfig()
    assert env == config.ENV


@pytest.mark.parametrize(("env"), [("invalid_env"), ("staging")])
def test_settings_config_env_invalid(
    env: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that an invalid environment setting raises an error."""
    os.environ["ENV"] = env
    os.environ["PIPELINE"] = "test_pipeline"
    with pytest.raises(
        InvalidEnvironmentError, match=f"ENV must be one of {', '.join(ALLOWED_ENVS)}"
    ):
        SettingsConfig()

    assert_log_record(
        caplog,
        f"ENV must be one of {', '.join(ALLOWED_ENVS)}",
        process="Load DAG settings",
        table="settings",
        field="ENV",
        stage="Processing",
    )


def test_create_settings_config(caplog: pytest.LogCaptureFixture) -> None:
    """Test that the create_settings_config function correctly loads settings."""
    config = create_settings_config()
    assert config.ENV == "test"
    assert config.PIPELINE == "test_pipeline"
    assert_log_record(
        caplog,
        "Loading DAG settings",
        process="Load DAG settings",
        table="settings",
        stage="Start",
    )
    assert_log_record(
        caplog,
        "Loaded DAG settings",
        process="Load DAG settings",
        table="settings",
        stage="End",
    )
