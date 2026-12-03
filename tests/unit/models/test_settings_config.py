import pytest
from pydantic import ValidationError

from opg_pipeline_builder.constants import ALLOWED_ENVS
from opg_pipeline_builder.models.modelling_exceptions import InvalidEnvironmentError
from opg_pipeline_builder.models.settings_config import (
    SettingsConfig,
    create_settings_config,
)
from tests.test_utils import assert_log_record


@pytest.mark.parametrize("env", ["test", "preprod", "prod"])
def test_settings_config_env_valid(env: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that the environment setting in the settings config is valid."""
    monkeypatch.setenv("ENV", env)
    monkeypatch.setenv("PIPELINE", "test_pipeline")
    config = SettingsConfig()
    assert env == config.ENV


@pytest.mark.parametrize("env", ["invalid_env", "staging"])
def test_settings_config_env_invalid(
    env: str, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that an invalid environment setting raises an error."""
    monkeypatch.setenv("ENV", env)
    monkeypatch.setenv("PIPELINE", "test_pipeline")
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


@pytest.mark.parametrize(
    "missing_settings", [("ENV",), ("PIPELINE",), ("ENV", "PIPELINE")]
)
def test_settings_config_required_settings(
    missing_settings: tuple[str, ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that missing required settings raise a validation error."""
    values = {"ENV": "test", "PIPELINE": "test_pipeline"}
    for setting, value in values.items():
        if setting in missing_settings:
            monkeypatch.delenv(setting, raising=False)
        else:
            monkeypatch.setenv(setting, value)

    with pytest.raises(ValidationError) as exc_info:
        SettingsConfig()

    missing_fields = {error["loc"][0] for error in exc_info.value.errors()}
    assert missing_fields == set(missing_settings)


def test_create_settings_config(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test that the create_settings_config function correctly loads settings."""
    monkeypatch.setenv("ENV", "test")
    monkeypatch.setenv("PIPELINE", "test_pipeline")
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
