from logging import getLogger
from pathlib import Path

from opg_pipeline_builder.logging import ModuleLogger
from opg_pipeline_builder.models.pipeline_config import load_pipeline_config
from opg_pipeline_builder.models.run_config import RunConfig, create_run_config
from opg_pipeline_builder.models.settings_config import SettingsConfig

log = ModuleLogger(logger=getLogger(__name__), process="Configure pipeline run")


def setup_run_config(config_dir: Path) -> RunConfig:
    """Set up the run configuration for the pipeline.

    Args:
        config_dir (Path): The path to the folder containing the pipeline configuration files.

    Returns:
        RunConfig: The configured run settings for the pipeline.
    """
    log.info("Beginning configuration", stage="Start")

    with log.with_table("settings"):
        log.info("Loading DAG settings")
        settings = SettingsConfig()
        log.info("Loaded DAG settings")
    pipeline = load_pipeline_config(config_dir=config_dir, name=settings.PIPELINE)
    run_config = create_run_config(pipeline=pipeline, settings=settings)

    log.info("Running '%s' pipeline in %s", settings.PIPELINE, settings.ENV)
    log.info("Run configuration completed", stage="End")
    return run_config
