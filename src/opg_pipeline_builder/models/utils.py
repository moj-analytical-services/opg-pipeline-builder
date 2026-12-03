from logging import getLogger

from jinja2 import StrictUndefined, Template
from pydantic import ValidationInfo

from opg_pipeline_builder.logging.log import ModuleLogger
from opg_pipeline_builder.validation.validators import is_valid_s3_path

log = ModuleLogger(logger=getLogger(__name__))


def field_name(info: ValidationInfo) -> str:
    """Extract the field name from Pydantic validation information."""
    return info.field_name or ""


def render_s3_path(s3_path: str, env: str, db: str) -> str:
    """Render an S3 path using Jinja2 templates and the provided context."""
    try:
        template_path: Template = Template(s3_path, undefined=StrictUndefined)
        rendered_path = template_path.render(env=env, db=db)
    except Exception as e:
        msg = f"Error rendering S3 path: {e}"
        log.error(msg, process="Render S3 path", field="s3_path")
        raise ValueError(msg) from e

    err = is_valid_s3_path(rendered_path, db)
    if err:
        msg = f"Invalid S3 path: {err}"
        log.error(msg, process="Render S3 path", field="s3_path")
        raise ValueError(msg)

    return rendered_path
