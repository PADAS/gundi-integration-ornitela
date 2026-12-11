from typing import Optional
from uuid import uuid4
from .core import ExecutableActionMixin, PullActionConfiguration, InternalActionConfiguration
import pydantic


class BucketPathMixin:
    @pydantic.validator("bucket_path", pre=True, always=True)
    def validate_bucket_path(cls, v):
        return v.strip().strip('/') if v else ""


# The subject type Ornitela observations have always carried.
DEFAULT_SUBJECT_TYPE = "unassigned"

SUBJECT_TYPE_DESCRIPTION = (
    "The EarthRanger subject type given to birds seen for the first time, for example cape_vulture "
    "or stork. Defaults to unassigned. Birds already in EarthRanger keep their type."
)


def _blank_subject_type_is_the_default(cls, value):
    if isinstance(value, str):
        value = value.strip()
    return value or DEFAULT_SUBJECT_TYPE


class ProcessTelemetryDataActionConfiguration(BucketPathMixin, PullActionConfiguration, ExecutableActionMixin):
    bucket_path: str = pydantic.Field("ornitela/", title="Bucket Path", description="Path within the bucket where telemetry files are stored")
    historical_limit_days: int = pydantic.Field(5, title="Historical Limit Days", description="Number of days to look back for data")
    max_files_per_run: int = pydantic.Field(5, title="Max Files Per Run", description="Maximum number of files to process per run")
    process_most_recent_first: bool = pydantic.Field(True, title="Process Most Recent First", description="Process the most recently modified files first")
    chunk_size: int = pydantic.Field(3000, title="Chunk Size", description="Number of rows per processing chunk")
    batch_size: int = pydantic.Field(300, title="Batch Size", description="Number of observations per batch when sending to Gundi")
    include_sensor_data: bool = pydantic.Field(True, title="Include Sensor Data", description="Include sensor (SEN_*) rows as observations. Disable to send only GPS position data.")
    subject_type: str = pydantic.Field(DEFAULT_SUBJECT_TYPE, title="Subject type", description=SUBJECT_TYPE_DESCRIPTION)

    _subject_type = pydantic.validator("subject_type", pre=True, allow_reuse=True)(_blank_subject_type_is_the_default)

    @classmethod
    def ui_schema(cls, *args, **kwargs):
        schema = super().ui_schema(*args, **kwargs)
        schema["ui:order"] = ["bucket_path", "process_most_recent_first", "include_sensor_data", "subject_type", "*"]
        return schema


class CleanupArchiveActionConfiguration(BucketPathMixin, ExecutableActionMixin, PullActionConfiguration):
    bucket_path: str = pydantic.Field("ornitela/", title="Bucket Path", description="Path within the bucket where telemetry files are stored")
    delete_after_archive_days: int = pydantic.Field(3, title="Delete After Archive Days", description="Number of days after archiving before files are deleted")


class ProcessOrnitelaFileActionConfiguration(BucketPathMixin, InternalActionConfiguration):
    bucket_path: str = pydantic.Field("", title="Bucket Path", description="Path within the bucket where telemetry files are stored")
    file_name: str = pydantic.Field(..., title="File Name", description="Name of the file to process")
    source_file: Optional[str] = pydantic.Field(None, title="Source File", description="Original root file this chunk was carved from; when set, triggers the next chunk after archiving")
    chain_id: Optional[str] = pydantic.Field(None, title="Chain ID", description="UUID identifying the chain of chunks carved from the same source file")
    chunk_index: int = pydantic.Field(1, title="Chunk Index", description="Sequential index of this chunk within the chain")
    chunk_size: int = pydantic.Field(4000, title="Chunk Size", description="Number of rows per processing chunk")
    historical_limit_days: int = pydantic.Field(5, title="Historical Limit Days", description="Number of days to look back for data")
    batch_size: int = pydantic.Field(500, title="Batch Size", description="Number of observations per batch when sending to Gundi")
    include_sensor_data: bool = pydantic.Field(True, title="Include Sensor Data", description="Include sensor (SEN_*) rows as observations. Disable to send only GPS position data.")
    subject_type: str = pydantic.Field(DEFAULT_SUBJECT_TYPE, title="Subject type", description=SUBJECT_TYPE_DESCRIPTION)

    _subject_type = pydantic.validator("subject_type", pre=True, allow_reuse=True)(_blank_subject_type_is_the_default)

    @pydantic.validator("chain_id", always=True)
    def ensure_chain_id(cls, v, values):
        if values.get("source_file") and not v:
            return str(uuid4())[:8]
        return v

    def chain_config_data(self) -> dict:
        return {"chain_id": self.chain_id} if self.chain_id else {}
