import asyncio
import io
import itertools
import json
from datetime import datetime
from typing import Literal

from app.bootstrap_telemetry import get_logger, pipeline_metrics
from app.data_in_models.models import Document
from app.extract.connector_config import NavigatorConnectorConfig
from app.extract.connectors import (
    FamilyFetchResult,
    NavigatorConnector,
    NavigatorFamily,
    RecordValidationFailure,
)
from app.extract.enums import CheckPointStorageType
from app.identify.navigator_family import identify_navigator_families
from app.load.aws_bucket import upload_to_s3
from app.models import ExtractedEnvelope, Identified, PipelineResult
from app.pipeline_metrics import ErrorType, Operation, PipelineType, Status
from app.transform.models import TransformWarning
from app.transform.navigator_family import transform_navigator_family
from app.util import SlackNotify, get_s3_client
from prefect import flow, task
from prefect.runtime import flow_run, task_run
from returns.result import Failure, Success


def generate_s3_cache_key(step: Literal["extract", "identify", "transform"]) -> str:
    flow_run_id = flow_run.get_id() or "flow-run-etl-pipeline-families"
    return f"pipelines/data-in-pipeline/navigator_family/{step}/{flow_run_id}/result_{datetime.now().isoformat()}.json"


# ---------------------------------------------------------------------
#  ETL TASKS
# ---------------------------------------------------------------------


@task(log_prints=True)
@pipeline_metrics.track(operation=Operation.EXTRACT)
def extract(ids: list[str] | None = None) -> FamilyFetchResult:
    """Extract family data from the Navigator API.

    This task connects to the Navigator API and retrieves all family records
    using the paginated `/families` endpoint. Each page of data is validated
    and wrapped into an :class:`ExtractedEnvelope` object. The function
    returns both successful results and transient page-level failures
    (e.g., network timeouts), packaged into a :class:`FamilyFetchResult`.

    :return Result[FetchResult, Exception]:
        - **envelopes** – Successful page extractions.
        - **failure** – An error occurred that prevented
          completion of the extraction process.
    """

    task_run_id = (
        task_run.get_id() or f"task-run-extract-families-{datetime.now().isoformat()}"
    )
    flow_run_id = (
        flow_run.get_id()
        or f"flow-run-etl-pipeline-families-{datetime.now().isoformat()}"
    )

    connector_config = NavigatorConnectorConfig(
        source_id="navigator_family",
        checkpoint_storage=CheckPointStorageType.S3,
        checkpoint_key_prefix="navigator/families/",  # TODO : Implement convention for checkpoint keys APP-1409
    )

    connector = NavigatorConnector(connector_config)

    if ids is None:
        result = connector.fetch_all_families(task_run_id, flow_run_id)
    else:
        result = connector.fetch_families(ids, task_run_id, flow_run_id)
    connector.close()

    return result


@task(log_prints=True)
@pipeline_metrics.track(operation=Operation.LOAD)
def cache_jsonl_to_s3(documents: list[Document], run_id: str | None = None):
    """Upload documents as jsonl to S3 cache."""
    client = get_s3_client()

    buffer = io.BytesIO()
    for chunk in itertools.batched(documents, 10_000):
        buffer.write(
            "\n".join(json.dumps(doc.model_dump(mode="json")) for doc in chunk).encode()
        )
        buffer.write(b"\n")

    value = buffer.getvalue()
    client.put_object(
        Bucket="cpr-cache",
        Key=f"pipelines/data-in-pipeline/navigator_family/{run_id}-transformed-result.jsonl",
        Body=value,
        ContentType="application/x-ndjson",
    )
    client.put_object(
        Bucket="cpr-cache",
        Key="pipelines/data-in-pipeline/navigator_family/documents-latest.jsonl",
        Body=value,
        ContentType="application/x-ndjson",
    )
    client.put_object(
        Bucket="cpr-prod-data-in-stage",
        Key="dip/documents-latest.jsonl",
        Body=value,
        ContentType="application/x-ndjson",
    )


@task(log_prints=True)
@pipeline_metrics.track(operation=Operation.LOAD)
def cache_partial_transform_jsonl_to_s3(
    documents: list[Document], run_id: str | None = None
):
    """Upload documents as jsonl to S3 cache."""

    logger = get_logger()
    logger.info(f"Caching partially transformed documents to S3 for run_id: {run_id}")

    client = get_s3_client()

    buffer = io.BytesIO()
    for chunk in itertools.batched(documents, 10_000):
        buffer.write(
            "\n".join(json.dumps(doc.model_dump(mode="json")) for doc in chunk).encode()
        )
        buffer.write(b"\n")

    value = buffer.getvalue()
    client.put_object(
        Bucket="cpr-cache",
        Key=f"pipelines/data-in-pipeline/partial-transformations/{run_id}-transformed-result.jsonl",
        Body=value,
        ContentType="application/x-ndjson",
    )


@task(log_prints=True)
def cache_extraction_result(result: FamilyFetchResult):
    """Cache extraction result to S3 for debugging purposes."""
    upload_to_s3(
        result.model_dump_json(),
        bucket="cpr-cache",
        key=generate_s3_cache_key("extract"),
    )


@task(log_prints=True)
def cache_transform_errors(errors: list[Exception | TransformWarning], run_id: str):
    """Cache transformation errors to S3."""
    error_data = [str(e) for e in errors]
    upload_to_s3(
        json.dumps(error_data),
        bucket="cpr-cache",
        key=f"pipelines/data-in-pipeline/transformation_errors/{run_id}-transform-errors.json",
    )


@task(log_prints=True)
def cache_extract_errors(errors: list[RecordValidationFailure], run_id: str):
    """Cache extract errors to S3."""

    error_data = [f"{e.import_ids}: {e.error}" for e in errors]
    upload_to_s3(
        json.dumps(error_data),
        bucket="cpr-cache",
        key=f"pipelines/data-in-pipeline/extract_errors/{run_id}-extract-errors.json",
    )


@task(log_prints=True)
@pipeline_metrics.track(operation=Operation.IDENTIFY)
def identify(
    extracted: list[ExtractedEnvelope[list[NavigatorFamily]]],
) -> list[Identified[NavigatorFamily]]:
    """Identify source document type."""
    return identify_navigator_families(extracted)


def transform_duplicate_collections(
    collections: dict[str, Document], documents: list[Document]
):
    """
    Combines duplicate collection documents with a single link to a different related family document
    into one collection document with links to all related family documents
    """
    for doc in documents:
        if doc.id not in collections:
            collections[doc.id] = doc
        else:
            collections[doc.id].documents.extend(doc.documents)


@task(log_prints=True)
@pipeline_metrics.track(operation=Operation.TRANSFORM)
def transform(
    identified_families: list[Identified[NavigatorFamily]],
) -> tuple[list[Document], list[Exception | TransformWarning]]:
    """Transform all families to target format, collecting successes and failures.

    The errors list mixes fatal `Exception`s (transformation failed entirely, no
    document produced) with non-fatal `TransformWarning`s (transformation
    succeeded, but a sub-step had to skip something — the document IS in the
    returned list). Callers that need to distinguish can match on the type.
    """
    _LOGGER = get_logger()

    all_documents: list[Document] = []
    all_collections: dict = {}
    errors: list[Exception | TransformWarning] = []

    for family in identified_families:
        result = transform_navigator_family(family)
        match result:
            case Success(output):
                all_documents.extend(output.documents)
                transform_duplicate_collections(
                    all_collections, output.collection_documents
                )
                for warning in output.warnings:
                    _LOGGER.warning(
                        "transform warning",
                        extra={
                            "family_id": family.id,
                            "warning": warning.model_dump(),
                        },
                    )
                errors.extend(output.warnings)
            case Failure(error):
                _LOGGER.warning(f"Transformation failed: {error}")
                pipeline_metrics.record_error(Operation.TRANSFORM, ErrorType.TRANSFORM)
                pipeline_metrics.record_processed(PipelineType.FAMILY, Status.FAILURE)
                errors.append(error)
            case _:
                pipeline_metrics.record_processed(PipelineType.FAMILY, Status.FAILURE)
                errors.append(Exception("Unexpected transformed result state"))

    _LOGGER.info(
        f"Transformation complete: {len(all_documents)} documents from "
        f"{len(identified_families)} families ({len(errors)} issues)"
    )

    all_transformed = all_documents + list(all_collections.values())
    return all_transformed, errors


# ---------------------------------------------------------------------
#  FLOW ORCHESTRATION
# ---------------------------------------------------------------------
@flow(
    log_prints=True,
    on_failure=[SlackNotify.message],
)
@pipeline_metrics.track(
    pipeline_type=PipelineType.FAMILY, scope="batch", flush_on_exit=True
)
def data_in_pipeline(
    ids: list[str] | None = None,
) -> PipelineResult:
    """Run the full Navigator ETL pipeline.

    If IDs are provided, processes only those specific families.
    If no IDs are provided, processes all families from the API.

    Steps:
        1. Extract families from Navigator API (all or by ID).
        2. Identify their source type.
        3. Transform to target schema.
        4. Load transformed documents to S3 cache.
    """
    _LOGGER = get_logger()
    _LOGGER.info("ETL pipeline started")

    # Set flow_run_name early so all metrics (including extract) have it
    run_id = flow_run.get_name() or "unknown"
    pipeline_metrics.set_flow_run_name(run_id)

    # If IDs provided, process only those families
    if ids is not None:
        _LOGGER.info(f"Processing {len(ids)} specific families")
    else:
        # Otherwise, process all families (existing batch logic)
        _LOGGER.info("Processing all families")

    # -------------------------
    # EXTRACT
    # -------------------------
    extracted_result = extract(ids)
    cache_extraction_result(extracted_result)

    # An incomplete extract (missing pages, drifted pagination) must stop the run
    # before anything is cached, otherwise a truncated dataset overwrites the
    # latest output. Individual families failing validation are a partial success.
    record_failures = [
        f for f in extracted_result.failures if isinstance(f, RecordValidationFailure)
    ]
    incomplete_extract_failures = [
        f
        for f in extracted_result.failures
        if not isinstance(f, RecordValidationFailure)
    ]

    if incomplete_extract_failures:
        pipeline_metrics.record_processed(PipelineType.FAMILY, Status.FAILURE)
        raise Exception(
            f"Extract incomplete, aborting before caching: {incomplete_extract_failures}"
        )

    if record_failures:
        _LOGGER.error(f"Extraction failed for some families: {record_failures}")
        pipeline_metrics.record_processed(PipelineType.FAMILY, Status.PARTIAL)
        cache_extract_errors(record_failures, run_id)
        asyncio.run(
            SlackNotify.send_custom_message(
                message=(
                    f"⚠️ *Partial extract failure* in `{run_id}`\n"
                    f"*Failed:* {len(record_failures)} families\n"
                    f"*Succeeded:* {len(extracted_result.envelopes)}\n"
                    f"Failed IDs cached to S3 → `https://eu-west-1.console.aws.amazon.com/s3/object/cpr-cache?region=eu-west-1&prefix=pipelines/data-in-pipeline/extract_errors/{run_id}-extract-errors.json`"
                )
            )
        )

    envelopes = extracted_result.envelopes

    family_count = sum(len(env.data) for env in envelopes)
    pipeline_metrics.log_run_info(PipelineType.FAMILY, family_count, run_id)

    if not envelopes:
        _LOGGER.info("No families found to process")
        raise Exception("No families found to process")

    # -------------------------
    # IDENTIFY
    # -------------------------

    identified_families = identify(envelopes)

    # -------------------------
    # TRANSFORM
    # -------------------------
    transformed_documents, errors = transform(identified_families)

    if errors:
        cache_transform_errors(errors, run_id)
        asyncio.run(
            SlackNotify.send_custom_message(
                message=(
                    f"⚠️ *Partial transform failure* in `{run_id}`\n"
                    f"*Failed:* {len(errors)} / {family_count} families\n"
                    f"*Succeeded:* {len(transformed_documents)}\n"
                    f"Failed IDs cached to S3 → `https://eu-west-1.console.aws.amazon.com/s3/object/cpr-cache?region=eu-west-1&prefix=pipelines/data-in-pipeline/transformation_errors/{run_id}-transform-errors.json`"
                )
            )
        )
        pipeline_metrics.record_processed(PipelineType.FAMILY, Status.PARTIAL)
        _LOGGER.exception(f"Transformation errors: {len(errors)}")

    if len(transformed_documents) == 0:
        _LOGGER.error("No documents were transformed successfully; aborting load")
        pipeline_metrics.record_processed(PipelineType.FAMILY, Status.FAILURE)
        raise Exception("No documents transformed successfully")

    # -------------------------
    # CACHE TO S3
    # -------------------------
    # We only cache the results if this was a complete run.
    # Otherwise we would just write out a partial response as the output
    # which is incorrect.
    if not ids:
        jsonl_future = cache_jsonl_to_s3.submit(transformed_documents, run_id)
        jsonl_future.result()
    else:
        partial_jsonl_future = cache_partial_transform_jsonl_to_s3.submit(
            transformed_documents, run_id
        )
        partial_jsonl_future.result()

    _LOGGER.info("ETL pipeline completed successfully!")

    return PipelineResult(
        documents_processed=len(transformed_documents),
        status="success",
    )
