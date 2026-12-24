"""S3 object storage client and per-bucket implementation."""

from __future__ import annotations

import logging
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from celerity.resources.bucket.errors import BucketError
from celerity.resources.bucket.providers.s3.listing import (
    S3ObjectListing,
    S3ObjectVersionListing,
)
from celerity.resources.bucket.providers.s3.upload import put_body
from celerity.resources.bucket.types import (
    Bucket,
    CopyDestination,
    CopyObjectOptions,
    CopyObjectResult,
    DeleteFailure,
    DeleteManyResult,
    DeleteOptions,
    DeleteUnsent,
    ExistsOptions,
    GetObjectOptions,
    GetObjectResult,
    InfoOptions,
    ListObjectsOptions,
    ObjectInfo,
    ObjectListing,
    ObjectRef,
    ObjectStorage,
    ObjectVersionListing,
    PutObjectOptions,
    PutObjectResult,
    SignedUrl,
    SignUrlOptions,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Sequence

    import aioboto3
    from types_aiobotocore_s3.client import S3Client
    from types_aiobotocore_s3.type_defs import ObjectIdentifierTypeDef

    from celerity.resources.bucket.providers.s3.types import S3ObjectStorageConfig
    from celerity.resources.bucket.types import PutObjectBody
    from celerity.types.telemetry import CelerityTracer

logger = logging.getLogger("celerity.bucket.s3")


class S3ObjectStorage(ObjectStorage):
    """ObjectStorage backed by S3 via aioboto3."""

    def __init__(
        self,
        session: aioboto3.Session,
        config: S3ObjectStorageConfig,
        tracer: CelerityTracer | None = None,
        resource_ids: dict[str, str] | None = None,
        resource_regions: dict[str, str] | None = None,
    ) -> None:
        self._session = session
        self._config = config
        self._tracer = tracer
        self._resource_ids = resource_ids or {}
        self._resource_regions = resource_regions or {}
        self._exit_stack = AsyncExitStack()
        # One client per region, keyed by it, with the empty string standing for
        # the application's own. A single client was enough while every bucket
        # was one the deployment created for this application, since those are
        # all in its region. A bucket the blueprint declares as external may be
        # anywhere, and S3 refuses a request that reaches the wrong region
        # rather than routing it.
        self._clients: dict[str, S3Client] = {}

    async def _ensure_client(self, region: str = "") -> S3Client:
        """Lazily create the S3 client for a region on first use.

        An empty region is the application's own, which is what the
        deployment records for everything it created for this application.
        """
        client = self._clients.get(region)
        if client is None:
            kwargs: dict[str, Any] = {}
            if self._config.endpoint_url:
                kwargs["endpoint_url"] = self._config.endpoint_url
            # The recorded region where there is one, and the captured
            # configuration's otherwise, which is the application's own.
            if region or self._config.region:
                kwargs["region_name"] = region or self._config.region
            from botocore.config import Config as BotoConfig

            s3_config: dict[str, Any] = {}
            if self._config.force_path_style:
                s3_config["addressing_style"] = "path"
            kwargs["config"] = BotoConfig(
                s3=s3_config or None,  # type: ignore[arg-type]
                signature_version="s3v4",
            )
            if self._config.credentials:
                kwargs["aws_access_key_id"] = self._config.credentials.access_key_id
                kwargs["aws_secret_access_key"] = self._config.credentials.secret_access_key
            client = await self._exit_stack.enter_async_context(
                self._session.client("s3", **kwargs)
            )
            self._clients[region] = client
            logger.debug(
                "created S3 client region=%s endpoint=%s",
                region or self._config.region,
                self._config.endpoint_url,
            )
        return client

    def bucket(self, name: str) -> Bucket:
        bucket_name = self._resource_ids.get(name, name)
        region = self._resource_regions.get(name, "")
        return S3Bucket(
            client_provider=partial(self._ensure_client, region),
            bucket_name=bucket_name,
            tracer=self._tracer,
            region=region,
        )

    async def close(self) -> None:
        """Close the underlying client session."""
        await self._exit_stack.aclose()
        self._clients.clear()


class S3Bucket(Bucket):
    """Per-bucket S3 implementation."""

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[S3Client]],
        bucket_name: str,
        tracer: CelerityTracer | None = None,
        region: str = "",
    ) -> None:
        self._client_provider = client_provider
        self._bucket_name = bucket_name
        self._tracer = tracer
        # Where the deployment recorded this bucket, which is empty for one it
        # created for this application. Read by another instance of this class,
        # which is how a copy reaches the destination's own client.
        self._region = region

    async def _traced(
        self,
        name: str,
        fn: Callable[..., Awaitable[Any]],
        attributes: dict[str, Any] | None = None,
    ) -> Any:
        """Execute *fn* within a tracer span if a tracer is available."""
        if not self._tracer:
            return await fn()
        return await self._tracer.with_span(name, lambda _span: fn(), attributes=attributes)

    async def get(
        self,
        key: str,
        options: GetObjectOptions | None = None,
    ) -> GetObjectResult | None:
        result: GetObjectResult | None = await self._traced(
            "celerity.bucket.get",
            lambda: self._get(key, options),
            attributes={"bucket.name": self._bucket_name, "bucket.key": key},
        )
        return result

    async def put(
        self,
        key: str,
        body: PutObjectBody,
        options: PutObjectOptions | None = None,
    ) -> PutObjectResult:
        buffered = isinstance(body, str | bytes | bytearray)
        result: PutObjectResult = await self._traced(
            "celerity.bucket.put",
            lambda: self._put(key, body, options),
            attributes={
                "bucket.name": self._bucket_name,
                "bucket.key": key,
                "bucket.streamed": not buffered,
            },
        )
        return result

    async def delete(self, key: str, options: DeleteOptions | None = None) -> None:
        await self._traced(
            "celerity.bucket.delete",
            lambda: self._delete(key, options),
            attributes={"bucket.name": self._bucket_name, "bucket.key": key},
        )

    async def delete_many(self, refs: Sequence[ObjectRef]) -> DeleteManyResult:
        if not refs:
            return DeleteManyResult()

        result: DeleteManyResult = await self._traced(
            "celerity.bucket.delete_many",
            lambda: self._delete_many(refs),
            attributes={
                "bucket.name": self._bucket_name,
                "bucket.object_count": len(refs),
            },
        )
        return result

    async def info(self, key: str, options: InfoOptions | None = None) -> ObjectInfo | None:
        result: ObjectInfo | None = await self._traced(
            "celerity.bucket.info",
            lambda: self._info(key, options),
            attributes={"bucket.name": self._bucket_name, "bucket.key": key},
        )
        return result

    async def exists(self, key: str, options: ExistsOptions | None = None) -> bool:
        # The same head request info() makes: S3 has no cheaper way to ask, and
        # the answer is the presence of what the metadata describes.
        version = InfoOptions(version_id=options.version_id) if options else None
        return await self.info(key, version) is not None

    def list(
        self,
        options: ListObjectsOptions | None = None,
    ) -> ObjectListing:
        return S3ObjectListing(
            client_provider=self._client_provider,
            bucket_name=self._bucket_name,
            prefix=options.prefix if options else None,
            max_keys=options.max_keys if options else None,
            cursor=options.cursor if options else None,
            tracer=self._tracer,
        )

    def list_versions(
        self,
        options: ListObjectsOptions | None = None,
    ) -> ObjectVersionListing:
        return S3ObjectVersionListing(
            client_provider=self._client_provider,
            bucket_name=self._bucket_name,
            prefix=options.prefix if options else None,
            max_keys=options.max_keys if options else None,
            cursor=options.cursor if options else None,
            tracer=self._tracer,
        )

    async def copy(
        self,
        source_key: str,
        destination: CopyDestination,
        options: CopyObjectOptions | None = None,
    ) -> CopyObjectResult:
        dest_store = self._destination_store(destination)
        dest_bucket = dest_store._bucket_name
        result: CopyObjectResult = await self._traced(
            "celerity.bucket.copy",
            lambda: self._copy(source_key, destination.key, dest_store, options),
            attributes={
                "bucket.name": self._bucket_name,
                "bucket.key": source_key,
                "bucket.dest_key": destination.key,
                "bucket.dest_bucket": dest_bucket,
            },
        )
        return result

    def _destination_store(self, destination: CopyDestination) -> S3Bucket:
        """The bucket a copy writes into.

        A handle rather than a name, so the provider resolves it. The
        two have to be the same provider's: the store does the copying,
        and S3 cannot reach into another service's bucket. Said plainly
        rather than left as an attribute error, since the likely cause
        is a handle from another provider.
        """
        if destination.store is None:
            return self
        if not isinstance(destination.store, S3Bucket):
            raise BucketError(
                "The copy destination is not a bucket on AWS: S3 copies within "
                "itself, so both buckets have to be S3's, and this one is a "
                f"{type(destination.store).__name__}"
            )
        return destination.store

    async def sign_url(
        self,
        key: str,
        options: SignUrlOptions | None = None,
    ) -> SignedUrl:
        result: SignedUrl = await self._traced(
            "celerity.bucket.sign_url",
            lambda: self._sign_url(key, options),
            attributes={"bucket.name": self._bucket_name, "bucket.key": key},
        )
        return result

    async def _get(
        self,
        key: str,
        options: GetObjectOptions | None,
    ) -> GetObjectResult | None:
        logger.debug("get %s %s", self._bucket_name, key)
        client = await self._client_provider()
        params: dict[str, Any] = {"Bucket": self._bucket_name, "Key": key}
        if options:
            range_header = _build_range_header(options.range_start, options.range_end)
            if range_header:
                params["Range"] = range_header

        if options and options.version_id:
            params["VersionId"] = options.version_id

        try:
            response = await client.get_object(**params)
        except Exception as exc:
            if _is_not_found(exc) or _is_delete_marker(exc):
                return None
            raise BucketError(f"S3 get_object failed: {exc}", cause=exc) from exc

        body_stream = response["Body"]
        info = replace(
            _parse_head_response(key, response),
            size=_whole_object_size(response),
        )
        return GetObjectResult(
            body=_wrap_stream(body_stream),
            info=info,
            content_length=response.get("ContentLength", 0),
        )

    async def _put(
        self,
        key: str,
        body: PutObjectBody,
        options: PutObjectOptions | None,
    ) -> PutObjectResult:
        logger.debug("put %s %s", self._bucket_name, key)
        client = await self._client_provider()
        params: dict[str, Any] = {"Bucket": self._bucket_name, "Key": key}
        if options:
            if options.content_type:
                params["ContentType"] = options.content_type
            if options.metadata:
                params["Metadata"] = options.metadata

        return await put_body(client, params, body)

    async def _delete(self, key: str, options: DeleteOptions | None) -> None:
        logger.debug("delete %s %s", self._bucket_name, key)
        client = await self._client_provider()
        params: dict[str, Any] = {"Bucket": self._bucket_name, "Key": key}
        if options and options.version_id:
            params["VersionId"] = options.version_id

        try:
            await client.delete_object(**params)
        except Exception as exc:
            raise BucketError(f"S3 delete_object failed: {exc}", cause=exc) from exc

    async def _delete_many(self, refs: Sequence[ObjectRef]) -> DeleteManyResult:
        logger.debug("delete_many %s count=%d", self._bucket_name, len(refs))
        client = await self._client_provider()

        deleted: list[ObjectRef] = []
        failed: list[DeleteFailure] = []

        for i in range(0, len(refs), _S3_DELETE_LIMIT):
            chunk = refs[i : i + _S3_DELETE_LIMIT]
            try:
                response = await client.delete_objects(
                    Bucket=self._bucket_name,
                    # Quiet leaves out what was removed, which is half the
                    # answer this has to report, so it stays off.
                    Delete={"Objects": [_object_identifier(r) for r in chunk], "Quiet": False},
                )
            except Exception as exc:
                # The chunks before this one are gone. Reporting only a failure
                # would have the caller treat them as still there, so the
                # objects this request carried and every one not yet reached
                # are reported as unsent.
                error = BucketError(f"S3 delete_objects failed: {exc}", cause=exc)
                return DeleteManyResult(
                    deleted=deleted,
                    failed=failed,
                    unsent=[DeleteUnsent(ref=r, error=error) for r in refs[i:]],
                )

            for removed in response.get("Deleted", []):
                deleted.append(
                    ObjectRef(
                        key=removed.get("Key", ""),
                        version_id=removed.get("VersionId"),
                    )
                )
            for refused in response.get("Errors", []):
                failed.append(
                    DeleteFailure(
                        ref=ObjectRef(
                            key=refused.get("Key", ""),
                            version_id=refused.get("VersionId"),
                        ),
                        code=refused.get("Code", "Unknown"),
                        message=refused.get("Message", ""),
                    )
                )

        return DeleteManyResult(deleted=deleted, failed=failed)

    async def _info(self, key: str, options: InfoOptions | None) -> ObjectInfo | None:
        logger.debug("info %s %s", self._bucket_name, key)
        client = await self._client_provider()
        params: dict[str, Any] = {"Bucket": self._bucket_name, "Key": key}
        if options and options.version_id:
            params["VersionId"] = options.version_id

        try:
            response = await client.head_object(**params)
        except Exception as exc:
            if _is_not_found(exc) or _is_delete_marker(exc):
                return None
            raise BucketError(f"S3 head_object failed: {exc}", cause=exc) from exc

        return _parse_head_response(key, response)

    async def _copy(
        self,
        source_key: str,
        dest_key: str,
        dest_store: S3Bucket,
        options: CopyObjectOptions | None,
    ) -> CopyObjectResult:
        logger.debug("copy %s %s -> %s", self._bucket_name, source_key, dest_key)
        # The destination's client rather than this bucket's: S3 routes a copy to
        # the bucket being written to, and refuses a request that reaches another
        # region rather than forwarding it. The source may be elsewhere and S3
        # reads it from there.
        client = await dest_store._client_provider()
        dest_bucket = dest_store._bucket_name
        # The source is a path rather than two fields, and has to be escaped: a
        # key holding a question mark or a hash would otherwise be read as the
        # start of a query or a fragment.
        copy_source = quote(f"{self._bucket_name}/{source_key}")
        params: dict[str, Any] = {
            "Bucket": dest_bucket,
            "Key": dest_key,
            "CopySource": copy_source,
        }
        if options:
            if options.metadata is not None:
                params["Metadata"] = options.metadata
                params["MetadataDirective"] = "REPLACE"
            if options.content_type is not None:
                params["ContentType"] = options.content_type
                if "MetadataDirective" not in params:
                    params["MetadataDirective"] = "REPLACE"

        try:
            response = await client.copy_object(**params)
        except Exception as exc:
            raise BucketError(f"S3 copy_object failed: {exc}", cause=exc) from exc

        copied = response.get("CopyObjectResult") or {}
        return CopyObjectResult(
            etag=copied.get("ETag"),
            version_id=response.get("VersionId"),
        )

    async def _sign_url(
        self,
        key: str,
        options: SignUrlOptions | None,
    ) -> SignedUrl:
        logger.debug("sign_url %s %s", self._bucket_name, key)
        client = await self._client_provider()
        opts = options or SignUrlOptions()
        writing = opts.method != "get"
        client_method = "put_object" if writing else "get_object"

        params: dict[str, Any] = {"Bucket": self._bucket_name, "Key": key}
        # Signed into the URL, so an upload declaring a different content type
        # is refused. There is nothing to constrain on a read.
        if writing and opts.content_type:
            params["ContentType"] = opts.content_type

        try:
            url: str = await client.generate_presigned_url(
                ClientMethod=client_method,
                Params=params,
                ExpiresIn=opts.expires_in,
            )
        except Exception as exc:
            raise BucketError(f"S3 generate_presigned_url failed: {exc}", cause=exc) from exc

        return SignedUrl(
            url=url,
            expires_at=datetime.now(tz=UTC) + timedelta(seconds=opts.expires_in),
        )


def _object_identifier(ref: ObjectRef) -> ObjectIdentifierTypeDef:
    """Convert a reference to what S3 takes in a multiple delete."""
    identifier: ObjectIdentifierTypeDef = {"Key": ref.key}
    if ref.version_id:
        identifier["VersionId"] = ref.version_id
    return identifier


_S3_DELETE_LIMIT = 1000
"""S3's own ceiling on one delete_objects request."""


def _build_range_header(start: int | None, end: int | None) -> str | None:
    """Build an HTTP Range header value."""
    if start is not None and end is not None:
        return f"bytes={start}-{end}"
    if start is not None:
        return f"bytes={start}-"
    if end is not None:
        return f"bytes=0-{end}"
    return None


def _is_not_found(exc: Exception) -> bool:
    """Check if an exception is a 404 / NoSuchKey."""
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    code = response.get("Error", {}).get("Code", "")
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
    return code in ("NoSuchKey", "404", "Not Found") or status == 404


def _is_delete_marker(exc: Exception) -> bool:
    """Check if an exception is S3's answer for a version recording a deletion.

    A delete marker holds no object: it is what records that the key was
    deleted. S3 answers a read of one with 405 rather than 404, which is
    a different answer to the same question, so a read reports it as
    absence.

    Reachable through the contract rather than hypothetical, since
    ``list_versions`` hands back the markers along with the versions and
    their ids are the kind a caller passes straight back in. Only to be
    consulted on a read: a 405 from anything else is not this.
    """
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    code: str = response.get("Error", {}).get("Code", "")
    status: int = response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
    return code == "MethodNotAllowed" or status == 405


def _whole_object_size(response: Any) -> int:
    """Read the whole object's size, not the part a ranged read returned.

    A ranged answer carries the part's length in ``ContentLength`` and
    the whole in ``ContentRange`` as ``bytes start-end/total``.
    Reporting the part as the size would make size mean two different
    things depending on how the object was asked for; the part is the
    result's own ``content_length``.
    """
    content_range: str = response.get("ContentRange", "")
    _, _, total = content_range.partition("/")
    try:
        return int(total)
    except ValueError:
        length: int = response.get("ContentLength", 0)
        return length


def _parse_head_response(key: str, response: Any) -> ObjectInfo:
    """Parse an S3 GetObject/HeadObject response into ObjectInfo."""
    last_modified = response.get("LastModified")
    if last_modified is None:
        last_modified = datetime.now(tz=UTC)
    return ObjectInfo(
        key=key,
        size=response.get("ContentLength", 0),
        content_type=response.get("ContentType", ""),
        last_modified=last_modified,
        etag=response.get("ETag", "").strip('"'),
        metadata=response.get("Metadata", {}),
        version_id=response.get("VersionId"),
    )


async def _wrap_stream(body: Any) -> AsyncIterator[bytes]:
    """Wrap an S3 streaming body as an AsyncIterator[bytes]."""
    async for chunk in body:
        yield chunk
