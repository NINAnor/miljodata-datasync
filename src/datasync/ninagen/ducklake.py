from pathlib import Path
from shutil import copyfileobj
from string import ascii_lowercase, ascii_uppercase
from tempfile import TemporaryDirectory
from typing import NamedTuple
from urllib.parse import urlsplit
from uuid import UUID

import duckdb
import s3fs
import typer
from environ.compat import ImproperlyConfigured
from s3fs.utils import FileExpired

from ..settings import env, log
from .snp_analysis import snp_calls

CATALOG_KEY = "lake/catalog.ducklake"
DATA_PREFIX = "lake/data/"
SNP_ANALYSIS = "SNP"
IDENTIFIER_CASE = str.maketrans(ascii_uppercase, ascii_lowercase)


class PlateSource(NamedTuple):
    key: str
    analysis_number: int


def s3_filesystem(name: str) -> tuple[s3fs.S3FileSystem, str]:
    prefix = f"NINAGEN_{name}_S3_"
    endpoint = env.str(f"{prefix}ENDPOINT")
    parsed = urlsplit(endpoint)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"{prefix}ENDPOINT must be a full HTTP(S) origin URL")
    bucket = env.str(f"{prefix}BUCKET")
    access_key = env.str(f"{prefix}ACCESS_KEY")
    secret_key = env.str(f"{prefix}SECRET_KEY")
    if not bucket or not access_key or not secret_key:
        raise ValueError(f"{prefix}BUCKET, ACCESS_KEY and SECRET_KEY are required")
    return s3fs.S3FileSystem(
        endpoint_url=endpoint,
        key=access_key,
        secret=secret_key,
        use_listings_cache=False,
        skip_instance_cache=True,
        client_kwargs={"region_name": "us-east-1"},
        config_kwargs={
            "s3": {"addressing_style": "path"},
            "request_checksum_calculation": "when_required",
            "response_checksum_validation": "when_required",
        },
    ), bucket


def open_lake(
    db: duckdb.DuckDBPyConnection,
    catalog: Path,
    export: s3fs.S3FileSystem,
    data_path: str,
    *,
    create: bool,
) -> None:
    for extension in ("httpfs", "ducklake"):
        db.install_extension(extension)
        db.load_extension(extension)
    endpoint = urlsplit(export.endpoint_url)
    db.execute(
        """CREATE SECRET ninagen_export (
            TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, USE_SSL ?,
            URL_STYLE 'path', REGION 'us-east-1', SCOPE ?
        )""",
        [
            export.key,
            export.secret,
            endpoint.netloc,
            endpoint.scheme == "https",
            data_path,
        ],
    )
    db.execute(
        """ATTACH ? AS lake (
            DATA_PATH ?, CREATE_IF_NOT_EXISTS ?, DATA_INLINING_ROW_LIMIT 0
        )""",
        [f"ducklake:{catalog}", data_path, create],
    )
    if create:
        db.execute("""
            CREATE TABLE lake.SNP (
                plate_id UUID, analysis_number INTEGER, position INTEGER,
                genlab_id VARCHAR, gene VARCHAR, allele1 INTEGER, allele2 INTEGER,
                result_file VARCHAR
            );
            CREATE TABLE lake.ingested_files (
                analysis_type VARCHAR, plate_id UUID, result_file VARCHAR,
                etag VARCHAR, row_count BIGINT
            );
        """)


def download_catalog(
    export: s3fs.S3FileSystem, bucket: str, catalog: Path
) -> str | None:
    try:
        source = export.open(f"{bucket}/{CATALOG_KEY}", "rb")
    except FileNotFoundError:
        # s3fs maps both a missing object and a missing bucket to FileNotFoundError.
        export.info(bucket, refresh=True)
        return None

    with source:
        if source.details["type"] == "directory":
            return None
        # s3fs pins every read to the ETag from this open's uncached HEAD.
        etag = source.details.get("ETag")
        if not etag:
            raise ValueError("Existing catalog has no ETag")
        with catalog.open("wb") as output:
            copyfileobj(source, output)
    return etag


def refresh_pivoted_view(db: duckdb.DuckDBPyConnection) -> None:
    genes = db.execute("SELECT DISTINCT gene FROM lake.SNP ORDER BY gene").fetchall()
    reserved = {gene.translate(IDENTIFIER_CASE) for (gene,) in genes}
    used = set()
    markers = []
    for (gene,) in genes:
        if "\0" in gene:
            raise ValueError("SNP gene names cannot contain a NUL character")
        literal = "'" + gene.replace("'", "''") + "'"
        folded = gene.translate(IDENTIFIER_CASE)
        if folded in used:
            # DuckDB identifiers are ASCII case-insensitive, even when quoted.
            suffix = 2
            while f"{folded}_{suffix}" in reserved or f"{folded}_{suffix}" in used:
                suffix += 1
            folded = f"{folded}_{suffix}"
            alias = f"{gene}_{suffix}".replace('"', '""')
            literal += f' AS "{alias}"'
        used.add(folded)
        markers.append(literal)

    keys = "plate_id, analysis_number, position, genlab_id, result_file"
    if markers:
        # DuckDB views require an explicit IN list; dynamic PIVOT is not supported.
        query = f"""
            PIVOT SNP ON gene IN ({", ".join(markers)})
            USING first(allele1) AS allele1, first(allele2) AS allele2
            GROUP BY {keys}
        """
    else:
        query = f"SELECT DISTINCT {keys} FROM SNP"  # noqa: S608

    # Bind the unqualified SNP to this catalog, independent of a reader's alias.
    db.execute("USE lake")
    try:
        db.execute(f"CREATE OR REPLACE VIEW SNP_pivoted AS {query}")  # noqa: S608
    finally:
        db.execute("USE memory")


def eligible_plates(
    db: duckdb.DuckDBPyConnection,
    export: s3fs.S3FileSystem,
    bucket: str,
    work: Path,
    prefix: str,
) -> dict[UUID, PlateSource]:
    types = work / "analysis_type.parquet"
    plates = work / "analysis_plate.parquet"
    export.get_file(f"{bucket}/tables/analysis_type.parquet", str(types))
    export.get_file(f"{bucket}/tables/analysis_plate.parquet", str(plates))

    names = {}
    for type_id, name in db.execute(
        "SELECT id, name FROM read_parquet(?)", [str(types)]
    ).fetchall():
        if type_id is None or type_id in names:
            raise ValueError(f"Ambiguous analysis type {type_id}")
        if name is not None and not isinstance(name, str):
            raise ValueError(f"Invalid name for analysis type {type_id}")
        names[type_id] = name

    seen: set[UUID] = set()
    eligible: dict[UUID, PlateSource] = {}
    for plate_id, type_id, result_file, analysis_number in db.execute(
        """SELECT id, analysis_type_id, result_file, analysis_number
        FROM read_parquet(?)""",
        [str(plates)],
    ).fetchall():
        plate_id = UUID(str(plate_id))
        if plate_id in seen:
            raise ValueError(f"Duplicate analysis plate {plate_id}")
        seen.add(plate_id)
        if type(analysis_number) is not int or not -(2**31) <= analysis_number < 2**31:
            raise ValueError(f"Invalid analysis_number for plate {plate_id}")
        if type_id is None:
            continue
        if type_id not in names:
            raise ValueError(f"Unknown analysis type {type_id} for plate {plate_id}")
        name = names[type_id]
        if name != SNP_ANALYSIS or result_file is None or result_file == "":
            continue
        if (
            not isinstance(result_file, str)
            or not result_file.strip()
            or result_file.startswith("/")
            or "://" in result_file
            or "\\" in result_file
            or any(part in {".", ".."} for part in result_file.split("/"))
        ):
            raise ValueError(f"Invalid media reference for plate {plate_id}")
        if result_file.lower().endswith(".csv"):
            eligible[plate_id] = PlateSource(f"{prefix}{result_file}", analysis_number)
    return eligible


def replace_plate(
    db: duckdb.DuckDBPyConnection,
    plate: UUID,
    source: PlateSource | None = None,
    etag: str | None = None,
) -> None:
    db.begin()
    try:
        db.execute("DELETE FROM lake.SNP WHERE plate_id = ?", [plate])
        db.execute(
            """DELETE FROM lake.ingested_files
            WHERE analysis_type = ? AND plate_id = ?""",
            [SNP_ANALYSIS, plate],
        )
        if source is not None:
            ((expected,),) = db.execute("SELECT count(*) FROM staged_calls").fetchall()
            db.execute(
                """INSERT INTO lake.SNP (
                    plate_id, analysis_number, position, genlab_id, gene,
                    allele1, allele2, result_file
                )
                SELECT ?, ?, position, genlab_id, gene, alle1, alle2, ?
                FROM staged_calls""",
                [plate, source.analysis_number, source.key],
            )
            ((actual,),) = db.execute(
                "SELECT count(*) FROM lake.SNP WHERE plate_id = ?", [plate]
            ).fetchall()
            if actual != expected:
                raise RuntimeError(
                    f"Plate {plate}: staged {expected} calls but stored {actual}"
                )
            db.execute(
                "INSERT INTO lake.ingested_files VALUES (?, ?, ?, ?, ?)",
                [SNP_ANALYSIS, plate, source.key, etag, expected],
            )
        db.commit()
    except Exception:
        db.rollback()
        raise


def reconcile(
    db: duckdb.DuckDBPyConnection,
    media: s3fs.S3FileSystem,
    bucket: str,
    eligible: dict[UUID, PlateSource],
) -> dict[str, int]:
    tracking = db.execute(
        """SELECT plate_id, result_file, etag
        FROM lake.ingested_files WHERE analysis_type = ?""",
        [SNP_ANALYSIS],
    ).fetchall()
    previous = {plate: (key, etag) for plate, key, etag in tracking}
    if len(previous) != len(tracking) or any(
        not plate or not key or not etag for plate, key, etag in tracking
    ):
        raise ValueError("Invalid SNP tracking in existing DuckLake")

    counts = dict(loaded=0, skipped=0, removed=0, failed=0, renumbered_rows=0)
    for plate in previous.keys() - eligible.keys():
        replace_plate(db, plate)
        counts["removed"] += 1

    for plate, plate_source in eligible.items():
        key = plate_source.key
        try:
            with media.open(f"{bucket}/{key}", "rt", encoding="utf-8") as source:
                details = source.buffer.details
                if details["type"] == "directory":
                    raise FileNotFoundError(key)
                etag = details.get("ETag")
                if not etag:
                    raise RuntimeError(f"Media HEAD did not return an ETag for {key}")
                if previous.get(plate) == (key, etag):
                    counts["skipped"] += 1
                    continue
                text = source.read()
            db.execute("DROP TABLE IF EXISTS memory.main.staged_calls")
            snp_calls(db, text, for_lake=True).create("memory.main.staged_calls")
        except (
            OSError,
            ValueError,
            duckdb.InvalidInputException,
            duckdb.BinderException,
            duckdb.ConversionException,
        ) as error:
            if isinstance(error, FileNotFoundError):
                media.info(bucket, refresh=True)
            elif isinstance(error, OSError) and not isinstance(error, FileExpired):
                # Some S3 implementations' 412 errors aren't mapped to FileExpired.
                code = (
                    getattr(error.__cause__, "response", {})
                    .get("Error", {})
                    .get("Code")
                )
                if code not in {"PreconditionFailed", "412"}:
                    raise
            log.warning(
                "ninagen_plate_failed", plate_id=str(plate), key=key, error=str(error)
            )
            counts["failed"] += 1
            continue

        replace_plate(db, plate, plate_source, etag)
        counts["loaded"] += 1

    # The number belongs to the plate, even when a failed CSV leaves last-good calls.
    if eligible:
        ((counts["renumbered_rows"],),) = db.execute(
            """UPDATE lake.SNP AS snp
            SET analysis_number = manifest.analysis_number
            FROM (
                SELECT unnest(?::UUID[]) AS plate_id,
                       unnest(?::INTEGER[]) AS analysis_number
            ) AS manifest
            WHERE snp.plate_id = manifest.plate_id
              AND snp.analysis_number IS DISTINCT FROM manifest.analysis_number""",
            [list(eligible), [source.analysis_number for source in eligible.values()]],
        ).fetchall()
    return counts


def sync_ducklake() -> None:
    """Update the frozen Ninagen SNP DuckLake.

    The export S3 bucket holds tables/analysis_plate.parquet,
    tables/analysis_type.parquet, and the published lake/catalog.ducklake.
    The media S3 bucket holds the source SNP CSVs and is read-only for this job.

    Set ENDPOINT, BUCKET, ACCESS_KEY, and SECRET_KEY for each of the
    NINAGEN_EXPORT_S3_ and NINAGEN_MEDIA_S3_ prefixes. Use full HTTP(S) URLs for
    the endpoints. Set DAG_RUN_WORK_DIR to a writable directory (Dagu sets it
    for scheduled runs).

    NINAGEN_MEDIA_PREFIX defaults to media. Set it to an empty string if the
    manifest already gives paths relative to the media bucket.

    A CSV with the same key and ETag is skipped without downloading it. If a
    listed CSV is missing, changes during download, or cannot be parsed, the
    command logs the failure, keeps any previous result, and continues with
    the other plates. That file is retried on the next run.

    Rebuild the entire lake manually after a lake schema change.
    """
    try:
        export, export_bucket = s3_filesystem("EXPORT")
        media, media_bucket = s3_filesystem("MEDIA")
        prefix = env.str("NINAGEN_MEDIA_PREFIX", default="media").strip("/")
        if prefix:
            prefix += "/"
        root = Path(env.str("DAG_RUN_WORK_DIR"))
        with TemporaryDirectory(prefix="ninagen-", dir=root) as directory:
            work = Path(directory)
            catalog = work / "catalog.ducklake"
            with duckdb.connect() as db:
                eligible = eligible_plates(db, export, export_bucket, work, prefix)
                previous_etag = download_catalog(export, export_bucket, catalog)
                create = previous_etag is None
                open_lake(
                    db,
                    catalog,
                    export,
                    f"s3://{export_bucket}/{DATA_PREFIX}",
                    create=create,
                )
                counts = reconcile(db, media, media_bucket, eligible)
                data_changed = counts["loaded"] > 0 or counts["removed"] > 0
                if create or data_changed:
                    refresh_pivoted_view(db)
                db.execute("DETACH lake")

            publish = create or data_changed or counts["renumbered_rows"] > 0
            log.info("ninagen_lake_reconciled", **counts)
            if publish:
                condition = (
                    {"IfNoneMatch": "*"}
                    if previous_etag is None
                    else {"IfMatch": previous_etag}
                )
                # put_file can switch to multipart and drop the replacement If-Match
                # at completion. Publish the catalog in a single conditional PUT.
                with catalog.open("rb") as body:
                    export.call_s3(
                        "put_object",
                        Bucket=export_bucket,
                        Key=CATALOG_KEY,
                        Body=body,
                        **condition,
                    )
                log.info("ninagen_lake_published", key=CATALOG_KEY)
    except (
        duckdb.Error,
        ImproperlyConfigured,
        OSError,
        RuntimeError,
        ValueError,
    ) as error:
        log.error("ninagen_lake_sync_failed", error=str(error))
        raise typer.Exit(1) from error
