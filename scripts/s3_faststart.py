#!/usr/bin/env python3
"""Move the ``moov`` atom to the beginning of MP4 objects in S3.

The command is deliberately a standalone backfill/maintenance worker. It never
changes an object until ffmpeg has produced and ffprobe has validated a complete
replacement in a temporary key.
"""

import argparse
import logging
import os
import subprocess
import tempfile
from pathlib import Path

import boto3

logger = logging.getLogger("s3_faststart")


def _read_atom_header(file_obj):
    header = file_obj.read(8)
    if len(header) != 8:
        return None
    size = int.from_bytes(header[:4], "big")
    atom_type = header[4:8]
    header_size = 8
    if size == 1:
        extended = file_obj.read(8)
        if len(extended) != 8:
            return None
        size = int.from_bytes(extended, "big")
        header_size = 16
    elif size == 0:
        return None
    if size < header_size:
        return None
    return atom_type, size, header_size


def is_faststart(path: Path) -> bool:
    """Return true when a top-level ``moov`` atom precedes ``mdat``."""

    with path.open("rb") as file_obj:
        saw_mdat = False
        while True:
            atom = _read_atom_header(file_obj)
            if atom is None:
                return False
            atom_type, size, header_size = atom
            if atom_type == b"mdat":
                saw_mdat = True
            elif atom_type == b"moov":
                return not saw_mdat
            file_obj.seek(size - header_size, os.SEEK_CUR)


def run_checked(command):
    logger.debug("Running: %s", " ".join(map(str, command)))
    return subprocess.run(command, check=True, capture_output=True, text=True)


def remux_faststart(source: Path, destination: Path, ffmpeg: str, ffprobe: str) -> None:
    run_checked(
        [
            ffmpeg,
            "-hide_banner",
            "-loglevel",
            "error",
            "-y",
            "-i",
            str(source),
            "-map",
            "0",
            "-c",
            "copy",
            "-movflags",
            "+faststart",
            str(destination),
        ]
    )
    run_checked(
        [
            ffprobe,
            "-hide_banner",
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            str(destination),
        ]
    )
    if not is_faststart(destination):
        raise RuntimeError("ffmpeg output does not have moov before mdat")


def optimize_object(
    client,
    bucket: str,
    key: str,
    *,
    ffmpeg: str,
    ffprobe: str,
    temp_dir: str | None,
    dry_run: bool,
) -> str:
    """Optimize one object and return ``optimized``, ``skipped`` or ``failed``."""

    if not key.lower().endswith(".mp4") or key.endswith(".faststart.tmp"):
        return "skipped"

    head = client.head_object(Bucket=bucket, Key=key)
    content_type = (head.get("ContentType") or "").lower()
    if content_type and content_type not in ("video/mp4", "application/mp4"):
        return "skipped"

    with tempfile.TemporaryDirectory(dir=temp_dir, prefix="synapse-faststart-") as work:
        source = Path(work) / "source.mp4"
        output = Path(work) / "optimized.mp4"
        client.download_file(bucket, key, str(source))
        if is_faststart(source):
            return "skipped"
        if dry_run:
            logger.info("Would optimize s3://%s/%s", bucket, key)
            return "optimized"

        remux_faststart(source, output, ffmpeg, ffprobe)
        temporary_key = f"{key}.faststart.tmp"
        extra_args = {"ContentType": head.get("ContentType", "video/mp4")}
        if head.get("CacheControl"):
            extra_args["CacheControl"] = head["CacheControl"]
        if head.get("ContentDisposition"):
            extra_args["ContentDisposition"] = head["ContentDisposition"]
        if head.get("ContentEncoding"):
            extra_args["ContentEncoding"] = head["ContentEncoding"]
        if head.get("Metadata"):
            extra_args["Metadata"] = head["Metadata"]
        client.upload_file(str(output), bucket, temporary_key, ExtraArgs=extra_args)
        client.copy_object(
            Bucket=bucket,
            Key=key,
            CopySource={"Bucket": bucket, "Key": temporary_key},
            MetadataDirective="REPLACE",
            **extra_args,
        )
        client.delete_object(Bucket=bucket, Key=temporary_key)
        logger.info("Optimized s3://%s/%s", bucket, key)
        return "optimized"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bucket")
    parser.add_argument("--prefix", default="")
    parser.add_argument("--max-objects", type=int)
    parser.add_argument("--temp-dir")
    parser.add_argument("--ffmpeg", default="ffmpeg")
    parser.add_argument("--ffprobe", default="ffprobe")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO)

    client = boto3.client("s3")
    counts = {"optimized": 0, "skipped": 0, "failed": 0}
    seen = 0
    paginator = client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=args.bucket, Prefix=args.prefix)
    for page in pages:
        for item in page.get("Contents", []):
            if args.max_objects is not None and seen >= args.max_objects:
                break
            seen += 1
            key = item["Key"]
            try:
                result = optimize_object(
                    client,
                    args.bucket,
                    key,
                    ffmpeg=args.ffmpeg,
                    ffprobe=args.ffprobe,
                    temp_dir=args.temp_dir,
                    dry_run=args.dry_run,
                )
            except Exception:
                counts["failed"] += 1
                logger.exception("Failed to optimize s3://%s/%s", args.bucket, key)
            else:
                counts[result] += 1
        if args.max_objects is not None and seen >= args.max_objects:
            break

    logger.info("Finished: %s", counts)
    return 1 if counts["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
