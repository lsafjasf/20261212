"""Command-line interface for snapshot manifest verification."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from collections.abc import Sequence
from typing import IO

from .manifest import DEFAULT_CHUNK_SIZE, ManifestError
from .verify import Issue, VerifyResult, verify_manifest

REPORT_SPOOL_BYTES = 8 * 1024 * 1024


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="snapshot-manifest",
        description="Verify a snapshot manifest against an object directory.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    verify = subparsers.add_parser("verify", help="verify manifest entries")
    verify.add_argument("manifest", help="path to the manifest JSON/JSONL file")
    verify.add_argument(
        "--objects",
        required=True,
        help="root directory containing objects addressed by manifest path",
    )
    verify.add_argument(
        "--manifest-format",
        choices=("auto", "json", "jsonl"),
        default="auto",
        help="manifest input format (default: infer from extension)",
    )
    verify.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help="manifest and object read chunk size in bytes",
    )
    output = verify.add_mutually_exclusive_group()
    output.add_argument(
        "--report",
        metavar="PATH",
        help="write the full JSON report to PATH and print a text summary",
    )
    output.add_argument(
        "--json",
        action="store_true",
        help="write the full JSON report to stdout",
    )
    return parser


def _write_json_report(
    stream: IO[str],
    result: VerifyResult,
    spool: IO[str],
) -> None:
    stream.write('{"summary":')
    json.dump(result.summary, stream, ensure_ascii=False, separators=(",", ":"))
    stream.write(',"issues":[')
    spool.seek(0)
    first = True
    for line in spool:
        value = line.rstrip("\n")
        if not value:
            continue
        if not first:
            stream.write(",")
        stream.write(value)
        first = False
    stream.write('],"elapsed_seconds":')
    json.dump(round(result.elapsed_seconds, 6), stream)
    stream.write("}")


def _format_issue(issue: Issue) -> str:
    parts = [f"{issue.kind} #{issue.index}"]
    if issue.path is not None:
        parts.append(f"path={issue.path}")
    if issue.fingerprint is not None:
        parts.append(f"fingerprint={issue.fingerprint}")
    if issue.expected_length is not None:
        parts.append(f"expected_length={issue.expected_length}")
    if issue.actual_length is not None:
        parts.append(f"actual_length={issue.actual_length}")
    if issue.actual_fingerprint is not None:
        parts.append(f"actual_fingerprint={issue.actual_fingerprint}")
    if issue.detail is not None:
        parts.append(f"detail={issue.detail}")
    return " ".join(parts)


def _write_text_report(
    stream: IO[str],
    result: VerifyResult,
    spool: IO[str],
    manifest: str,
    objects: str,
) -> None:
    summary = result.summary
    status = "OK" if summary["healthy"] else "FAILED"
    print(f"manifest: {manifest}", file=stream)
    print(f"objects:  {objects}", file=stream)
    print(
        "entries:  {total} total, {ok} matched, {missing} missing, "
        "{length_mismatch} length mismatch, {replaced} replaced, "
        "{invalid} invalid, {unsafe_path} unsafe, {unreadable} unreadable".format(
            **summary
        ),
        file=stream,
    )
    print(
        "result:   {status} (match rate {rate:.2%}, {elapsed:.3f}s)".format(
            status=status,
            rate=summary["match_rate"],
            elapsed=result.elapsed_seconds,
        ),
        file=stream,
    )
    if summary["issue_count"]:
        print("issues:", file=stream)
        spool.seek(0)
        for line in spool:
            if not line.strip():
                continue
            print(f"  {_format_issue(Issue(**json.loads(line)))}", file=stream)


def _run_verify(args: argparse.Namespace) -> int:
    if args.chunk_size <= 0:
        print("error: --chunk-size must be positive", file=sys.stderr)
        return 2

    with tempfile.SpooledTemporaryFile(
        mode="w+",
        encoding="utf-8",
        newline="\n",
        max_size=REPORT_SPOOL_BYTES,
    ) as spool:

        def record_issue(issue: Issue) -> None:
            json.dump(
                issue.to_dict(),
                spool,
                ensure_ascii=False,
                separators=(",", ":"),
            )
            spool.write("\n")

        try:
            result = verify_manifest(
                args.manifest,
                args.objects,
                chunk_size=args.chunk_size,
                collect_issues=False,
                on_issue=record_issue,
                manifest_format=args.manifest_format,
            )
        except (ManifestError, OSError, ValueError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2

        if args.report:
            try:
                with open(args.report, "w", encoding="utf-8", newline="\n") as stream:
                    _write_json_report(stream, result, spool)
            except OSError as exc:
                print(f"error: cannot write report: {exc}", file=sys.stderr)
                return 2
            _write_text_report(
                sys.stdout, result, spool, args.manifest, args.objects
            )
        elif args.json:
            _write_json_report(sys.stdout, result, spool)
            sys.stdout.write("\n")
        else:
            _write_text_report(
                sys.stdout, result, spool, args.manifest, args.objects
            )
    return 0 if result.healthy else 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "verify":
            return _run_verify(args)
    except BrokenPipeError:
        try:
            sys.stdout.close()
        except OSError:
            pass
        return 2
    return 2
