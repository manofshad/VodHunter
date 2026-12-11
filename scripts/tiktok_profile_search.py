import argparse
import json
import re
import subprocess
import sys
import time
from datetime import UTC, datetime
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

DESCRIPTION = """Audit VodHunter with the latest videos from a public TikTok profile.

Requires Python 3.11+ and yt-dlp on PATH (tested with yt-dlp 2026.03.03).
Example:
    python scripts/tiktok_profile_search.py "https://www.tiktok.com/@jasontheween" --output jason.json
Replay the exact selected videos with --replay jason.json --output replay.json.
"""


class SearchHTTPError(OSError):
    def __init__(self, response):
        super().__init__(str(response))
        self.diagnostic = {"http_status": response.code, "message": str(response)}
        try:
            payload = json.load(response)
        except (OSError, HTTPException, ValueError):
            return
        if isinstance(payload, dict):
            detail = payload.get("detail", payload)
            if isinstance(detail, dict):
                for key in ("code", "message"):
                    if isinstance(detail.get(key), str):
                        self.diagnostic[key] = detail[key]


def tiktok_metadata(url, *options):
    completed = subprocess.run(
        ["yt-dlp", "--ignore-config", "--skip-download", "--dump-single-json", *options, url],
        stdout=subprocess.PIPE,
        encoding="utf-8",
        check=True,
        timeout=120,
    )
    return json.loads(completed.stdout)


def discover_videos(profile, count, scan_limit, report):
    playlist = tiktok_metadata(profile, "--flat-playlist", "--playlist-end", str(scan_limit))
    candidates = {}
    for entry in playlist["entries"]:
        url = entry["url"]
        post = re.fullmatch(re.escape(profile) + r"/(?:video|photo)/(\d+)", url, re.IGNORECASE)
        if post is None:
            raise ValueError(f"Unexpected profile entry URL: {url}")
        candidates[post[1]] = {"id": post[1], "url": url, "posted_at": entry["timestamp"]}

    for candidate in sorted(candidates.values(), key=lambda item: (item["posted_at"], int(item["id"])), reverse=True):
        if "/photo/" in candidate["url"]:
            report["skipped"].append({**candidate, "reason": "photo_post"})
            continue
        metadata = tiktok_metadata(candidate["url"], "--no-playlist")
        if metadata["id"] != candidate["id"]:
            raise ValueError(f"Unexpected post returned for {candidate['url']}")
        codecs = {fmt.get("vcodec") for fmt in metadata["formats"]}
        if not codecs or not all(isinstance(codec, str) and codec for codec in codecs):
            raise ValueError(f"Could not confirm media type for {candidate['url']}")
        if codecs == {"none"}:
            report["skipped"].append({**candidate, "reason": "no_video_format"})
            continue
        report["videos"].append({**candidate, "duration_seconds": metadata.get("duration")})
        print(f"Verified video {len(report['videos'])}/{count}: {candidate['id']}", flush=True)
        if len(report["videos"]) == count:
            return

    raise ValueError(
        f"Only verified {len(report['videos'])} videos. Increase --scan-limit if more posts are available."
    )


def request_json(endpoint, *, data=None, token=None, timeout=30):
    headers = {}
    if data is not None:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    try:
        with urlopen(Request(endpoint, data=data, headers=headers), timeout=timeout) as response:
            return json.load(response)
    except HTTPError as exc:
        with exc:
            raise SearchHTTPError(exc) from exc


def search_video(endpoint, streamer, row, wait_seconds):
    row["status"] = "submission_attempted"
    job = request_json(endpoint, data=urlencode({"tiktok_url": row["url"], "streamer": streamer}).encode())
    token = job["search_token"]
    row["status"] = "submitted"
    deadline = time.monotonic() + wait_seconds
    while (remaining := deadline - time.monotonic()) > 0:
        job = request_json(endpoint, token=token, timeout=min(30, remaining))
        status = job["status"]
        row["stage"] = job.get("stage")
        if status == "completed":
            result = job["result"]
            if not isinstance(result["found"], bool):
                raise ValueError("Completed job has no valid found flag")
            row.update(status="matched" if result["found"] else "no_match", result=result)
            return
        if status == "failed":
            row.update(status="failed", error=job.get("error"))
            return
        if status not in {"queued", "running"}:
            raise ValueError(f"Unexpected search status: {status}")
        time.sleep(min(2, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"Search did not finish within {wait_seconds} seconds")


def write_report(path, report):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def main():
    parser = argparse.ArgumentParser(description=DESCRIPTION, formatter_class=argparse.RawDescriptionHelpFormatter)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("profile", nargs="?", help="Public TikTok profile URL")
    source.add_argument("--replay", type=Path, help="Reuse verified video URLs from an earlier JSON report")
    parser.add_argument("--streamer", help="VodHunter streamer login (defaults to the TikTok handle)")
    parser.add_argument(
        "--api-base", default="https://vodhunter.com/api", help="VodHunter API base URL, including /api"
    )
    parser.add_argument("--count", type=int, default=20, help="Number of videos to discover (default: 20)")
    parser.add_argument("--scan-limit", type=int, default=60, help="Maximum recent posts to inspect (default: 60)")
    parser.add_argument("--wait-seconds", type=int, default=180, help="Polling deadline per job (default: 180)")
    parser.add_argument("--output", required=True, type=Path, help="Path for a new JSON report")
    args = parser.parse_args()
    if not 0 < args.count <= args.scan_limit or args.wait_seconds < 1:
        parser.error("Require 0 < --count <= --scan-limit and a positive --wait-seconds")

    previous = json.loads(args.replay.read_text(encoding="utf-8")) if args.replay else None
    profile = urlsplit(previous["profile"] if previous else args.profile)
    handle = re.fullmatch(r"/@([\w.]+)/?", profile.path, re.ASCII)
    if profile.scheme != "https" or profile.netloc not in {"tiktok.com", "www.tiktok.com"} or not handle:
        parser.error("Expected a public profile URL such as https://www.tiktok.com/@jasontheween")
    profile_url = f"https://www.tiktok.com/@{handle[1]}"
    streamer = args.streamer or (previous["streamer"] if previous else handle[1]).lower()
    api_base = args.api_base.rstrip("/")
    report = {
        "profile": profile_url,
        "streamer": streamer,
        "api_base": api_base,
        "started_at": datetime.now(UTC).isoformat(),
        "requested_count": previous["requested_count"] if previous else args.count,
        "skipped": previous["skipped"] if previous else [],
        "videos": [],
    }
    try:
        with args.output.open("x", encoding="utf-8"):
            pass
    except OSError as exc:
        parser.error(str(exc))

    try:
        if previous:
            if len(previous["videos"]) != report["requested_count"]:
                raise ValueError("Replay requires a report with a complete selection of verified videos")
            for video in previous["videos"]:
                if not re.fullmatch(re.escape(profile_url) + r"/video/\d+", video["url"], re.IGNORECASE):
                    raise ValueError(f"Invalid replay URL: {video['url']}")
                report["videos"].append({key: video[key] for key in ("id", "url", "posted_at", "duration_seconds")})
        else:
            discover_videos(profile_url, args.count, args.scan_limit, report)

        for row in report["videos"]:
            row["status"] = "pending"
        write_report(args.output, report)
        for row in report["videos"]:
            try:
                search_video(f"{api_base}/search/clip", streamer, row, args.wait_seconds)
            except SearchHTTPError as exc:
                row["error"] = exc.diagnostic
                raise
            except (OSError, HTTPException, ValueError, KeyError, TypeError) as exc:
                row["error"] = {"message": str(exc)}
                raise
            finally:
                write_report(args.output, report)
            print(f"{row['id']}: {row['status']}", flush=True)
    except (OSError, HTTPException, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        report["run_error"] = str(exc)
        write_report(args.output, report)
        print(f"Audit stopped: {exc}", file=sys.stderr)
        return 1

    return int(any(row["status"] == "failed" for row in report["videos"]))


if __name__ == "__main__":
    sys.exit(main())
