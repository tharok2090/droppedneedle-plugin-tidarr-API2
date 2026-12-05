import asyncio
import os
import re
import uuid
from pathlib import Path
import json  # Used for mock response parsing

# Import specialized exceptions from DroppedNeedle plugin infrastructure
from droppedneedle_plugin import (
    DownloadFailure,
    DownloadMaterialization,
    DownloadTaskStatus,
    EnqueueRequest,
    IndexerResult,
    PluginSearchResult,
    ServiceStatus,
    TaskHandle,
)

# --- Configuration Constants ---
# Mirror of the importer's accepted audio suffixes
_AUDIO_SUFFIXES = {
    ".flac",
    ".mp3",
    ".m4a",
    ".m4b",
    ".mp4",
    ".ogg",
    ".oga",
    ".opus",
    ".wav",
}

# Setting value (tiddl quality) -> (Tidarr NZB quality, DroppedNeedle tier, label, kbps for size estimate)
_QUALITIES = {
    "max": ("hires_lossless", "lossless", "FLAC 24bit", 2900),
    "high": ("lossless", "lossless", "FLAC", 1000),
    "normal": ("high", "mp3_320", "AAC 320", 320),
    "low": ("low", "low", "AAC 96", 96),
}
# Set of NZB qualities accepted by Tidarr
_NZB_QUALITIES = {q[0] for q in _QUALITIES.values()}
# Mapping from NZB quality to the Tiddl internal setting
_TIDDL_QUALITY = {q[0]: setting for setting, q in _QUALITIES.items()}

_LOSSLESS_TAGS = {"LOSSLESS", "HIRES_LOSSLESS", "HI_RES_LOSSLESS"}

# Active states for job tracking
_ACTIVE_STATES = {
    "queue_download",
    "download",
    "queue_processing",
    "processing",
    "no_download",
}

# Directory paths and scoring thresholds
_REMOTE_ROOT = "/shared/nzb_downloads"
_SEARCH_LIMIT = 25  # Limit per search query, not total results
_MIN_SCORE = 0.2
_NZO_PREFIX = "tidarr_nzo_"


class TidarrClient:
    """
    Encapsulates all HTTP communication with the Tidarr API, handling transient
    network failures and classifying API errors for robust plugin operation.
    """

    def __init__(self, ctx):
        self._ctx = ctx
        self._base_url = (ctx.settings.get("url") or "http://tidarr:8484").rstrip("/")
        key = ctx.settings.get("api_key") or ""
        # Using context logger for client-level logging
        self._log = ctx.logger
        self._headers = {"X-Api-Key": key} if key else {}

    async def _request(
        self,
        method: str,
        endpoint: str,
        params: dict | None = None,
        content=None,
        content_type="application/json",
    ):
        """Generic request handler that classifies network vs. client errors."""
        full_url = f"{self._base_url}{endpoint}"
        try:
            if method == "GET":
                response = await self._ctx.http.get(
                    full_url, params=params, headers=self._headers
                )
            elif method == "POST":
                # Note: We must handle the case where content is bytes (multipart body) vs json string
                if isinstance(content, str):
                    response = await self._ctx.http.post(
                        full_url,
                        params=params,
                        data=content,
                        headers={**self._headers, "Content-Type": content_type},
                    )
                else:  # Assume it's bytes/multipart body
                    response = await self._ctx.http.post(
                        full_url,
                        params=params,
                        content=content,
                        headers={**self._headers, "Content-Type": content_type},
                    )

            # Raise for HTTP status codes >= 400
            response.raise_for_status()
            return response.json()

        except asyncio.TimeoutError as exc:
            # Network Timeout is a classic transient failure
            self._log.error("Transient timeout contacting Tidarr API.")
            raise DownloadFailure(f"Tidarr API timed out.", fault="transient") from exc
        except Exception as exc:
            if hasattr(exc, "response") and 400 <= exc.response.status_code < 500:
                # Client-side errors (e.g., invalid ID) are permanent for this request
                self._log.error(
                    "Tidarr API returned a client error (%s).", exc.response.status_code
                )
                raise DownloadFailure(
                    f"Tidarr API returned an unrecoverable error ({exc.response.status_code}).",
                    fault="permanent",
                ) from exc
            else:
                # Other connection/server issues are transient failures
                self._log.error("Transient network failure connecting to Tidarr.")
                raise DownloadFailure(
                    f"Transient network failure contacting Tidarr.", fault="transient"
                ) from exc

    async def search_albums(self, query: str, country_code: str) -> dict | None:
        """Searches for albums via the Tidal proxy."""
        params = {
            "query": f"{query}",
            "types": "ALBUMS",
            "countryCode": country_code,
            "limit": _SEARCH_LIMIT,
        }
        try:
            return await self._request("GET", "/proxy/tidal/v1/search", params=params)
        except DownloadFailure as df:
            # Log the error but allow the plugin to continue gracefully by returning None
            self._log.error(
                "Search failed due to client error (%s). Returning empty results.", df
            )
            return None

    async def get_all_queue_items(self) -> list[dict]:
        """Fetches ALL items from the queue using pagination."""
        all_items: list[dict] = []
        url = f"/api/queue/list"
        offset = 0
        limit = 500  # A manageable limit per page

        while True:
            params = {"limit": limit, "offset": offset}
            try:
                data = await self._request("GET", url, params=params)
                queue = data.get("queue") or []
                all_items.extend(queue)

                # Stop if the returned queue size is less than the page limit
                if len(queue) < limit:
                    break
                else:
                    offset += limit
            except DownloadFailure as df:
                self._log.error(
                    "Failed to list queue items due to transient error (%s).", df.fault
                )
                raise  # Re-raise the failure so the plugin can decide if a retry is needed

        return all_items

    async def delete_queue_item(self, album_id: str) -> bool:
        """Deletes a specific job entry from SABnzbd."""
        params = {
            "mode": "queue",
            "name": "delete",
            "value": f"{_NZO_PREFIX}{album_id}",
        }
        try:
            data = await self._request("GET", "/api/sabnzbd/api", params=params)
            return bool(data.get("status")) or data.get("error") == "Item not found"
        except DownloadFailure as df:
            self._log.warning(
                "Failed to delete queue item due to transient error (%s).", df.fault
            )
            raise

    async def enqueue_download(self, album_id: str, nzb_quality: str) -> dict | None:
        """Adds a stub NZB to SABnzbd via Tidarr's API."""
        # Construct the minimal NZB XML required for addfile
        nzb = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">\n'
            f'<head><meta type="title">Tidarr Album {album_id}|{nzb_quality}</meta></head>\n'
            "</nzb>\n"
        )
        # Multipart body construction
        body, content_type = _multipart_file(
            "name", f"{album_id}.nzb", nzb.encode(), "application/x-nzb"
        )

        params = {"mode": "addfile", "cat": "music"}
        try:
            response = await self._request(
                "POST",
                "/api/sabnzbd/api",
                params=params,
                content=body,
                content_type=content_type,
            )
            return response
        except DownloadFailure as df:
            raise  # Re-raise the structured failure for plugin handler


class TidarrPlugin:
    """The main plugin implementation for integrating DroppedNeedle with Tidarr."""

    def __init__(self, context) -> None:
        self._ctx = context
        self._log = context.logger
        self._country_cache: str | None = None
        # Initialize the encapsulated client immediately
        self._client = TidarrClient(context)

    @property
    def _url(self) -> str:
        return self._client._base_url

    @property
    def _quality(self) -> str:
        value = (self._ctx.settings.get("quality") or "high").strip().lower()
        return value if value in _QUALITIES else "high"

    @property
    def _mount(self) -> Path:
        return Path(
            self._ctx.settings.get("downloads_dir") or "/data/downloads/complete/music"
        )

    @property
    def _source_key(self) -> str:
        return f"plugin:{self._ctx.name}"

    # --- Health Check and Configuration ---

    async def health_check(self) -> ServiceStatus:
        """Checks Tidarr connectivity."""
        try:
            await self._client.get("/api/queue/status", params={})
            await self._country_code()  # Ensure country code is fetched
        except DownloadFailure as df:
            return ServiceStatus(
                status="error",
                message=f"Tidarr unreachable or inaccessible ({df.fault}).",
            )
        return ServiceStatus(status="ok", message="Tidarr connected and ready.")

    # --- Indexer Implementation (Search) ---

    async def search_album(
        self,
        artist_name: str,
        album_title: str,
        year: int | None = None,
        track_count: int | None = None,
        *,
        timeout: float = 30.0,
    ) -> list[IndexerResult]:
        """Searches for albums in Tidarr via the tidal proxy."""
        try:
            albums_data = await self._client.search_albums(
                f"{artist_name} {album_title}", await self._country_code()
            )
        except Exception as e:
            self._log.error("Search failed unexpectedly: %s", e)
            return []

        results: list[IndexerResult] = []
        for album in albums_data or []:
            release = self._album_release(
                album, artist_name, album_title, year, track_count
            )
            if release is not None:
                results.append(IndexerResult(source=self._source_key, plugin=release))

        results.sort(key=lambda r: r.plugin.score, reverse=True)
        return results

    async def search_track(
        self,
        artist_name: str,
        track_title: str,
        album_title: str | None = None,
        duration_seconds: int | None = None,
        *,
        timeout: float = 30.0,
    ) -> list[IndexerResult]:
        """Stub for track search."""
        return []

    def _album_release(
        self,
        album: dict,
        artist_name: str,
        album_title: str,
        year: int | None,
        track_count: int | None,
    ) -> PluginSearchResult | None:
        """Transforms a raw Tidarr/Tidal album dictionary into a standardized search result."""
        # Validation and sanitation of required fields
        album_id = album.get("id")
        if not album_id or not album.get("streamReady", False):
            return None

        names = [a.get("name", "") for a in album.get("artists") or []] or [
            (album.get("artist") or {}).get("name", "Unknown Artist")
        ]
        artists = ", ".join(names)
        display_artist = next(
            (n for n in names if self._artist_matches(artist_name, n)), names[0]
        )
        title = album.get("title") or ""
        if album.get("version"):
            title = f"{title} ({album['version']})"

        tracks = int(album.get("numberOfTracks") or 0)
        release_year = str(album.get("releaseDate") or "")[:4]

        score = self._ctx.scoring.album_match(
            artist_name, album_title, f"{artists} - {title}"
        )

        # Heuristics applied:
        if not self._artist_matches(artist_name, artists):
            score *= 0.6  # Covers/Tributes logic
        if track_count and tracks and tracks != track_count:
            score *= 0.6  # Different edition warning (needs manual check)
        if year and release_year.isdigit() and abs(int(release_year) - year) > 1:
            score *= 0.9  # Year mismatch penalty

        if score < _MIN_SCORE:
            return None

        # Determine quality tags and size estimate
        nzb_quality, tier, label, kbps = _QUALITIES[self._quality]
        tags = set((album.get("mediaMetadata") or {}).get("tags") or [])

        if tier == "lossless" and not tags & _LOSSLESS_TAGS:
            # Fallback to high quality lossy if lossless tag is missing
            tier, label, kbps = "mp3_320", "AAC 320", 320
        elif self._quality == "max" and "HIRES_LOSSLESS" not in tags:
            # If max requested but HiRes tag missing, downgrade file type expectation
            label, kbps = "FLAC", 1000

        year_part = f" ({release_year})" if release_year else ""

        return PluginSearchResult(
            title=f"{display_artist} - {title}{year_part} [{label}] ({tracks} tracks)",
            size_bytes=int(album.get("duration") or 0)
            * kbps
            * 125,  # Rough size estimate
            score=round(min(1.0, max(0.0, score)), 4),
            quality_tier=tier,
            payload=f"{album_id}|{nzb_quality}",
        )

    async def _country_code(self) -> str:
        """Fetches or retrieves the configured country code from Tidarr settings."""
        configured = (self._ctx.settings.get("country_code") or "").strip().upper()
        if configured:
            return configured

        if self._country_cache is None:
            try:
                # Fetch settings, which contains the auth token and country code
                data = await self._client.get("/api/settings", params={})
                auth = (data.get("tiddl_config") or {}).get("auth") or {}
                self._country_cache = str(auth.get("country_code") or "US").upper()
            except DownloadFailure as df:
                self._log.warning(
                    "Could not fetch country code from Tidarr settings: %s", df
                )
                return "US"  # Fallback to US if API call fails
        return self._country_cache

    # --- Download Client Implementation (Enqueue/Status) ---

    async def enqueue(self, request: EnqueueRequest) -> TaskHandle:
        """Handles the full download lifecycle decision: adopt, requeue, or fail."""
        payload = getattr(request, "payload", None)
        if not payload:
            raise ValueError("EnqueueRequest missing required payload.")

        try:
            # Strict input validation and parsing (Sanitization Improvement)
            album_id, _, nzb_quality = payload.partition("|")
            if (
                not album_id
                or not album_id.isdigit()
                or nzb_quality not in _NZB_QUALITIES
            ):
                raise ValueError(f"Invalid Tidarr payload format received: {payload!r}")

        except Exception as e:
            # Catching generic errors from input parsing and classifying them as permanent/local failure
            raise DownloadFailure(
                f"Input validation failed for enqueue request: {e}", fault="permanent"
            )

        handle = TaskHandle(
            source=request.source,
            job_name=request.job_name or "",
            nzo_id=f"{_NZO_PREFIX}{album_id}",
            plugin_token=payload,
        )

        # 1. Check existing status
        existing = await self._find_item(album_id)

        if existing is not None:
            state = existing.get("status")
            same_quality = existing.get("quality") == _TIDDL_QUALITY.get(nzb_quality)

            # Case 1: Active/Processing & Same Quality -> Adopt (Do Nothing)
            if state in _ACTIVE_STATES and same_quality:
                self._log.info("tidarr.adopt album=%s", album_id)
                return handle

            # Case 2: Finished & Same Quality & Local files present -> Adopt (Import)
            elif state == "finished" and same_quality:
                if await self._enumerate_audio(self._mount / album_id):
                    self._log.info("tidarr.adopt finished album=%s", album_id)
                    return handle
                else:
                    # Finished job but no files found -> Treat as missing/incomplete (Permanent failure for this run)
                    raise DownloadFailure(
                        f"Finished job for {album_id} has no local audio files.",
                        fault="permanent",
                    )

            # Case 3: Active but Different Quality or Incompatible State -> Reject/Error
            if state in _ACTIVE_STATES and not same_quality:
                raise RuntimeError(
                    f"Album {album_id} is already downloading at quality '{existing.get('quality')}', cannot switch to '{nzb_quality}'. "
                    "Please discard the current job first."
                )

            # Case 4: Failed or Empty Record -> Clean up and Requeue (Aggressive recovery/Re-attempt)
            if state in ("failed", None):
                self._log.warning(
                    "tidarr.requeueing album=%s due to failed/missing record.", album_id
                )
                await self._delete(album_id)

        # 2. Re-enqueue (New job or recovered job)
        try:
            response = await self._client.enqueue_download(album_id, nzb_quality)
            if not response or not response.get("status"):
                raise DownloadFailure(
                    f"Tidarr failed to confirm queuing for album {album_id}.",
                    fault="permanent",
                )

            # Final confirmation check: must exist in the queue after posting
            if await self._find_item(album_id) is None:
                raise DownloadFailure(
                    f"Tidarr reported success but did not list item {album_id} in queue.",
                    fault="permanent",
                )

            return handle

        except DownloadFailure as df:
            # Re-raise the structured failure for DroppedNeedle to decide retry logic.
            raise

    async def get_status(self, handle: TaskHandle) -> DownloadTaskStatus:
        """Reports the current status of a tracked download."""
        try:
            album_id = self._get_album_id(handle)
            item = await self._find_item(album_id)

            if item is None:
                raise DownloadFailure(
                    "Album ID not found in Tidarr queue.", fault="permanent"
                )

            state = item.get("status")

            if state == "download":
                progress = item.get("progress") or {}
                current = int(progress.get("current") or 0)
                total = int(progress.get("total") or 0)
                return DownloadTaskStatus(
                    task_id="",
                    status="downloading",
                    files_total=total,
                    files_completed=current,
                    progress_percent=round(current / total * 100, 1) if total else 0.0,
                    has_active_transfer=True,
                    matched_transfers=1,
                )

            if state in ("queue_processing", "processing"):
                return DownloadTaskStatus(
                    task_id="",
                    status="processing",
                    progress_percent=100.0,
                    matched_transfers=1,
                )

            if state == "finished":
                # Check if local files are present (Post-download validation)
                mount_healthy = await self._downloads_mount_healthy()
                workspace = self._mount / album_id

                if not mount_healthy or not workspace.is_dir():
                    return DownloadTaskStatus(
                        task_id="",
                        status="failed",
                        error=f"Files missing after finished state (Mount check failed).",
                        matched_transfers=1,
                    )

                # Check for audio files; if none, the download was "skipped" by filtering
                if not self._enumerate_audio(workspace):
                    return DownloadTaskStatus(
                        task_id="",
                        status="failed",
                        error="Tidarr finished without any recognized audio files (e.g., filtered stream).",
                        matched_transfers=1,
                    )

                return DownloadTaskStatus(
                    task_id="",
                    status="completed",
                    progress_percent=100.0,
                    matched_transfers=1,
                )

            if state == "error":
                stage = item.get("errorStage") or "download"
                # This is a permanent failure recorded by Tidarr itself
                return DownloadTaskStatus(
                    task_id="",
                    status="failed",
                    error=f"Tidarr {stage.replace('_', '-')} failed.",
                    matched_transfers=1,
                )

            return DownloadTaskStatus(task_id="", status="queued", matched_transfers=1)

        except DownloadFailure as df:
            # Re-raise the structured failure for DroppedNeedle to handle retries
            raise df
        except Exception as e:
            self._log.error("Unexpected error during status retrieval: %s", e)
            return DownloadTaskStatus(
                task_id="",
                status="failed",
                error=f"Internal processing error: {e}",
                matched_transfers=1,
            )

    async def abort(self, handle: TaskHandle) -> bool:
        """Attempts to cancel a running or queued job."""
        try:
            album_id = self._get_album_id(handle)
            item = await self._find_item(album_id)
            if item is None:
                return True  # Already gone

            # Cannot abort if already completed successfully and imported
            if item.get("status") == "finished":
                self._log.warning("Cannot abort job %s, it has finished.", album_id)
                return False

            success = await self._client.delete_queue_item(album_id)
            return success

        except DownloadFailure as df:
            # If the API call fails transiently, we assume we should retry later
            raise df
        except Exception as e:
            self._log.error("Fatal error during abort operation: %s", e)
            return False

    async def inspect_materialization(
        self, handle: TaskHandle
    ) -> DownloadMaterialization:
        """Inspects the state of local files and remote storage."""
        try:
            album_id = self._get_album_id(handle)
            item = await self._find_item(album_id)
            mount_healthy = await self._downloads_mount_healthy()

            if item is None:
                return DownloadMaterialization(
                    state="missing",
                    mount_root=str(self._mount),
                    mount_healthy=mount_healthy,
                )

            nzo_id = f"{_NZO_PREFIX}{album_id}"

            # Active download (in transit/processing queue)
            if item.get("status") in _ACTIVE_STATES:
                return DownloadMaterialization(
                    state="active",
                    nzo_id=nzo_id,
                    mount_root=str(self._mount),
                    mount_healthy=mount_healthy,
                )

            # Completed job (check local disk state)
            if item.get("status") == "finished":
                workspace = self._mount / album_id
                exists = await asyncio.to_thread(workspace.is_dir)
                return DownloadMaterialization(
                    state="completed",
                    nzo_id=nzo_id,
                    remote_storage=f"{_REMOTE_ROOT}/{album_id}",
                    mount_root=str(self._mount),
                    workspace_path=str(workspace) if exists else "",
                    mount_healthy=mount_healthy,
                )

            # Failed job (check local disk state for artifacts)
            if item.get("status") == "error":
                workspace = self._mount / album_id
                exists = await asyncio.to_thread(workspace.is_dir)
                return DownloadMaterialization(
                    state="failed",
                    nzo_id=nzo_id,
                    remote_storage=f"{_REMOTE_ROOT}/{album_id}",
                    mount_root=str(self._mount),
                    workspace_path=str(workspace) if exists else "",
                    mount_healthy=mount_healthy,
                )

            # Other states (queued, unknown): treat as pending/missing artifacts
            return DownloadMaterialization(
                state="pending",
                nzo_id=nzo_id,
                mount_root=str(self._mount),
                mount_healthy=mount_healthy,
            )

        except DownloadFailure as df:
            raise DownloadMaterialization(
                state="error", message=f"API failure: {df}", mount_root=str(self._mount)
            )
        except Exception as e:
            self._log.critical(
                "Unexpected fatal error during materialization inspection: %s", e
            )
            return DownloadMaterialization(
                state="error",
                message=f"Critical Internal Error: {e}",
                mount_root=str(self._mount),
            )

    async def discard_client_artifacts(self, handle: TaskHandle) -> bool:
        """Removes local artifacts after successful import/cleanup."""
        try:
            album_id = self._get_album_id(handle)
            item = await self._find_item(album_id)

            if item is None or item.get("status") in _ACTIVE_STATES:
                self._log.warning(
                    "Cannot discard artifacts for job %s: Not found or still active.",
                    album_id,
                )
                return False

            success = await self._client.delete_queue_item(album_id)
            return success

        except DownloadFailure as df:
            raise df
        except Exception as e:
            self._log.error("Fatal error during artifact discard operation: %s", e)
            return False

    # --- Internal Utilities and Helpers ---

    @staticmethod
    def _get_album_id(handle: TaskHandle) -> str:
        """Extracts the standardized album ID from a TaskHandle."""
        nzo_id = handle.nzo_id or ""
        if nzo_id.startswith(_NZO_PREFIX):
            return nzo_id[len(_NZO_PREFIX) :]
        token = getattr(handle, "plugin_token", "")
        if token and "|" in token:
            return token.partition("|")[0]
        raise ValueError("TaskHandle does not contain a recognizable album ID.")

    async def _list_items(self) -> list[dict]:
        """Fetches all queue items using robust pagination."""
        all_items = []
        try:
            queue_data = await self._client.get_all_queue_items()
            return queue_data
        except DownloadFailure as df:
            self._log.error("Failed to retrieve full queue list due to error: %s", df)
            # If we fail the whole lookup, assume no items can be reliably checked
            return []

    async def _find_item(self, album_id: str) -> dict | None:
        """Searches all known queued items for a specific ID."""
        if not album_id.isdigit():
            return None
        items = await self._list_items()
        # SABnzbd-queued items use the album ID string directly as their 'id' field.
        return next((i for i in items if i.get("id") == album_id), None)

    def _enumerate_audio(self, folder: Path) -> list[Path]:
        """Audio files under one album folder (bounded walk, includes permission checks)."""
        try:
            mount = self._mount.resolve()
            root = folder.resolve()
        except OSError as e:
            self._log.error("I/O Error resolving paths during audio enumeration: %s", e)
            return []

        if not root.is_relative_to(mount) or root == mount or not root.is_dir():
            self._log.error("Security violation: Folder outside allowed mount point.")
            return []

        out: list[Path] = []
        stack = [root]
        seen = 0
        while stack:
            try:
                entries = list(stack.pop().iterdir())
            except PermissionError as e:
                self._log.error(
                    "Permission denied while scanning directory %s: %s", root, e
                )
                continue
            except OSError as e:
                self._log.error("OS Error during directory scan of %s: %s", root, e)
                continue

            for entry in entries:
                seen += 1
                if (
                    seen > 20000
                ):  # Increased arbitrary limit for better resilience on large releases
                    self._log.warning(
                        "Hit maximum file count safeguard during enumeration."
                    )
                    break

                try:
                    if entry.is_dir():
                        stack.append(entry)
                    elif entry.is_file() and entry.suffix.lower() in _AUDIO_SUFFIXES:
                        out.append(entry)
                except OSError as e:
                    self._log.error("Error accessing file metadata %s: %s", entry, e)

        return out

    async def _downloads_mount_healthy(self) -> bool:
        """Checks if the defined downloads mount directory is accessible."""
        mount = self._mount
        try:
            is_ok = await asyncio.to_thread(
                lambda: mount.is_dir() and os.access(mount, os.R_OK | os.X_OK)
            )
            return is_ok
        except Exception as e:
            self._log.error("Critical error checking mount health: %s", e)
            return False


# --- Static Helpers (moved outside class for clean separation) ---


def _multipart_file(
    field: str, filename: str, data: bytes, mime: str
) -> tuple[bytes, str]:
    """A one-file multipart/form-data body and its Content-Type header."""
    boundary = uuid.uuid4().hex
    head = (
        f"--{boundary}\\r\\n"
        f'Content-Disposition: form-data; name="{field}"; filename="{filename}"\\r\\n'
        f"Content-Type: {mime}\\r\\n\\r\\n"
    ).encode()
    tail = f"\\r\\n--{boundary}--\\r\\n".encode()
    return head + data + tail, f"multipart/form-data; boundary={boundary}"


def _norm(value: str) -> str:
    """Normalizes strings for fuzzy matching (lowercases, removes punctuation)."""
    # Ensures that casefold is used and multiple spaces are reduced to one.
    return " ".join(re.sub(r"[^\w]+", " ", value.casefold()).split())


def _artist_matches(wanted: str, artists: str) -> bool:
    """Checks if the wanted artist name contains or is contained within the listed artists."""
    a, b = _norm(wanted), _norm(artists)
    return bool(a) and bool(b) and (a in b or b in a)


__all__ = ["TidarrPlugin"]
