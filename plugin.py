"""Tidarr as a DroppedNeedle indexer + download client (folder mode), plugin API v2.

Search goes through Tidarr's Tidal API proxy (``/proxy/tidal``), which signs
requests with the Tidal account logged in to Tidarr. Each result is one Tidal
album; the opaque payload is ``"<tidal album id>|<newznab quality>"``.

Downloads use Tidarr's SABnzbd ``addfile`` endpoint with a stub NZB, because
that is the only queue path that writes to ``/shared/nzb_downloads/<album id>``
(visible to DroppedNeedle) instead of straight into the music library. Tidarr
has no per-request job id: its queue item id IS the Tidal album id, so the
handle's ``nzo_id`` (``tidarr_nzo_<album id>``) is the durable correlation key
and survives DroppedNeedle restarts.

Tidarr deletes an item's folder when the item is removed, so removal only ever
happens for active/failed jobs (``abort``) or after DroppedNeedle has already
imported and cleaned up the workspace (``discard_client_artifacts``).

No ``from __future__ import annotations``: the host's conformance checks compare
real signatures against the protocols.
"""

import asyncio
import os
import re
import uuid
from pathlib import Path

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

# Mirror of the importer's accepted audio suffixes (same set the SABnzbd client uses).
_AUDIO_SUFFIXES = {".flac", ".mp3", ".m4a", ".m4b", ".mp4", ".ogg", ".oga", ".opus", ".wav"}

# Setting value (tiddl quality) -> (Tidarr NZB quality, DroppedNeedle tier, label, kbps for size estimate)
_QUALITIES = {
    "max": ("hires_lossless", "lossless", "FLAC 24bit", 2900),
    "high": ("lossless", "lossless", "FLAC", 1000),
    "normal": ("high", "mp3_320", "AAC 320", 320),
    "low": ("low", "low", "AAC 96", 96),
}
_NZB_QUALITIES = {q[0] for q in _QUALITIES.values()}
# Tidarr NZB quality -> the tiddl quality Tidarr stores on the queue item
_TIDDL_QUALITY = {q[0]: setting for setting, q in _QUALITIES.items()}
_LOSSLESS_TAGS = {"LOSSLESS", "HIRES_LOSSLESS", "HI_RES_LOSSLESS"}

_ACTIVE = {"queue_download", "download", "queue_processing", "processing", "no_download"}
_REMOTE_ROOT = "/shared/nzb_downloads"
_SEARCH_LIMIT = 25
_MIN_SCORE = 0.2
_NZO_PREFIX = "tidarr_nzo_"


class TidarrPlugin:
    def __init__(self, context) -> None:
        self._ctx = context
        self._log = context.logger
        self._country_cache: str | None = None

    # --- settings ---------------------------------------------------------------

    @property
    def _url(self) -> str:
        return (self._ctx.settings.get("url") or "http://tidarr:8484").rstrip("/")

    @property
    def _headers(self) -> dict[str, str]:
        key = self._ctx.settings.get("api_key") or ""
        return {"X-Api-Key": key} if key else {}

    @property
    def _quality(self) -> str:
        value = (self._ctx.settings.get("quality") or "high").strip().lower()
        return value if value in _QUALITIES else "high"

    @property
    def _mount(self) -> Path:
        return Path(self._ctx.settings.get("downloads_dir") or "/data/downloads/complete/music")

    @property
    def _source_key(self) -> str:
        return f"plugin:{self._ctx.name}"

    # --- shared -----------------------------------------------------------------

    def is_configured(self) -> bool:
        return bool(self._url)

    async def health_check(self) -> ServiceStatus:
        try:
            response = await self._ctx.http.get(
                f"{self._url}/api/queue/status", headers=self._headers
            )
            response.raise_for_status()
            await self._country_code()
        except Exception as exc:  # noqa: BLE001 - health check never raises
            return ServiceStatus(status="error", message=f"Tidarr unreachable: {exc}")
        return ServiceStatus(status="ok", message="Tidarr")

    # --- indexer ----------------------------------------------------------------

    async def search_album(
        self,
        artist_name: str,
        album_title: str,
        year: int | None = None,
        track_count: int | None = None,
        *,
        timeout: float = 30.0,
    ) -> list[IndexerResult]:
        response = await self._ctx.http.get(
            f"{self._url}/proxy/tidal/v1/search",
            params={
                "query": f"{artist_name} {album_title}",
                "types": "ALBUMS",
                "countryCode": await self._country_code(),
                "limit": _SEARCH_LIMIT,
            },
            headers=self._headers,
            timeout=timeout,
        )
        response.raise_for_status()
        albums = (response.json().get("albums") or {}).get("items") or []

        results: list[IndexerResult] = []
        for album in albums:
            release = self._album_release(album, artist_name, album_title, year, track_count)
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
        # Tidarr's queue path only takes whole albums, and the plugin strategy
        # searches by album for track tasks too, so there is nothing to offer here.
        return []

    def _album_release(
        self,
        album: dict,
        artist_name: str,
        album_title: str,
        year: int | None,
        track_count: int | None,
    ) -> PluginSearchResult | None:
        album_id = album.get("id")
        if not album_id or not album.get("streamReady", True):
            return None
        names = [a.get("name", "") for a in album.get("artists") or []] or [
            (album.get("artist") or {}).get("name", "")
        ]
        artists = ", ".join(names)
        # Title shows only the requested artist when credited: DroppedNeedle's
        # wrong-album gate reads co-artists ("X, Y, Z - Album") as extra album words
        display_artist = next((n for n in names if _artist_matches(artist_name, n)), names[0])
        title = album.get("title") or ""
        if album.get("version"):
            title = f"{title} ({album['version']})"
        tracks = int(album.get("numberOfTracks") or 0)
        release_year = str(album.get("releaseDate") or "")[:4]

        score = self._ctx.scoring.album_match(artist_name, album_title, f"{artists} - {title}")
        if not _artist_matches(artist_name, artists):
            score *= 0.6  # covers/tributes ("X performs <artist>: <album>")
        if track_count and tracks and tracks != track_count:
            # Other edition, or a same-named single/album: keep a perfect title match
            # (1.0) below DroppedNeedle's 0.70 auto-accept so it needs a manual pick
            score *= 0.6
        if year and release_year.isdigit() and abs(int(release_year) - year) > 1:
            score *= 0.9
        if score < _MIN_SCORE:
            return None

        nzb_quality, tier, label, kbps = _QUALITIES[self._quality]
        tags = set((album.get("mediaMetadata") or {}).get("tags") or [])
        if tier == "lossless" and not tags & _LOSSLESS_TAGS:
            # tiddl falls back to the best available stream, which is lossy here
            tier, label, kbps = "mp3_320", "AAC 320", 320
        elif self._quality == "max" and "HIRES_LOSSLESS" not in tags:
            label, kbps = "FLAC", 1000

        year_part = f" ({release_year})" if release_year else ""
        return PluginSearchResult(
            title=f"{display_artist} - {title}{year_part} [{label}] ({tracks} tracks)",
            size_bytes=int(album.get("duration") or 0) * kbps * 125,
            score=round(min(1.0, max(0.0, score)), 4),
            quality_tier=tier,
            payload=f"{album_id}|{nzb_quality}",
        )

    async def _country_code(self) -> str:
        configured = (self._ctx.settings.get("country_code") or "").strip().upper()
        if configured:
            return configured
        if self._country_cache is None:
            # /api/settings also carries Tidal tokens: read the one field, never log it
            response = await self._ctx.http.get(f"{self._url}/api/settings", headers=self._headers)
            response.raise_for_status()
            auth = (response.json().get("tiddl_config") or {}).get("auth") or {}
            self._country_cache = str(auth.get("country_code") or "US")
        return self._country_cache

    # --- download client --------------------------------------------------------

    async def enqueue(self, request: EnqueueRequest) -> TaskHandle:
        album_id, _, nzb_quality = (request.payload or "").partition("|")
        if not album_id.isdigit() or nzb_quality not in _NZB_QUALITIES:
            raise ValueError(f"not a Tidarr payload: {request.payload!r}")

        handle = TaskHandle(
            source=request.source,
            job_name=request.job_name or "",
            nzo_id=f"{_NZO_PREFIX}{album_id}",
            plugin_token=request.payload,
        )
        existing = await self._find_item(album_id)
        if existing is not None:
            state = existing.get("status")
            # Adopt instead of re-adding: re-adding the same id kills a running
            # download, and a finished job whose import was interrupted (e.g. a
            # DroppedNeedle restart) still has its files on disk.
            # Only at the requested quality: leftovers from other jobs can hold a
            # lossy copy, which the import's quality check then rejects.
            same_quality = existing.get("quality") == _TIDDL_QUALITY.get(nzb_quality)
            if state in _ACTIVE and same_quality:
                self._log.info("tidarr.adopt_active album=%s", album_id)
                return handle
            if state == "finished" and same_quality and await asyncio.to_thread(
                self._enumerate_audio, self._mount / album_id
            ):
                self._log.info("tidarr.adopt_finished album=%s", album_id)
                return handle
            if state in _ACTIVE:
                raise RuntimeError(
                    f"album {album_id} is already downloading in Tidarr at quality "
                    f"{existing.get('quality')!r}"
                )
            # Failed or emptied record: drop it (and any partial folder) and requeue.
            await self._delete(album_id)

        nzb = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">\n'
            f'<head><meta type="title">Tidarr Album {album_id}|{nzb_quality}</meta></head>\n'
            "</nzb>\n"
        )
        # The v2 SDK's ctx.http has no files= argument, so the multipart body is built here.
        body, content_type = _multipart_file("name", f"{album_id}.nzb", nzb.encode(), "application/x-nzb")
        response = await self._ctx.http.post(
            f"{self._url}/api/sabnzbd/api",
            params={"mode": "addfile", "cat": "music"},
            content=body,
            headers={**self._headers, "Content-Type": content_type},
        )
        response.raise_for_status()
        result = response.json()
        if not result.get("status"):
            raise RuntimeError(f"Tidarr rejected album {album_id}: {result.get('error')}")
        # Tidarr answers status=true even when its Tidal album lookup failed and
        # nothing was queued, so confirm the item exists.
        if await self._find_item(album_id) is None:
            raise RuntimeError(f"Tidarr did not queue album {album_id} (Tidal lookup failed?)")
        return handle

    async def get_status(self, handle: TaskHandle) -> DownloadTaskStatus:
        item = await self._find_item(self._album_id(handle))
        if item is None:
            # Removed from Tidarr (by hand, or lost in a Tidarr restart). "failed"
            # would blame the release; a local fault moves on to the next result
            # without blocklisting this one.
            raise DownloadFailure("album is no longer in the Tidarr queue", fault="local")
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
                task_id="", status="processing", progress_percent=100.0, matched_transfers=1
            )
        if state == "finished":
            album_id = self._album_id(handle)
            if not await asyncio.to_thread(self._enumerate_audio, self._mount / album_id):
                # tiddl "finishes" when it skips every track, e.g. Tidal served the
                # Dolby Atmos stream and Tidarr's Atmos filter excludes it
                return DownloadTaskStatus(
                    task_id="",
                    status="failed",
                    error="Tidarr finished without any audio files (tracks skipped, "
                    "e.g. by the Dolby Atmos filter)",
                    matched_transfers=1,
                )
            return DownloadTaskStatus(
                task_id="", status="completed", progress_percent=100.0, matched_transfers=1
            )
        if state == "error":
            stage = item.get("errorStage") or "download"
            return DownloadTaskStatus(
                task_id="",
                status="failed",
                error=f"Tidarr {stage.replace('_', '-')} failed",
                matched_transfers=1,
            )
        return DownloadTaskStatus(task_id="", status="queued", matched_transfers=1)

    async def abort(self, handle: TaskHandle) -> bool:
        album_id = self._album_id(handle)
        item = await self._find_item(album_id)
        if item is None:
            return True
        if item.get("status") == "finished":
            # Completed output is not client-owned temporary data: DroppedNeedle
            # removes the workspace itself, then calls discard_client_artifacts.
            return False
        return await self._delete(album_id)

    async def inspect_materialization(self, handle: TaskHandle) -> DownloadMaterialization:
        album_id = self._album_id(handle)
        item = await self._find_item(album_id)
        mount_healthy = await self.downloads_mount_healthy()
        if item is None:
            return DownloadMaterialization(
                state="missing", mount_root=str(self._mount), mount_healthy=mount_healthy
            )
        nzo_id = f"{_NZO_PREFIX}{album_id}"
        if item.get("status") in _ACTIVE:
            return DownloadMaterialization(
                state="active", nzo_id=nzo_id, mount_root=str(self._mount), mount_healthy=mount_healthy
            )
        workspace = self._mount / album_id
        exists = await asyncio.to_thread(workspace.is_dir)
        return DownloadMaterialization(
            state="failed" if item.get("status") == "error" else "completed",
            nzo_id=nzo_id,
            remote_storage=f"{_REMOTE_ROOT}/{album_id}",
            mount_root=str(self._mount),
            workspace_path=str(workspace) if exists else "",
            mount_healthy=mount_healthy,
        )

    async def discard_client_artifacts(self, handle: TaskHandle) -> bool:
        album_id = self._album_id(handle)
        item = await self._find_item(album_id)
        if item is None:
            return True
        if item.get("status") in _ACTIVE:
            return False
        # Tidarr also rm -rf's the item folder; by now DroppedNeedle has imported
        # and removed the workspace, so only the queue record is left to drop.
        return await self._delete(album_id)

    async def downloads_mount_healthy(self) -> bool:
        mount = self._mount
        return await asyncio.to_thread(
            lambda: mount.is_dir() and os.access(mount, os.R_OK | os.X_OK)
        )

    # --- internals --------------------------------------------------------------

    @staticmethod
    def _album_id(handle: TaskHandle) -> str:
        nzo_id = handle.nzo_id or ""
        if nzo_id.startswith(_NZO_PREFIX):
            return nzo_id[len(_NZO_PREFIX):]
        return (handle.plugin_token or "").partition("|")[0]

    async def _list_items(self) -> list[dict]:
        # Tidarr defaults to limit=1 when the param is missing, so ask for everything
        response = await self._ctx.http.get(
            f"{self._url}/api/queue/list", params={"limit": 100000}, headers=self._headers
        )
        response.raise_for_status()
        return response.json().get("queue") or []

    async def _find_item(self, album_id: str) -> dict | None:
        if not album_id:
            return None
        # SABnzbd-queued items always have string ids. A native (Tidarr UI) item for
        # the same album is a separate numeric-id entry that downloads into the
        # library instead, so it never counts as ours.
        return next(
            (i for i in await self._list_items() if i.get("id") == album_id),
            None,
        )

    async def _delete(self, album_id: str) -> bool:
        response = await self._ctx.http.get(
            f"{self._url}/api/sabnzbd/api",
            params={"mode": "queue", "name": "delete", "value": f"{_NZO_PREFIX}{album_id}"},
            headers=self._headers,
        )
        response.raise_for_status()
        body = response.json()
        return bool(body.get("status")) or body.get("error") == "Item not found"

    def _enumerate_audio(self, folder: Path) -> list[Path]:
        """Audio files under one album folder (bounded walk), confined to the mount."""
        try:
            mount = self._mount.resolve()
            root = folder.resolve()
        except OSError:
            return []
        if not root.is_relative_to(mount) or root == mount or not root.is_dir():
            return []
        out: list[Path] = []
        stack = [root]
        seen = 0
        while stack:
            try:
                entries = list(stack.pop().iterdir())
            except OSError:
                continue
            for entry in entries:
                seen += 1
                if seen > 10000:
                    return out
                if entry.is_dir():
                    stack.append(entry)
                elif entry.is_file() and entry.suffix.lower() in _AUDIO_SUFFIXES:
                    out.append(entry)
        return out


def _multipart_file(field: str, filename: str, data: bytes, mime: str) -> tuple[bytes, str]:
    """A one-file multipart/form-data body and its Content-Type header."""
    boundary = uuid.uuid4().hex
    head = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{field}"; filename="{filename}"\r\n'
        f"Content-Type: {mime}\r\n\r\n"
    ).encode("utf-8")
    tail = f"\r\n--{boundary}--\r\n".encode("utf-8")
    return head + data + tail, f"multipart/form-data; boundary={boundary}"


def _norm(value: str) -> str:
    return " ".join(re.sub(r"[^\w]+", " ", value.casefold()).split())


def _artist_matches(wanted: str, artists: str) -> bool:
    """Either name contains the other once punctuation/case are folded
    ("AC/DC" ~ "AC DC", "Beyoncé" stays intact via \\w)."""
    a, b = _norm(wanted), _norm(artists)
    return bool(a) and bool(b) and (a in b or b in a)


__all__ = ["TidarrPlugin"]
