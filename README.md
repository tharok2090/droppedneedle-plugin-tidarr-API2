# Tidarr plugin for DroppedNeedle

> [!WARNING]
> **This plugin was generated entirely by AI** (the code and this README), and was then tried out on a single home setup. Review the code before you enable it, and use it at your own risk.

Use [Tidarr](https://github.com/cstaelen/tidarr) as an **indexer** and **download client** in [DroppedNeedle](https://github.com/DroppedNeedle/DroppedNeedle). DroppedNeedle searches Tidal through Tidarr, Tidarr downloads the album, and DroppedNeedle imports it against the MusicBrainz tracklist with its usual naming and quality checks.

- **One result per album**, at the quality you choose.
- **Real availability.** If Tidal only has a lossy stream, the result says AAC instead of FLAC.
- **Real progress:** tracks done out of total, while Tidarr is downloading.
- **Safe with duplicates.** A second request for an album already downloading (or downloaded but not yet imported) reuses that job. Re-adding it would make Tidarr kill the download and delete its files.
- **Proper scoring.** Covers and tributes by other artists, and other editions with a different track count, are scored below DroppedNeedle's auto-accept threshold, so they need a manual pick.

## Requirements

- **DroppedNeedle 3.0 or newer** (plugin API v2). Ported from the API v1 version; not yet tested against a running DroppedNeedle 3.x.
- **Tidarr** with a Tidal account logged in. Tested with 1.2.8.
- **A shared download folder.** Tidarr's `/shared/nzb_downloads` must be visible inside DroppedNeedle. For example:

```yaml
services:
  tidarr:
    volumes:
      - ./tidarr:/shared
      - /data/media/music:/music
      - /data/media/downloads/tidarr:/shared/nzb_downloads   # <- this folder…

  droppedneedle:
    volumes:
      - ./droppedneedle/plugins:/app/plugins
      - /data/media:/data                                    # <- …must be visible here,
                                                             #    e.g. /data/downloads/tidarr
```

DroppedNeedle needs read and write access to that folder, because it removes each album's folder after importing it.

## Install

1. In DroppedNeedle, go to **Settings → Plugins → Install from GitHub** and enter `https://github.com/FredHaa/droppedneedle-plugin-tidarr`.
   Or copy this repository into DroppedNeedle's plugins folder as `tidarr/` and restart DroppedNeedle.
2. Enable **Tidarr** and fill in the settings:

| Setting | Default | |
|---|---|---|
| Tidarr URL | `http://tidarr:8484` | Tidarr's own port, as DroppedNeedle reaches it |
| API key | – | Only needed if Tidarr has authentication enabled |
| Quality | `high` | `max` = FLAC up to 24-bit/192 kHz, `high` = FLAC 16-bit/44.1 kHz, `normal` = AAC 320, `low` = AAC 96 |
| Downloads folder | `/data/downloads/complete/music` | Where Tidarr's `/shared/nzb_downloads` appears **inside DroppedNeedle** |
| Tidal country code | Tidarr's account | Only needed to override the country Tidal searches in |

3. In the download-client settings, move **Tidarr** to where you want it in the **source order**.

## How it works

- **Search** goes through Tidarr's Tidal API proxy (`/proxy/tidal/v1/search`), so it uses the account logged in to Tidarr.
- **Downloads** are queued through Tidarr's SABnzbd-compatible `addfile` endpoint. That's the only queue path that downloads into `nzb_downloads/<album id>/` rather than straight into your music library, so DroppedNeedle stays in charge of importing and naming.
- **Tracking:** Tidarr has no per-request job id; its queue item id is the Tidal album id. The plugin uses that id, so it can find its downloads again after a DroppedNeedle restart.
- **Cleanup:** Tidarr deletes an item's folder when the item is removed. The plugin only removes items after DroppedNeedle has imported the album, or when a download failed or was aborted.

## Known limitations

- **Albums only.** Tidarr can only queue whole albums, so a single-track request downloads the release that contains the track.
- **One download at a time.** Tidarr downloads sequentially, so a big batch stays queued for a while.
- **Dolby Atmos.** With Tidarr's default Atmos filter (exclude), tracks for which Tidal serves the Atmos stream are skipped. The download then fails with "Tidarr finished without any audio files". Setting the filter to *allow* in Tidarr avoids this.
- **Tracks already in your library.** Tidarr's downloader skips tracks already present in its scan path (`skip_existing`), which can leave re-downloads incomplete.
- **Different artist names on Tidal.** Some releases are credited to a different name on Tidal than on MusicBrainz, e.g. a duo's own name instead of its members. DroppedNeedle's import check then rejects them as a different album. That's DroppedNeedle behaviour, not something the plugin can change.

### DroppedNeedle issues that affect this plugin

- [#594](https://github.com/DroppedNeedle/DroppedNeedle/issues/594): **don't restart DroppedNeedle while plugin downloads are running.** It resumes downloads before loading plugins, so in-flight plugin downloads fail. Retrying them afterwards works, and the plugin reuses the files Tidarr already downloaded.
- [#595](https://github.com/DroppedNeedle/DroppedNeedle/issues/595): plugin source keys are worked out inconsistently. `plugin.toml` sets both `source` and `target_source` to work around this. Don't remove them.
- [#596](https://github.com/DroppedNeedle/DroppedNeedle/issues/596): with no Newznab indexers configured, the Indexers settings page shows "No indexers yet" even though the plugin indexer is active.

## License

MIT
