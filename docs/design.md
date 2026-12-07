Design
======

<script>
window.addEventListener('load', function() {
    setColumnWidths("Part", "25%", "75%");
    setColumnWidths("Observation on storage", "25%", "75%");
});
</script>

This page documents the most important design decisions of the library, for future developers. It is a first draft; extend it as the design evolves.

## Overview

`LayeredItemStore` (the implementation of `ItemStore`) is a facade over three collaborating parts:

| Part                          | Responsibility                                                                                           |
|-------------------------------|----------------------------------------------------------------------------------------------------------|
| `LayerManager` / `Layer`      | Manage the stack of layers and their life cycle (staging directories and archives).                      |
| `LayerDatabase`               | An index with an `ItemRecord` for every file and directory in every layer. Used for listing and lookups. |
| `ArchiveProvider` / `Archive` | Create, read and write the archive (e.g. ZIP, TAR, DMF-TAR) for a layer.                                 |

The database exists because archives may live on media that are too slow for direct access (e.g. tape). Listing directories, checking existence and finding
the layer that holds the latest version of a path can therefore be answered without touching the archives.

## Layer state is derived from storage, not from the database

A layer is in one of the states `OPEN`, `CLOSED` or `ARCHIVED`. **This state is not stored in the database.** It is derived on every call to
`Layer.getState()` from what is actually present on storage:

| Observation on storage                       | State                                               |
|----------------------------------------------|-----------------------------------------------------|
| Staging directory `<id>` exists              | `OPEN`                                              |
| Staging directory `<id>.closed` exists       | `CLOSED`                                            |
| No staging directory, but the archive exists | `ARCHIVED`                                          |
| Neither staging directory nor archive exists | Error: inconsistent state (`IllegalStateException`) |

Rationale:

* **Single source of truth.** The files on storage are what actually matter. A separately stored state can get out of sync with them (crash between a file
  system operation and a database update, manual intervention, restore from backup). A derived state cannot.
* **Crash safety.** Every state transition is a single atomic file system operation: closing is a rename of `<id>` to `<id>.closed`; archiving ends with
  the removal of the staging directory after the archive has been written. There is no window in which "the state" and "the storage" disagree.
* **The database is an index, not a state store.** It only describes items, and its consistency with storage can be verified (see below).

Consequences for implementers:

* Do not cache the layer state. `LayerImpl.getState()` refreshes the `StagingDir` on every call and, if the layer is not staged, asks the `ArchiveProvider` (the
  `Archive` object's own "archived" flag may be stale if another instance for the same layer archived it). The one exception is that a layer object returned by
  `LayerManagerImpl.getLayer()` (other than the top layer) remembers that the archive exists, because checking may require a remote command and archives are
  only deleted together with their layer (`deleteLayer`), which makes the layer manager forget what its layer objects remembered. That the archive does *not*
  exist is never remembered.
* When only `OPEN` and `CLOSED` matter, use `LayeredItemStore.getStagedLayerState()`. It applies the first two rows of the table above and never asks the
  `ArchiveProvider`, so it is cheap and works while the archive is unreachable. It returns an empty result for a layer that is not staged, including one that
  is being unarchived (`<id>.partial`), and for a layer that does not exist; the caller must know from elsewhere (e.g., `listLayerIds()`) that the layer exists,
  and can then conclude that it is `ARCHIVED`. If the staging directory it found is renamed before it can be checked (a concurrent close, reopen or
  unarchive), it looks again, so that a layer that stays staged is not mistaken for an archived one.
* A layer is archived only when the archive exists **and** the staging directory is gone. Therefore the staging directory is deleted as the last step of
  archiving. While both exist, the layer is still considered `CLOSED`.
* Operations check the required state first (`checkState`) and are `synchronized` where a state change could otherwise race with the check.

## Layers and staging directories

* A layer ID is a Unix timestamp in milliseconds; the IDs define the stacking order. The layer with the highest ID is the top layer. Only the top layer is
  written to by normal operations. `newTopLayer()` waits a few milliseconds to avoid ID collisions, then closes and archives the previous top layer.
  It sets the new top layer before it archives the previous one, because `LayeredItemStore.closeLayer`, `LayerManagerImpl.archive` and `archiveDirectly`
  refuse the current top layer. Otherwise the store could be left without an open top layer, and at the next start the staged layer with the highest ID
  (possibly a reopened older layer) would become the top layer.
* The staging directory name encodes the staging state: `<id>` (open), `<id>.closed` (closed), `<id>.partial` (being unarchived for a `reopen`, not yet usable)
  and `<id>.deleting` (removal in progress; leftovers are removed on start-up because the layer was archived, or deleted, before deletion started).
* Existence checks on the possible names of a staging directory are not atomic, so a concurrent rename can make it look as if there are two directories, or
  none. `StagingDir(stagingRoot, id)` therefore looks again before believing that.
* `StagingDir` validates that there is never more than one staging directory per layer ID, and the `LayerManagerImpl` constructor validates that the staging
  root contains nothing but correctly named layer directories (and, optionally, that the archive root contains only valid archives).
* `reopen()` of an archived layer unarchives into a `.partial` directory first and renames it to `<id>` only when complete; on failure the partial directory is
  deleted. Layers are thus never visible as open in a half-restored state. While the `.partial` directory exists, the layer still reports the ARCHIVED state
  and reads are served from the archive. A `.partial` directory found at the start of a `reopen()` is a leftover of an interrupted attempt (e.g., a crash) and
  is removed before unarchiving starts.
* `LayeredItemStore.reopenLayer(id)` refuses to reopen the top layer and refuses a second reopen of a layer that the same item store is already reopening.
  Callers in other processes must coordinate among themselves.
* `LayeredItemStore.reopenLayer(id)` does not check whether the layer is being archived. A layer is CLOSED during archiving, and reopening it then renames the
  staging directory while the archiver is reading it. Clients must prevent this, for example by allowing only one unfinished archive or reopen job per layer.
* An `Archive` may need to be recalled before it can be unarchived, for example from tape. `Archive.requestRecall()` starts the recall without waiting for it
  and `Archive.isRecalled()` reports when it is done; the defaults (do nothing, always recalled) fit archives that are always available. This lets a client
  wait for a recall that takes hours without blocking a thread in `reopen()`.

## Stack semantics

* Materializing the store means copying layers from oldest to newest; newer files overwrite older ones. Within `LayeredItemStore` this is implemented by the
  database: the first of `getRecordsByPath(path)` is the latest version, and its `layerId` tells which layer to read from.
* Part of the store can be materialized as it was up to a given layer, without reopening layers. `streamLatestItemLocations(upToLayerId, path)` returns, per
  path under `path`, the record in the newest layer that is not newer than `upToLayerId` (records of older layers are kept when a file is written again, so
  this is the earlier state); it streams locations without content, ordered by layer, so that it can cover the whole store. The client writes the files of each
  layer to a `PathList` (paths separated by NUL characters, so that paths with line breaks work) and calls
  `extractFiles(layerId, pathList, targetDir, workDir, listener)` per layer; the order of the layers does not matter, because each path is taken from one
  layer only. `Archive.extractFiles` reads the files one-by-one by default; an implementation can override it to extract them in one pass (e.g. after
  downloading the archive to `workDir`). The `ExtractionListener` is told when the archive is being downloaded (only by archives that download first) and
  when the files are being extracted, so that a client can show which step a long extraction is in. `extractFiles` reads from archives
  regardless of `allowReadingContentFromArchives`. A state can only be reconstructed at layer boundaries: up to a layer means as it was when the next layer
  was created.
* Writes go to the top layer only. Operations that must change files existing only in older layers (e.g. `moveDirectoryInternal`) fail if the source files are
  not all in the top layer (`checkAllSourceFilesOnlyInTopLayer`).
* Deletes (`deleteDirectory`, `deleteFiles`) are the exception: they remove a path from every layer that contains it, because otherwise an older copy would
  become visible again. They require all those layers to be OPEN and change nothing otherwise, so a path that is also in an older layer can only be deleted
  after that layer has been reopened. Each layer is handled in turn: first the item is deleted from the staging directory, then its records are deleted. If
  that is interrupted, the result is a record without an item, which `checkLayerItemRecords` reports, and repeating the delete completes it.
* `deleteEmptyDirsUp` decides per layer whether a directory is empty, because a directory can be empty in one layer while another layer still has content in it.
  It only changes OPEN layers and skips the others, so it can also be used when only the top layer is open. It determines the state of a layer only if there is
  something to delete in it, because that may require contacting the archive.
* Paths are matched with `LIKE` in the database. The wildcards `_` and `%` in paths are escaped, so that `a_b` does not match `axb`, and a prefix is always
  followed by `/`, so that `a/b` does not match `a/bc`.
* Parent directories must exist in the store before a file is written; missing ancestors are created in both the top layer and the database.

## Deleting layers

`LayeredItemStore.deleteLayer` deletes a layer that contains no items, for example one that a purge has emptied. Its archive must otherwise be kept, or
rearchived, while it still contains the deleted items.

* Only a staged (OPEN or CLOSED) layer that is not the top layer can be deleted. Whether it is empty is checked in the database (no records other than the
  root directory) and in the staging directory (no entries other than [reserved entries](#reserved-entries)); an archived layer would have to be recalled to
  check the latter, so it is refused.
* The steps are: close the staging directory if it is open, delete the archive, delete the staging directory (renamed to `<id>.deleting` first), and delete
  the records. Each step can be repeated, so an interrupted deletion is completed by deleting the layer again. If the layer is already gone from storage, only
  its records are deleted.
* The records are deleted in the caller's transaction, so after a crash the layer can be in the database but not on storage. `removeRecordsOfDeletedLayers`
  deletes the records of such layers at start-up, before `checkSameLayersOnStorageAndDb`, but only if they have no records other than the root directory;
  other layers that are missing on storage are left to the check.

## Database-backed content

Small files can optionally have a copy of their content in the database (`DatabaseBackedContentManager`), selected by path and optionally pre-processed (e.g.
compressed) before storage. `readFile` serves such content from the database, which avoids touching archives. `NoopDatabaseBackedContentManager` is
the default.

## Consistency checking

Because the database and storage are separate, they can diverge. The library therefore offers checks instead of trying to prevent every possible divergence:

* `checkSameLayersOnStorageAndDb()` compares the layer IDs found on storage with those known to the database (`LayerIdsMismatchException`).
* `checkLayerItemRecords(layerId)` compares the items in a layer on storage with the database records for that layer (`ItemsMismatchException`).

Since layer state lives only on storage, these checks never need to reconcile layer *state*, only layer and item *existence*.

Known limitation: file system changes and database updates in `LayeredItemStore` are not transactional (see the TODO in `writeFile`). A failed database update
after a successful file write leaves a discrepancy that the consistency checks will report.

## Reserved entries

A few names in the root of a layer are reserved: they are not items of the item store (`ReservedEntries`):

* `__PADDING__`: a file that an archive implementation may add to an archive, to pad it to the minimal size of the storage that holds it (e.g., tape).
  The library's own archive implementations do not add it; an application can, in its own `Archive`.
* Directories starting with `dmftar-cache.`: temporary directories created by `dmftar`.

A reserved entry has no record in the database, `Layer.listAllItems()` leaves it out (whether the layer is staged or archived), `Layer.getSizeInBytes()` does
not count it, and the item store refuses to create one (`IllegalArgumentException`). So a layer contains exactly the items that the database records for it,
apart from the reserved entries, and the consistency checks ignore them. The same names further down the tree are ordinary items.

## Archiving

* Archive formats are pluggable through `ArchiveProvider`/`Archive`. Implementations: ZIP, TAR and DMF-TAR (the latter runs `dmftar` locally or over SSH via the
  `AbstractRunner` implementations).
* Archiving can be done synchronously in the calling thread (`archiveDirectly`) or delegated to a `LayerArchiver` (typically a background executor) so that
  `newTopLayer()` returns quickly. Because state is derived from storage, a layer being archived in the background simply remains `CLOSED` until the archive
  is complete and the staging directory has been removed; no extra "archiving" state needs to be tracked.
* Archiving refuses to overwrite an existing archive unless `overwrite` is set. The check is made against the `ArchiveProvider` (i.e. against storage) rather
  than against flags on `Archive` objects.
