/*
 * Copyright (C) 2024 DANS - Data Archiving and Networked Services (info@dans.knaw.nl)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nl.knaw.dans.layerstore;

import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * An implementation of {@link ItemStore} that organizes files and directories ({@link Item}s) in an ordered stack of {@link Layer}s. Layers are
 * either staged or archived. Staged layers can be mutable.
 * <p>
 * To materialize the layered store into a regular directory, unarchive any archived layers to staging directories and then copy those directories
 * into a single target directory from oldest to newest. Files in newer layers overwrite files from older layers.
 * <p>
 * The LayeredItemStore is backed by a {@link LayerDatabase}, enabling storage on media that may be too slow for direct access (e.g., tape). See the
 * {@link LayerDatabase} interface for details.
 *
 * @see LayerDatabase
 */
@Slf4j
public class LayeredItemStore implements ItemStore {
    private final LayerDatabase database;
    private final LayerManager layerManager;
    private final DatabaseBackedContentManager databaseBackedContentManager;
    /**
     * Returns the internal layer consistency checker.
     *
     * @return the layer consistency checker
     */
    @Getter
    private final LayerConsistencyChecker layerConsistencyChecker;

    /**
     * Whether to allow reading content from archives.
     */
    @Getter
    @Setter
    private boolean allowReadingContentFromArchives = true;

    /**
     * Ids of the layers that are being reopened by this item store, to prevent the same layer from being reopened twice at the same time.
     */
    private final Set<Long> layersBeingReopened = ConcurrentHashMap.newKeySet();

    /**
     * Creates a new LayeredItemStore without a database-backed content manager.
     *
     * @param database     the database to use
     * @param layerManager the layer manager to use
     */
    LayeredItemStore(LayerDatabase database, LayerManager layerManager) {
        this(database, layerManager, null);
    }

    /**
     * Creates a new LayeredItemStore.
     *
     * @param database                     the database to use
     * @param layerManager                 the layer manager to use
     * @param databaseBackedContentManager the database-backed content manager to use
     */
    LayeredItemStore(
        LayerDatabase database,
        LayerManager layerManager,
        DatabaseBackedContentManager databaseBackedContentManager) {
        this(database, layerManager, databaseBackedContentManager, new ItemsMatchDbConsistencyChecker(database));
        ((ItemsMatchDbConsistencyChecker) this.layerConsistencyChecker).setLayerManager(layerManager);
    }

    /**
     * Creates a new LayeredItemStore with a custom consistency checker.
     *
     * @param database                     the database to use
     * @param layerManager                 the layer manager to use
     * @param databaseBackedContentManager the database-backed content manager to use
     * @param layerConsistencyChecker      the consistency checker to use
     */
    LayeredItemStore(
        LayerDatabase database,
        LayerManager layerManager,
        DatabaseBackedContentManager databaseBackedContentManager,
        LayerConsistencyChecker layerConsistencyChecker) {
        this.database = database;
        this.layerManager = layerManager;
        this.databaseBackedContentManager = Optional.ofNullable(databaseBackedContentManager).orElse(new NoopDatabaseBackedContentManager());
        this.layerConsistencyChecker = layerConsistencyChecker;
    }

    /**
     * Creates a new top layer, archiving any existing top layer.
     *
     * @return the id of the new top layer
     * @throws IOException if an I/O error occurs
     */
    public long newTopLayer() throws IOException {
        layerManager.newTopLayer();
        database.addDirectory(layerManager.getTopLayer().getId(), "");
        return layerManager.getTopLayer().getId();
    }

    /**
     * Requests the archiving of the layer with the specified id. The operation may be performed asynchronously, so the caller should check the
     * layer's status to determine when the archiving is complete.
     *
     * @param layerId   the id of the layer to archive
     * @param overwrite whether to overwrite an existing archive
     * @throws IllegalArgumentException if no layer with the specified id exists
     * @throws IllegalStateException    if the layer is the top layer, is already archived or is not in the CLOSED state
     */
    public void archiveLayer(long layerId, boolean overwrite) {
        layerManager.archive(layerId, overwrite);
    }

    /**
     * Archives the layer with the specified id in the calling thread, bypassing the configured {@link LayerArchiver}. This is meant for
     * {@link LayerArchiver} implementations that run the archiving themselves at a later moment, for example from a persisted job queue.
     *
     * @param layerId   the id of the layer to archive
     * @param overwrite whether to overwrite an existing archive
     * @throws IllegalArgumentException if no layer with the specified id exists
     * @throws IllegalStateException    if the layer is the top layer, is already archived or is not in the CLOSED state
     */
    public void archiveLayerDirectly(long layerId, boolean overwrite) {
        layerManager.archiveDirectly(layerId, overwrite);
    }

    /**
     * Returns whether the layer with the specified id is in the ARCHIVED state.
     *
     * @param layerId the id of the layer
     * @return true if the layer is archived
     * @throws IllegalArgumentException if no layer with the specified id exists
     */
    public boolean isLayerArchived(long layerId) {
        return getLayerState(layerId) == LayerState.ARCHIVED;
    }

    /**
     * Returns the current state of a layer.
     *
     * @param layerId the layer identifier
     * @return the layer state
     * @throws IllegalArgumentException if no layer with the specified id exists
     */
    public LayerState getLayerState(long layerId) {
        return layerManager.getLayer(layerId).getState();
    }

    /**
     * Returns the state of a layer as far as it can be determined from its staging directory alone. Unlike {@link #getLayerState(long)}, this never
     * accesses the archive, which may require a remote command, so it is cheap and also works when the archive is not reachable. A layer that exists
     * but is not staged in the OPEN or CLOSED state is ARCHIVED; this includes a layer that is being unarchived.
     *
     * @param layerId the layer identifier
     * @return OPEN or CLOSED if the layer is staged in that state; empty if it is not staged, is being unarchived, or does not exist
     */
    public Optional<LayerState> getStagedLayerState(long layerId) {
        return layerManager.getStagedLayerState(layerId);
    }

    /**
     * Returns the ids of the layers that contain the given path or anything below it, according to the database. Use it to find out which layers have
     * to be changed to remove a directory, such as an OCFL object root, from the store completely.
     *
     * @param path the path relative to the root of the store; must not be empty
     * @return the layer ids, in ascending order
     * @throws IllegalArgumentException if the path is empty
     */
    public List<Long> findLayersWithRecordsUnder(String path) {
        return database.findLayersWithRecordsUnder(path);
    }

    /**
     * Reopens the layer with the specified id in the calling thread, so that its contents can be modified again. A CLOSED layer is reopened directly;
     * an ARCHIVED layer is first unarchived to its staging directory, which may take a long time. While that is in progress, the layer remains in the
     * ARCHIVED state and its contents can still be read. For an archive that must first be recalled, for example from tape, call
     * {@link #requestLayerRecall(long)} and wait until {@link #isLayerRecalled(long)} returns true before calling this method; otherwise this method
     * blocks until the archive is available.
     * <p>
     * The top layer is always open and cannot be reopened. Reopening other layers does not affect writing to the top layer. A reopened layer must be
     * closed and archived again explicitly.
     * <p>
     * The caller must ensure that the layer is not being archived at the same time, whether by {@link #archiveLayer(long, boolean)},
     * {@link #archiveLayerDirectly(long, boolean)} or a scheduled job of a {@link LayerArchiver}. A layer is in the CLOSED state while it is being
     * archived, so this method does not refuse to reopen it, but doing so renames the staging directory while the archiver is reading it. That makes
     * the archiving fail, or may even result in an incomplete archive.
     *
     * @param layerId the id of the layer to reopen
     * @throws IllegalArgumentException if no layer with the specified id exists
     * @throws IllegalStateException    if the layer is the top layer, is not in the CLOSED or ARCHIVED state, or is already being reopened by this
     *                                  item store
     * @throws IOException              if an I/O error occurs
     */
    public void reopenLayer(long layerId) throws IOException {
        if (Long.valueOf(layerId).equals(layerManager.getTopLayerId())) {
            throw new IllegalStateException("Layer " + layerId + " is the top layer, which cannot be reopened");
        }
        var layer = layerManager.getLayer(layerId);
        if (!layersBeingReopened.add(layerId)) {
            throw new IllegalStateException("Layer " + layerId + " is already being reopened");
        }
        try {
            log.info("Reopening layer {} (state {})", layerId, layer.getState());
            layer.reopen();
            log.info("Layer {} reopened", layerId);
        }
        finally {
            layersBeingReopened.remove(layerId);
        }
    }

    /**
     * Requests that the archive of the layer with the specified id be made available for reopening, for example by having it recalled from tape.
     * Returns without waiting for the recall to complete. Does nothing if the layer is not in the ARCHIVED state or if its archive is always
     * available.
     *
     * @param layerId the id of the layer
     * @throws IllegalArgumentException if no layer with the specified id exists
     */
    public void requestLayerRecall(long layerId) {
        layerManager.getLayer(layerId).requestRecall();
    }

    /**
     * Returns whether the layer with the specified id can be reopened without first having to wait for its archive to be recalled, for example from
     * tape. Returns true if the layer is not in the ARCHIVED state.
     *
     * @param layerId the id of the layer
     * @return whether the layer can be reopened without delay
     * @throws IllegalArgumentException if no layer with the specified id exists
     */
    public boolean isLayerRecalled(long layerId) {
        return layerManager.getLayer(layerId).isRecalled();
    }

    /**
     * Returns, for the given path and everything below it, where the version that counts up to and including the given layer is stored: per path, the
     * record in the newest layer with an id not greater than <code>upToLayerId</code>. Newer layers are ignored, so that the result is the store as
     * it was when the layer after <code>upToLayerId</code> was created. See {@link LayerDatabase#streamLatestItemLocations(long, String)}.
     *
     * @param upToLayerId the id of the newest layer to take into account
     * @param path        the path relative to the root of the store; the empty path selects the whole store
     * @return the locations, ordered by layer id and then by path; the caller must close the stream
     */
    public Stream<ItemLocation> streamLatestItemLocations(long upToLayerId, String path) {
        return database.streamLatestItemLocations(upToLayerId, path);
    }

    /**
     * Returns, for the items directly in a directory, where the version that counts up to and including the given layer is stored. See
     * {@link LayerDatabase#getLatestItemLocationsInDirectory(long, String)}.
     *
     * @param upToLayerId   the id of the newest layer to take into account
     * @param directoryPath the path of the directory relative to the root of the store; the empty path is the root
     * @return the locations, ordered by path
     */
    public List<ItemLocation> getLatestItemLocationsInDirectory(long upToLayerId, String directoryPath) {
        return database.getLatestItemLocationsInDirectory(upToLayerId, directoryPath);
    }

    /**
     * Extracts the files listed in a {@link PathList} from the layer with the specified id, to the same paths under <code>targetDir</code>. List only
     * files whose version that counts is in this layer, as returned by {@link #streamLatestItemLocations(long, String)}. For an ARCHIVED layer whose
     * archive must be recalled first, call {@link #requestLayerRecall(long)} and wait until {@link #isLayerRecalled(long)} returns true; otherwise
     * this method may block until the archive is available.
     * <p>
     * Unlike {@link #readFile(String)}, this reads from archives regardless of {@link #isAllowReadingContentFromArchives()}: it is an explicit bulk
     * operation meant for archived layers. The caller must ensure that the layer does not change state meanwhile (see
     * {@link Layer#extractFiles(Path, Path, Path, ExtractionListener)}).
     *
     * @param layerId   the id of the layer
     * @param pathList  the file that lists the paths of the files, relative to the root of the store
     * @param targetDir the directory to extract the files into; it must exist
     * @param workDir   an existing directory that may be used for temporary files
     * @param listener  is told which step the extraction has reached, e.g. that the archive is being downloaded; use {@link ExtractionListener#NONE}
     *                  if that does not matter
     * @throws IllegalArgumentException if no layer with the specified id exists, or a listed path is absolute or points outside
     *                                  <code>targetDir</code>
     * @throws IOException              if a listed file is not in the layer or cannot be extracted; files extracted before may remain
     * @throws InterruptedException     if the thread is interrupted; files extracted before may remain
     */
    public void extractFiles(long layerId, Path pathList, Path targetDir, Path workDir, ExtractionListener listener)
        throws IOException, InterruptedException {
        layerManager.getLayer(layerId).extractFiles(pathList, targetDir, workDir, listener);
    }

    /**
     * Closes the layer with the given id, which must be OPEN. Use it to close a reopened layer before archiving it again. The top layer cannot be
     * closed: it is always OPEN, and it is closed and archived only by {@link #newTopLayer()}, which replaces it with a new top layer.
     *
     * @param id the layer id
     * @throws IllegalArgumentException if no layer with the specified id exists
     * @throws IllegalStateException    if the layer is the top layer or is not OPEN
     * @throws IOException              if an I/O error occurs
     */
    public void closeLayer(long id) throws IOException {
        if (Long.valueOf(id).equals(layerManager.getTopLayerId())) {
            throw new IllegalStateException("Layer " + id + " is the top layer, which cannot be closed; create a new top layer instead");
        }
        layerManager.getLayer(id).close();
    }

    /**
     * Returns the id of the top layer, or {@code null} if there is no top layer.
     *
     * @return the id of the top layer or {@code null}
     */
    public Long getTopLayerId() {
        return layerManager.getTopLayerId();
    }

    /**
     * Returns the size in bytes of the top layer.
     *
     * @return the size in bytes of the top layer
     * @throws IOException if an I/O error occurs
     */
    public long getTopLayerSizeInBytes() throws IOException {
        return layerManager.getTopLayer().getSizeInBytes();
    }

    /**
     * Returns the size in bytes of the layer with the given id.
     *
     * @param id the layer id
     * @return the size in bytes
     * @throws IOException if an I/O error occurs
     */
    public long getLayerSizeInBytes(long id) throws IOException {
        return layerManager.getLayer(id).getSizeInBytes();
    }

    public List<Long> listLayerIds() throws IOException {
        return layerManager.listLayerIds();
    }

    /**
     * Checks that the layers in the database match the layers in the layer manager.
     *
     * @throws IOException               if an I/O error occurs while reading from the database or the layer manager
     * @throws LayerIdsMismatchException if the layer ids do not match
     */
    /**
     * Deletes a layer that contains no items: its archive, its staging directory (closed first, if it is OPEN) and its records in the database, in
     * that order. Only the root directory may be left in the layer. The layer must be staged (OPEN or CLOSED): a layer is only checked for being
     * empty on storage, and deleting an archived layer without recalling it is not supported. The top layer cannot be deleted.
     * <p>
     * The changes to storage take effect at once, the deletion of the records when the caller's transaction is committed. If the deletion is
     * interrupted, repeat it: if the layer is still staged, it is deleted as before; if it no longer exists on storage, only its records are deleted.
     * After a crash, {@link #removeRecordsOfDeletedLayers()} does the latter at startup.
     *
     * @param layerId the id of the layer
     * @throws IllegalArgumentException if the layer does not exist, on storage or in the database
     * @throws IllegalStateException    if the layer is the top layer, is not OPEN or CLOSED, or is not empty
     * @throws IOException              if the archive or the staging directory cannot be deleted
     */
    public void deleteLayer(long layerId) throws IOException {
        var records = database.getRecordsByLayerId(layerId);
        var items = records.stream().map(ItemRecord::getPath).filter(path -> !path.isEmpty()).toList();
        if (!items.isEmpty()) {
            throw new IllegalStateException("Layer " + layerId + " is not empty; it contains " + items.size() + " item(s), e.g. " + items.get(0));
        }
        if (!layerManager.listLayerIds().contains(layerId)) {
            if (records.isEmpty()) {
                throw new IllegalArgumentException("No layer found with id " + layerId);
            }
            log.warn("Layer {} no longer exists on storage; completing its deletion by deleting its records", layerId);
        }
        else {
            layerManager.deleteLayer(layerId);
        }
        database.deleteRecordsById(toIds(records));
        log.info("Deleted layer {}", layerId);
    }

    /**
     * Deletes the records of the layers that are in the database but no longer on storage, if they have no records other than the root directory.
     * Such a layer is left behind by a {@link #deleteLayer(long) deletion} that was interrupted after the storage was changed, but before the records
     * were deleted. To be called at startup, before {@link #checkSameLayersOnStorageAndDb()}. Other layers that are missing on storage are left
     * alone, so that the check reports them.
     *
     * @return the ids of the layers whose records were deleted
     * @throws IOException if the layers on storage cannot be listed
     */
    public List<Long> removeRecordsOfDeletedLayers() throws IOException {
        var layersOnStorage = layerManager.listLayerIds();
        var removed = new ArrayList<Long>();
        for (var layerId : database.listLayerIds()) {
            if (!layersOnStorage.contains(layerId)) {
                var records = database.getRecordsByLayerId(layerId);
                if (records.stream().allMatch(r -> r.getPath().isEmpty())) {
                    log.warn("Layer {} is in the database, but not on storage, and has no items: its deletion was interrupted; deleting its records",
                        layerId);
                    database.deleteRecordsById(toIds(records));
                    removed.add(layerId);
                }
            }
        }
        return removed;
    }

    public void checkSameLayersOnStorageAndDb() throws IOException, LayerIdsMismatchException {
        var layersInDb = database.listLayerIds();
        var layersOnStorage = layerManager.listLayerIds();
        var missingOnStorage = layersInDb.stream().filter(item -> !layersOnStorage.contains(item)).toList();
        var missingInDb = layersOnStorage.stream().filter(item -> !layersInDb.contains(item)).toList();
        if (!missingInDb.isEmpty() || !missingOnStorage.isEmpty()) {
            throw new LayerIdsMismatchException(missingInDb, missingOnStorage);
        }
        log.info("Consistency check of layers on storage and database OK.");
    }

    /**
     * Checks that the items in the database match the items in the layer.
     *
     * @param layerId the layer id to check
     * @throws IOException            if an I/O error occurs while reading from the layer or the database
     * @throws ItemsMismatchException if the items do not match
     */
    public void checkLayerItemRecords(long layerId) throws IOException, ItemsMismatchException {
        layerConsistencyChecker.check(layerId);
    }

    @Override
    public List<Item> listDirectory(String directoryPath) throws IOException {
        return database.listDirectory(directoryPath);
    }

    @Override
    public boolean directoryIsEmpty(String directoryPath) throws IOException {
        return database.directoryIsEmpty(directoryPath);
    }

    @Override
    public List<Item> listRecursive(String directoryPath) throws IOException {
        return database.listRecursive(directoryPath);
    }

    @Override
    public boolean existsPath(String path) {
        return database.existsPath(path);
    }

    @Override
    public boolean existsPathLike(String path) {
        return database.existsPathLike(path);
    }

    @Override
    public InputStream readFile(String path) throws IOException {
        var records = database.getRecordsByPath(path);
        if (records.isEmpty()) {
            throw new NoSuchFileException(path);
        }
        var latestRecord = records.get(0);
        if (latestRecord.getType() == Item.Type.Directory) {
            // Emulate the behavior of Files.readAllBytes(Path) by throwing a generic IOException
            throw new IOException("Path is a directory: " + path);
        }
        if (latestRecord.getContent() == null) {
            log.debug("Reading file {} from layer {}", path, latestRecord.getLayerId());
            if (!allowReadingContentFromArchives && layerManager.getLayer(latestRecord.getLayerId()).getState() == LayerState.ARCHIVED) {
                throw new IOException("Reading from archived layer not allowed: " + latestRecord.getLayerId());
            }
            return layerManager.getLayer(latestRecord.getLayerId()).readFile(path);
        }
        else {
            log.debug("Reading file {} from database", path);
            return new ByteArrayInputStream(databaseBackedContentManager.postRetrieve(path, latestRecord.getContent()));
        }
    }

    @Override
    public void writeFile(String path, InputStream content) throws IOException {
        checkNotReserved(path);
        log.debug("Checking that the directory to write to exists in the item store");
        Path parentPath = Path.of(path).getParent();
        if (parentPath != null) {
            String parent = parentPath.toString();
            var parentRecords = database.getRecordsByPath(parent);
            if (parentRecords.isEmpty()) {
                throw new IllegalArgumentException("Parent directory does not exist in item store: " + parent);
            }
            if (parentRecords.get(0).getType() != Item.Type.Directory) {
                throw new IllegalArgumentException("Parent path is not a directory in item store: " + parent);
            }
        }
        log.debug("Writing file {} to top layer", path);
        var topLayer = layerManager.getTopLayer();
        if (parentPath != null) {
            // N.B. not calling topLayer.createDirectories() to ensure that ancestor directories are created in the db as well.
            createDirectories(parentPath.toString());
        }
        topLayer.writeFile(path, content);

        var recordsInTopLayer = database.getRecordsByPath(path).stream()
            .filter(r -> r.getLayerId() == topLayer.getId())
            .toList();

        ItemRecord record;
        if (recordsInTopLayer.size() > 1) {
            throw new IllegalStateException("Found multiple records for path " + path + " in layer " + topLayer.getId());
        }
        else if (recordsInTopLayer.size() == 1) {
            log.debug("Updating existing record for path {} in layer {}", path, topLayer.getId());
            record = recordsInTopLayer.get(0);
        }
        else {
            log.debug("Creating new record for path {} in layer {}", path, topLayer.getId());
            record = ItemRecord.builder()
                .path(path)
                .type(Item.Type.File)
                .layerId(topLayer.getId())
                .build();
        }

        if (databaseBackedContentManager.test(path)) {
            // N.B. We read the content from the top layer, not from the InputStream, because it has already read when writing to the top layer.
            log.debug("Storing a copy of the content in the database for path {}", path);
            try (var is = topLayer.readFile(path)) {
                byte[] bytes = databaseBackedContentManager.preStore(path, IOUtils.toByteArray(is));
                log.debug("Content size: {}", bytes.length);
                record.setContent(bytes);
            }
        }
        database.saveRecords(record); // TODO: roll back writeFile if saveRecords fails? How to do that?
    }

    @Override
    public void moveDirectoryInto(Path source, String destination) throws IOException {
        checkNotReserved(destination);
        var parent = Path.of(destination).getParent();
        if (database.existsPathLike(destination)) {
            throw new IllegalArgumentException("Destination already exists: " + destination);
        }
        if (!database.existsPathLike(parent.toString())) {
            throw new IllegalArgumentException("Parent of destination does not exist: " + parent);
        }

        /*
         * Although we have established that the parent of the destination exists in the Store, it is not
         * guaranteed that the parent path exists in the top layer. If it does not, we need to create it.
         * We first create any missing ItemRecords in the database, and then create the directory in the
         * top layer.
         */
        var newItemRecordsUpToDestination = database.addDirectory(
            layerManager.getTopLayer().getId(),
            parent.toString());
        if (!newItemRecordsUpToDestination.isEmpty()) {
            layerManager.getTopLayer().createDirectories(parent.toString());
        }

        // Create listing records for all files in the moved directory
        var records = new ArrayList<ItemRecord>();
        try (var s = Files.walk(source)) {
            for (Path path : s.toList()) {
                var destPath = destination + (path.equals(source) ? "" : "/" + source.relativize(path));
                var r = ItemRecord.builder()
                    .layerId(layerManager.getTopLayer().getId())
                    .path(destPath)
                    .type(getItemType(path)).build();
                if (Files.isRegularFile(path) && databaseBackedContentManager.test(destPath)) {
                    byte[] content = FileUtils.readFileToByteArray(path.toFile());
                    r.setContent(databaseBackedContentManager.preStore(destPath, content));
                }
                records.add(r);
            }
            layerManager.getTopLayer().moveDirectoryInto(source, destination);
            database.saveRecords(records.toArray(ItemRecord[]::new));
        }
    }

    /*
     * The reserved entries in the root of a layer are not items (see ReservedEntries), so they cannot be written. Checked before anything is changed.
     */
    private static void checkNotReserved(String path) {
        if (path != null && ReservedEntries.isReserved(Path.of(path).normalize().toString())) {
            throw new IllegalArgumentException("Path is reserved and cannot be written to: " + path);
        }
    }

    private Item.Type getItemType(Path path) {
        Item.Type type;
        if (Files.isDirectory(path)) {
            type = Item.Type.Directory;
        }
        else if (Files.isRegularFile(path)) {
            type = Item.Type.File;
        }
        else {
            throw new IllegalArgumentException("Path is not a file or directory: " + path);
        }
        return type;
    }

    @Override
    public void moveDirectoryInternal(String source, String destination) throws IOException {
        checkNotReserved(destination);
        checkAllSourceFilesOnlyInTopLayer(source, "moveDirectoryInternal");
        layerManager.getTopLayer().moveDirectoryInternal(source, destination);
        // Update listing records for all files in the moved directory
        var items = database.listRecursive(source);
        for (var item : items) {
            var newPath = destination + "/" + item.getPath().substring(source.length() + 1);
            var records = database.getRecordsByPath(item.getPath());
            for (var record : records) {
                record.setPath(newPath);
            }
            database.saveRecords(records.toArray(ItemRecord[]::new));
        }
    }

    private void checkAllSourceFilesOnlyInTopLayer(String source, String methodName) throws IOException {
        List<String> itemsWithRecordsInOtherLayers = new ArrayList<>();
        for (var item : database.listRecursive(source)) {
            // The only layer that may contain records for the source directory is the top layer
            List<Long> layersContainingItem = database.findLayersContaining(item.getPath());
            if (layersContainingItem.size() > 1 || layersContainingItem.get(0) != layerManager.getTopLayer().getId()) {
                itemsWithRecordsInOtherLayers.add(item.getPath());
            }
        }
        if (!itemsWithRecordsInOtherLayers.isEmpty()) {
            String message = "Cannot %s because the following items are in multiple layers: %s"
                .formatted(methodName, itemsWithRecordsInOtherLayers);
            throw new IllegalStateException(message);
        }
    }

    /**
     * Deletes the directory at the given path, including all its contents, from every layer that contains any of it. This requires all those layers
     * to be OPEN; otherwise nothing is deleted. Normally only the top layer is open, so a directory that is also in an older layer can only be
     * deleted after that layer has been reopened (see {@link #reopenLayer(long)}).
     * <p>
     * The layers are processed one by one. In each, the directory is first deleted from the staging directory and then its records are deleted from
     * the database. If the operation is interrupted, it can be repeated to complete it.
     *
     * @param path the path of the directory relative to the storage root; must not be empty
     * @throws IllegalArgumentException if the path is empty
     * @throws NoSuchFileException      if the path does not exist
     * @throws NotDirectoryException    if the path is not a directory
     * @throws IllegalStateException    if any of the layers containing the directory or part of it is not OPEN
     * @throws IOException              if an I/O error occurs
     */
    @Override
    public void deleteDirectory(String path) throws IOException {
        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException("Cannot delete the root directory");
        }
        var recordsOfPath = database.getRecordsByPath(path);
        if (recordsOfPath.isEmpty()) {
            throw new NoSuchFileException("No such directory: " + path);
        }
        if (recordsOfPath.stream().anyMatch(r -> r.getType() != Item.Type.Directory)) {
            throw new NotDirectoryException("Not a directory: " + path);
        }
        var recordsByLayer = groupByLayer(database.getRecordsUnder(path));
        for (var layer : getOpenLayers(recordsByLayer.keySet(), "delete directory " + path)) {
            layer.deleteDirectory(path);
            database.deleteRecordsById(toIds(recordsByLayer.get(layer.getId())));
        }
    }

    /**
     * Deletes the files at the given paths from every layer that contains them. Paths that do not exist are ignored. This requires all those layers
     * to be OPEN; otherwise nothing is deleted. The layers are processed in the same way as by {@link #deleteDirectory(String)}.
     *
     * @param paths the paths of the files relative to the storage root
     * @throws IllegalStateException if any of the layers containing one of the files is not OPEN
     * @throws IOException           if an I/O error occurs
     */
    @Override
    public void deleteFiles(List<String> paths) throws IOException {
        var records = new ArrayList<ItemRecord>();
        for (var path : paths.stream().distinct().toList()) {
            records.addAll(database.getRecordsByPath(path));
        }
        var recordsByLayer = groupByLayer(records);
        for (var layer : getOpenLayers(recordsByLayer.keySet(), "delete files")) {
            var recordsInLayer = recordsByLayer.get(layer.getId());
            layer.deleteFiles(recordsInLayer.stream().map(ItemRecord::getPath).toList());
            database.deleteRecordsById(toIds(recordsInLayer));
        }
    }

    /**
     * Deletes empty directories upwards, starting at the given path, separately in each layer. In a layer, a directory is deleted if the layer
     * contains nothing below it, even if other layers do; it is then deleted from the staging directory first and then from the database. The walk
     * upwards stops at the first directory that is not empty in that layer, and the root is never deleted.
     * <p>
     * Only OPEN layers are changed. A layer that is not OPEN is skipped rather than refused, because ocfl-java also calls this outside of purges. As
     * a result, an empty directory in a layer that is not OPEN is left in place. The state of a layer is only determined when it contains a directory
     * to delete, because that may require contacting the archive.
     *
     * @param path the path of the directory relative to the storage root
     * @throws IOException if an I/O error occurs
     */
    @Override
    public void deleteEmptyDirsUp(String path) throws IOException {
        if (path == null || path.isEmpty()) {
            return;
        }
        for (var layerId : database.findLayersContaining(path).stream().sorted().toList()) {
            deleteEmptyDirsUp(layerId, path);
        }
    }

    private void deleteEmptyDirsUp(long layerId, String path) throws IOException {
        Layer layer = null;
        var current = path;
        while (!current.isEmpty()) {
            var record = getRecordInLayer(layerId, current);
            if (record.isEmpty() || record.get().getType() != Item.Type.Directory || database.hasRecordsBelow(layerId, current)) {
                return;
            }
            if (layer == null) {
                layer = layerManager.getLayer(layerId);
                if (layer.getState() != LayerState.OPEN) {
                    log.debug("Not deleting empty directory {} from layer {}, because it is not OPEN", current, layerId);
                    return;
                }
            }
            layer.deleteDirectory(current);
            database.deleteRecordsById(record.get().getGeneratedId());
            var lastSlash = current.lastIndexOf('/');
            current = lastSlash < 0 ? "" : current.substring(0, lastSlash);
        }
    }

    private Optional<ItemRecord> getRecordInLayer(long layerId, String path) {
        return database.getRecordsByPath(path).stream().filter(r -> r.getLayerId() == layerId).findFirst();
    }

    private static Map<Long, List<ItemRecord>> groupByLayer(List<ItemRecord> records) {
        var recordsByLayer = new TreeMap<Long, List<ItemRecord>>();
        for (var record : records) {
            recordsByLayer.computeIfAbsent(record.getLayerId(), k -> new ArrayList<>()).add(record);
        }
        return recordsByLayer;
    }

    private static long[] toIds(List<ItemRecord> records) {
        return records.stream().mapToLong(ItemRecord::getGeneratedId).toArray();
    }

    /*
     * Returns the layers with the given ids, oldest first, or throws if any of them is not OPEN, so that nothing is changed in that case.
     */
    private List<Layer> getOpenLayers(Collection<Long> layerIds, String action) {
        var layers = layerIds.stream().sorted().map(layerManager::getLayer).toList();
        var notOpen = layers.stream().filter(layer -> layer.getState() != LayerState.OPEN).map(Layer::getId).toList();
        if (!notOpen.isEmpty()) {
            throw new IllegalStateException("Cannot %s, because the following layers are not OPEN: %s".formatted(action, notOpen));
        }
        return layers;
    }

    @Override
    public void createDirectories(String path) throws IOException {
        checkNotReserved(path);
        layerManager.getTopLayer().createDirectories(path);
        database.addDirectory(layerManager.getTopLayer().getId(), path);
    }

    @Override
    public void copyDirectoryOutOf(String source, Path destination) throws IOException {
        var items = database.listRecursive(source);
        // Sort by ascending path length so that we start with the deepest directories
        items.sort(Comparator.comparingInt(listingRecord -> Path.of(listingRecord.getPath()).getNameCount()));
        if (!items.isEmpty()) {
            var deepestDirectory = Path.of(items.get(0).getPath()).getParent();
            if (source.equals(deepestDirectory.toString())) {
                // the source is a leaf directory
                Files.createDirectories(destination.resolve(source));
            }
        }
        for (Item item : items) {
            if (item.getType().equals(Item.Type.Directory)) {
                Files.createDirectories(destination.resolve(item.getPath()));
            }
            else {
                try (InputStream is = readFile(item.getPath()); OutputStream os = Files.newOutputStream(destination.resolve(item.getPath()))) {
                    IOUtils.copy(is, os);
                }
            }
        }
    }

    public static class Builder {
        private LayerDatabase database;
        private Path stagingRoot;
        private ArchiveProvider archiveProvider;
        private LayerArchiver layerArchiver;
        private Function<LayerConsistencyChecker, LayerConsistencyChecker> layerConsistencyCheckerProxyFactory = Function.identity();
        private DatabaseBackedContentManager databaseBackedContentManager;
        private boolean validateArchiveRoot = true;

        public Builder database(LayerDatabase database) {
            this.database = database;
            return this;
        }

        public Builder stagingRoot(Path stagingRoot) {
            this.stagingRoot = stagingRoot;
            return this;
        }

        public Builder archiveProvider(ArchiveProvider archiveProvider) {
            this.archiveProvider = archiveProvider;
            return this;
        }

        public Builder layerArchiver(LayerArchiver layerArchiver) {
            this.layerArchiver = layerArchiver;
            return this;
        }

        public Builder layerConsistencyCheckerProxy(Function<LayerConsistencyChecker, LayerConsistencyChecker> layerConsistencyCheckerProxyFactory) {
            this.layerConsistencyCheckerProxyFactory = layerConsistencyCheckerProxyFactory;
            return this;
        }

        public Builder databaseBackedContentManager(DatabaseBackedContentManager databaseBackedContentManager) {
            this.databaseBackedContentManager = databaseBackedContentManager;
            return this;
        }

        public Builder validateArchiveRoot(boolean validateArchiveRoot) {
            this.validateArchiveRoot = validateArchiveRoot;
            return this;
        }

        public LayeredItemStore build() throws IOException {
            if (database == null) {
                throw new IllegalStateException("database is required");
            }
            if (stagingRoot == null) {
                throw new IllegalStateException("stagingRoot is required");
            }
            if (archiveProvider == null) {
                throw new IllegalStateException("archiveProvider is required");
            }

            var originalChecker = new ItemsMatchDbConsistencyChecker(database);
            var usedChecker = layerConsistencyCheckerProxyFactory.apply(originalChecker);
            var layerManager = new LayerManagerImpl(stagingRoot, archiveProvider, layerArchiver, validateArchiveRoot);
            originalChecker.setLayerManager(layerManager);

            return new LayeredItemStore(database, layerManager, databaseBackedContentManager, usedChecker);
        }
    }
}
