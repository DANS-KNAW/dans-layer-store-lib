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
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Default implementation of the {@link LayerManager} interface.
 */
@Slf4j
class LayerManagerImpl implements LayerManager {
    /**
     * Pattern for valid layer names. Layer names are Unix timestamps with the optional suffix '.closed' or '.partial', for closed or partially
     * archived layers. Current timestamps have 13 digits. After November 2286, timestamps will have 14 digits.
     */
    private static final Pattern validLayerNamePattern = Pattern.compile("^\\d{13,}(\\.(closed|partial))?$");

    /**
     * Number of times to look up the staging directory of a layer in {@link #getStagedLayerState(long)} when the directory found has been renamed
     * before it could be checked.
     */
    private static final int MAX_STAGED_STATE_LOOKUPS = 3;

    private final Path stagingRoot;

    private final ArchiveProvider archiveProvider;

    private final LayerArchiver layerArchiver;

    /**
     * The layers deleted by this instance; their archives no longer exist, even if a layer object obtained before remembers that they do.
     */
    private final Set<Long> deletedLayers = ConcurrentHashMap.newKeySet();

    @Getter
    private Layer topLayer;

    /**
     * Creates a new LayerManagerImpl that archives layers directly and validates the archive root.
     *
     * @param stagingRoot     the root directory for staging layers; must not be null.
     * @param archiveProvider the provider responsible for managing archives; must not be null.
     * @throws IOException if the staging root directory cannot be created or accessed.
     */
    public LayerManagerImpl(@NonNull Path stagingRoot, @NonNull ArchiveProvider archiveProvider) throws IOException {
        this(stagingRoot, archiveProvider, null, true);
    }

    /**
     * Creates a new LayerManagerImpl.
     *
     * @param stagingRoot         the root directory for staging layers.
     * @param archiveProvider     the archive provider to use.
     * @param layerArchiver       the layer archiver to use; if null, layers are archived directly in the calling thread.
     * @param validateArchiveRoot validate that the directory containing the archived layers does not contain other files
     * @throws IOException if the staging root directory cannot be created.
     */
    public LayerManagerImpl(@NonNull Path stagingRoot, @NonNull ArchiveProvider archiveProvider, LayerArchiver layerArchiver,
        boolean validateArchiveRoot) throws IOException {
        this.stagingRoot = stagingRoot;
        this.layerArchiver = layerArchiver;
        this.archiveProvider = archiveProvider;
        if (Files.notExists(this.stagingRoot)) {
            Files.createDirectories(this.stagingRoot);
        }
        removeLeftoverDeletingDirs();
        validateStagingRoot();
        if (validateArchiveRoot) {
            this.archiveProvider.validateRoot();
        }
        try (var pathStream = Files.list(this.stagingRoot)) {
            pathStream
                .map(StagingDir::new)
                .max(Comparator.comparingLong(StagingDir::getId))
                .ifPresent(maxDir -> {
                        topLayer = new LayerImpl(maxDir.getId(), maxDir, this.archiveProvider.createArchive(maxDir.getId()),
                            () -> this.archiveProvider.exists(maxDir.getId()));
                    }
                );
        }
    }

    @Override
    public void newTopLayer() throws IOException {
        var oldTopLayer = topLayer;
        // Wait 2 millis before creating a new top layer to avoid name collision
        try {
            Thread.sleep(2);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        long id = System.currentTimeMillis();
        log.debug("Creating new top layer with id {}", id);
        var stagingDir = stagingRoot.resolve(Long.toString(id));
        Files.createDirectories(stagingDir);
        topLayer = new LayerImpl(id, new StagingDir(stagingDir), archiveProvider.createArchive(id), () -> archiveProvider.exists(id));

        if (oldTopLayer != null) {
            if (oldTopLayer.getState() == LayerState.OPEN) {
                oldTopLayer.close();
            }
            log.debug("Scheduling old top layer with id {} for archiving", oldTopLayer.getId());
            if (archiveProvider.exists(oldTopLayer.getId())) {
                throw new IllegalStateException("Old top layer with id " + oldTopLayer.getId() + " is already archived");
            }
            archive(oldTopLayer, false);
        }
        else {
            log.debug("No old top layer to archive");
        }
    }

    @Override
    public void archive(long layerId, boolean overwrite) {
        failIfTopLayer(layerId, "archived");
        /*
         * N.B. for DmfTarArchiveProvider we need to check the existence here, instead of relying on DmfTarArchive.archive to do that. The reason is that the "archived" property of DmfTarArchive is
         * set to false when creating a new top layer. In cases where the archive file somehow exists anyway, this will not be detected by DmfTarArchive.archive, and the existing archive file will be
         * overwritten. If feasible, we should probably try to hide direct access to the Layer interface by users of the library and instead force them to use LayerManager for all operations.
         */
        failIfArchiveExists(layerId, overwrite);
        archive(getLayer(layerId), overwrite);
    }

    @Override
    public void archiveDirectly(long layerId, boolean overwrite) {
        failIfTopLayer(layerId, "archived");
        failIfArchiveExists(layerId, overwrite);
        getLayer(layerId).archive(overwrite);
    }

    /*
     * The top layer is archived only by newTopLayer, which replaces it first. Archiving it otherwise would leave the store without an open top layer, and at the next start the staged layer with
     * the highest id, which may be a reopened older layer, would become the top layer.
     */
    private void failIfTopLayer(long layerId, String operation) {
        if (topLayer != null && layerId == topLayer.getId()) {
            throw new IllegalStateException(
                "Layer " + layerId + " is the top layer, which cannot be " + operation + "; create a new top layer instead");
        }
    }

    private void failIfArchiveExists(long layerId, boolean overwrite) {
        if (!overwrite && archiveProvider.exists(layerId)) {
            throw new IllegalStateException("Layer with id " + layerId + " is already archived");
        }
    }

    private void archive(Layer layer, boolean overwrite) {
        if (layerArchiver == null) {
            layer.archive(overwrite);
        }
        else {
            layerArchiver.archive(layer.getId(), overwrite);
        }
    }

    public List<Long> listLayerIds() throws IOException {
        try (var pathStream = Files.list(stagingRoot)) {
            var allIds = new HashSet<>(pathStream
                // Exclude deleting layers
                .filter(p -> !p.getFileName().toString().endsWith(StagingDir.DELETING_SUFFIX))
                // Only looks at the names, as another thread may rename the directories in the meantime
                .map(StagingDir::getLayerId)
                .toList());
            allIds.addAll(archiveProvider.listLayerIds());
            return allIds.stream().sorted().toList();
        }
    }

    @Override
    public Layer getLayer(long id) {
        if (topLayer != null && id == topLayer.getId()) {
            return topLayer;
        }
        else {
            var stagingDir = new StagingDir(stagingRoot, id);
            var rememberedArchiveExists = rememberOnceTrue(() -> archiveProvider.exists(id));
            BooleanSupplier archiveExists = () -> !deletedLayers.contains(id) && rememberedArchiveExists.getAsBoolean();
            if (stagingDir.isStaged() || archiveExists.getAsBoolean() || isStagedAfterRefresh(stagingDir)) {
                return new LayerImpl(id, stagingDir, archiveProvider.createArchive(id), archiveExists);
            }
            else {
                throw new IllegalArgumentException("No layer found with id " + id);
            }
        }
    }

    @Override
    public void deleteLayer(long id) throws IOException {
        if (topLayer != null && id == topLayer.getId()) {
            throw new IllegalStateException("Cannot delete the top layer: " + id);
        }
        getLayer(id); // Fails if the layer does not exist
        var state = getStagedLayerState(id);
        if (state.isEmpty()) {
            throw new IllegalStateException("Layer " + id + " is not OPEN or CLOSED; reopen it before deleting it");
        }
        var stagingDir = new StagingDir(stagingRoot, id);
        try (var entries = Files.list(stagingDir.getPath())) {
            var items = entries.map(path -> path.getFileName().toString()).filter(name -> !ReservedEntries.isReserved(name)).toList();
            if (!items.isEmpty()) {
                throw new IllegalStateException("Layer " + id + " is not empty; its staging directory contains " + items);
            }
        }
        if (state.get() == LayerState.OPEN) {
            // Only a closed staging directory can be deleted (atomically, by renaming it first)
            stagingDir.close();
        }
        log.info("Deleting archive of layer {}", id);
        archiveProvider.createArchive(id).delete();
        deletedLayers.add(id);
        log.info("Deleting staging directory of layer {}", id);
        stagingDir.delete();
    }

    @Override
    public Optional<LayerState> getStagedLayerState(long id) {
        return getStagedLayerState(() -> new StagingDir(stagingRoot, id));
    }

    /*
     * Same rules as LayerImpl.getState, except that a layer that is not staged is not looked up in the archive; a .partial staging directory belongs to a layer that is being unarchived, which is
     * still ARCHIVED. A close, reopen or unarchive renames the staging directory, so the directory that the lookup found may be gone by the time it is checked. The layer is then looked up again,
     * so that a layer that stays staged is not reported as not staged. Package-private for testing.
     */
    static Optional<LayerState> getStagedLayerState(Supplier<StagingDir> lookup) {
        for (int attempt = 1; attempt <= MAX_STAGED_STATE_LOOKUPS; attempt++) {
            var stagingDir = lookup.get();
            var path = stagingDir.getPath();
            if (Files.exists(path)) {
                var name = path.getFileName().toString();
                if (name.endsWith(".closed")) {
                    return Optional.of(LayerState.CLOSED);
                }
                if (name.endsWith(".partial")) {
                    return Optional.empty();
                }
                return Optional.of(LayerState.OPEN);
            }
        }
        return Optional.empty();
    }

    // The staging directory may have been renamed since it was looked up
    private static boolean isStagedAfterRefresh(StagingDir stagingDir) {
        stagingDir.refresh();
        return stagingDir.isStaged();
    }

    /*
     * Checking for the existence of an archive may require a remote command. Archives are only deleted together with their layer (see deleteLayer, which overrides what is remembered here),
     * so once an archive is known to exist, there is no need to check again during the lifetime of the layer object.
     */
    private static BooleanSupplier rememberOnceTrue(BooleanSupplier check) {
        var knownToExist = new AtomicBoolean();
        return () -> {
            if (!knownToExist.get() && check.getAsBoolean()) {
                knownToExist.set(true);
            }
            return knownToExist.get();
        };
    }

    // Leftovers of a deletion interrupted by a crash; the layer was archived before deletion started
    private void removeLeftoverDeletingDirs() throws IOException {
        try (var pathStream = Files.list(stagingRoot)) {
            for (var path : pathStream.filter(p -> Files.isDirectory(p) && p.getFileName().toString().matches("^\\d{13,}\\.deleting$")).toList()) {
                log.warn("Removing leftover directory {}", path);
                FileUtils.deleteDirectory(path.toFile());
            }
        }
    }

    private void validateStagingRoot() throws IOException {
        try (var pathStream = Files.list(stagingRoot)) {
            var illegalFiles = pathStream
                .filter(path -> !Files.isDirectory(path) || !validLayerNamePattern.matcher(path.getFileName().toString()).matches())
                .map(Path::toString)
                .toList();

            if (!illegalFiles.isEmpty()) {
                throw new IllegalStateException(
                    String.format("Staging root '%s' contains illegal files: %s", stagingRoot, String.join(", ", illegalFiles)));
            }
        }
    }
}
