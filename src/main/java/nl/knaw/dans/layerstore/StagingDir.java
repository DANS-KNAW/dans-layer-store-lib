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
import org.apache.commons.io.FileUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;

/**
 * A very light-weight wrapper around a Path that represents a layer staging directory. It takes care of opening and closing the directory and getting
 * the layer id from the directory name.
 *
 */
class StagingDir {
    static final String DELETING_SUFFIX = ".deleting";

    /**
     * Pattern for valid layer names. Layer names are Unix timestamps with the optional suffix '.closed' or '.partial', for closed or partially
     * archived layers. Current timestamps have 13 digits. After November 2286, timestamps will have 14 digits.
     */
    private static final Pattern validLayerNamePattern = Pattern.compile("^\\d{13,}(\\.(closed|partial))?$");

    /**
     * Number of times to look for the staging directories of a layer before concluding that there really is more than one.
     */
    private static final int MAX_SCANS = 5;

    @Getter
    private volatile Path path;

    /**
     * Creates a new StagingDir for the given layer id. The staging directory may be renamed by another instance for the same layer in the meantime.
     *
     * @param stagingRoot the root directory for staging layers.
     * @param id          the layer id.
     * @throws IllegalArgumentException if the id is invalid or if the layer has multiple staging directories
     */
    public StagingDir(@NonNull Path stagingRoot, @NonNull Long id) {
        validateName(id.toString());
        path = findPath(stagingRoot, id);
    }

    public StagingDir(@NonNull Path path) {
        this.path = path;
        validateName(path.getFileName().toString());
        validateState(path);
        if (Files.isRegularFile(path)) {
            throw new IllegalArgumentException("Not a directory: " + path);
        }
    }

    /**
     * Returns the id of the layer to which the staging directory with the given path belongs, without accessing storage.
     *
     * @param path the path of a staging directory
     * @return the layer id
     * @throws IllegalArgumentException if the name of the directory is not a valid layer name
     */
    static long getLayerId(@NonNull Path path) {
        var name = path.getFileName().toString();
        validateName(name);
        return Long.parseLong(name.split("\\.", 2)[0]);
    }

    // Static helpers (used by constructors)

    /*
     * The existence checks are not atomic, so a rename between them may make it look as if there are two staging directories, or none. Therefore, the result of a scan is only believed at once
     * if it finds exactly one directory.
     */
    private static Path findPath(Path stagingRoot, long id) {
        var openPath = stagingRoot.resolve(Long.toString(id));
        var candidates = List.of(openPath, stagingRoot.resolve(id + ".closed"), stagingRoot.resolve(id + ".partial"));
        for (int scan = 1; ; scan++) {
            var existing = candidates.stream().filter(Files::exists).toList();
            if (existing.size() == 1) {
                return existing.get(0);
            }
            if (existing.isEmpty() && scan >= 2) {
                return openPath;
            }
            if (existing.size() > 1 && scan >= MAX_SCANS) {
                throw new IllegalArgumentException("Layer " + id + " has multiple staging directories");
            }
        }
    }

    private static void validateState(Path path) {
        String fileName = path.getFileName().toString();
        long id;
        if (fileName.endsWith(".closed")) {
            id = Long.parseLong(fileName.substring(0, fileName.length() - ".closed".length()));
        }
        else if (fileName.endsWith(".partial")) {
            id = Long.parseLong(fileName.substring(0, fileName.length() - ".partial".length()));
        }
        else {
            id = Long.parseLong(fileName);
        }

        Path openPath = path.resolveSibling(Long.toString(id));
        Path closedPath = path.resolveSibling(id + ".closed");
        Path partialPath = path.resolveSibling(id + ".partial");

        int existsCount = 0;
        if (Files.exists(openPath))
            existsCount++;
        if (Files.exists(closedPath))
            existsCount++;
        if (Files.exists(partialPath))
            existsCount++;

        if (existsCount > 1) {
            throw new IllegalArgumentException("Layer " + id + " has multiple staging directories");
        }

        if (existsCount == 1 && !Files.exists(path)) {
            throw new IllegalArgumentException("Layer " + id + " has a different staging directory than " + path.getFileName());
        }
    }

    private static void validateName(String name) {
        if (!validLayerNamePattern.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid layer name: " + name);
        }
    }

    // Public API
    public Long getId() {
        int lastDot = path.getFileName().toString().lastIndexOf('.');
        if (lastDot == -1) {
            return Long.parseLong(path.getFileName().toString());
        }
        else {
            return Long.parseLong(path.getFileName().toString().substring(0, lastDot));
        }
    }

    public boolean isClosed() {
        return isStaged() && path.getFileName().toString().endsWith(".closed");
    }

    public boolean isOpen() {
        return isStaged() && !path.getFileName().toString().endsWith(".closed") && !path.getFileName().toString().endsWith(".partial");
    }

    public boolean isPartial() {
        return isStaged() && path.getFileName().toString().endsWith(".partial");
    }

    public void close() throws IOException {
        checkOpen();
        path = Files.move(path, path.resolveSibling(path.getFileName() + ".closed"));
    }

    private void checkOpen() {
        if (!isOpen() || !isStaged())
            throw new IllegalStateException("Layer is closed or unstaged, but must be open and staged for this operation");
    }

    public void partial() throws IOException {
        checkNotStaged();
        checkPathHasNoSuffix();
        var partialPath = path.resolveSibling(getId() + ".partial");
        Files.createDirectories(partialPath);
        path = partialPath;
    }

    private void checkNotStaged() {
        if (isStaged())
            throw new IllegalStateException("Layer is staged, but must not be for this operation");
    }

    private void checkPathHasNoSuffix() {
        if (path.getFileName().toString().endsWith(".partial") || path.getFileName().toString().endsWith(".closed"))
            throw new IllegalStateException("Layer path must not have .partial or .closed suffix");
    }

    public void open() throws IOException {
        var openPath = path.resolveSibling(Long.toString(getId()));
        if (path.getFileName().toString().endsWith(".closed") || path.getFileName().toString().endsWith(".partial")) {
            if (Files.exists(path)) {
                path = Files.move(path, openPath);
            }
            path = openPath;
        }
        else {
            if (!isOpen() && !path.equals(openPath) && Files.exists(path)) {
                throw new IllegalStateException("Layer staging directory is in an unexpected state: " + path);
            }
            path = openPath;
        }
    }

    /**
     * Re-resolves the staging directory from storage, as another instance for the same layer may have closed, reopened or deleted it since this
     * instance was created. If no staging directory exists, the path becomes the one of an open layer.
     */
    public void refresh() {
        var parent = path.toAbsolutePath().getParent();
        var id = getId();
        for (int attempt = 0; attempt < 2; attempt++) {
            for (var name : new String[] { Long.toString(id), id + ".closed", id + ".partial" }) {
                var candidate = parent.resolve(name);
                if (Files.exists(candidate)) {
                    path = candidate;
                    return;
                }
            }
        }
        path = parent.resolve(Long.toString(id));
    }

    public boolean isStaged() {
        return Files.exists(path);
    }

    public void delete() throws IOException {
        if (isClosed() || isPartial()) {
            // Rename first, so that concurrent readers never see a half-deleted layer directory
            var deletingPath = path.resolveSibling(getId() + DELETING_SUFFIX);
            Files.move(path, deletingPath);
            path = path.resolveSibling(Long.toString(getId()));
            FileUtils.deleteDirectory(deletingPath.toFile());
        }
        else {
            throw new IllegalStateException("Layer is open, cannot delete");
        }
    }
}
