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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Copies the files listed in a {@link PathList} one by one from a source to a target directory. This is the generic implementation of
 * {@link Archive#extractFiles(Path, Path, Path, ExtractionListener)} and {@link Layer#extractFiles(Path, Path, Path, ExtractionListener)}.
 */
final class ListedFilesCopier {

    /**
     * Opens a file of the source for reading.
     */
    interface Source {
        InputStream open(String path) throws IOException;
    }

    private ListedFilesCopier() {
    }

    /**
     * Copies each listed file from the source to the same path under the target directory, creating parent directories and replacing existing files.
     * Checks for interruption before each file.
     *
     * @param pathList  the path list
     * @param targetDir the target directory
     * @param source    the source of the files
     * @throws IOException              if the list cannot be read or a file cannot be read or written
     * @throws InterruptedException     if the thread is interrupted
     * @throws IllegalArgumentException if a listed path is absolute or points outside the target directory
     */
    static void copy(Path pathList, Path targetDir, Source source) throws IOException, InterruptedException {
        var root = targetDir.toAbsolutePath().normalize();
        try (var paths = PathList.read(pathList)) {
            var iterator = paths.iterator();
            while (iterator.hasNext()) {
                if (Thread.interrupted()) {
                    throw new InterruptedException("Interrupted while extracting files to " + targetDir);
                }
                var path = iterator.next();
                var target = resolveInside(root, path);
                Files.createDirectories(target.getParent());
                try (var in = source.open(path)) {
                    Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
        catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    /**
     * Resolves a path from a path list against a root directory and checks that the result lies inside it.
     *
     * @param root the absolute, normalized root directory
     * @param path the path from the list
     * @return the resolved path
     * @throws IllegalArgumentException if the path is absolute, or does not lie strictly inside the root
     */
    static Path resolveInside(Path root, String path) {
        var relative = Path.of(path);
        var target = root.resolve(relative).normalize();
        if (relative.isAbsolute() || !target.startsWith(root) || target.equals(root)) {
            throw new IllegalArgumentException("Path is not inside the target directory: " + path);
        }
        return target;
    }
}
