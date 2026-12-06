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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * The format of a file that lists paths, as used by {@link Archive#extractFiles(Path, Path, Path, ExtractionListener)}: UTF-8, each path followed by
 * a NUL character. NUL is the only character that cannot occur in a path, so that paths with line breaks are listed correctly as well. The paths are
 * relative to the root of the store, without a leading slash or "./".
 */
public final class PathList {
    /**
     * The character that follows each path.
     */
    public static final char SEPARATOR = '\0';

    private PathList() {
    }

    /**
     * Writes a path to a path list.
     *
     * @param writer the writer of the path list, which must use UTF-8
     * @param path   the path to add
     * @throws IOException              if the path cannot be written
     * @throws IllegalArgumentException if the path is empty or contains a NUL character
     */
    public static void append(Writer writer, String path) throws IOException {
        if (path == null || path.isEmpty() || path.indexOf(SEPARATOR) >= 0) {
            throw new IllegalArgumentException("Not a valid path for a path list: '" + path + "'");
        }
        writer.write(path);
        writer.write(SEPARATOR);
    }

    /**
     * Writes a path list, replacing the file if it exists.
     *
     * @param file  the file to write
     * @param paths the paths
     * @throws IOException if the file cannot be written
     */
    public static void write(Path file, Iterable<String> paths) throws IOException {
        try (var writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            for (var path : paths) {
                append(writer, path);
            }
        }
    }

    /**
     * Reads a path list lazily. The caller must close the stream. An I/O error while reading is thrown as an {@link UncheckedIOException}, so that a
     * damaged list is never mistaken for a shorter one.
     *
     * @param file the file to read
     * @return the paths, in the order of the file
     * @throws IOException if the file cannot be opened
     */
    public static Stream<String> read(Path file) throws IOException {
        var reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(new PathIterator(reader), Spliterator.ORDERED | Spliterator.NONNULL), false)
            .onClose(() -> {
                try {
                    reader.close();
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
    }

    private static class PathIterator implements Iterator<String> {
        private final BufferedReader reader;
        private String next;

        PathIterator(BufferedReader reader) {
            this.reader = reader;
        }

        @Override
        public boolean hasNext() {
            if (next == null) {
                next = readNext();
            }
            return next != null;
        }

        @Override
        public String next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            var path = next;
            next = null;
            return path;
        }

        /*
         * Returns the next non-empty path, or null at the end of the list. A last path without a separator is returned as well.
         */
        private String readNext() {
            try {
                var path = new StringBuilder();
                int c;
                while ((c = reader.read()) != -1) {
                    if (c == SEPARATOR) {
                        if (!path.isEmpty()) {
                            return path.toString();
                        }
                    }
                    else {
                        path.append((char) c);
                    }
                }
                return path.isEmpty() ? null : path.toString();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
