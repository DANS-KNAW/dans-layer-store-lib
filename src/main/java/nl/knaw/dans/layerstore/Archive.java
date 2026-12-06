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
import java.nio.file.Path;
import java.util.Iterator;

/**
 * An archive is a file that contains a collection of files and directories. It can be implemented as a zip file, a tar, etc.
 */
public interface Archive {

    /**
     * Returns an input stream for the file at the given path. The caller is responsible for closing the stream.
     *
     * @param filePath the path of the file to read
     * @return the input stream
     * @throws IOException if an I/O error occurs
     */
    InputStream readFile(String filePath) throws IOException;

    /**
     * Unarchives the archive to the given staging directory. Note that the archive file is not removed.
     *
     * @param stagingDir the directory to unarchive to
     */
    void unarchiveTo(Path stagingDir);

    /**
     * Archives the given staging directory overwriting the backing file, if it exists.
     *
     * @param stagingDir the directory to archive
     */
    void archiveFrom(Path stagingDir);

    /**
     * Returns whether the file exists in the archive.
     *
     * @param filePath the path of the file to check
     * @return whether the file exists
     */
    boolean fileExists(String filePath);

    /**
     * Lists all items in the archive. The paths of the items are relative to the root of the archive. The iterator includes the root of the archive
     * itself as a directory item with an empty path. It may include {@link ReservedEntries reserved entries}, such as a padding file; these are not
     * items of the item store, and {@link Layer#listAllItems()} leaves them out.
     *
     * @return an iterator over all items in the archive
     */
    Iterator<Item> listAllItems() throws IOException;

    /**
     * Deletes the archive. Does nothing if it does not exist, so that an interrupted deletion can be repeated.
     *
     * @throws IOException if the archive cannot be deleted
     */
    void delete() throws IOException;

    /**
     * Requests that the archive be made available for unarchiving, for example by having it recalled from tape. The method returns without waiting
     * for the recall to complete; use {@link #isRecalled()} to find out when it has. Calling it again while a recall is in progress must be harmless.
     * The default implementation does nothing, which is appropriate for archives that are always available.
     */
    default void requestRecall() {
    }

    /**
     * Returns whether the archive is available for unarchiving without first having to be recalled, for example from tape. The default implementation
     * returns {@code true}, which is appropriate for archives that are always available.
     *
     * @return whether the archive can be unarchived without delay
     */
    default boolean isRecalled() {
        return true;
    }

    /**
     * Extracts the files listed in a {@link PathList} from the archive. Each file is written to the same path under <code>targetDir</code>; parent
     * directories are created and existing files are replaced. Only files may be listed, not directories. For an archive that must be recalled first,
     * call {@link #requestRecall()} and wait until {@link #isRecalled()} returns true; otherwise this method may block until the archive is
     * available.
     * <p>
     * The default implementation reads the files one-by-one with {@link #readFile(String)} and ignores <code>workDir</code>. An implementation can
     * override it to extract all files in one pass, for example after downloading the archive to <code>workDir</code>. An implementation must remove
     * what it created in <code>workDir</code> before returning, also when it fails, and must stop when the thread is interrupted.
     *
     * @param pathList  the file that lists the paths of the files to extract, relative to the root of the archive
     * @param targetDir the directory to extract the files into; it must exist
     * @param workDir   an existing directory the implementation may use for temporary files
     * @param listener  is told which step the extraction has reached; the default implementation only calls {@link ExtractionListener#extracting()}
     * @throws IOException              if a listed file is not in the archive or cannot be extracted; files extracted before may remain
     * @throws InterruptedException     if the thread is interrupted; files extracted before may remain
     * @throws IllegalArgumentException if a listed path is absolute or points outside <code>targetDir</code>
     */
    default void extractFiles(Path pathList, Path targetDir, Path workDir, ExtractionListener listener) throws IOException, InterruptedException {
        listener.extracting();
        ListedFilesCopier.copy(pathList, targetDir, this::readFile);
    }
}
