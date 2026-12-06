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
import java.util.List;

/**
 * This interface represents a layer in the {@link LayeredItemStore}. See <a href="../../../../../#layer-status">this page</a> for more information
 * about layer status.
 */
interface Layer {
    /**
     * Returns the id of the layer.
     *
     * @return the id of the layer
     */
    long getId();

    /**
     * Returns the state of the layer.
     *
     * @return the state of the layer
     */
    LayerState getState();

    /**
     * Changes the state of the layer to 'closed'. Not allowed when the layer is not open.
     *
     * @throws IllegalStateException if the layer is not in the OPEN state
     */
    void close();

    /**
     * Changes the state of the layer to open. It also stages the archive file in the staging directory. This operation is only allowed when the layer
     * is in the CLOSED or ARCHIVED state. While an archived layer is being unarchived, its staging directory has the suffix '.partial' and the layer
     * remains in the ARCHIVED state, so that reads are still served from the archive. A '.partial' staging directory found at the start of the
     * operation is considered a leftover of an interrupted reopen and is removed first. The caller must therefore ensure that the same layer is not
     * reopened concurrently. The caller must also ensure that a CLOSED layer is not reopened while it is being archived, as its staging directory
     * would be renamed while it is being read.
     *
     * @throws IllegalStateException if the layer is not in the CLOSED or ARCHIVED state
     * @throws IOException           if the layer cannot be reopened
     */
    void reopen() throws IOException;

    /**
     * Requests that the archive of the layer be made available for unarchiving, for example by having it recalled from tape. Does nothing if the
     * layer is not in the ARCHIVED state. See {@link Archive#requestRecall()}.
     */
    void requestRecall();

    /**
     * Returns whether the layer can be reopened without first having to wait for its archive to be recalled. Returns {@code true} if the layer is not
     * in the ARCHIVED state. See {@link Archive#isRecalled()}.
     *
     * @return whether the layer can be reopened without delay
     */
    boolean isRecalled();

    /**
     * Turns the layer into an archive file. This operation is only allowed when the layer is in the CLOSED state.
     *
     * @param overwrite whether to overwrite an existing archive file for the layer
     * @throws IllegalStateException    if the layer is not in the CLOSED state
     * @throws IllegalArgumentException if overwrite is false and an archive already exists
     */
    void archive(boolean overwrite);

    /**
     * Creates a directory at the given path. Not allowed when the layer is closed.
     *
     * @param path the path of the directory relative to the storage root
     * @throws IOException if the directory cannot be created
     */
    void createDirectories(String path) throws IOException;

    /**
     * Deletes the directory at the given path, including all its contents. Does nothing if the directory does not exist. Not allowed when the layer
     * is closed.
     *
     * @param path the path of the directory relative to the storage root
     * @throws IOException if the directory cannot be deleted
     */
    void deleteDirectory(String path) throws IOException;

    /**
     * Returns whether a file exists at the given path in this layer.
     *
     * @param path the path of the file relative to the storage root
     * @return whether the file exists
     * @throws IOException if the existence of the file cannot be determined
     */
    boolean fileExists(String path) throws IOException;

    /**
     * Reads the file at the given path. Note, that this may take a long time if the layer is archived, especially when the archive is stored on
     * tape.
     *
     * @param path the path of the file relative to the storage root
     * @return an input stream for reading the file; the caller is responsible for closing the stream
     * @throws IOException if the file cannot be read
     */
    InputStream readFile(String path) throws IOException;

    /**
     * Extracts the files listed in a {@link PathList} from this layer to the same paths under <code>targetDir</code>: from the archive if the layer
     * is ARCHIVED (see {@link Archive#extractFiles(Path, Path, Path, ExtractionListener)}), otherwise from the staging directory. Only files may be
     * listed. The caller must ensure that the layer does not change state meanwhile, e.g. that a CLOSED layer is not archived, because its staging
     * directory would disappear.
     *
     * @param pathList  the file that lists the paths of the files, relative to the storage root
     * @param targetDir the directory to extract the files into; it must exist
     * @param workDir   an existing directory that may be used for temporary files
     * @param listener  is told which step the extraction has reached
     * @throws IOException              if a listed file is not in this layer or cannot be extracted; files extracted before may remain
     * @throws InterruptedException     if the thread is interrupted; files extracted before may remain
     * @throws IllegalArgumentException if a listed path is absolute or points outside <code>targetDir</code>
     */
    void extractFiles(Path pathList, Path targetDir, Path workDir, ExtractionListener listener) throws IOException, InterruptedException;

    /**
     * Writes the content of the given input stream to the file at the given path. Not allowed when the layer is closed. If the file already exists,
     * it is overwritten.
     *
     * @param filePath the path of the file relative to the storage root
     * @param content  the content of the file
     * @throws IOException if the file cannot be written
     */
    void writeFile(String filePath, InputStream content) throws IOException;

    /**
     * Deletes the files pointed to by <code>paths</code>. Files that do not exist are ignored. Not allowed when the layer is closed.
     *
     * @param paths the paths of the files to be deleted
     * @throws IOException if the files cannot be deleted
     */
    void deleteFiles(List<String> paths) throws IOException;

    /**
     * Moves the directory at <code>source</code> into the directory at <code>destination</code>. Not allowed when the layer is closed.
     *
     * @param source      the path of the directory to be moved; must be an existing directory
     * @param destination the path of the directory to move into; the directory is created if it does not exist yet
     * @throws IOException if the directory cannot be moved
     */
    void moveDirectoryInto(Path source, String destination) throws IOException;

    /**
     * Moves the directory at <code>source</code> to <code>destination</code>, where both paths are relative to the root of the layer.
     *
     * @param source      the path of the directory to be moved; must be an existing directory
     * @param destination the path of the destination directory; must not exist yet
     * @throws IOException if the directory cannot be moved
     */
    void moveDirectoryInternal(String source, String destination) throws IOException;

    /**
     * Returns the size of the layer in bytes: the total size of its files, leaving out the {@link ReservedEntries reserved entries}. If the layer is
     * archived, this may take a long time, especially when the archive is stored on tape.
     *
     * @return the size of the layer in bytes
     * @throws IOException if the size cannot be determined
     */
    long getSizeInBytes() throws IOException;

    /**
     * Lists the items in this layer, from its staging directory or, if it is archived, from its archive. The {@link ReservedEntries reserved entries}
     * are left out, so that the items correspond one-to-one with the records of the layer in the database.
     *
     * @return the items in this layer
     * @throws IOException if the items cannot be listed
     */
    Iterator<Item> listAllItems() throws IOException;

}
