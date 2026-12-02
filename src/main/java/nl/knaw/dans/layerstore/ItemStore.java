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
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.List;

/**
 * <p>
 * An ItemStore stores "{@link Item}s", which are files and directories. The name "Item" was chosen to avoid name clashes with the java.io.File class.
 * This library implements a layered way of storing items, but other implementations are conceivable. The main reason for defining this interface in
 * more general terms is to hide the details of the underlying storage mechanism from the client code.
 * </p>
 * <p>
 * An ItemStore has a storage root, which is implementation-dependent.
 * </p>
 */
public interface ItemStore {
    /**
     * Returns the items in the given directory, taking into account the complete stack of layers.
     *
     * @param directoryPath the directory path relative to the storage root
     * @return the items in the directory
     * @throws NoSuchFileException   if the directory does not exist in any of the layers
     * @throws NotDirectoryException if the path exists but is not a directory
     */
    List<Item> listDirectory(String directoryPath) throws IOException;

    /**
     * Returns whether the directory at the given path is empty.
     *
     * @param directoryPath the directory path relative to the storage root
     * @return true if the directory is empty, false otherwise
     * @throws NoSuchFileException   if the directory does not exist in any of the layers
     * @throws NotDirectoryException if the path exists but is not a directory
     */
    boolean directoryIsEmpty(String directoryPath) throws IOException;

    /**
     * Returns the files and directories in the given directory and its subdirectories.
     *
     * @param directoryPath the directory path relative to the storage root
     * @return the items in the directory and its subdirectories
     * @throws NoSuchFileException   if the directory does not exist in any of the layers
     * @throws NotDirectoryException if the path exists but is not a directory
     */
    List<Item> listRecursive(String directoryPath) throws IOException;

    /**
     * Returns whether the given path exists in the store.
     *
     * @param path the path relative to the storage root
     * @return true if the path exists in the store, false otherwise
     */
    boolean existsPath(String path);

    /**
     * Returns whether a path with the given pattern exists in the store.
     *
     * @param path a path, which may contain the SQL wildcard character '%'
     * @return true if a path exists that matches the pattern, false otherwise
     */
    boolean existsPathLike(String path);

    /**
     * Opens an input stream to the file at the given path.
     *
     * @param path the path of the file relative to the storage root
     * @return an input stream to the file
     * @throws IOException if the file could not be opened
     */
    InputStream readFile(String path) throws IOException;

    /**
     * Writes the given content to the file at the given path. If the file does not exist yet, it is created. Note that this is different from the
     * behavior of io.ocfl.core.storage.common.Storage#write(java.lang.String, byte[], java.lang.String), which throws an exception if the file
     * already exists. Note also that the parent directory of the file must exist prior to this call. It can be created with
     * {@link #createDirectories(String)}
     *
     * @param path    the path of the file relative to the storage root
     * @param content the content to write
     * @throws IOException if the file could not be written
     */
    void writeFile(String path, InputStream content) throws IOException;

    /**
     * Moves the directory outside the store into the given destination. The parent of the destination must exist, but the destination itself must not
     * exist yet.
     *
     * @param source      the path of the directory to move
     * @param destination the path of the destination directory relative to the storage root
     * @throws IllegalArgumentException if the source does not exist or is not a directory, or if the destination already exists, or its parent does
     *                                  not exist
     */
    void moveDirectoryInto(Path source, String destination) throws IOException;

    /**
     * Moves the directory inside the store to the given destination. The destination must not exist yet, but its parent must exist.
     *
     * @param source      the path of the directory to move relative to the storage root
     * @param destination the path of the destination directory relative to the storage root
     * @throws IllegalArgumentException if the source does not exist or is not a directory, or if the destination already exists, or its parent does
     *                                  not exist
     * @throws IllegalStateException    if the implementation has persisted the source directory, or part of it in a way that does not allow it to be
     *                                  moved
     */
    void moveDirectoryInternal(String source, String destination) throws IOException;

    /**
     * Deletes the directory at the given path, including all its contents.
     *
     * @param path the path of the directory relative to the storage root; must not be empty
     * @throws IllegalArgumentException if the path is empty
     * @throws NoSuchFileException      if the path does not exist
     * @throws NotDirectoryException    if the path is not a directory
     * @throws IllegalStateException    if the implementation has persisted the directory, or part of it in a way that does not allow it to be
     *                                  deleted
     */
    void deleteDirectory(String path) throws IOException;

    /**
     * Deletes the files at the given paths. Paths that do not exist are ignored.
     *
     * @param paths the paths of the files relative to the storage root
     * @throws IllegalStateException if the implementation has persisted any of the files in a way that does not allow it to be deleted
     */
    void deleteFiles(List<String> paths) throws IOException;

    /**
     * Deletes the directory at the given path if it is empty, and then each of its ancestors that has become empty, stopping at the first one that is
     * not empty. The root of the storage is never deleted. Does nothing if the path does not exist.
     * <p>
     * An implementation that has persisted directories in a way that does not allow them to be deleted may leave those in place.
     *
     * @param path the path of the directory relative to the storage root
     * @throws IOException if an I/O error occurs
     */
    void deleteEmptyDirsUp(String path) throws IOException;

    /**
     * Creates the directory at the specified path, including any necessary but nonexistent parent directories. If the directory already exists, no
     * exception is thrown. If a regular file exists at the given path, a java.nio.FileAlreadyExistsException is thrown.
     *
     * @param path the path of the directory to create, relative to the storage root
     * @throws IOException if an I/O error occurs while creating the directories
     */
    void createDirectories(String path) throws IOException;

    /**
     * Copies the contents of a specified directory from the store to a given destination outside the store. The destination directory will be created
     * if it does not exist.
     *
     * @param source      the path of the directory to copy, relative to the storage root
     * @param destination the target filesystem path where the directory content will be copied
     * @throws IOException if an I/O error occurs during the copy process
     */
    void copyDirectoryOutOf(String source, Path destination) throws IOException;

}
