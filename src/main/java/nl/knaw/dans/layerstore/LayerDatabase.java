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
import java.util.List;
import java.util.stream.Stream;

/**
 * Provides access to the database that contains an {@link ItemRecord} for every file and directory (i.e., {@link Item}) stored in the layered
 * storage. Contains methods to add, delete and find information about these files and directories.
 */
public interface LayerDatabase {

    /**
     * Save records to the database. The records may be new or existing. If a record already exists, it is updated.
     *
     * @param records the records to save
     */
    void saveRecords(ItemRecord... records);

    /**
     * Deletes the records with the given ids.
     *
     * @param ids the ids of the records to delete
     */
    void deleteRecordsById(long... ids);

    /**
     * Retrieves a stream of all the records in the database.
     *
     * @return a list of all the records in the database
     */
    Stream<ItemRecord> getAllRecords();

    /**
     * Lists the items in <code>directoryPath</code>. It takes into account the complete stack of layers. If the directory does not exist in any of
     * the layers, an IllegalArgumentException is thrown.
     *
     * @param directoryPath the directory path relative to the storage root
     * @return the items in the directory
     */
    List<Item> listDirectory(String directoryPath) throws IOException;

    /**
     * Checks whether the directory at <code>directoryPath</code> is empty.
     *
     * @param directoryPath the directory path relative to the storage root
     * @return true if the directory is empty, false otherwise
     */
    boolean directoryIsEmpty(String directoryPath) throws IOException;

    /**
     * Lists the items in <code>directoryPath</code> recursively. It takes into account the complete stack of layers.
     *
     * @param directoryPath the directory path relative to the storage root
     * @return the items in the directory and its subdirectories
     */
    List<Item> listRecursive(String directoryPath) throws IOException;

    /**
     * Adds a directory to the database. Ancestor directories are added automatically if they do not exist in the same layer yet.
     *
     * @param path the path of the directory relative to the storage root
     * @return the records that were added to the database for directories that did not exist yet
     * @throws IllegalArgumentException if the layerId is lower than the highest layerId in the database
     */
    List<ItemRecord> addDirectory(long layerId, String path);

    /**
     * Finds all the layers that contain the given path.
     *
     * @param path path relative to the root of the storage
     * @return the ids of the layers that contain the path
     */
    List<Long> findLayersContaining(String path);

    /**
     * Returns the records for the given path in any layer. The records are ordered by layer id, with the newest layer first.
     *
     * @param path path relative to the root of the storage
     * @return the records for the given path
     */
    List<ItemRecord> getRecordsByPath(String path);

    /**
     * Returns the records for the given path and everything below it, in any layer. Unlike {@link #listRecursive(String)}, this returns every record,
     * not only the one in the newest layer, and it includes the record for the path itself. A sibling whose name starts with the same characters,
     * such as <code>a/bc</code> for <code>a/b</code>, is not included.
     *
     * @param path the path relative to the root of the storage; must not be empty
     * @return the records, in no particular order
     */
    List<ItemRecord> getRecordsUnder(String path);

    /**
     * Returns the ids of the layers that have a record for the given path or anything below it, i.e., the layers that
     * {@link #getRecordsUnder(String)} would return records for. Only the layer ids are read, not the records themselves, so this is cheap even if
     * the records have content stored in the database.
     *
     * @param path the path relative to the root of the storage; must not be empty
     * @return the layer ids, in ascending order, without duplicates
     */
    List<Long> findLayersWithRecordsUnder(String path);

    /**
     * Returns whether the given layer has a record for anything below the given path, i.e., whether the directory is not empty in that layer.
     *
     * @param layerId the id of the layer
     * @param path    the path of the directory relative to the root of the storage; must not be empty
     * @return true if the layer has a record below the path, false otherwise
     */
    boolean hasRecordsBelow(long layerId, String path);

    /**
     * Returns whether the given path exists in the database.
     *
     * @param path the path relative to the root of the storage
     * @return true if the path exists in the database, false otherwise
     */
    boolean existsPath(String path);

    /**
     * Returns whether the path pattern matches any path in the database.
     *
     * @param pathPattern a path pattern that may contain wildcards
     * @return true if the pattern matches any path in the database, false otherwise
     */
    boolean existsPathLike(String pathPattern);

    /**
     * Lists all layer IDs that are currently in the database.
     *
     * @return a list of layer IDs
     */
    List<Long> listLayerIds();

    /**
     * Gets all records for the given layer id.
     *
     * @param layerId the layer id to get records for
     * @return a list of records for the given layer id
     */
    List<ItemRecord> getRecordsByLayerId(long layerId);

    /**
     * Returns, for the given path and everything below it, where the version that counts up to and including the given layer is stored: per path, the
     * record in the newest layer with an id not greater than <code>upToLayerId</code>. Records in newer layers are ignored, so that the result
     * describes the store as it was when the layer after <code>upToLayerId</code> was created. Paths that only exist in newer layers are not
     * included. {@link ReservedEntries Reserved entries} have no records, so they are never included.
     * <p>
     * The result is streamed and carries no content, so that it can be used for the whole store. It must be consumed within the transaction in which
     * it was created, and the caller must close it.
     *
     * @param upToLayerId the id of the newest layer to take into account
     * @param path        the path relative to the root of the storage, which is included itself; the empty path selects every item except the root
     * @return the locations, ordered by layer id and then by path
     */
    Stream<ItemLocation> streamLatestItemLocations(long upToLayerId, String path);

    /**
     * Returns, for the items directly in a directory, where the version that counts up to and including the given layer is stored, in the same way as
     * {@link #streamLatestItemLocations(long, String)}. The directory itself is not included.
     *
     * @param upToLayerId   the id of the newest layer to take into account
     * @param directoryPath the path of the directory relative to the root of the storage; the empty path is the root
     * @return the locations, ordered by path
     */
    List<ItemLocation> getLatestItemLocationsInDirectory(long upToLayerId, String directoryPath);

}
