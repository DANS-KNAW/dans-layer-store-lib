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

/**
 * Entries in the root of a layer (its staging directory or its archive) that are not items of the item store:
 * <ul>
 *     <li>{@value #PADDING_FILE}: a file that an archive provider may add to an archive, to pad it to the minimal size required by the storage that
 *     holds it (e.g., tape);</li>
 *     <li>directories starting with {@value #DMFTAR_CACHE_PREFIX}: temporary directories created by dmftar.</li>
 * </ul>
 * A reserved entry has no record in the database, is not listed by {@link Layer#listAllItems()}, is not counted by {@link Layer#getSizeInBytes()}
 * and cannot be created through the {@link ItemStore}. So the invariant that a layer contains exactly the items that the database records for it
 * holds apart from the reserved entries.
 */
public final class ReservedEntries {
    /**
     * The name of the padding file in the root of a layer.
     */
    public static final String PADDING_FILE = "__PADDING__";

    /**
     * The prefix of the temporary directories that dmftar creates in the root of the directory it archives.
     */
    public static final String DMFTAR_CACHE_PREFIX = "dmftar-cache.";

    private ReservedEntries() {
    }

    /**
     * Returns whether the path, relative to the root of a layer, is a reserved entry or lies under one.
     *
     * @param path the path relative to the root of the layer, without a leading slash or "./"
     * @return whether the path is reserved
     */
    public static boolean isReserved(String path) {
        return path.equals(PADDING_FILE) || path.startsWith(PADDING_FILE + "/") || path.startsWith(DMFTAR_CACHE_PREFIX);
    }
}
