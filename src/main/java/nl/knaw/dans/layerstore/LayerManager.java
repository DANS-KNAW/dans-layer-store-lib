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
import java.util.Optional;

/**
 * Manages {@link Layer}s. Implementations of this interface should create new layers only through the `newTopLayer` method.
 */
interface LayerManager {
    /**
     * Closes the current top layer (if present) and creates a new top layer. The old top layer will be scheduled for archiving.
     */
    void newTopLayer() throws IOException;

    /**
     * Returns the current top layer.
     *
     * @return the current top layer
     */
    Layer getTopLayer();

    /**
     * Returns the id of the current top layer, or {@code null} if there is no top layer.
     *
     * @return the id of the current top layer, or {@code null} if there is no top layer
     */
    default Long getTopLayerId() {
        var topLayer = getTopLayer();
        return topLayer == null ? null : topLayer.getId();
    }

    /**
     * Returns the layer with the given id.
     *
     * @param id the id of the layer
     * @return the layer
     */
    Layer getLayer(long id);

    /**
     * Returns the state of the layer with the given id as far as it can be determined from its staging directory alone, without accessing the
     * archive.
     *
     * @param id the id of the layer
     * @return OPEN or CLOSED if the layer is staged in that state; empty if the layer is not staged (or is being unarchived), or does not exist
     */
    Optional<LayerState> getStagedLayerState(long id);

    /**
     * Request for the archiving of the given layer. The operation may be performed asynchronously, so the caller should check the layer's state to
     * determine when the archiving is complete.
     *
     * @param layerId   the id of the layer to archive
     * @param overwrite whether to overwrite an existing archive file
     * @throws IllegalArgumentException if no layer with the given id exists
     * @throws IllegalStateException    if the layer is the top layer, is already archived or is not in the CLOSED state
     */
    void archive(long layerId, boolean overwrite);

    /**
     * Archives the given layer in the calling thread, bypassing any configured {@link LayerArchiver}, but still checking that the archive does not
     * exist yet if overwrite is false.
     *
     * @param layerId   the id of the layer to archive
     * @param overwrite whether to overwrite an existing archive file
     * @throws IllegalArgumentException if no layer with the given id exists
     * @throws IllegalStateException    if the layer is the top layer, is already archived (and overwrite is false) or is not in the CLOSED state
     */
    void archiveDirectly(long layerId, boolean overwrite);

    /**
     * Lists all layer IDs that are currently managed.
     *
     * @return a list of layer IDs
     * @throws IOException if an I/O error occurs
     */
    List<Long> listLayerIds() throws IOException;

    /**
     * Deletes the archive and the staging directory of a staged layer whose staging directory contains no items (only
     * {@link ReservedEntries reserved entries}, if any), in that order, after closing the layer if it is OPEN. Afterwards the layer no longer exists
     * on storage; layer objects obtained before no longer report it as archived. The records of the layer in the database are not touched (see
     * {@link LayeredItemStore#deleteLayer(long)}).
     *
     * @param id the id of the layer
     * @throws IllegalArgumentException if no layer with the given id exists
     * @throws IllegalStateException    if the layer is the top layer, is not OPEN or CLOSED, or its staging directory is not empty
     * @throws IOException              if the archive or the staging directory cannot be deleted
     */
    void deleteLayer(long id) throws IOException;
}
