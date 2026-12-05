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

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class LayeredItemStoreArchiveLayerDirectlyTest extends AbstractLayerDatabaseTest {

    @Test
    public void should_archive_layer_without_involving_the_layer_archiver() throws Exception {
        createArchiveRoot();
        var archiverCalls = new AtomicInteger();
        LayerArchiver countingArchiver = (layerId, overwrite) -> {
            archiverCalls.incrementAndGet();
        };
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), countingArchiver, true);
        var layeredItemStore = new LayeredItemStore(db, layerManager);
        var layerId = layeredItemStore.newTopLayer();
        layeredItemStore.newTopLayer();
        // The old top layer is CLOSED; its archiving was handed to the counting archiver, which does nothing
        assertThat(archiverCalls).hasValue(1);
        assertThat(layeredItemStore.getLayerState(layerId)).isEqualTo(LayerState.CLOSED);
        assertThat(layeredItemStore.isLayerArchived(layerId)).isFalse();

        layeredItemStore.archiveLayerDirectly(layerId, false);

        assertThat(archiverCalls).hasValue(1);
        assertThat(layeredItemStore.isLayerArchived(layerId)).isTrue();
        assertThat(layeredItemStore.getLayerState(layerId)).isEqualTo(LayerState.ARCHIVED);
    }

    @Test
    public void should_reject_state_lookup_for_missing_layer() throws Exception {
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), null, true);
        var layeredItemStore = new LayeredItemStore(db, layerManager);

        assertThatThrownBy(() -> layeredItemStore.getLayerState(123L)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void should_not_overwrite_existing_archive_when_overwrite_is_false() throws Exception {
        createArchiveRoot();
        // An archiver that does nothing, so that the old top layer stays CLOSED
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), (id, overwrite) -> {
        }, true);
        var layeredItemStore = new LayeredItemStore(db, layerManager);
        var layerId = layeredItemStore.newTopLayer();
        layeredItemStore.newTopLayer();
        var existingArchive = archiveRoot.resolve(layerId + ".zip");
        writeArchiveFile(layerId + ".zip", "existing");

        assertThatThrownBy(() -> layeredItemStore.archiveLayerDirectly(layerId, false))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("already archived");
        assertThat(existingArchive).hasContent("existing");
    }

    @Test
    public void should_refuse_to_close_the_top_layer() throws Exception {
        createArchiveRoot();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), null, true);
        var layeredItemStore = new LayeredItemStore(db, layerManager);
        var layerId = layeredItemStore.newTopLayer();

        assertThatThrownBy(() -> layeredItemStore.closeLayer(layerId))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Layer " + layerId + " is the top layer, which cannot be closed; create a new top layer instead");
        assertThat(layeredItemStore.getLayerState(layerId)).isEqualTo(LayerState.OPEN);
    }

    @Test
    public void should_refuse_to_archive_the_top_layer() throws Exception {
        createArchiveRoot();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), null, true);
        var layeredItemStore = new LayeredItemStore(db, layerManager);
        var layerId = layeredItemStore.newTopLayer();

        assertThatThrownBy(() -> layeredItemStore.archiveLayer(layerId, false))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("is the top layer, which cannot be archived");
        assertThatThrownBy(() -> layeredItemStore.archiveLayerDirectly(layerId, true))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("is the top layer, which cannot be archived");
        assertThat(layeredItemStore.getLayerState(layerId)).isEqualTo(LayerState.OPEN);
    }

    @Test
    public void should_close_a_reopened_layer_that_is_not_the_top_layer() throws Exception {
        createArchiveRoot();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), null, true);
        var layeredItemStore = new LayeredItemStore(db, layerManager);
        var layerId = layeredItemStore.newTopLayer();
        layeredItemStore.newTopLayer();
        layeredItemStore.reopenLayer(layerId);
        assertThat(layeredItemStore.getLayerState(layerId)).isEqualTo(LayerState.OPEN);

        layeredItemStore.closeLayer(layerId);

        assertThat(layeredItemStore.getLayerState(layerId)).isEqualTo(LayerState.CLOSED);
    }
}
