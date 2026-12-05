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

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LayerManagerArchiveTest extends AbstractTestWithTestDir {
    private static final long CLOSED_LAYER_ID = 1234567890123L;
    private static final long TOP_LAYER_ID = 1234567890124L;

    /*
     * A CLOSED layer below the top layer, as left by newTopLayer or by closing a reopened layer. The top layer itself cannot be archived.
     */
    private void createClosedLayerAndTopLayer() throws IOException {
        Files.createDirectories(stagingRoot.resolve(CLOSED_LAYER_ID + ".closed"));
        Files.createDirectories(stagingRoot.resolve(Long.toString(TOP_LAYER_ID)));
    }

    @Test
    void should_throw_when_layer_id_does_not_exist() throws IOException {
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));

        assertThatThrownBy(() -> layerManager.archive(1234567890123L, false))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("No layer found with id 1234567890123");
    }

    @Test
    void should_archive_layer_by_id() throws Exception {
        createArchiveRoot();
        createClosedLayerAndTopLayer();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));

        layerManager.archive(CLOSED_LAYER_ID, false);

        assertThat(archiveRoot.resolve(CLOSED_LAYER_ID + ".zip")).exists();
    }

    @Test
    void should_reject_already_archived_layer_when_overwrite_is_false() throws Exception {
        createArchiveRoot();
        createClosedLayerAndTopLayer();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        layerManager.archive(CLOSED_LAYER_ID, false);

        assertThatThrownBy(() -> layerManager.archive(CLOSED_LAYER_ID, false))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("already archived");
    }

    @Test
    void should_delegate_archive_action_with_layer_id_to_custom_archiver() throws Exception {
        createArchiveRoot();
        createClosedLayerAndTopLayer();
        var delegated = new AtomicBoolean();
        var customArchiver = (LayerArchiver) (layerId, overwrite) -> {
            assertThat(layerId).isEqualTo(CLOSED_LAYER_ID);
            delegated.set(true);
        };
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), customArchiver, true);

        layerManager.archive(CLOSED_LAYER_ID, false);

        assertThat(delegated).isTrue();
    }

    @Test
    void should_pass_overwrite_flag_to_archiver() throws Exception {
        createArchiveRoot();
        createClosedLayerAndTopLayer();
        var received = new ArrayList<Boolean>();
        LayerArchiver archiver = (layerId, overwrite) -> received.add(overwrite);
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), archiver, true);

        layerManager.archive(CLOSED_LAYER_ID, true);
        layerManager.archive(CLOSED_LAYER_ID, false);

        assertThat(received).containsExactly(true, false);
    }

    @Test
    void should_refuse_to_archive_the_top_layer_even_if_it_is_closed() throws Exception {
        createArchiveRoot();
        var delegated = new AtomicBoolean();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), (layerId, overwrite) -> delegated.set(true), true);
        layerManager.newTopLayer();
        var topLayer = layerManager.getTopLayer();
        topLayer.close();

        assertThatThrownBy(() -> layerManager.archive(topLayer.getId(), false))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Layer " + topLayer.getId() + " is the top layer, which cannot be archived; create a new top layer instead");
        assertThatThrownBy(() -> layerManager.archive(topLayer.getId(), true))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("is the top layer");
        assertThat(delegated).isFalse();
    }

    @Test
    void should_refuse_to_archive_the_top_layer_directly() throws Exception {
        createArchiveRoot();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        layerManager.newTopLayer();
        var topLayer = layerManager.getTopLayer();
        topLayer.close();

        assertThatThrownBy(() -> layerManager.archiveDirectly(topLayer.getId(), true))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("is the top layer");
        assertThat(archiveRoot.resolve(topLayer.getId() + ".zip")).doesNotExist();
    }

    @Test
    void should_archive_the_old_top_layer_when_a_new_top_layer_is_created() throws Exception {
        createArchiveRoot();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        layerManager.newTopLayer();
        var oldTopLayerId = layerManager.getTopLayerId();

        layerManager.newTopLayer();

        assertThat(layerManager.getTopLayerId()).isNotEqualTo(oldTopLayerId);
        assertThat(archiveRoot.resolve(oldTopLayerId + ".zip")).exists();
        assertThat(layerManager.getLayer(oldTopLayerId).getState()).isEqualTo(LayerState.ARCHIVED);
        assertThat(layerManager.getTopLayer().getState()).isEqualTo(LayerState.OPEN);
    }
}
