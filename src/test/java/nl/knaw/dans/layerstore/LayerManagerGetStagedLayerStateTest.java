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

import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class LayerManagerGetStagedLayerStateTest extends AbstractTestWithTestDir {

    private static final long ARCHIVED_LAYER_ID = 1000000000000L;
    private static final long CLOSED_LAYER_ID = 1000000000001L;
    private static final long UNARCHIVING_LAYER_ID = 1000000000002L;
    private static final long TOP_LAYER_ID = 1000000000003L;
    private static final long UNKNOWN_LAYER_ID = 1000000000004L;

    @Test
    public void should_determine_the_staged_state_without_accessing_the_archive() throws Exception {
        // Given
        Files.createDirectories(stagingRoot.resolve(CLOSED_LAYER_ID + ".closed"));
        Files.createDirectories(stagingRoot.resolve(UNARCHIVING_LAYER_ID + ".partial"));
        Files.createDirectories(stagingRoot.resolve(Long.toString(TOP_LAYER_ID)));
        var archiveProvider = mock(ArchiveProvider.class);
        // Used for the top layer when the layer manager is created
        when(archiveProvider.createArchive(anyLong())).thenReturn(mock(Archive.class));
        var layerManager = new LayerManagerImpl(stagingRoot, archiveProvider, null, false);
        clearInvocations(archiveProvider);

        // When / Then
        assertThat(layerManager.getStagedLayerState(TOP_LAYER_ID)).contains(LayerState.OPEN);
        assertThat(layerManager.getStagedLayerState(CLOSED_LAYER_ID)).contains(LayerState.CLOSED);
        assertThat(layerManager.getStagedLayerState(UNARCHIVING_LAYER_ID)).isEmpty();
        assertThat(layerManager.getStagedLayerState(ARCHIVED_LAYER_ID)).isEmpty();
        assertThat(layerManager.getStagedLayerState(UNKNOWN_LAYER_ID)).isEmpty();
        verifyNoInteractions(archiveProvider);
    }

    @Test
    public void should_report_open_top_layer_and_nothing_for_an_archived_layer() throws Exception {
        // Given
        createArchiveRoot();
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        layerManager.newTopLayer();
        var oldLayerId = layerManager.getTopLayerId();
        layerManager.newTopLayer(); // closes and archives the old top layer
        var topLayerId = layerManager.getTopLayerId();

        // When / Then
        assertThat(layerManager.getLayer(oldLayerId).getState()).isEqualTo(LayerState.ARCHIVED);
        assertThat(layerManager.getStagedLayerState(oldLayerId)).isEmpty();
        assertThat(layerManager.getStagedLayerState(topLayerId)).contains(LayerState.OPEN);
    }
}
