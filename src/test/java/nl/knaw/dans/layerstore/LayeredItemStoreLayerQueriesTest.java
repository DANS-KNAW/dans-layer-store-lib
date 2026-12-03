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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.io.IOUtils.toInputStream;
import static org.assertj.core.api.Assertions.assertThat;

public class LayeredItemStoreLayerQueriesTest extends AbstractLayerDatabaseTest {

    private LayeredItemStore createStore(LayerArchiver layerArchiver) throws Exception {
        createArchiveRoot();
        return new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot), layerArchiver, true));
    }

    @Test
    public void findLayersWithRecordsUnder_should_return_the_layers_that_contain_the_directory() throws Exception {
        var store = createStore(null);
        var firstLayerId = store.newTopLayer();
        store.createDirectories("obj");
        store.writeFile("obj/file1", toInputStream("first", UTF_8));
        var secondLayerId = store.newTopLayer();
        store.createDirectories("other");
        store.writeFile("other/file2", toInputStream("second", UTF_8));
        var thirdLayerId = store.newTopLayer();
        store.writeFile("obj/file3", toInputStream("third", UTF_8));

        var layerIds = store.findLayersWithRecordsUnder("obj");

        assertThat(layerIds).containsExactly(firstLayerId, thirdLayerId).doesNotContain(secondLayerId);
    }

    @Test
    public void getStagedLayerState_should_agree_with_getLayerState_for_staged_layers() throws Exception {
        // An archiver that does nothing leaves the old top layer CLOSED
        var store = createStore((layerId, overwrite) -> {
        });
        var closedLayerId = store.newTopLayer();
        var topLayerId = store.newTopLayer();

        assertThat(store.getLayerState(closedLayerId)).isEqualTo(LayerState.CLOSED);
        assertThat(store.getStagedLayerState(closedLayerId)).contains(LayerState.CLOSED);
        assertThat(store.getLayerState(topLayerId)).isEqualTo(LayerState.OPEN);
        assertThat(store.getStagedLayerState(topLayerId)).contains(LayerState.OPEN);
    }

    @Test
    public void getStagedLayerState_should_be_empty_for_an_archived_layer() throws Exception {
        var store = createStore(null);
        var archivedLayerId = store.newTopLayer();
        store.newTopLayer();

        assertThat(store.getLayerState(archivedLayerId)).isEqualTo(LayerState.ARCHIVED);
        assertThat(store.getStagedLayerState(archivedLayerId)).isEmpty();
    }
}
