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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.io.IOUtils.toInputStream;
import static org.assertj.core.api.Assertions.assertThat;

public class LayeredItemStoreDeleteEmptyDirsUpTest extends AbstractLayerDatabaseTest {

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        createArchiveRoot();
    }

    private LayeredItemStore createStore(ArchiveProvider archiveProvider) throws Exception {
        return new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, archiveProvider));
    }

    private List<String> recordsInDb() {
        return daoTestExtension.inTransaction(() -> db.getAllRecords().map(r -> r.getLayerId() + ":" + r.getPath()).toList());
    }

    private void writeFile(LayeredItemStore store, String path) throws Exception {
        store.writeFile(path, toInputStream("content of " + path, UTF_8));
    }

    @Test
    public void should_delete_empty_directory_and_its_empty_ancestors_but_not_the_root() throws Exception {
        var store = createStore(new ZipArchiveProvider(archiveRoot));
        var layerId = store.newTopLayer();
        store.createDirectories("a/b/c");

        inTransaction(() -> store.deleteEmptyDirsUp("a/b/c"));

        assertThat(recordsInDb()).containsExactly(layerId + ":");
        assertThat(stagingRoot.resolve(layerId + "/a")).doesNotExist();
        store.checkLayerItemRecords(layerId);
    }

    @Test
    public void should_stop_at_the_first_directory_that_is_not_empty() throws Exception {
        var store = createStore(new ZipArchiveProvider(archiveRoot));
        var layerId = store.newTopLayer();
        store.createDirectories("a/b/c");
        writeFile(store, "a/file.txt");

        inTransaction(() -> store.deleteEmptyDirsUp("a/b/c"));

        assertThat(recordsInDb()).containsExactlyInAnyOrder(layerId + ":", layerId + ":a", layerId + ":a/file.txt");
        store.checkLayerItemRecords(layerId);
    }

    @Test
    public void should_not_delete_a_directory_that_is_not_empty() throws Exception {
        var store = createStore(new ZipArchiveProvider(archiveRoot));
        var layerId = store.newTopLayer();
        store.createDirectories("a/b");
        writeFile(store, "a/b/file.txt");
        var recordsBefore = recordsInDb();

        inTransaction(() -> store.deleteEmptyDirsUp("a/b"));

        assertThat(recordsInDb()).containsExactlyInAnyOrderElementsOf(recordsBefore);
        assertThat(stagingRoot.resolve(layerId + "/a/b/file.txt")).exists();
    }

    @Test
    public void should_decide_per_layer_whether_a_directory_is_empty() throws Exception {
        // Purging obj1, which is in both layers, leaves a/b empty in layer 1, but not in layer 2, which also holds obj2
        var store = createStore(new ZipArchiveProvider(archiveRoot));
        var layer1 = store.newTopLayer();
        store.createDirectories("a/b/obj1");
        writeFile(store, "a/b/obj1/v1.txt");
        var layer2 = store.newTopLayer();
        store.createDirectories("a/b/obj2");
        writeFile(store, "a/b/obj2/v1.txt");
        writeFile(store, "a/b/obj1/v2.txt");
        store.reopenLayer(layer1);

        inTransaction(() -> {
            store.deleteDirectory("a/b/obj1");
            store.deleteEmptyDirsUp("a/b");
        });

        assertThat(recordsInDb()).containsExactlyInAnyOrder(
            layer1 + ":",
            layer2 + ":", layer2 + ":a", layer2 + ":a/b", layer2 + ":a/b/obj2", layer2 + ":a/b/obj2/v1.txt");
        assertThat(stagingRoot.resolve(layer1 + "/a")).doesNotExist();
        store.checkLayerItemRecords(layer1);
        store.checkLayerItemRecords(layer2);
    }

    @Test
    public void should_skip_layers_that_are_not_open() throws Exception {
        var store = createStore(new ZipArchiveProvider(archiveRoot));
        var layer1 = store.newTopLayer();
        store.createDirectories("a/b");
        var layer2 = store.newTopLayer();
        store.createDirectories("a/b");

        inTransaction(() -> store.deleteEmptyDirsUp("a/b"));

        assertThat(recordsInDb()).containsExactlyInAnyOrder(layer1 + ":", layer1 + ":a", layer1 + ":a/b", layer2 + ":");
        assertThat(store.getLayerState(layer1)).isEqualTo(LayerState.ARCHIVED);
        store.checkLayerItemRecords(layer2);
    }

    @Test
    public void should_not_check_the_archive_of_a_layer_in_which_the_directory_is_not_empty() throws Exception {
        var archiveProvider = new ControllableZipArchiveProvider(archiveRoot);
        var store = createStore(archiveProvider);
        var layer1 = store.newTopLayer();
        store.createDirectories("a/b");
        writeFile(store, "a/b/file.txt");
        var layer2 = store.newTopLayer();
        store.createDirectories("a/b");
        var existsChecksBefore = archiveProvider.existsChecks.get();

        inTransaction(() -> store.deleteEmptyDirsUp("a/b"));

        assertThat(archiveProvider.existsChecks.get()).isEqualTo(existsChecksBefore);
        assertThat(recordsInDb()).contains(layer1 + ":a/b/file.txt").doesNotContain(layer2 + ":a/b", layer2 + ":a");
    }

    @Test
    public void should_do_nothing_for_a_path_that_does_not_exist_is_a_file_or_is_the_root() throws Exception {
        var store = createStore(new ZipArchiveProvider(archiveRoot));
        store.newTopLayer();
        writeFile(store, "file.txt");
        var recordsBefore = recordsInDb();

        inTransaction(() -> {
            store.deleteEmptyDirsUp("does/not/exist");
            store.deleteEmptyDirsUp("file.txt");
            store.deleteEmptyDirsUp("");
        });

        assertThat(recordsInDb()).containsExactlyInAnyOrderElementsOf(recordsBefore);
    }
}
