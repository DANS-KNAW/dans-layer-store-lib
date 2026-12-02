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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.io.IOUtils.toInputStream;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForInterfaceTypes.assertThat;

public class LayeredItemStoreDeleteFileTest extends AbstractLayerDatabaseTest {

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        createArchiveRoot();
    }

    @Test
    public void should_not_delete_a_file_in_a_closed_layer() throws Exception {
        // Given
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        var layeredStore = new LayeredItemStore(db, layerManager);
        layerManager.newTopLayer();
        var firstLayer = layerManager.getTopLayer();
        layeredStore.createDirectories("a/b/c/d");
        layeredStore.writeFile("a/b/c/d/test1.txt", toInputStream("Hello world!", UTF_8));
        layeredStore.writeFile("a/b/c/test2.txt", toInputStream("Hello again!", UTF_8));

        layerManager.newTopLayer();
        assertThat(firstLayer.getState()).isEqualTo(LayerState.ARCHIVED);

        // When / Then
        assertThatThrownBy(() -> firstLayer.deleteFiles(List.of("a/b/c/d/test1.txt", "a/b/c/test2.txt")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("must be in state OPEN");
    }

    @Test
    public void should_delete_files_from_the_top_layer() throws Exception {
        // Given
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        var layeredStore = new LayeredItemStore(db, layerManager);
        layerManager.newTopLayer();
        layeredStore.createDirectories("a/b/c/d");
        layeredStore.writeFile("a/b/c/d/test1.txt", toInputStream("Hello world!", UTF_8));
        layeredStore.writeFile("a/b/c/test2.txt", toInputStream("Hello world!", UTF_8));

        // Precondition: database content
        var list1 = daoTestExtension.inTransaction(() ->
            db.getAllRecords().toList().stream().map(ItemRecord::getPath)
        );
        assertThat(list1).containsExactlyInAnyOrder("", "a", "a/b", "a/b/c", "a/b/c/d", "a/b/c/d/test1.txt", "a/b/c/test2.txt");

        // When
        layeredStore.deleteFiles(List.of("a/b/c/d/test1.txt", "a/b/c/test2.txt"));

        // Then: files are removed from the stagingRoot
        Path layerDir = stagingRoot.resolve(Path.of(String.valueOf((layerManager.getTopLayer().getId()))));
        assertThat(layerDir.resolve("a/b/c/d/test1.txt")).doesNotExist();
        assertThat(layerDir.resolve("a/b/c/test2.txt")).doesNotExist();

        // And: files are removed from the database
        var list2 = daoTestExtension.inTransaction(() ->
            db.getAllRecords().toList().stream().map(ItemRecord::getPath)
        );
        assertThat(list2).containsExactlyInAnyOrder("", "a", "a/b", "a/b/c", "a/b/c/d");
    }

    private List<String> recordsInDb() {
        return daoTestExtension.inTransaction(() -> db.getAllRecords().map(r -> r.getLayerId() + ":" + r.getPath()).toList());
    }

    private void writeFile(LayeredItemStore store, String path) throws Exception {
        store.writeFile(path, toInputStream("content of " + path, UTF_8));
    }

    @Test
    public void should_delete_files_from_all_layers_if_they_are_open() throws Exception {
        // Also a regression test: with files in two or more layers, deleteFiles used to sort Map.Entry objects, which are not Comparable
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layer1 = store.newTopLayer();
        store.createDirectories("a");
        writeFile(store, "a/file1.txt");
        writeFile(store, "a/file2.txt");
        var layer2 = store.newTopLayer();
        writeFile(store, "a/file1.txt");
        var layer3 = store.newTopLayer();
        writeFile(store, "a/file1.txt");
        writeFile(store, "a/keep.txt");
        store.reopenLayer(layer1);
        store.reopenLayer(layer2);

        inTransaction(() -> store.deleteFiles(List.of("a/file1.txt", "a/file2.txt")));

        assertThat(recordsInDb()).containsExactlyInAnyOrder(
            layer1 + ":", layer1 + ":a",
            layer2 + ":", layer2 + ":a",
            layer3 + ":", layer3 + ":a", layer3 + ":a/keep.txt");
        for (var layerId : List.of(layer1, layer2, layer3)) {
            assertThat(stagingRoot.resolve(layerId + "/a/file1.txt")).doesNotExist();
            store.checkLayerItemRecords(layerId);
        }
    }

    @Test
    public void should_change_nothing_if_one_of_the_layers_is_not_open() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layer1 = store.newTopLayer();
        writeFile(store, "file.txt");
        var layer2 = store.newTopLayer();
        writeFile(store, "file.txt");
        var recordsBefore = recordsInDb();

        assertThatThrownBy(() -> store.deleteFiles(List.of("file.txt")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Cannot delete files, because the following layers are not OPEN: [" + layer1 + "]");

        assertThat(recordsInDb()).containsExactlyInAnyOrderElementsOf(recordsBefore);
        assertThat(stagingRoot.resolve(layer2 + "/file.txt")).exists();
    }

    @Test
    public void should_ignore_paths_that_do_not_exist() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layerId = store.newTopLayer();
        writeFile(store, "file.txt");

        inTransaction(() -> store.deleteFiles(List.of("file.txt", "does-not-exist.txt", "file.txt")));

        assertThat(recordsInDb()).containsExactly(layerId + ":");
        store.checkLayerItemRecords(layerId);
    }

    @Test
    public void should_complete_the_deletion_when_repeated_after_an_interruption() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layer1 = store.newTopLayer();
        writeFile(store, "file.txt");
        var layer2 = store.newTopLayer();
        writeFile(store, "file.txt");
        store.reopenLayer(layer1);
        // Simulate an interruption after the file was deleted from the staging directory of layer 1, but before its record was deleted
        Files.delete(stagingRoot.resolve(layer1 + "/file.txt"));

        inTransaction(() -> store.deleteFiles(List.of("file.txt")));

        assertThat(store.existsPath("file.txt")).isFalse();
        store.checkLayerItemRecords(layer1);
        store.checkLayerItemRecords(layer2);
    }
}
