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

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.io.IOUtils.toInputStream;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class LayeredItemStoreDeleteDirectoryTest extends AbstractLayerDatabaseTest {

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        createArchiveRoot();
    }

    private List<String> recordsInDb() {
        return daoTestExtension.inTransaction(() -> db.getAllRecords().map(r -> r.getLayerId() + ":" + r.getPath()).toList());
    }

    private void writeFile(LayeredItemStore store, String path) throws Exception {
        store.writeFile(path, toInputStream("content of " + path, UTF_8));
    }

    @Test
    public void should_delete_empty_directory() throws Exception {
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        var layeredStore = new LayeredItemStore(db, layerManager);
        layeredStore.newTopLayer();
        layeredStore.createDirectories("a/b/c/d");

        // precondition: show database content
        var list1 = daoTestExtension.inTransaction(() ->
            db.getAllRecords().toList().stream().map(ItemRecord::getPath)
        );
        assertThat(list1).containsExactlyInAnyOrder("", "a", "a/b", "a/b/c", "a/b/c/d");

        // method under test
        layeredStore.deleteDirectory("a/b/c");

        // directory is removed from the stagingRoot
        var layerDir = stagingRoot.resolve(Path.of(String.valueOf((layerManager.getTopLayer().getId()))));
        assertThat(layerDir.resolve("a/b")).isEmptyDirectory();

        // directory is removed from the database
        var list2 = daoTestExtension.inTransaction(() ->
            db.getAllRecords().toList().stream().map(ItemRecord::getPath)
        );
        assertThat(list2).containsExactlyInAnyOrder("", "a", "a/b");
    }

    @Test
    public void should_delete_directory_with_regular_file() throws Exception {
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        var layeredStore = new LayeredItemStore(db, layerManager);
        layeredStore.newTopLayer();
        layeredStore.createDirectories("a/b/c/d");
        layeredStore.writeFile("a/b/c/test.txt", toInputStream("Hello world!", UTF_8));

        // precondition: show database content
        var list1 = daoTestExtension.inTransaction(() ->
            db.getAllRecords().toList().stream().map(ItemRecord::getPath)
        );
        assertThat(list1).containsExactlyInAnyOrder("", "a", "a/b", "a/b/c", "a/b/c/d", "a/b/c/test.txt");

        // method under test
        layeredStore.deleteDirectory("a/b");

        // files are removed from the stagingRoot
        var layerDir = stagingRoot.resolve(Path.of(String.valueOf((layerManager.getTopLayer().getId()))));
        assertThat(layerDir.resolve("a")).isEmptyDirectory();

        // files are removed from the database
        var list2 = daoTestExtension.inTransaction(() ->
            db.getAllRecords().toList().stream().map(ItemRecord::getPath)
        );
        assertThat(list2).containsExactlyInAnyOrder("", "a");
    }

    @Test
    public void should_not_delete_a_directory_with_content_in_a_layer_that_is_not_open() throws Exception {
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        var layeredStore = new LayeredItemStore(db, layerManager);
        var oldLayerId = layeredStore.newTopLayer();
        layeredStore.createDirectories("a/b/c/d");
        layeredStore.newTopLayer();
        var recordsBefore = recordsInDb();

        assertThatThrownBy(() -> layeredStore.deleteDirectory("a/b/c"))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Cannot delete directory a/b/c, because the following layers are not OPEN: [" + oldLayerId + "]");
        assertThat(recordsInDb()).containsExactlyInAnyOrderElementsOf(recordsBefore);
    }

    @Test
    public void should_not_delete_a_directory_that_is_only_in_a_layer_that_is_not_open() throws Exception {
        // The directory itself, not just its contents, is in the old layer. Before 7.0.0 this deleted the record of the archived directory.
        var layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        var layeredStore = new LayeredItemStore(db, layerManager);
        var oldLayerId = layeredStore.newTopLayer();
        layeredStore.createDirectories("a/b");
        layeredStore.newTopLayer();

        assertThatThrownBy(() -> layeredStore.deleteDirectory("a/b"))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("not OPEN: [" + oldLayerId + "]");
        assertThat(recordsInDb()).contains(oldLayerId + ":a/b");
    }

    @Test
    public void should_delete_directory_from_all_layers_if_they_are_open() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layer1 = store.newTopLayer();
        store.createDirectories("a/obj");
        writeFile(store, "a/obj/v1.txt");
        writeFile(store, "a/keep1.txt");
        var layer2 = store.newTopLayer();
        store.createDirectories("a/obj/sub");
        writeFile(store, "a/obj/sub/v2.txt");
        writeFile(store, "a/obj/v1.txt");
        var layer3 = store.newTopLayer();
        writeFile(store, "a/obj/v3.txt");
        writeFile(store, "a/keep3.txt");
        store.reopenLayer(layer1);
        store.reopenLayer(layer2);

        inTransaction(() -> store.deleteDirectory("a/obj"));

        assertThat(recordsInDb()).containsExactlyInAnyOrder(
            layer1 + ":", layer1 + ":a", layer1 + ":a/keep1.txt",
            layer2 + ":", layer2 + ":a",
            layer3 + ":", layer3 + ":a", layer3 + ":a/keep3.txt");
        for (var layerId : List.of(layer1, layer2, layer3)) {
            assertThat(stagingRoot.resolve(layerId + "/a/obj")).doesNotExist();
            store.checkLayerItemRecords(layerId);
        }
        assertThat(store.existsPath("a/obj")).isFalse();
    }

    @Test
    public void should_change_nothing_if_one_of_the_layers_is_not_open() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layer1 = store.newTopLayer();
        store.createDirectories("a/obj");
        writeFile(store, "a/obj/v1.txt");
        var layer2 = store.newTopLayer();
        writeFile(store, "a/obj/v2.txt");
        var layer3 = store.newTopLayer();
        writeFile(store, "a/obj/v3.txt");
        store.reopenLayer(layer1);
        var recordsBefore = recordsInDb();

        assertThatThrownBy(() -> store.deleteDirectory("a/obj"))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("not OPEN: [" + layer2 + "]");

        assertThat(recordsInDb()).containsExactlyInAnyOrderElementsOf(recordsBefore);
        assertThat(stagingRoot.resolve(layer1 + "/a/obj/v1.txt")).exists();
        assertThat(stagingRoot.resolve(layer3 + "/a/obj/v3.txt")).exists();
        assertThat(store.getLayerState(layer2)).isEqualTo(LayerState.ARCHIVED);
    }

    @Test
    public void should_complete_the_deletion_when_repeated_after_an_interruption() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layer1 = store.newTopLayer();
        store.createDirectories("a/obj");
        writeFile(store, "a/obj/v1.txt");
        var layer2 = store.newTopLayer();
        writeFile(store, "a/obj/v2.txt");
        store.reopenLayer(layer1);
        // Simulate an interruption after the directory was deleted from the staging directory of layer 1, but before its records were deleted
        FileUtils.deleteDirectory(stagingRoot.resolve(layer1 + "/a/obj").toFile());

        inTransaction(() -> store.deleteDirectory("a/obj"));

        assertThat(store.existsPath("a/obj")).isFalse();
        store.checkLayerItemRecords(layer1);
        store.checkLayerItemRecords(layer2);
    }

    @Test
    public void should_not_delete_siblings_whose_names_match_as_a_pattern() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        var layerId = store.newTopLayer();
        for (var dir : List.of("a/b_c", "a/bxc", "a/b_cd", "a/b%", "a/b%x")) {
            store.createDirectories(dir);
            writeFile(store, dir + "/file.txt");
        }

        inTransaction(() -> {
            store.deleteDirectory("a/b_c");
            store.deleteDirectory("a/b%");
        });

        assertThat(store.listDirectory("a")).extracting(Item::getPath).containsExactlyInAnyOrder("a/bxc", "a/b_cd", "a/b%x");
        store.checkLayerItemRecords(layerId);
    }

    @Test
    public void should_refuse_to_delete_the_root() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        store.newTopLayer();

        assertThatThrownBy(() -> store.deleteDirectory("")).isInstanceOf(IllegalArgumentException.class);
        assertThat(store.existsPath("")).isTrue();
    }

    @Test
    public void should_throw_NoSuchFileException_if_the_directory_does_not_exist() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        store.newTopLayer();

        assertThatThrownBy(() -> store.deleteDirectory("a")).isInstanceOf(NoSuchFileException.class);
    }

    @Test
    public void should_throw_NotDirectoryException_if_the_path_is_a_file() throws Exception {
        var store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));
        store.newTopLayer();
        writeFile(store, "file.txt");

        assertThatThrownBy(() -> store.deleteDirectory("file.txt")).isInstanceOf(NotDirectoryException.class);
        assertThat(store.existsPath("file.txt")).isTrue();
    }
}
