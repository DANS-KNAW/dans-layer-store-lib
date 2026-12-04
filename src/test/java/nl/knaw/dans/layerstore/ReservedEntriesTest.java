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

import org.apache.commons.collections4.IteratorUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.io.IOUtils.toInputStream;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ReservedEntriesTest extends AbstractLayerDatabaseTest {
    private LayerManagerImpl layerManager;
    private LayeredItemStore store;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        store = new LayeredItemStore(db, layerManager);
        store.newTopLayer();
        store.writeFile("file.txt", toInputStream("Hello world!", UTF_8));
    }

    @Test
    public void is_reserved_should_match_the_padding_file_and_dmftar_cache_directories_only() {
        assertThat(ReservedEntries.isReserved("__PADDING__")).isTrue();
        assertThat(ReservedEntries.isReserved("dmftar-cache.1234")).isTrue();
        assertThat(ReservedEntries.isReserved("dmftar-cache.1234/1.dmftar/0000")).isTrue();
        assertThat(ReservedEntries.isReserved("")).isFalse();
        assertThat(ReservedEntries.isReserved("__PADDING__.txt")).isFalse();
        assertThat(ReservedEntries.isReserved("dir/__PADDING__")).isFalse();
        assertThat(ReservedEntries.isReserved("file.txt")).isFalse();
    }

    @Test
    public void item_store_should_refuse_to_write_a_reserved_entry_without_changing_anything() throws Exception {
        store.createDirectories("dir");
        Files.createDirectories(testDir.resolve("source"));
        var recordsBefore = db.getAllRecords().toList();

        assertThatThrownBy(() -> store.writeFile("__PADDING__", toInputStream("x", UTF_8)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
        assertThatThrownBy(() -> store.writeFile("./__PADDING__", toInputStream("x", UTF_8)))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.createDirectories("dmftar-cache.1/sub"))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.moveDirectoryInternal("dir", "__PADDING__"))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.moveDirectoryInto(testDir.resolve("source"), "__PADDING__"))
            .isInstanceOf(IllegalArgumentException.class);

        assertThat(db.getAllRecords().toList()).containsExactlyInAnyOrderElementsOf(recordsBefore);
        assertThat(topLayerStagingDir().resolve("__PADDING__")).doesNotExist();
        assertThat(topLayerStagingDir().resolve("dmftar-cache.1")).doesNotExist();
    }

    @Test
    public void item_store_should_still_allow_the_name_below_the_root() throws Exception {
        store.createDirectories("dir");

        store.writeFile("dir/__PADDING__", toInputStream("x", UTF_8));

        assertThat(topLayerStagingDir().resolve("dir/__PADDING__")).exists();
    }

    @Test
    public void open_layer_should_leave_a_padding_file_out_of_its_items_size_and_consistency_check() throws Exception {
        var layerId = store.getTopLayerId();
        Files.writeString(topLayerStagingDir().resolve("__PADDING__"), "padding");

        var items = IteratorUtils.toList(layerManager.getLayer(layerId).listAllItems());

        assertThat(items).extracting(Item::getPath).containsExactlyInAnyOrder("", "file.txt");
        assertThat(store.getLayerSizeInBytes(layerId)).isEqualTo("Hello world!".length());
        store.checkLayerItemRecords(layerId);
    }

    @Test
    public void archived_layer_should_leave_a_padding_file_in_its_archive_out_of_its_items_and_consistency_check() throws Exception {
        var layerId = store.getTopLayerId();
        Files.writeString(topLayerStagingDir().resolve("__PADDING__"), "padding");
        store.newTopLayer();
        assertThat(store.getLayerState(layerId)).isEqualTo(LayerState.ARCHIVED);
        var archiveItems = IteratorUtils.toList(new ZipArchive(archiveRoot.resolve(layerId + ".zip")).listAllItems());
        assertThat(archiveItems).extracting(Item::getPath).contains("__PADDING__");

        var items = IteratorUtils.toList(layerManager.getLayer(layerId).listAllItems());

        assertThat(items).extracting(Item::getPath).containsExactlyInAnyOrder("", "file.txt");
        store.checkLayerItemRecords(layerId);
    }

    private Path topLayerStagingDir() {
        return stagingRoot.resolve(Long.toString(store.getTopLayerId()));
    }
}
