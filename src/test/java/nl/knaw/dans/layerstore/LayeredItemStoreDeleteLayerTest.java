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
import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.io.IOUtils.toInputStream;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class LayeredItemStoreDeleteLayerTest extends AbstractLayerDatabaseTest {
    private LayerManagerImpl layerManager;
    private LayeredItemStore store;
    private long layerId;

    /*
     * A layer with one file, archived because a new top layer was created after it.
     */
    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        layerManager = new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot));
        store = new LayeredItemStore(db, layerManager);
        inTransaction(() -> {
            layerId = store.newTopLayer();
            store.writeFile("a.txt", toInputStream("in the layer to delete", UTF_8));
            store.newTopLayer();
            store.writeFile("b.txt", toInputStream("in the top layer", UTF_8));
        });
        assertThat(store.getLayerState(layerId)).isEqualTo(LayerState.ARCHIVED);
    }

    @Test
    public void should_delete_an_empty_reopened_layer_from_archive_staging_and_database() throws Exception {
        reopenAndEmpty();

        inTransaction(() -> store.deleteLayer(layerId));

        assertThat(archiveRoot.resolve(layerId + ".zip")).doesNotExist();
        assertThat(stagingRoot.resolve(Long.toString(layerId))).doesNotExist();
        assertThat(db.getRecordsByLayerId(layerId)).isEmpty();
        assertThat(store.listLayerIds()).doesNotContain(layerId);
        assertThatThrownBy(() -> layerManager.getLayer(layerId)).isInstanceOf(IllegalArgumentException.class);
        store.checkSameLayersOnStorageAndDb();
        assertThat(store.readFile("b.txt")).hasContent("in the top layer");
    }

    @Test
    public void should_delete_an_empty_closed_layer() throws Exception {
        reopenAndEmpty();
        store.closeLayer(layerId);

        inTransaction(() -> store.deleteLayer(layerId));

        assertThat(store.listLayerIds()).doesNotContain(layerId);
        store.checkSameLayersOnStorageAndDb();
    }

    @Test
    public void should_refuse_the_top_layer() throws Exception {
        var topLayerId = store.getTopLayerId();
        inTransaction(() -> store.deleteFiles(List.of("b.txt")));

        assertThatThrownBy(() -> store.deleteLayer(topLayerId)).isInstanceOf(IllegalStateException.class).hasMessageContaining("top layer");
        assertThat(db.getRecordsByLayerId(topLayerId)).isNotEmpty();
    }

    @Test
    public void should_refuse_a_layer_with_items_without_changing_anything() throws Exception {
        store.reopenLayer(layerId);

        assertThatThrownBy(() -> store.deleteLayer(layerId)).isInstanceOf(IllegalStateException.class).hasMessageContaining("not empty");
        assertThat(archiveRoot.resolve(layerId + ".zip")).exists();
        assertThat(store.getLayerState(layerId)).isEqualTo(LayerState.OPEN);
        assertThat(db.getRecordsByLayerId(layerId)).hasSize(2);
    }

    @Test
    public void should_refuse_an_archived_layer_without_changing_anything() throws Exception {
        // Empty in the database, but archived: whether the archive is empty is not checked
        inTransaction(() -> db.deleteRecordsById(
            db.getRecordsByLayerId(layerId).stream().filter(r -> !r.getPath().isEmpty()).mapToLong(ItemRecord::getGeneratedId).toArray()));

        assertThatThrownBy(() -> store.deleteLayer(layerId)).isInstanceOf(IllegalStateException.class).hasMessageContaining("reopen");
        assertThat(archiveRoot.resolve(layerId + ".zip")).exists();
        assertThat(db.getRecordsByLayerId(layerId)).hasSize(1);
    }

    @Test
    public void should_refuse_a_layer_whose_staging_directory_is_not_empty() throws Exception {
        reopenAndEmpty();
        Files.writeString(stagingRoot.resolve(Long.toString(layerId)).resolve("stray.txt"), "not in the database");

        assertThatThrownBy(() -> store.deleteLayer(layerId)).isInstanceOf(IllegalStateException.class).hasMessageContaining("stray.txt");
        assertThat(archiveRoot.resolve(layerId + ".zip")).exists();
    }

    @Test
    public void should_ignore_reserved_entries_in_the_staging_directory() throws Exception {
        reopenAndEmpty();
        Files.writeString(stagingRoot.resolve(Long.toString(layerId)).resolve(ReservedEntries.PADDING_FILE), "padding");

        inTransaction(() -> store.deleteLayer(layerId));

        assertThat(store.listLayerIds()).doesNotContain(layerId);
    }

    @Test
    public void should_refuse_an_unknown_layer() {
        assertThatThrownBy(() -> store.deleteLayer(1234567890123L)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void should_complete_a_deletion_that_was_interrupted_after_the_archive_was_deleted() throws Exception {
        reopenAndEmpty();
        Files.delete(archiveRoot.resolve(layerId + ".zip"));

        inTransaction(() -> store.deleteLayer(layerId));

        assertThat(store.listLayerIds()).doesNotContain(layerId);
        assertThat(db.getRecordsByLayerId(layerId)).isEmpty();
    }

    @Test
    public void should_complete_a_deletion_that_was_interrupted_before_the_records_were_deleted() throws Exception {
        reopenAndEmpty();
        layerManager.deleteLayer(layerId);
        assertThatThrownBy(() -> store.checkSameLayersOnStorageAndDb()).isInstanceOf(LayerIdsMismatchException.class);

        inTransaction(() -> store.deleteLayer(layerId));

        assertThat(db.getRecordsByLayerId(layerId)).isEmpty();
        store.checkSameLayersOnStorageAndDb();
    }

    @Test
    public void remove_records_of_deleted_layers_should_complete_an_interrupted_deletion_at_startup() throws Exception {
        reopenAndEmpty();
        layerManager.deleteLayer(layerId);
        // As after a restart
        var restartedStore = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new ZipArchiveProvider(archiveRoot)));

        var removed = new ArrayList<Long>();
        inTransaction(() -> removed.addAll(restartedStore.removeRecordsOfDeletedLayers()));

        assertThat(removed).containsExactly(layerId);
        assertThat(db.getRecordsByLayerId(layerId)).isEmpty();
        restartedStore.checkSameLayersOnStorageAndDb();
    }

    @Test
    public void remove_records_of_deleted_layers_should_leave_a_missing_layer_with_items_to_the_check() throws Exception {
        // A layer with items whose archive is missing, e.g. because the archive root is wrong
        Files.delete(archiveRoot.resolve(layerId + ".zip"));

        var removed = new ArrayList<Long>();
        inTransaction(() -> removed.addAll(store.removeRecordsOfDeletedLayers()));

        assertThat(removed).isEmpty();
        assertThat(db.getRecordsByLayerId(layerId)).hasSize(2);
        assertThatThrownBy(() -> store.checkSameLayersOnStorageAndDb()).isInstanceOf(LayerIdsMismatchException.class);
    }

    @Test
    public void layer_object_obtained_before_the_deletion_should_no_longer_report_the_layer_as_archived() throws Exception {
        var layerBefore = layerManager.getLayer(layerId);
        assertThat(layerBefore.getState()).isEqualTo(LayerState.ARCHIVED); // remembers that the archive exists
        reopenAndEmpty();

        inTransaction(() -> store.deleteLayer(layerId));

        assertThatThrownBy(layerBefore::getState).isInstanceOf(IllegalStateException.class).hasMessageContaining("not staged and not archived");
    }

    private void reopenAndEmpty() throws Exception {
        inTransaction(() -> {
            store.reopenLayer(layerId);
            store.deleteFiles(List.of("a.txt"));
        });
        assertThat(db.getRecordsByLayerId(layerId)).extracting(ItemRecord::getPath).containsExactly("");
        assertThat(stagingRoot.resolve(Long.toString(layerId))).isEmptyDirectory();
    }
}
