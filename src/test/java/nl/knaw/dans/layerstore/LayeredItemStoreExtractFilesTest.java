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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.io.IOUtils.toInputStream;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests {@link LayeredItemStore#streamLatestItemLocations(long, String)} together with
 * {@link LayeredItemStore#extractFiles(long, Path, Path, Path, ExtractionListener)}: reconstructing (part of) the store as it was up to a given
 * layer.
 */
public class LayeredItemStoreExtractFilesTest extends AbstractLayerDatabaseTest {
    private LayeredItemStore store;
    private long layer1;
    private long layer2;
    private long layer3;
    private Path target;
    private Path workDir;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        createArchiveRoot();
        // No archiver: the old top layer is archived when a new top layer is created
        store = new LayeredItemStore(db, new LayerManagerImpl(stagingRoot, new TarArchiveProvider(archiveRoot), null, true));
        inTransaction(() -> {
            layer1 = store.newTopLayer();
            store.writeFile("0=ocfl_1.1", toInputStream("ocfl_1.1", UTF_8));
            store.createDirectories("obj/v1/content");
            store.writeFile("obj/inventory.json", toInputStream("inventory v1", UTF_8));
            store.writeFile("obj/v1/content/file.txt", toInputStream("file v1", UTF_8));
            store.createDirectories("other");
            store.writeFile("other/inventory.json", toInputStream("other inventory", UTF_8));

            layer2 = store.newTopLayer();
            store.createDirectories("obj/v2/content");
            store.writeFile("obj/inventory.json", toInputStream("inventory v2", UTF_8));
            store.writeFile("obj/v2/content/file.txt", toInputStream("file v2", UTF_8));

            layer3 = store.newTopLayer();
            store.createDirectories("obj/v3/content");
            store.writeFile("obj/inventory.json", toInputStream("inventory v3", UTF_8));
            store.writeFile("obj/v3/content/file.txt", toInputStream("file v3", UTF_8));
        });
        // As in a service that never reads content from archives on demand
        store.setAllowReadingContentFromArchives(false);
        target = Files.createDirectories(testDir.resolve("target"));
        workDir = Files.createDirectories(testDir.resolve("work"));
    }

    /*
     * Writes one path list per layer for the files under the given path, and extracts each layer's files.
     */
    private void export(long upToLayerId, String path) throws Exception {
        var filesPerLayer = new TreeMap<Long, List<String>>();
        inTransaction(() -> {
            try (var locations = store.streamLatestItemLocations(upToLayerId, path)) {
                locations.filter(l -> l.type() == Item.Type.File)
                    .forEach(l -> filesPerLayer.computeIfAbsent(l.layerId(), id -> new ArrayList<>()).add(l.path()));
            }
        });
        for (Map.Entry<Long, List<String>> entry : filesPerLayer.entrySet()) {
            var pathList = workDir.resolve(entry.getKey() + ".paths");
            PathList.write(pathList, entry.getValue());
            store.extractFiles(entry.getKey(), pathList, target, workDir, ExtractionListener.NONE);
            Files.delete(pathList);
        }
    }

    @Test
    public void should_reconstruct_an_object_as_it_was_up_to_an_archived_layer() throws Exception {
        assertThat(store.getLayerState(layer1)).isEqualTo(LayerState.ARCHIVED);
        assertThat(store.getLayerState(layer2)).isEqualTo(LayerState.ARCHIVED);

        export(layer2, "obj");

        assertThat(target.resolve("obj/inventory.json")).hasContent("inventory v2");
        assertThat(target.resolve("obj/v1/content/file.txt")).hasContent("file v1");
        assertThat(target.resolve("obj/v2/content/file.txt")).hasContent("file v2");
        assertThat(target.resolve("obj/v3")).doesNotExist();
        assertThat(target.resolve("other")).doesNotExist();
    }

    @Test
    public void should_reconstruct_the_oldest_state() throws Exception {
        export(layer1, "");

        assertThat(target.resolve("0=ocfl_1.1")).hasContent("ocfl_1.1");
        assertThat(target.resolve("obj/inventory.json")).hasContent("inventory v1");
        assertThat(target.resolve("obj/v1/content/file.txt")).hasContent("file v1");
        assertThat(target.resolve("obj/v2")).doesNotExist();
        assertThat(target.resolve("other/inventory.json")).hasContent("other inventory");
    }

    @Test
    public void should_extract_files_of_the_open_top_layer_from_its_staging_directory() throws Exception {
        assertThat(store.getLayerState(layer3)).isEqualTo(LayerState.OPEN);

        export(layer3, "obj");

        assertThat(target.resolve("obj/inventory.json")).hasContent("inventory v3");
        assertThat(target.resolve("obj/v1/content/file.txt")).hasContent("file v1");
        assertThat(target.resolve("obj/v2/content/file.txt")).hasContent("file v2");
        assertThat(target.resolve("obj/v3/content/file.txt")).hasContent("file v3");
    }
}
