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

import java.util.List;

import static nl.knaw.dans.layerstore.Item.Type.Directory;
import static nl.knaw.dans.layerstore.Item.Type.File;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

public class LayerDatabaseStreamLatestItemLocationsTest extends AbstractLayerDatabaseTest {

    private List<String> locations(long upToLayerId, String path) {
        return daoTestExtension.inTransaction(() -> {
            try (var stream = db.streamLatestItemLocations(upToLayerId, path)) {
                return stream.map(l -> l.layerId() + ":" + l.path() + ":" + l.type()).toList();
            }
        });
    }

    @Test
    public void should_take_per_path_the_record_in_the_newest_layer_up_to_the_given_layer() {
        addToDb(1L, "a", Directory);
        addToDb(1L, "a/inventory.json", File);
        addToDb(1L, "a/v1", Directory);
        addToDb(2L, "a", Directory);
        addToDb(2L, "a/inventory.json", File);
        addToDb(2L, "a/v2", Directory);
        addToDb(3L, "a", Directory);
        addToDb(3L, "a/inventory.json", File);
        addToDb(3L, "a/v3", Directory);

        assertThat(locations(2L, "a")).containsExactly(
            "1:a/v1:Directory",
            "2:a:Directory",
            "2:a/inventory.json:File",
            "2:a/v2:Directory");
    }

    @Test
    public void should_include_newer_layers_if_the_given_layer_is_the_newest() {
        addToDb(1L, "a", Directory);
        addToDb(1L, "a/file", File);
        addToDb(2L, "a", Directory);
        addToDb(2L, "a/file", File);

        assertThat(locations(2L, "a")).containsExactly("2:a:Directory", "2:a/file:File");
    }

    @Test
    public void should_leave_out_paths_that_only_exist_in_newer_layers() {
        addToDb(1L, "a", Directory);
        addToDb(2L, "a", Directory);
        addToDb(2L, "a/new", File);

        assertThat(locations(1L, "a")).containsExactly("1:a:Directory");
    }

    @Test
    public void should_return_nothing_if_the_path_only_exists_in_newer_layers() {
        addToDb(2L, "a", Directory);
        addToDb(2L, "a/file", File);

        assertThat(locations(1L, "a")).isEmpty();
    }

    @Test
    public void should_order_by_layer_and_then_by_path() {
        addToDb(3L, "a", Directory);
        addToDb(3L, "a/c", File);
        addToDb(1L, "a/b", File);
        addToDb(2L, "a/d", File);
        addToDb(1L, "a/a", File);

        assertThat(locations(3L, "a")).containsExactly(
            "1:a/a:File",
            "1:a/b:File",
            "2:a/d:File",
            "3:a:Directory",
            "3:a/c:File");
    }

    @Test
    public void should_not_include_siblings_with_a_common_prefix() {
        addToDb(1L, "a", Directory);
        addToDb(1L, "a/b", Directory);
        addToDb(1L, "a/b/file1", File);
        addToDb(1L, "a/bc", Directory);
        addToDb(1L, "a/bc/file2", File);
        addToDb(1L, "a/b.txt", File);

        assertThat(locations(1L, "a/b")).containsExactly("1:a/b:Directory", "1:a/b/file1:File");
    }

    @Test
    public void should_treat_underscore_and_percent_as_ordinary_characters() {
        addToDb(1L, "a_b", Directory);
        addToDb(1L, "a_b/file1", File);
        addToDb(1L, "axb", Directory);
        addToDb(1L, "axb/file2", File);
        addToDb(1L, "a%", Directory);
        addToDb(1L, "a%/file3", File);
        addToDb(1L, "abc/file4", File);

        assertThat(locations(1L, "a_b")).containsExactly("1:a_b:Directory", "1:a_b/file1:File");
        assertThat(locations(1L, "a%")).containsExactly("1:a%:Directory", "1:a%/file3:File");
    }

    @Test
    public void should_select_everything_but_the_root_for_the_empty_path() {
        addToDb(1L, "", Directory);
        addToDb(1L, "0=ocfl_1.1", File);
        addToDb(1L, "a", Directory);
        addToDb(1L, "a/file", File);
        addToDb(2L, "", Directory);
        addToDb(2L, "b", Directory);

        assertThat(locations(2L, "")).containsExactly(
            "1:0=ocfl_1.1:File",
            "1:a:Directory",
            "1:a/file:File",
            "2:b:Directory");
    }

    @Test
    public void should_return_the_id_of_the_record_that_was_selected() {
        addToDb(1L, "a", Directory);
        var older = addToDb(1L, "a/file", File);
        addToDb(2L, "a/file", File);

        var ids = daoTestExtension.inTransaction(() -> {
            try (var stream = db.streamLatestItemLocations(1L, "a/file")) {
                return stream.map(ItemLocation::recordId).toList();
            }
        });

        assertThat(ids).containsExactly(older.getGeneratedId());
    }

    @Test
    public void should_refuse_null_as_path() {
        assertThatIllegalArgumentException().isThrownBy(() -> db.streamLatestItemLocations(1L, null));
    }
}
