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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

public class LayerDatabaseFindLayersWithRecordsUnderTest extends AbstractLayerDatabaseTest {

    @Test
    public void should_return_the_single_layer_that_contains_the_path() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);
        addToDb(1L, "a/b/file1", Item.Type.File);
        addToDb(2L, "c", Item.Type.Directory);

        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a/b"))).containsExactly(1L);
    }

    @Test
    public void should_return_every_layer_with_a_record_under_the_path_once_and_in_ascending_order() {
        addToDb(3L, "a", Item.Type.Directory);
        addToDb(3L, "a/b", Item.Type.Directory);
        addToDb(3L, "a/b/c", Item.Type.Directory);
        addToDb(3L, "a/b/c/file3", Item.Type.File);
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);
        addToDb(1L, "a/b/file1", Item.Type.File);
        addToDb(1L, "a/b/file2", Item.Type.File);
        addToDb(2L, "x", Item.Type.Directory);
        addToDb(2L, "x/file4", Item.Type.File);

        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a/b"))).containsExactly(1L, 3L);
    }

    @Test
    public void should_count_a_layer_that_has_only_a_record_for_the_path_itself() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);
        addToDb(2L, "a", Item.Type.Directory);
        addToDb(2L, "a/b", Item.Type.Directory);
        addToDb(2L, "a/b/file1", Item.Type.File);

        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a/b"))).containsExactly(1L, 2L);
    }

    @Test
    public void should_not_count_a_layer_that_only_has_a_sibling_with_a_common_prefix() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);
        addToDb(1L, "a/b/file1", Item.Type.File);
        addToDb(2L, "a", Item.Type.Directory);
        addToDb(2L, "a/bc", Item.Type.Directory);
        addToDb(2L, "a/bc/file2", Item.Type.File);
        addToDb(3L, "a", Item.Type.Directory);
        addToDb(3L, "a/b.txt", Item.Type.File);

        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a/b"))).containsExactly(1L);
    }

    @Test
    public void should_not_count_a_layer_that_only_has_an_ancestor_of_the_path() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(2L, "a", Item.Type.Directory);
        addToDb(2L, "a/b", Item.Type.Directory);

        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a/b"))).containsExactly(2L);
    }

    @Test
    public void should_treat_underscore_percent_and_escape_character_as_ordinary_characters() {
        addToDb(1L, "a_b", Item.Type.Directory);
        addToDb(1L, "a_b/file1", Item.Type.File);
        addToDb(2L, "axb", Item.Type.Directory);
        addToDb(2L, "axb/file2", Item.Type.File);
        addToDb(3L, "a%", Item.Type.Directory);
        addToDb(3L, "a%/file3", Item.Type.File);
        addToDb(4L, "abc", Item.Type.Directory);
        addToDb(4L, "abc/file4", Item.Type.File);
        addToDb(5L, "a!b", Item.Type.Directory);
        addToDb(5L, "a!b/file5", Item.Type.File);

        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a_b"))).containsExactly(1L);
        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a%"))).containsExactly(3L);
        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("a!b"))).containsExactly(5L);
    }

    @Test
    public void should_return_empty_list_if_path_does_not_exist() {
        addToDb(1L, "a", Item.Type.Directory);

        assertThat(daoTestExtension.inTransaction(() -> db.findLayersWithRecordsUnder("b"))).isEmpty();
    }

    @Test
    public void should_refuse_the_root() {
        assertThatIllegalArgumentException().isThrownBy(() -> db.findLayersWithRecordsUnder(""));
    }
}
