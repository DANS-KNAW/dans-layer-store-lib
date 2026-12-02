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

public class LayerDatabaseGetRecordsUnderTest extends AbstractLayerDatabaseTest {

    @Test
    public void should_return_records_of_path_and_descendants_in_all_layers() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);
        addToDb(1L, "a/b/file1", Item.Type.File);
        addToDb(2L, "a", Item.Type.Directory);
        addToDb(2L, "a/b", Item.Type.Directory);
        addToDb(2L, "a/b/file1", Item.Type.File);
        addToDb(2L, "a/b/c", Item.Type.Directory);
        addToDb(2L, "a/b/c/file2", Item.Type.File);

        var records = daoTestExtension.inTransaction(() -> db.getRecordsUnder("a/b"));

        assertThat(records).extracting(r -> r.getLayerId() + ":" + r.getPath())
            .containsExactlyInAnyOrder("1:a/b", "1:a/b/file1", "2:a/b", "2:a/b/file1", "2:a/b/c", "2:a/b/c/file2");
    }

    @Test
    public void should_not_return_siblings_with_a_common_prefix() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);
        addToDb(1L, "a/b/file1", Item.Type.File);
        addToDb(1L, "a/bc", Item.Type.Directory);
        addToDb(1L, "a/bc/file2", Item.Type.File);
        addToDb(1L, "a/b.txt", Item.Type.File);

        var records = daoTestExtension.inTransaction(() -> db.getRecordsUnder("a/b"));

        assertThat(records).extracting(ItemRecord::getPath).containsExactlyInAnyOrder("a/b", "a/b/file1");
    }

    @Test
    public void should_treat_underscore_and_percent_as_ordinary_characters() {
        addToDb(1L, "a_b", Item.Type.Directory);
        addToDb(1L, "a_b/file1", Item.Type.File);
        addToDb(1L, "axb", Item.Type.Directory);
        addToDb(1L, "axb/file2", Item.Type.File);
        addToDb(1L, "a%", Item.Type.Directory);
        addToDb(1L, "a%/file3", Item.Type.File);
        addToDb(1L, "abc", Item.Type.Directory);
        addToDb(1L, "abc/file4", Item.Type.File);
        addToDb(1L, "a!b", Item.Type.Directory);
        addToDb(1L, "a!b/file5", Item.Type.File);

        assertThat(daoTestExtension.inTransaction(() -> db.getRecordsUnder("a_b"))).extracting(ItemRecord::getPath)
            .containsExactlyInAnyOrder("a_b", "a_b/file1");
        assertThat(daoTestExtension.inTransaction(() -> db.getRecordsUnder("a%"))).extracting(ItemRecord::getPath)
            .containsExactlyInAnyOrder("a%", "a%/file3");
        assertThat(daoTestExtension.inTransaction(() -> db.getRecordsUnder("a!b"))).extracting(ItemRecord::getPath)
            .containsExactlyInAnyOrder("a!b", "a!b/file5");
    }

    @Test
    public void should_return_empty_list_if_path_does_not_exist() {
        addToDb(1L, "a", Item.Type.Directory);

        assertThat(daoTestExtension.inTransaction(() -> db.getRecordsUnder("b"))).isEmpty();
    }

    @Test
    public void should_refuse_the_root() {
        assertThatIllegalArgumentException().isThrownBy(() -> db.getRecordsUnder(""));
    }
}
