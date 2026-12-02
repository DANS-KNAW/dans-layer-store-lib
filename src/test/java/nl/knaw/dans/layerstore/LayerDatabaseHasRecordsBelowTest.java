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

public class LayerDatabaseHasRecordsBelowTest extends AbstractLayerDatabaseTest {

    @Test
    public void should_return_true_if_layer_has_a_record_below_the_path() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);

        assertThat(db.hasRecordsBelow(1L, "a")).isTrue();
    }

    @Test
    public void should_return_false_if_only_another_layer_has_a_record_below_the_path() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(2L, "a", Item.Type.Directory);
        addToDb(2L, "a/b", Item.Type.Directory);

        assertThat(db.hasRecordsBelow(1L, "a")).isFalse();
        assertThat(db.hasRecordsBelow(2L, "a")).isTrue();
    }

    @Test
    public void should_not_count_the_path_itself_or_siblings_with_a_common_prefix() {
        addToDb(1L, "a", Item.Type.Directory);
        addToDb(1L, "a/b", Item.Type.Directory);
        addToDb(1L, "a/bc", Item.Type.Directory);
        addToDb(1L, "a/bc/file", Item.Type.File);

        assertThat(db.hasRecordsBelow(1L, "a/b")).isFalse();
    }

    @Test
    public void should_treat_underscore_and_percent_as_ordinary_characters() {
        addToDb(1L, "a_", Item.Type.Directory);
        addToDb(1L, "ab", Item.Type.Directory);
        addToDb(1L, "ab/file", Item.Type.File);
        addToDb(1L, "a%", Item.Type.Directory);
        addToDb(1L, "a%c", Item.Type.Directory);
        addToDb(1L, "a%c/file", Item.Type.File);

        assertThat(db.hasRecordsBelow(1L, "a_")).isFalse();
        assertThat(db.hasRecordsBelow(1L, "a%")).isFalse();
    }

    @Test
    public void should_refuse_the_root() {
        assertThatIllegalArgumentException().isThrownBy(() -> db.hasRecordsBelow(1L, ""));
    }
}
