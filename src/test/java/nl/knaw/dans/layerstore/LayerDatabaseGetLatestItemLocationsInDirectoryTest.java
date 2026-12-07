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

public class LayerDatabaseGetLatestItemLocationsInDirectoryTest extends AbstractLayerDatabaseTest {

    private List<String> locations(long upToLayerId, String directoryPath) {
        return daoTestExtension.inTransaction(() -> db.getLatestItemLocationsInDirectory(upToLayerId, directoryPath))
            .stream().map(l -> l.layerId() + ":" + l.path() + ":" + l.type()).toList();
    }

    @Test
    public void should_return_the_items_directly_in_the_root_but_not_the_root_itself() {
        addToDb(1L, "", Directory);
        addToDb(1L, "0=ocfl_1.1", File);
        addToDb(1L, "ocfl_layout.json", File);
        addToDb(1L, "extensions", Directory);
        addToDb(1L, "extensions/config.json", File);
        addToDb(1L, "ab", Directory);
        addToDb(1L, "ab/cd", Directory);

        assertThat(locations(1L, "")).containsExactly(
            "1:0=ocfl_1.1:File",
            "1:ab:Directory",
            "1:extensions:Directory",
            "1:ocfl_layout.json:File");
    }

    @Test
    public void should_return_the_items_directly_in_a_subdirectory() {
        addToDb(1L, "a", Directory);
        addToDb(1L, "a/b", Directory);
        addToDb(1L, "a/b/file1", File);
        addToDb(1L, "a/b/c", Directory);
        addToDb(1L, "a/b/c/file2", File);
        addToDb(1L, "a/bc", Directory);

        assertThat(locations(1L, "a/b")).containsExactly("1:a/b/c:Directory", "1:a/b/file1:File");
    }

    @Test
    public void should_take_per_path_the_newest_layer_up_to_the_given_layer() {
        addToDb(1L, "", Directory);
        addToDb(1L, "ocfl_layout.json", File);
        addToDb(2L, "", Directory);
        addToDb(2L, "ocfl_layout.json", File);
        addToDb(2L, "new.txt", File);
        addToDb(3L, "", Directory);
        addToDb(3L, "ocfl_layout.json", File);

        assertThat(locations(2L, "")).containsExactly("2:new.txt:File", "2:ocfl_layout.json:File");
        assertThat(locations(1L, "")).containsExactly("1:ocfl_layout.json:File");
    }

    @Test
    public void should_treat_underscore_and_percent_as_ordinary_characters() {
        addToDb(1L, "a_b", Directory);
        addToDb(1L, "a_b/file1", File);
        addToDb(1L, "axb", Directory);
        addToDb(1L, "axb/file2", File);

        assertThat(locations(1L, "a_b")).containsExactly("1:a_b/file1:File");
    }

    @Test
    public void should_refuse_null_as_directory() {
        assertThatIllegalArgumentException().isThrownBy(() -> db.getLatestItemLocationsInDirectory(1L, null));
    }
}
