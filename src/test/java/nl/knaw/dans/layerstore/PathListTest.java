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

import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

public class PathListTest extends AbstractTestWithTestDir {

    @Test
    public void should_read_back_what_was_written_including_line_breaks_and_non_ascii_characters() throws Exception {
        var file = testDir.resolve("list");
        var paths = List.of("a/b/file 1", "dir with space/fïle ü.bin", "new\nline.txt", "0=ocfl_1.1");

        PathList.write(file, paths);

        try (var read = PathList.read(file)) {
            assertThat(read.toList()).containsExactlyElementsOf(paths);
        }
    }

    @Test
    public void should_end_each_path_with_a_nul_character() throws Exception {
        var file = testDir.resolve("list");

        PathList.write(file, List.of("a", "b/c"));

        assertThat(Files.readString(file, StandardCharsets.UTF_8)).isEqualTo("a\0b/c\0");
    }

    @Test
    public void should_read_a_last_path_without_separator_and_skip_empty_entries() throws Exception {
        var file = testDir.resolve("list");
        Files.writeString(file, "\0a\0\0b", StandardCharsets.UTF_8);

        try (var read = PathList.read(file)) {
            assertThat(read.toList()).containsExactly("a", "b");
        }
    }

    @Test
    public void should_read_an_empty_list() throws Exception {
        var file = testDir.resolve("list");
        PathList.write(file, List.of());

        try (var read = PathList.read(file)) {
            assertThat(read.toList()).isEmpty();
        }
    }

    @Test
    public void should_refuse_paths_that_cannot_be_listed() {
        var writer = new StringWriter();

        assertThatIllegalArgumentException().isThrownBy(() -> PathList.append(writer, ""));
        assertThatIllegalArgumentException().isThrownBy(() -> PathList.append(writer, null));
        assertThatIllegalArgumentException().isThrownBy(() -> PathList.append(writer, "a\0b"));
        assertThat(writer.toString()).isEmpty();
    }
}
