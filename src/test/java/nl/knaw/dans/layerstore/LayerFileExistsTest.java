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

import java.nio.file.Files;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;

public class LayerFileExistsTest extends AbstractTestWithTestDir {

    @Test
    public void should_return_true_if_file_exists() throws Exception {
        var layer = new LayerImpl(1, new StagingDir(stagingDir), new ZipArchive(archiveRoot.resolve("test.zip")),
            () -> Files.exists(archiveRoot.resolve("test.zip")));
        createEmptyStagingFiles("path/to/file1", "path/to/file2");

        assertThat(layer.fileExists("path/to/file1")).isTrue();
    }

    @Test
    public void should_return_true_if_file_exists_in_archived_layer() throws Exception {
        createArchiveRoot();
        var layer = new LayerImpl(1, new StagingDir(stagingDir), new ZipArchive(archiveRoot.resolve("test.zip")),
            () -> Files.exists(archiveRoot.resolve("test.zip")));
        createEmptyStagingFiles("path/to/file1", "path/to/file2");

        assertThat(stagingDir.resolve("path/to/file1").toFile()).exists();
        assertThat(stagingDir.resolve("test.zip").toFile()).doesNotExist();
        layer.close();
        layer.archive(false);

        assertThat(layer.fileExists("path/to/file1")).isTrue();
        assertThat(stagingDir.resolve("path/to/file1").toFile()).doesNotExist();
        assertThat(archiveRoot.resolve("test.zip").toFile()).exists();
        assertThat(layer.getState()).isEqualTo(LayerState.ARCHIVED);
    }

    @Test
    public void should_throw_if_archive_of_archived_layer_was_destroyed() throws Exception {
        createArchiveRoot();
        var layer = new LayerImpl(1, new StagingDir(stagingDir), new ZipArchive(archiveRoot.resolve("test.zip")),
            () -> Files.exists(archiveRoot.resolve("test.zip")));
        createEmptyStagingFiles("path/to/file1", "path/to/file2");

        layer.close();
        layer.archive(false);
        if (!archiveRoot.resolve("test.zip").toFile().delete()) {
            throw new Exception("Could not delete test.zip");
        }
        assertThatThrownBy(() -> layer.fileExists("path/to/file1"))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("inconsistent state");
    }

    @Test
    public void should_return_false_if_file_does_not_exist() throws Exception {
        var layer = new LayerImpl(1, new StagingDir(stagingDir), new ZipArchive(archiveRoot.resolve("test.zip")),
            () -> Files.exists(archiveRoot.resolve("test.zip")));
        createEmptyStagingFiles("path/to/file1", "path/to/file2");

        assertThat(layer.fileExists("path/to/file3")).isFalse();
    }
}
