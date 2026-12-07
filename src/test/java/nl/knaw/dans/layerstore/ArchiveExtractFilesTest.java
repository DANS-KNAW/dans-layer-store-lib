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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the default implementation of {@link Archive#extractFiles(Path, Path, Path, ExtractionListener)}, with a {@link TarArchive}.
 */
public class ArchiveExtractFilesTest extends AbstractTestWithTestDir {
    private Archive archive;
    private Path pathList;
    private Path target;
    private Path workDir;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        writeStagingFile("0=ocfl_1.1", "ocfl_object_1.1");
        writeStagingFile("ab/obj/inventory.json", "inventory");
        writeStagingFile("ab/obj/v1/content/dir with space/fïle.txt", "content 1");
        writeStagingFile("ab/obj/v1/content/new\nline.txt", "content 2");
        writeStagingFile("ab/other/inventory.json", "other inventory");
        archive = new TarArchive(testDir.resolve("layer.tar"));
        archive.archiveFrom(stagingDir);
        pathList = testDir.resolve("paths");
        target = Files.createDirectories(testDir.resolve("target"));
        workDir = Files.createDirectories(testDir.resolve("work"));
    }

    @AfterEach
    public void clearInterruptedStatus() {
        // An interrupt left over by a failing test must not affect the next test
        Thread.interrupted();
    }

    @Test
    public void should_extract_only_the_listed_files_to_the_same_paths() throws Exception {
        PathList.write(pathList,
            List.of("0=ocfl_1.1", "ab/obj/inventory.json", "ab/obj/v1/content/dir with space/fïle.txt", "ab/obj/v1/content/new\nline.txt"));

        archive.extractFiles(pathList, target, workDir, ExtractionListener.NONE);

        assertThat(target.resolve("0=ocfl_1.1")).hasContent("ocfl_object_1.1");
        assertThat(target.resolve("ab/obj/inventory.json")).hasContent("inventory");
        assertThat(target.resolve("ab/obj/v1/content/dir with space/fïle.txt")).hasContent("content 1");
        assertThat(target.resolve("ab/obj/v1/content/new\nline.txt")).hasContent("content 2");
        assertThat(target.resolve("ab/other")).doesNotExist();
        assertThat(workDir).isEmptyDirectory();
    }

    @Test
    public void should_tell_the_listener_that_it_extracts_before_writing_the_first_file_and_not_that_it_downloads() throws Exception {
        PathList.write(pathList, List.of("ab/obj/inventory.json"));
        var steps = new ArrayList<String>();
        var listener = new ExtractionListener() {

            @Override
            public void downloading() {
                steps.add("downloading");
            }

            @Override
            public void extracting() {
                steps.add("extracting, file written: " + Files.exists(target.resolve("ab/obj/inventory.json")));
            }
        };

        archive.extractFiles(pathList, target, workDir, listener);

        assertThat(steps).containsExactly("extracting, file written: false");
    }

    @Test
    public void should_replace_existing_files() throws Exception {
        Files.createDirectories(target.resolve("ab/obj"));
        Files.writeString(target.resolve("ab/obj/inventory.json"), "older inventory");
        PathList.write(pathList, List.of("ab/obj/inventory.json"));

        archive.extractFiles(pathList, target, workDir, ExtractionListener.NONE);

        assertThat(target.resolve("ab/obj/inventory.json")).hasContent("inventory");
    }

    @Test
    public void should_fail_on_a_file_that_is_not_in_the_archive() throws Exception {
        PathList.write(pathList, List.of("0=ocfl_1.1", "ab/obj/missing.txt"));

        assertThatThrownBy(() -> archive.extractFiles(pathList, target, workDir, ExtractionListener.NONE))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("ab/obj/missing.txt");
        // Files extracted before the failure remain
        assertThat(target.resolve("0=ocfl_1.1")).exists();
    }

    @Test
    public void should_refuse_paths_outside_the_target_directory() throws Exception {
        PathList.write(pathList, List.of("../outside"));

        assertThatIllegalArgumentException()
            .isThrownBy(() -> archive.extractFiles(pathList, target, workDir, ExtractionListener.NONE))
            .withMessageContaining("../outside");
        assertThat(testDir.resolve("outside")).doesNotExist();
    }

    @Test
    public void should_refuse_absolute_paths() throws Exception {
        PathList.write(pathList, List.of(testDir.toAbsolutePath().resolve("absolute").toString()));

        assertThatIllegalArgumentException().isThrownBy(() -> archive.extractFiles(pathList, target, workDir, ExtractionListener.NONE));
    }

    @Test
    public void should_stop_when_interrupted() throws Exception {
        PathList.write(pathList, List.of("0=ocfl_1.1"));
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> archive.extractFiles(pathList, target, workDir, ExtractionListener.NONE))
            .isInstanceOf(InterruptedException.class);
        assertThat(target.resolve("0=ocfl_1.1")).doesNotExist();
    }
}
