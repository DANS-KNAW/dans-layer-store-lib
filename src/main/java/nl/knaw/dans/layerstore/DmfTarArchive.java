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

import lombok.NonNull;
import lombok.SneakyThrows;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.Iterator;

/**
 * Implementation of {@link Archive} that uses the dmftar command line tool to create and read DMF TAR archives. It does not pad small archives to a
 * minimal size (see {@link ReservedEntries#PADDING_FILE}); an application that needs padding implements it in its own {@link Archive}, and can use
 * this class for reading, as it skips the padding file when listing the items.
 */
class DmfTarArchive implements Archive {
    private final DmfTarRunner dmfTarRunner;

    private final String path;

    public DmfTarArchive(@NonNull DmfTarRunner dmfTarRunner, @NonNull String path) {
        this.dmfTarRunner = dmfTarRunner;
        this.path = path;
    }

    @Override
    public InputStream readFile(String filePath) throws IOException {
        return dmfTarRunner.readFile(path, filePath);
    }

    @Override
    public void unarchiveTo(Path stagingDir) {
        dmfTarRunner.untarArchive(path, stagingDir);
    }

    @Override
    public void archiveFrom(Path stagingDir) {
        String backupPath = null;
        if (dmfTarRunner.archiveExists(path)) {
            backupPath = path + ".bak";
            dmfTarRunner.renameRemoteFile(path, backupPath);
        }

        try {
            dmfTarRunner.tarDirectory(stagingDir, path);
            if (backupPath != null) {
                try {
                    dmfTarRunner.deleteRemoteFile(backupPath);
                }
                catch (Exception cleanupEx) {
                    // Logging is not available here, so ignore or print warning if needed
                }
            }
        }
        catch (Exception e) {
            if (backupPath != null) {
                dmfTarRunner.renameRemoteFile(backupPath, path);
            }
            throw e;
        }
    }

    @Override
    @SneakyThrows
    public boolean fileExists(String filePath) {
        return dmfTarRunner.fileExists(path, "./" + filePath);
    }

    @Override
    public Iterator<Item> listAllItems() {
        return new DmfTarArchiveItemIterator(path, dmfTarRunner);
    }

    @Override
    public void delete() {
        if (dmfTarRunner.archiveExists(path)) {
            dmfTarRunner.deleteRemoteArchive(path);
        }
    }
}
