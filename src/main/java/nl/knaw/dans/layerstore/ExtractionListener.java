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

import java.nio.file.Path;

/**
 * Is told which step an extraction of files ({@link Archive#extractFiles(Path, Path, Path, ExtractionListener)}) has reached, e.g. so that a client
 * can show it. The methods are called in the thread that extracts. An exception thrown by a method ends the extraction with that exception.
 */
public interface ExtractionListener {
    /**
     * A listener that ignores everything.
     */
    ExtractionListener NONE = new ExtractionListener() {

    };

    /**
     * The archive is being downloaded before the files are extracted from it. Only called by archives that do so.
     */
    default void downloading() {
    }

    /**
     * The files are being extracted. Called once, before the first file is written.
     */
    default void extracting() {
    }
}
