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

/**
 * Where the version of an item that counts is stored: the layer that holds it and the database record for it. Unlike an {@link ItemRecord}, this is
 * not a managed entity, and it does not carry the content that may be stored in the database, so that large numbers of them can be streamed from the
 * database cheaply.
 *
 * @param recordId the id of the {@link ItemRecord} (its generated id)
 * @param layerId  the id of the layer that holds this version of the item
 * @param path     the path of the item relative to the root of the store
 * @param type     whether the item is a file or a directory
 */
public record ItemLocation(Long recordId, Long layerId, String path, Item.Type type) {
}
