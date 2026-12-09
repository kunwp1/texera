/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.amber.operator.reuse

import org.apache.texera.amber.core.executor.SourceOperatorExecutor
import org.apache.texera.amber.core.storage.{DocumentFactory, WarehouseReadGuard}
import org.apache.texera.amber.core.storage.model.VirtualDocument
import org.apache.texera.amber.core.tuple.{Tuple, TupleLike}

import java.net.URI

/** Emits the tuples of a result an earlier execution stored at `storageUri`. */
class ResultReuseSourceOpExec(storageUri: String) extends SourceOperatorExecutor {
  override def produceTuple(): Iterator[TupleLike] = {
    val uri = new URI(storageUri)
    // Refuse to read a per-user-warehouse result while the feature is off (#6930).
    WarehouseReadGuard.assertReadable(uri)
    DocumentFactory
      .openDocument(uri)
      ._1
      .asInstanceOf[VirtualDocument[Tuple]]
      .get()
  }
}
