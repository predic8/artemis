/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.artemis.core.paging.impl;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.apache.activemq.artemis.api.core.ICoreMessage;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.io.SequentialFile;
import org.apache.activemq.artemis.core.io.SequentialFileFactory;
import org.apache.activemq.artemis.core.io.nio.NIOSequentialFileFactory;
import org.apache.activemq.artemis.core.message.impl.CoreMessage;
import org.apache.activemq.artemis.core.message.impl.CoreMessagePersister;
import org.apache.activemq.artemis.core.paging.PagedMessage;
import org.apache.activemq.artemis.core.persistence.impl.nullpm.NullStorageManager;
import org.apache.activemq.artemis.spi.core.protocol.MessagePersister;
import org.apache.activemq.artemis.utils.Env;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class PageReadWriterChunkSizeTest {

   private static final SimpleString ADDRESS = SimpleString.of("test");

   @TempDir
   File dir;

   @BeforeEach
   public void registerPersister() {
      MessagePersister.registerPersister(CoreMessagePersister.getInstance());
   }

   @Test
   public void testParseReadChunkSize() {
      final int osPageSize = Env.osPageSize();
      assertEquals(osPageSize, PageReadWriter.parseReadChunkSize(null));
      assertEquals(osPageSize, PageReadWriter.parseReadChunkSize(""));
      assertEquals(osPageSize, PageReadWriter.parseReadChunkSize("not a size"));
      assertEquals(osPageSize, PageReadWriter.parseReadChunkSize("1"));
      assertEquals(64 * 1024, PageReadWriter.parseReadChunkSize("64K"));
      assertEquals(1024 * 1024, PageReadWriter.parseReadChunkSize(" 1M "));
      assertEquals(Math.max(osPageSize, 100_000), PageReadWriter.parseReadChunkSize("100000"));
   }

   @Test
   public void testSameMessagesWithEveryChunkSize() throws Exception {
      final SequentialFileFactory factory = new NIOSequentialFileFactory(dir, 1);
      final NullStorageManager storage = new NullStorageManager();
      final Random random = new Random(42);
      final List<byte[]> bodies = new ArrayList<>();

      SequentialFile file = factory.createSequentialFile("00001.page");
      Page page = new Page(ADDRESS, storage, factory, file, 1);
      page.open(true);
      for (int i = 0; i < 2000; i++) {
         final byte[] body = new byte[1 + random.nextInt(10_000)];
         random.nextBytes(body);
         bodies.add(body);
         final ICoreMessage msg = new CoreMessage().initBuffer(body.length + 100);
         msg.setMessageID(i + 1);
         msg.getBodyBuffer().writeBytes(body);
         msg.setAddress(ADDRESS);
         page.write(new PagedMessageImpl(msg, new long[0]), true, false);
      }
      page.sync();
      page.close(false);

      for (int chunkSize : new int[]{Env.osPageSize(), 64 * 1024, 1024 * 1024, 64 * 1024 * 1024}) {
         final List<PagedMessage> read = new ArrayList<>();
         file = factory.createSequentialFile("00001.page");
         file.open();
         try {
            final int count = PageReadWriter.readFromSequentialFile(storage, ADDRESS, factory, file, 1, read::add, PageReadWriter.NO_SKIP, null, null, chunkSize);
            assertEquals(bodies.size(), count, "chunkSize=" + chunkSize);
            assertEquals(bodies.size(), read.size(), "chunkSize=" + chunkSize);
            for (int i = 0; i < bodies.size(); i++) {
               final ICoreMessage msg = read.get(i).getMessage().toCore();
               assertEquals(i + 1, msg.getMessageID(), "chunkSize=" + chunkSize);
               final byte[] body = new byte[msg.getBodyBuffer().readableBytes()];
               msg.getBodyBuffer().readBytes(body);
               assertArrayEquals(bodies.get(i), body, "chunkSize=" + chunkSize + " message=" + i);
            }
         } finally {
            file.close();
         }
      }
   }
}
