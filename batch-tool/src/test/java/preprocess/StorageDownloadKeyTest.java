/*
 * Copyright [2013-2021], Alibaba Group Holding Limited
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package preprocess;

import model.ProducerExecutionContext;
import model.config.CompressMode;
import model.config.EncryptionConfig;
import model.config.FileFormat;
import model.config.FileLineRecord;
import org.apache.commons.io.FileUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Test;
import store.FileStorage;
import worker.MyWorkerPool;
import worker.common.BatchLineEvent;
import worker.common.ReadFileWithLineProducer;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 对象存储下载必须使用完整对象键（带目录前缀）而不是本地文件名
 * 且下载先写临时文件再原子改名
 */
public class StorageDownloadKeyTest {

    private static final File DIR = new File("test-out/storage-key");

    @AfterClass
    public static void cleanUp() {
        try {
            FileUtils.deleteDirectory(DIR);
        } catch (Exception ignore) {
            // ignore
        }
        File parent = DIR.getParentFile();
        if (parent != null) {
            parent.delete();
        }
    }

    @Test
    public void downloadMustUseFullObjectKey() throws Exception {
        final String objectKey = "export/dir/table_0";
        final File local = new File(DIR, objectKey);
        final AtomicReference<String> requestedKey = new AtomicReference<>();

        FileStorage storage = new FileStorage() {
            @Override
            public void put(String localFile, String targetPath) {
            }

            @Override
            public void get(String targetFile, String localPath) {
                requestedKey.set(targetFile);
                try {
                    Files.write(new File(localPath).toPath(), "a,b\n".getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }

            @Override
            public void close() {
            }

            @Override
            public List<String> listFiles(String prefix) {
                return Collections.emptyList();
            }
        };

        ThreadPoolExecutor pool = (ThreadPoolExecutor) Executors.newFixedThreadPool(1);
        ProducerExecutionContext context = new ProducerExecutionContext();
        context.setProducerExecutor(pool);
        context.setFileFormat(FileFormat.NONE);
        context.setCharset(StandardCharsets.UTF_8);
        context.setSeparator(",");
        context.setCompressMode(CompressMode.NONE);
        context.setEncryptionConfig(EncryptionConfig.NONE);
        context.setFileStorage(storage);
        context.setEmittedDataCounter(new AtomicInteger());
        context.setCountDownLatch(new CountDownLatch(1));
        context.setParallelism(1);

        FileLineRecord record = new FileLineRecord(local.getAbsolutePath(), 1, objectKey);
        try {
            ReadFileWithLineProducer producer = new ReadFileWithLineProducer(context,
                MyWorkerPool.createRingBuffer(BatchLineEvent::new), Collections.singletonList(record));
            try {
                Assert.assertEquals(objectKey, requestedKey.get());
                Assert.assertTrue(local.exists());
                Assert.assertEquals("a,b\n",
                    new String(Files.readAllBytes(local.toPath()), StandardCharsets.UTF_8));
                Assert.assertFalse("tmp file must be renamed away",
                    new File(local.getAbsolutePath() + ".downloading").exists());
            } finally {
                producer.close();
            }
        } finally {
            pool.shutdownNow();
        }
    }
}
