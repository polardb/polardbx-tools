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
import model.config.EncryptionConfig;
import model.config.EncryptionMode;
import model.config.QuoteEncloseMode;
import model.encrypt.AeadFileCipher;
import model.encrypt.BaseCipher;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Test;
import worker.MyWorkerPool;
import worker.common.BatchLineEvent;
import worker.common.reader.CipherLineReader;
import worker.common.writer.CipherLineFileWriter;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * v2 AEAD 加密文件格式（AES-GCM）：
 * 1. 二进制字段尾部 0x00 不再被截断（旧格式零填充缺陷）
 * 2. 相同明文在不同记录/文件中密文不同（随机 salt + 记录 nonce）
 * 3. 篡改/截断必须报错（认证标签）
 * 4. 只有文件头没有记录时正常读出 0 行
 */
public class AeadFormatTest {

    private static final EncryptionConfig CONFIG =
        new EncryptionConfig(EncryptionMode.AES_CBC, "test-key");
    private static final File DIR = new File("test-out/aead-format");

    private static File newFile(String name) throws Exception {
        if (!DIR.exists() && !DIR.mkdirs()) {
            throw new IllegalStateException("cannot create dir");
        }
        return new File(DIR, name);
    }

    @AfterClass
    public static void cleanUp() {
        if (DIR.exists()) {
            for (File file : DIR.listFiles()) {
                file.delete();
            }
            DIR.delete();
        }
        File parent = DIR.getParentFile();
        if (parent != null) {
            parent.delete();
        }
    }

    private static ProducerExecutionContext newContext() {
        ProducerExecutionContext context = new ProducerExecutionContext();
        context.setEmittedDataCounter(new AtomicInteger());
        context.setCountDownLatch(new CountDownLatch(1));
        return context;
    }

    private static File write(File file, QuoteEncloseMode mode, String[]... rows) throws Exception {
        CipherLineFileWriter writer = new CipherLineFileWriter(
            BaseCipher.getCipher(CONFIG, true), ",".getBytes(StandardCharsets.UTF_8), mode);
        writer.nextFile(file.getPath());
        for (String[] row : rows) {
            writer.writeLine(row);
        }
        writer.finishLastFile();
        writer.close();
        return file;
    }

    private static CipherLineReader reader(File file) {
        return new CipherLineReader(newContext(), Collections.singletonList(file), 0,
            BaseCipher.getCipher(CONFIG, false),
            MyWorkerPool.createRingBuffer(BatchLineEvent::new));
    }

    @Test
    public void trailingNulMustSurvive() throws Exception {
        File file = write(newFile("nul.data"), QuoteEncloseMode.FORCE,
            new String[]{"ab\0", "c,d"});
        CipherLineReader reader = reader(file);
        reader.run();
        Assert.assertEquals(1, reader.getCurrentFileLineCount().get());
        // 旧格式零填充会把尾部 0x00 当填充剥掉  v2 必须原样保留
        String line = readDecryptedLines(file).get(0);
        Assert.assertEquals("\"ab\u0000\",\"c,d\"", line);
    }

    @Test
    public void identicalPlainTextMustProduceDifferentCipherText() throws Exception {
        File file = write(newFile("same.data"), QuoteEncloseMode.FORCE,
            new String[]{"same", "row"},
            new String[]{"same", "row"});
        byte[] all = Files.readAllBytes(file.toPath());
        ByteBuffer buf = ByteBuffer.wrap(all);
        byte[] header = new byte[AeadFileCipher.HEADER_LEN];
        buf.get(header);
        Assert.assertTrue(AeadFileCipher.isAeadHeader(header, header.length));
        int len1 = buf.getInt();
        byte[] rec1 = new byte[len1];
        buf.get(rec1);
        int len2 = buf.getInt();
        byte[] rec2 = new byte[len2];
        buf.get(rec2);
        Assert.assertFalse("cipher text of identical rows must differ",
            Arrays.equals(rec1, rec2));
    }

    @Test
    public void emptyEncryptedFileReadsNoLines() throws Exception {
        File file = write(newFile("empty.data"), QuoteEncloseMode.FORCE);
        ProducerExecutionContext context = newContext();
        CipherLineReader reader = new CipherLineReader(context,
            Collections.singletonList(file), 0,
            BaseCipher.getCipher(CONFIG, false),
            MyWorkerPool.createRingBuffer(BatchLineEvent::new));
        reader.run();
        Assert.assertEquals(0, reader.getCurrentFileLineCount().get());
        Assert.assertNull(context.getException());
    }

    @Test
    public void tamperedRecordMustFail() throws Exception {
        File file = write(newFile("tamper.data"), QuoteEncloseMode.FORCE,
            new String[]{"hello", "world"});
        byte[] all = Files.readAllBytes(file.toPath());
        all[all.length - 1] ^= 0x01;
        Files.write(file.toPath(), all);

        ProducerExecutionContext context = newContext();
        CipherLineReader reader = new CipherLineReader(context,
            Collections.singletonList(file), 0,
            BaseCipher.getCipher(CONFIG, false),
            MyWorkerPool.createRingBuffer(BatchLineEvent::new));
        try {
            reader.run();
            Assert.fail("Tampered record must fail");
        } catch (Exception expected) {
            // expected
        }
        Assert.assertNotNull(context.getException());
    }

    @Test
    public void truncatedRecordMustFail() throws Exception {
        File file = write(newFile("truncated.data"), QuoteEncloseMode.FORCE,
            new String[]{"hello", "world"});
        byte[] all = Files.readAllBytes(file.toPath());
        Files.write(file.toPath(), Arrays.copyOfRange(all, 0, all.length - 5));

        ProducerExecutionContext context = newContext();
        CipherLineReader reader = new CipherLineReader(context,
            Collections.singletonList(file), 0,
            BaseCipher.getCipher(CONFIG, false),
            MyWorkerPool.createRingBuffer(BatchLineEvent::new));
        try {
            reader.run();
            Assert.fail("Truncated record must fail");
        } catch (Exception expected) {
            // expected
        }
        Assert.assertNotNull(context.getException());
    }

    @Test
    public void unsupportedVersionMustFail() throws Exception {
        File file = newFile("version.data");
        byte[] header = AeadFileCipher.forEncrypting(CONFIG).createHeader();
        header[AeadFileCipher.MAGIC.length] = (byte) 9;
        Files.write(file.toPath(), header);

        ProducerExecutionContext context = newContext();
        CipherLineReader reader = new CipherLineReader(context,
            Collections.singletonList(file), 0,
            BaseCipher.getCipher(CONFIG, false),
            MyWorkerPool.createRingBuffer(BatchLineEvent::new));
        try {
            reader.run();
            Assert.fail("Unsupported version must fail");
        } catch (Exception expected) {
            Assert.assertTrue(String.valueOf(context.getException())
                .contains("version"));
        }
        Assert.assertNotNull(context.getException());
    }

    /**
     * 独立于 reader 的辅助：按 v2 格式手工解密全部行
     */
    private static java.util.List<String> readDecryptedLines(File file) throws Exception {
        byte[] all = Files.readAllBytes(file.toPath());
        ByteBuffer buf = ByteBuffer.wrap(all);
        byte[] header = new byte[AeadFileCipher.HEADER_LEN];
        buf.get(header);
        byte[] salt = AeadFileCipher.parseSalt(header);
        AeadFileCipher cipher = AeadFileCipher.forDecrypting(CONFIG, salt);
        java.util.List<String> lines = new java.util.ArrayList<>();
        while (buf.hasRemaining()) {
            int len = buf.getInt();
            byte[] payload = new byte[len];
            buf.get(payload);
            lines.add(new String(cipher.decrypt(payload), StandardCharsets.UTF_8));
        }
        return lines;
    }
}
