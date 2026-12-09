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
import model.encrypt.BaseCipher;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Test;
import util.FileUtil;
import worker.MyWorkerPool;
import worker.common.BatchLineEvent;
import worker.common.reader.CipherLineReader;
import worker.common.writer.CipherLineFileWriter;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 旧版（v1 长度头）密文行文件往返：
 * 1. 含分隔符的字段必须被引号包围 解密后按字段数还原
 * 2. 被截断的密文必须报错 而不是解出垃圾数据
 * 使用 SM4_ECB 模式保持 v1 格式（AES 模式已默认输出 v2 AEAD 格式 见 AeadFormatTest）
 */
public class CipherLineRoundTripTest {

    private static final EncryptionConfig CONFIG =
        new EncryptionConfig(EncryptionMode.SM4_ECB, "test-key");
    private static final File DIR = new File("test-out/cipher-roundtrip");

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
    }

    private static ProducerExecutionContext newContext() {
        ProducerExecutionContext context = new ProducerExecutionContext();
        context.setEmittedDataCounter(new AtomicInteger());
        context.setCountDownLatch(new CountDownLatch(1));
        return context;
    }

    /**
     * 手工解析密文行文件的第一条记录并解密
     * 用于断言写入侧的行内容
     */
    private String readFirstRecord(File file) throws Exception {
        byte[] all = Files.readAllBytes(file.toPath());
        ByteBuffer buf = ByteBuffer.wrap(all);
        int len;
        short first = buf.getShort();
        if (first < 0) {
            len = -((first << 16) | (buf.getShort() & 0xFFFF));
        } else {
            len = first;
        }
        byte[] payload = new byte[len];
        buf.get(payload);
        byte[] plain = BaseCipher.getCipher(CONFIG, false).decrypt(payload);
        return new String(plain, "UTF-8");
    }

    @Test
    public void forceQuoteMustEncloseFieldWithSeparator() throws Exception {
        CipherLineFileWriter writer = new CipherLineFileWriter(
            BaseCipher.getCipher(CONFIG, true), ",".getBytes(), QuoteEncloseMode.FORCE);
        File file = newFile("force.data");
        writer.nextFile(file.getPath());
        writer.writeLine(new String[]{"a,b", "c"});
        writer.finishLastFile();
        writer.close();

        String line = readFirstRecord(file);
        Assert.assertEquals("\"a,b\",\"c\"", line);
        // 与导入侧相同的拆分语义 字段数必须正确
        String[] values = FileUtil.split(line, ",", false, 2, false);
        Assert.assertEquals("a,b", values[0]);
        Assert.assertEquals("c", values[1]);
    }

    @Test
    public void autoQuoteMustEncloseSpecialField() throws Exception {
        CipherLineFileWriter writer = new CipherLineFileWriter(
            BaseCipher.getCipher(CONFIG, true), ",".getBytes(), QuoteEncloseMode.AUTO);
        File file = newFile("auto.data");
        writer.nextFile(file.getPath());
        writer.writeLine(new String[]{"plain", "a,b", "x\"y"});
        writer.finishLastFile();
        writer.close();

        String line = readFirstRecord(file);
        Assert.assertEquals("plain,\"a,b\",\"x\"\"y\"", line);
        String[] values = FileUtil.split(line, ",", false, 3, false);
        Assert.assertEquals("plain", values[0]);
        Assert.assertEquals("a,b", values[1]);
        Assert.assertEquals("x\"y", values[2]);
    }

    @Test
    public void readerMustReadCompleteRecord() throws Exception {
        CipherLineFileWriter writer = new CipherLineFileWriter(
            BaseCipher.getCipher(CONFIG, true), ",".getBytes(), QuoteEncloseMode.FORCE);
        File file = newFile("valid.data");
        writer.nextFile(file.getPath());
        writer.writeLine(new String[]{"hello", "world"});
        writer.writeLine(new String[]{"second", "row"});
        writer.finishLastFile();
        writer.close();

        ProducerExecutionContext context = newContext();
        CipherLineReader reader = new CipherLineReader(context,
            Collections.singletonList(file), 0,
            BaseCipher.getCipher(CONFIG, false),
            MyWorkerPool.createRingBuffer(BatchLineEvent::new));
        reader.run();
        Assert.assertEquals(2, reader.getCurrentFileLineCount().get());
        Assert.assertNull(context.getException());
    }

    @Test
    public void truncatedRecordMustFail() throws Exception {
        CipherLineFileWriter writer = new CipherLineFileWriter(
            BaseCipher.getCipher(CONFIG, true), ",".getBytes(), QuoteEncloseMode.FORCE);
        File file = newFile("valid.data");
        writer.nextFile(file.getPath());
        writer.writeLine(new String[]{"hello", "world"});
        writer.finishLastFile();
        writer.close();

        // 截断最后3个字节 模拟文件传输不完整
        byte[] all = Files.readAllBytes(file.toPath());
        File truncated = newFile("truncated.data");
        Files.write(truncated.toPath(), java.util.Arrays.copyOfRange(all, 0, all.length - 3));

        ProducerExecutionContext context = newContext();
        CipherLineReader reader = new CipherLineReader(context,
            Collections.singletonList(truncated), 0,
            BaseCipher.getCipher(CONFIG, false),
            MyWorkerPool.createRingBuffer(BatchLineEvent::new));
        try {
            reader.run();
            Assert.fail("Truncated record must fail");
        } catch (Exception e) {
            // 期望异常
        }
        Assert.assertNotNull(context.getException());
    }
}
