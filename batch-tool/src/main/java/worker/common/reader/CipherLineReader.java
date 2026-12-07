/*
 * Copyright [2013-2021], Alibaba Group Holding Limited
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package worker.common.reader;

import com.lmax.disruptor.RingBuffer;
import model.ProducerExecutionContext;
import model.encrypt.AeadFileCipher;
import model.encrypt.BaseCipher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import util.IOUtil;
import worker.common.BatchLineEvent;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.PushbackInputStream;
import java.nio.ByteBuffer;
import java.util.List;

public class CipherLineReader extends FileBufferedBatchReader {
    private static final Logger logger = LoggerFactory.getLogger(CipherLineReader.class);

    private final BaseCipher cipher;
    private PushbackInputStream inputStream;
    private final ByteBuffer byteBuffer;
    private AeadFileCipher aeadCipher;

    public CipherLineReader(ProducerExecutionContext context,
                            List<File> fileList, int fileIndex,
                            BaseCipher cipher,
                            RingBuffer<BatchLineEvent> ringBuffer) {
        super(context, fileList, ringBuffer);
        this.cipher = cipher;
        this.localProcessingFileIndex = fileIndex;
        this.byteBuffer = ByteBuffer.allocate(4);
    }

    @Override
    protected void init() {
        try {
            PushbackInputStream in = new PushbackInputStream(
                new BufferedInputStream(new FileInputStream(getLocalFile().getPath())),
                AeadFileCipher.HEADER_LEN);
            byte[] head = new byte[AeadFileCipher.HEADER_LEN];
            int n = 0;
            while (n < head.length) {
                int r = in.read(head, n, head.length - n);
                if (r == -1) {
                    break;
                }
                n += r;
            }
            if (n >= AeadFileCipher.MAGIC.length && AeadFileCipher.isAeadHeader(head, n)) {
                if (n < head.length) {
                    throw new IllegalStateException("Truncated encrypted file header in "
                        + getLocalFile().getName());
                }
                byte[] salt = AeadFileCipher.parseSalt(head);
                this.aeadCipher = AeadFileCipher.forDecrypting(cipher.getEncryptionConfig(), salt);
            } else if (n > 0) {
                // 旧格式无文件头 回退已读字节
                in.unread(head, 0, n);
            }
            this.inputStream = in;
        } catch (FileNotFoundException e) {
            throw new IllegalArgumentException(e.getMessage());
        } catch (IOException e) {
            throw new IllegalArgumentException(e.getMessage());
        }
    }

    @Override
    protected void readData() {
        try {
            String line;
            if (context.isWithHeader()) {
                readLine();
            }
            while ((line = readLine()) != null) {
                appendToLineBuffer(line);
            }
            emitLineBuffer();
            logger.info("{} 读取完毕，读取行数：{}", getLocalFile().getPath(),
                currentFileLineCount.get());
        } catch (IOException e) {
            logger.error(e.getMessage());
        } finally {
            IOUtil.close(inputStream);
        }
    }

    private String readLine() throws IOException {
        if (aeadCipher != null) {
            return readAeadLine();
        }
        int i = inputStream.read();
        if (i == -1) {
            return null;
        }
        byte b1 = (byte) i;
        int len;
        if (b1 >= 0) {
            // short length
            byteBuffer.put(b1).put(readByte());
            byteBuffer.flip();
            len = byteBuffer.getShort();
        } else {
            // int length（写入侧以负数形式存储，需取反）
            byteBuffer.put(b1).put(readByte()).put(readByte()).put(readByte());
            byteBuffer.flip();
            len = -byteBuffer.getInt();
        }
        byteBuffer.clear();
        if (len <= 0 || len > AeadFileCipher.MAX_RECORD_LEN) {
            throw new IllegalStateException("Invalid record length: " + len
                + " in file " + getLocalFile().getName());
        }
        byte[] data = new byte[len];
        readFully(data);
        byte[] decryptedData;
        try {
            decryptedData = cipher.decrypt(data);
        } catch (Exception e) {
            logger.error("Failed to decrypted file {}: {}",
                getLocalFile().getName(), e.getMessage());
            throw new RuntimeException(e);
        }
        // todo charset
        return new String(decryptedData);
    }

    private String readAeadLine() throws IOException {
        int first = inputStream.read();
        if (first == -1) {
            return null;
        }
        byte[] lenBytes = new byte[4];
        lenBytes[0] = (byte) first;
        readFully(lenBytes, 1);
        int len = ByteBuffer.wrap(lenBytes).getInt();
        if (len <= AeadFileCipher.TAG_LEN || len > AeadFileCipher.MAX_RECORD_LEN) {
            throw new IllegalStateException("Invalid record length: " + len
                + " in file " + getLocalFile().getName());
        }
        byte[] data = new byte[len];
        readFully(data);
        byte[] plain;
        try {
            plain = aeadCipher.decrypt(data);
        } catch (Exception e) {
            logger.error("Failed to decrypted file {}: {}",
                getLocalFile().getName(), e.getMessage());
            throw new RuntimeException(e);
        }
        return new String(plain);
    }

    /**
     * 精确读满len个字节
     * 提前遇到EOF说明文件被截断 必须报错而不是解出错误数据
     */
    private void readFully(byte[] data) throws IOException {
        readFully(data, 0);
    }

    private void readFully(byte[] data, int offset) throws IOException {
        int read = offset;
        while (read < data.length) {
            int n = inputStream.read(data, read, data.length - read);
            if (n == -1) {
                throw new IllegalStateException("Truncated record: expected " + data.length
                    + " bytes but only " + read + " available in file " + getLocalFile().getName());
            }
            read += n;
        }
    }

    private byte readByte() throws IOException {
        int i = inputStream.read();
        if (i == -1) {
            throw new IllegalStateException("Expect more data in current state");
        }
        return (byte) i;
    }

    @Override
    protected void beforePublish() {
        context.getEmittedDataCounter().getAndIncrement();
    }

    @Override
    protected void close() {
        IOUtil.close(inputStream);
    }
}

