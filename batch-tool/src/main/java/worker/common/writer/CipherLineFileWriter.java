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

package worker.common.writer;

import model.config.EncryptionMode;
import model.config.GlobalVar;
import model.config.QuoteEncloseMode;
import model.encrypt.AeadFileCipher;
import model.encrypt.BaseCipher;
import util.FileUtil;
import util.IOUtil;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.List;

/**
 * 基于按行加密的文件写入
 * 采用字符计数法
 */
public class CipherLineFileWriter implements IFileWriter {

    private FileChannel appendChannel = null;
    private final BaseCipher cipher;
    private final ByteBuffer byteBuffer;
    private final byte[] separator;
    private final QuoteEncloseMode quoteEncloseMode;
    private final List<byte[]> specialCharList;
    private final boolean aeadMode;
    private AeadFileCipher aeadCipher;

    public CipherLineFileWriter(BaseCipher cipher,
                                byte[] separator, QuoteEncloseMode quoteEncloseMode) {
        this.cipher = cipher;
        this.byteBuffer = ByteBuffer.allocateDirect(GlobalVar.DEFAULT_DIRECT_BUFFER_SIZE_PER_WORKER);
        this.separator = separator;
        this.quoteEncloseMode = quoteEncloseMode;
        this.specialCharList = new ArrayList<>();
        specialCharList.add(separator);
        specialCharList.add(FileUtil.CR_BYTE);
        specialCharList.add(FileUtil.LF_BYTE);
        specialCharList.add(FileUtil.DOUBLE_QUOTE_BYTE);
        this.aeadMode = cipher.getEncryptionConfig().getEncryptionMode() == EncryptionMode.AES_CBC;
    }

    @Override
    public void nextFile(String fileName) {
        flushBuffer();
        IOUtil.close(appendChannel);
        this.appendChannel = IOUtil.createEmptyFileAndOpenChannel(fileName);
        if (aeadMode) {
            aeadCipher = AeadFileCipher.forEncrypting(cipher.getEncryptionConfig());
            ByteBuffer header = ByteBuffer.wrap(aeadCipher.createHeader());
            try {
                while (header.hasRemaining()) {
                    appendChannel.write(header);
                }
            } catch (Exception e) {
                throw new RuntimeException("Failed to write encrypted file header", e);
            }
        }
    }

    @Override
    public void writeLine(String[] values) {
        if (values == null || values.length == 0) {
            throw new IllegalArgumentException("Values are empty");
        }
        try {
            ByteArrayOutputStream os = new ByteArrayOutputStream(values.length * 16);
            appendValue(os, values[0].getBytes());
            for (int i = 1; i < values.length; i++) {
                os.write(separator);
                appendValue(os, values[i].getBytes());
            }
            byte[] data = os.toByteArray();
            byte[] crypto;
            int headerLen;
            if (aeadMode) {
                crypto = aeadCipher.encrypt(data);
                headerLen = 4;
            } else {
                crypto = cipher.encrypt(data);
                // 使用2字节或者4字节表示长度
                headerLen = crypto.length <= 0x0FFF ? 2 : 4;
            }
            if (byteBuffer.remaining() < crypto.length + headerLen) {
                flushBuffer();
            }
            if (byteBuffer.remaining() < crypto.length + headerLen) {
                // 单条记录超过缓冲区容量，直接写文件
                ByteBuffer record = ByteBuffer.allocate(crypto.length + headerLen);
                writeRecordHeader(record, crypto.length);
                record.put(crypto);
                record.flip();
                while (record.hasRemaining()) {
                    appendChannel.write(record);
                }
            } else {
                writeRecordHeader(byteBuffer, crypto.length);
                byteBuffer.put(crypto);
            }

        } catch (Exception e) {
            e.printStackTrace();
            throw new RuntimeException(e);
        }

    }

    /**
     * 按引号模式写入字段值
     * 解密后的行由 FileUtil.split 按相同语义还原字段
     * 含分隔符的字段必须被引号包围 否则解密后会被拆成多列
     */
    private void appendValue(ByteArrayOutputStream os, byte[] value) throws IOException {
        switch (quoteEncloseMode) {
        case FORCE:
            FileUtil.writeToByteArrayStreamWithQuote(os, value);
            break;
        case AUTO:
            if (FileUtil.containsSpecialBytes(value, specialCharList)) {
                FileUtil.writeToByteArrayStreamWithQuote(os, value);
            } else {
                FileUtil.writeToByteArrayStream(os, value);
            }
            break;
        default:
            FileUtil.writeToByteArrayStream(os, value);
            break;
        }
    }

    /**
     * 将缓冲区中剩余的记录写入文件并清空缓冲区
     */
    private void flushBuffer() {
        if (byteBuffer.position() == 0) {
            return;
        }
        byteBuffer.flip();
        try {
            while (byteBuffer.hasRemaining()) {
                appendChannel.write(byteBuffer);
            }
        } catch (Exception e) {
            e.printStackTrace();
            throw new RuntimeException(e);
        }
        byteBuffer.clear();
    }

    private void writeRecordHeader(ByteBuffer byteBuffer, int length) {
        if (aeadMode) {
            // v2 固定使用 4 字节正数长度
            byteBuffer.putInt(length);
            return;
        }
        writeHeader(byteBuffer, length);
    }

    private void writeHeader(ByteBuffer byteBuffer, int length) {
        if (length < 0) {
            throw new IllegalArgumentException("Length cannot be negative");
        }
        if (length <= 0x0FFF) {
            byteBuffer.putShort((short) length);
            return;
        }
        byteBuffer.putInt(-length);
    }

    @Override
    public boolean produceByBlock() {
        return false;
    }

    @Override
    public void finishLastFile() {
        flushBuffer();
    }

    @Override
    public void close() {
        flushBuffer();
    }
}
