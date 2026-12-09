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

package model.encrypt;

import model.config.EncryptionConfig;
import org.bouncycastle.crypto.InvalidCipherTextException;
import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.engines.AESEngine;
import org.bouncycastle.crypto.modes.GCMBlockCipher;
import org.bouncycastle.crypto.params.AEADParameters;
import org.bouncycastle.crypto.params.KeyParameter;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;

/**
 * 按行加密文件的 v2 格式：AES-256-GCM + 每文件随机 salt
 * 解决 v1（AES-CBC + 零填充 + 全零 IV）的三个问题：尾部 0x00 被截断、同前缀密文相同、无法检测篡改
 *
 * 文件头 16 字节: MAGIC(4) | version(1) | algo(1) | salt(8) | reserved(2)
 * 记录: int 正数长度(4) | 密文+16字节认证标签
 * 记录 nonce = salt(8) | 记录序号(4)，同一文件内唯一；文件间 salt 随机，避免同密钥下 nonce 复用
 */
public final class AeadFileCipher {

    public static final byte[] MAGIC = {'B', 'T', 'E', '2'};
    public static final int HEADER_LEN = 16;
    public static final int TAG_LEN = 16;
    public static final int MAX_RECORD_LEN = 128 * 1024 * 1024;

    private static final int VERSION = 1;
    private static final int ALGO_AES_GCM = 1;
    private static final int SALT_LEN = 8;
    private static final int TAG_BITS = TAG_LEN * 8;
    private static final int NONCE_LEN = SALT_LEN + 4;
    private static final byte[] AAD = MAGIC;

    private final byte[] key;
    private final byte[] salt;
    private final boolean encrypting;
    private long recordIndex = 0;

    private AeadFileCipher(EncryptionConfig config, byte[] salt, boolean encrypting) {
        this.key = sha256(config.getKey().getBytes(StandardCharsets.UTF_8));
        this.salt = salt;
        this.encrypting = encrypting;
    }

    public static AeadFileCipher forEncrypting(EncryptionConfig config) {
        byte[] salt = new byte[SALT_LEN];
        new SecureRandom().nextBytes(salt);
        return new AeadFileCipher(config, salt, true);
    }

    public static AeadFileCipher forDecrypting(EncryptionConfig config, byte[] salt) {
        return new AeadFileCipher(config, salt, false);
    }

    public static boolean isAeadHeader(byte[] buf, int len) {
        if (len < MAGIC.length) {
            return false;
        }
        for (int i = 0; i < MAGIC.length; i++) {
            if (buf[i] != MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    public byte[] createHeader() {
        ByteBuffer header = ByteBuffer.allocate(HEADER_LEN);
        header.put(MAGIC);
        header.put((byte) VERSION);
        header.put((byte) ALGO_AES_GCM);
        header.put(salt);
        header.putShort((short) 0);
        return header.array();
    }

    /**
     * 校验文件头并取出 salt
     */
    public static byte[] parseSalt(byte[] header) {
        if (header.length < HEADER_LEN || !isAeadHeader(header, header.length)) {
            throw new IllegalArgumentException("Not an AEAD encrypted file");
        }
        int version = header[MAGIC.length] & 0xFF;
        if (version != VERSION) {
            throw new IllegalArgumentException("Unsupported encrypted file version: " + version);
        }
        int algo = header[MAGIC.length + 1] & 0xFF;
        if (algo != ALGO_AES_GCM) {
            throw new IllegalArgumentException("Unsupported encrypted file algorithm: " + algo);
        }
        byte[] salt = new byte[SALT_LEN];
        System.arraycopy(header, MAGIC.length + 2, salt, 0, SALT_LEN);
        return salt;
    }

    public byte[] encrypt(byte[] plainText) {
        try {
            GCMBlockCipher cipher = newCipher();
            byte[] out = new byte[cipher.getOutputSize(plainText.length)];
            int len = cipher.processBytes(plainText, 0, plainText.length, out, 0);
            len += cipher.doFinal(out, len);
            recordIndex++;
            return out;
        } catch (InvalidCipherTextException e) {
            throw new IllegalStateException("Encrypt failed: " + e.getMessage(), e);
        }
    }

    public byte[] decrypt(byte[] crypto) throws InvalidCipherTextException {
        if (crypto.length < TAG_LEN) {
            throw new InvalidCipherTextException("Cipher text shorter than auth tag");
        }
        GCMBlockCipher cipher = newCipher();
        byte[] out = new byte[cipher.getOutputSize(crypto.length)];
        int len = cipher.processBytes(crypto, 0, crypto.length, out, 0);
        len += cipher.doFinal(out, len);
        recordIndex++;
        if (len == out.length) {
            return out;
        }
        byte[] result = new byte[len];
        System.arraycopy(out, 0, result, 0, len);
        return result;
    }

    private GCMBlockCipher newCipher() {
        GCMBlockCipher cipher = new GCMBlockCipher(new AESEngine());
        byte[] nonce = new byte[NONCE_LEN];
        System.arraycopy(salt, 0, nonce, 0, SALT_LEN);
        nonce[SALT_LEN] = (byte) (recordIndex >>> 24);
        nonce[SALT_LEN + 1] = (byte) (recordIndex >>> 16);
        nonce[SALT_LEN + 2] = (byte) (recordIndex >>> 8);
        nonce[SALT_LEN + 3] = (byte) recordIndex;
        cipher.init(encrypting, new AEADParameters(new KeyParameter(key), TAG_BITS, nonce, AAD));
        return cipher;
    }

    private static byte[] sha256(byte[] data) {
        SHA256Digest digest = new SHA256Digest();
        digest.update(data, 0, data.length);
        byte[] out = new byte[digest.getDigestSize()];
        digest.doFinal(out, 0);
        return out;
    }
}
