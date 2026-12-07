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
import org.bouncycastle.crypto.BufferedBlockCipher;
import org.bouncycastle.crypto.engines.SM4Engine;
import org.bouncycastle.crypto.paddings.PKCS7Padding;
import org.bouncycastle.crypto.paddings.PaddedBufferedBlockCipher;
import org.bouncycastle.crypto.params.KeyParameter;

/**
 * 国密sm4算法（ECB/PKCS7）
 * 使用 BC 轻量级 API 而非 JCE：shade 后的未签名 fat jar 在 JDK17+ 上
 * 会因 JCE provider 文件校验失败导致 SM4 不可用
 */
public class Sm4Cipher extends BaseCipher {

    private final BufferedBlockCipher cipher;

    public Sm4Cipher(EncryptionConfig encryptionConfig, boolean encrypting) {
        super(encryptionConfig, encrypting);
        byte[] key = new byte[KEY_LENGTH];
        byte[] inputKey = encryptionConfig.getKey().getBytes();
        System.arraycopy(inputKey, 0, key, 0, Math.min(inputKey.length, key.length));
        this.cipher = new PaddedBufferedBlockCipher(new SM4Engine(), new PKCS7Padding());
        cipher.init(encrypting, new KeyParameter(key));
    }

    @Override
    protected byte[] innerEncrypt(byte[] plainText) throws Exception {
        byte[] crypto = new byte[cipher.getOutputSize(plainText.length)];
        int len = cipher.processBytes(plainText, 0, plainText.length, crypto, 0);
        len += cipher.doFinal(crypto, len);
        if (len == crypto.length) {
            return crypto;
        }
        byte[] result = new byte[len];
        System.arraycopy(crypto, 0, result, 0, len);
        return result;
    }

    @Override
    protected byte[] innerDecrypt(byte[] crypto, int offset, int length) throws Exception {
        byte[] output = new byte[cipher.getOutputSize(length)];
        int len = cipher.processBytes(crypto, offset, length, output, 0);
        len += cipher.doFinal(output, len);
        byte[] result = new byte[len];
        System.arraycopy(output, 0, result, 0, len);
        return result;
    }

    @Override
    public void reset() {
        cipher.reset();
    }
}
