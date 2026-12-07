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

package model.config;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Objects;

public class EncryptionConfig {

    public static final EncryptionConfig NONE = new EncryptionConfig(EncryptionMode.NONE, "");

    private final EncryptionMode encryptionMode;
    private final String key;
    private final byte[] initVector;    // for future use

    public EncryptionConfig(EncryptionMode encryptionMode, String key) {
        this.encryptionMode = encryptionMode;
        this.key = key;
        this.initVector = null;
    }

    public static EncryptionConfig parse(String encryptionModeStr, String key) {
        EncryptionMode encryptionMode = EncryptionMode.fromString(encryptionModeStr);
        if (encryptionMode == EncryptionMode.NONE) {
            return NONE;
        }
        return new EncryptionConfig(encryptionMode, key);
    }

    public EncryptionMode getEncryptionMode() {
        return encryptionMode;
    }

    public String getKey() {
        return key;
    }

    @Override
    public String toString() {
        if (this.encryptionMode == EncryptionMode.NONE) {
            return "Non-encrypted";
        }
        return "{" +
            "encryptionMode=" + encryptionMode +
            ", keyHash='" + keyHash() + '\'' +
            '}';
    }

    /**
     * 只输出密钥指纹，避免日志泄露明文密钥；
     * 指纹变化仍可用于断点文件的上下文比对
     */
    private String keyHash() {
        if (key == null) {
            return "null";
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(8);
            for (int i = 0; i < 4; i++) {
                sb.append(String.format("%02x", digest[i]));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            return "unknown";
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        EncryptionConfig that = (EncryptionConfig) o;
        if (encryptionMode == EncryptionMode.NONE && encryptionMode == that.encryptionMode) {
            return true;
        }
        return encryptionMode == that.encryptionMode && key.equals(that.key) && Arrays.equals(initVector,
            that.initVector);
    }

    @Override
    public int hashCode() {
        if (this.encryptionMode == EncryptionMode.NONE) {
            return this.encryptionMode.hashCode();
        }
        int result = Objects.hash(encryptionMode, key);
        result = 31 * result + Arrays.hashCode(initVector);
        return result;
    }
}
