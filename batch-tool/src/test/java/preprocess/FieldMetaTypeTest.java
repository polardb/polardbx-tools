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

import model.config.EncryptionConfig;
import model.config.EncryptionMode;
import model.db.FieldMetaInfo;
import org.junit.Assert;
import org.junit.Test;

/**
 * BLOB族类型必须归入BINARY
 * 此前tinyblob/mediumblob/longblob被归为OTHER 绕过二进制值处理
 */
public class FieldMetaTypeTest {

    private FieldMetaInfo typeOf(String typeStr) {
        FieldMetaInfo fieldMetaInfo = new FieldMetaInfo();
        fieldMetaInfo.setName("col");
        fieldMetaInfo.setType(typeStr);
        return fieldMetaInfo;
    }

    @Test
    public void blobFamilyMustBeBinary() {
        Assert.assertEquals(FieldMetaInfo.Type.BINARY, typeOf("blob").getType());
        Assert.assertEquals(FieldMetaInfo.Type.BINARY, typeOf("tinyblob").getType());
        Assert.assertEquals(FieldMetaInfo.Type.BINARY, typeOf("mediumblob").getType());
        Assert.assertEquals(FieldMetaInfo.Type.BINARY, typeOf("longblob").getType());
        Assert.assertEquals(FieldMetaInfo.Type.BINARY, typeOf("varbinary").getType());
        Assert.assertEquals(FieldMetaInfo.Type.BINARY, typeOf("BLOB").getType());
    }

    @Test
    public void nonBinaryTypesUnchanged() {
        Assert.assertEquals(FieldMetaInfo.Type.STRING, typeOf("varchar").getType());
        Assert.assertEquals(FieldMetaInfo.Type.INT, typeOf("bigint").getType());
        Assert.assertEquals(FieldMetaInfo.Type.DATE, typeOf("datetime").getType());
    }
}
