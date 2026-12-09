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

import com.alibaba.fastjson2.JSONObject;
import model.config.CompressMode;
import model.config.FileFormat;
import model.config.QuoteEncloseMode;
import model.db.FieldMetaInfo;
import model.db.TableFieldMetaInfo;
import model.db.TableTopology;
import org.junit.Assert;
import org.junit.Test;
import worker.export.BaseExportWorker;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 脱敏不应依赖引号模式
 * 默认的FORCE模式此前会绕过脱敏导出原值
 */
public class ExportMaskingModeTest {

    private static final String RAW_PHONE = "13800001234";
    private static final String MASKED_PHONE = "*******1234";

    private static TableFieldMetaInfo buildMeta() {
        FieldMetaInfo nameField = new FieldMetaInfo();
        nameField.setName("c_phone");
        nameField.setType(FieldMetaInfo.Type.STRING);
        nameField.setIndex(0);
        TableFieldMetaInfo tableFieldMetaInfo = new TableFieldMetaInfo();
        tableFieldMetaInfo.setFieldMetaInfoList(Collections.singletonList(nameField));
        return tableFieldMetaInfo;
    }

    private static Map<String, JSONObject> buildMaskConfig() {
        JSONObject hidingConfig = new JSONObject();
        hidingConfig.put("type", "hiding");
        hidingConfig.put("show_end", 4);
        Map<String, JSONObject> maskerMap = new HashMap<>();
        maskerMap.put("c_phone", hidingConfig);
        return maskerMap;
    }

    private static class TestExportWorker extends BaseExportWorker {
        TestExportWorker(QuoteEncloseMode quoteEncloseMode) {
            super(null, "customer", new TableTopology("customer"), buildMeta(),
                ",", quoteEncloseMode, CompressMode.NONE, FileFormat.NONE);
        }

        @Override
        public void run() {
        }

        @Override
        protected void emitBatchData() {
        }

        @Override
        protected void dealWithRemainData() {
        }

        @Override
        protected String getExportSql() {
            return "";
        }

        String writeValue(byte[] value) throws Exception {
            ByteArrayOutputStream os = new ByteArrayOutputStream();
            writeFieldValue(os, value, 0);
            return new String(os.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private String writeOneValue(BaseExportWorker worker) throws Exception {
        return ((TestExportWorker) worker).writeValue(RAW_PHONE.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void forceModeMustMask() throws Exception {
        TestExportWorker worker = new TestExportWorker(QuoteEncloseMode.FORCE);
        worker.putDataMaskerMap(buildMaskConfig());
        String output = writeOneValue(worker);
        Assert.assertEquals("\"" + MASKED_PHONE + "\"", output);
        Assert.assertFalse(output.contains(RAW_PHONE));
    }

    @Test
    public void noneModeMustMask() throws Exception {
        TestExportWorker worker = new TestExportWorker(QuoteEncloseMode.NONE);
        worker.putDataMaskerMap(buildMaskConfig());
        String output = writeOneValue(worker);
        Assert.assertEquals(MASKED_PHONE, output);
        Assert.assertFalse(output.contains(RAW_PHONE));
    }

    @Test
    public void autoModeMustMask() throws Exception {
        TestExportWorker worker = new TestExportWorker(QuoteEncloseMode.AUTO);
        worker.putDataMaskerMap(buildMaskConfig());
        String output = writeOneValue(worker);
        Assert.assertEquals(MASKED_PHONE, output);
        Assert.assertFalse(output.contains(RAW_PHONE));
    }
}
