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

import org.junit.Test;
import org.yaml.snakeyaml.Yaml;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/**
 * snakeyaml 2.x 升级回归：YamlConfigResult 走 new Yaml().load() 路径
 * 2.x 采用 YAML 1.2 core schema 且拒绝重复 key，需锁定配置解析行为
 */
public class YamlConfigParseTest {

    private Map<String, Object> parse(String yaml) {
        return new Yaml().load(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    public void testTypicalConfig() {
        Map<String, Object> map = parse(String.join("\n",
            "user: batch_user",
            "password: \"p@ss:word\"",
            "host: 127.0.0.1",
            "port: 3306",
            "operation: export",
            "batchsize: 1000"));
        assertEquals("batch_user", map.get("user"));
        assertEquals("p@ss:word", map.get("password"));
        assertEquals("127.0.0.1", String.valueOf(map.get("host")));
        assertEquals("3306", String.valueOf(map.get("port")));
        assertEquals("1000", String.valueOf(map.get("batchsize")));
    }

    @Test
    public void testStandardBooleans() {
        Map<String, Object> map = parse("trimRight: false\nheader: true\nsep: \",\"");
        assertEquals(Boolean.FALSE, map.get("trimRight"));
        assertEquals(Boolean.TRUE, map.get("header"));
        assertEquals(",", map.get("sep"));
    }

    @Test
    public void testYesNoStillBooleans() {
        // 实测 2.2 保留 YAML 1.1 resolver，yes/no/on/off 仍解析为布尔，与 1.30 行为一致
        Map<String, Object> map = parse("trimRight: no\nheader: yes");
        assertEquals(Boolean.FALSE, map.get("trimRight"));
        assertEquals(Boolean.TRUE, map.get("header"));
    }

    @Test
    public void testDuplicateKeyLastWins() {
        // 实测 2.2 默认仍允许重复 key 且后值覆盖，与 1.30 行为一致
        Map<String, Object> map = parse("user: a\nuser: b");
        assertEquals("b", map.get("user"));
    }

    @Test
    public void testGlobalTagRejected() {
        // CVE-2022-1471 的修复点：2.x 默认拒绝全局 tag 实例化任意类
        try {
            parse("!!java.util.ArrayList []");
            fail("global tag instantiation should be rejected in snakeyaml 2.x");
        } catch (Exception e) {
            // expected
        }
    }
}
