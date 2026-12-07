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
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

/**
 * 断点文件必须先完整校验再使用 残缺/非法内容不能导致启动崩溃
 */
public class HistoryParseTest {

    private static final File DIR = new File("test-out/history-parse");

    private static File newFile(String name, String content) throws Exception {
        if (!DIR.exists() && !DIR.mkdirs()) {
            throw new IllegalStateException("cannot create dir");
        }
        File file = new File(DIR, name);
        Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
        return file;
    }

    @AfterClass
    public static void cleanUp() {
        if (DIR.exists()) {
            File[] files = DIR.listFiles();
            if (files != null) {
                for (File file : files) {
                    file.delete();
                }
            }
            DIR.delete();
        }
        File parent = DIR.getParentFile();
        if (parent != null) {
            parent.delete();
        }
    }

    private static ProducerExecutionContext parse(File file) {
        ProducerExecutionContext context = new ProducerExecutionContext();
        context.setHistoryFileAndParse(file.getPath());
        return context;
    }

    @Test
    public void validCheckpointRestored() throws Exception {
        File file = newFile("valid", "some context\n3\n5\n");
        ProducerExecutionContext context = parse(file);
        Assert.assertEquals("some context", context.getContextString());
        Assert.assertEquals(3, context.getNextFileIndex());
        Assert.assertEquals(5, context.getNextBlockIndex());
        Assert.assertEquals(file.getPath(), context.getHistoryFile());
    }

    @Test
    public void truncatedCheckpointIgnored() throws Exception {
        ProducerExecutionContext context = parse(newFile("truncated", "some context\n"));
        Assert.assertEquals(0, context.getNextFileIndex());
        Assert.assertEquals(0, context.getNextBlockIndex());
    }

    @Test
    public void negativeCheckpointIgnored() throws Exception {
        ProducerExecutionContext context = parse(newFile("negative", "some context\n-1\n0\n"));
        Assert.assertEquals(0, context.getNextFileIndex());
        Assert.assertEquals(0, context.getNextBlockIndex());
    }

    @Test
    public void garbageCheckpointIgnored() throws Exception {
        ProducerExecutionContext context = parse(newFile("garbage", "some context\nnot-a-number\n0\n"));
        Assert.assertEquals(0, context.getNextFileIndex());
        Assert.assertEquals(0, context.getNextBlockIndex());
    }
}
