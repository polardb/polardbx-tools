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

import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.RFC4180Parser;
import com.opencsv.RFC4180ParserBuilder;
import org.junit.Assert;
import org.junit.Test;

import java.io.StringReader;

/**
 * 单线程导入与通用导入管线必须使用相同的解析语义
 * RFC4180Parser不处理反斜杠转义 \N不会被吞掉
 */
public class DirectImportParseTest {

    private String[] parseLine(String line) throws Exception {
        RFC4180Parser parser = new RFC4180ParserBuilder().withSeparator('|').build();
        CSVReader reader = new CSVReaderBuilder(new StringReader(line))
            .withKeepCarriageReturn(true)
            .withCSVParser(parser).build();
        return reader.readNext();
    }

    @Test
    public void nullEscMustBePreserved() throws Exception {
        String[] values = parseLine("\\N|abc");
        Assert.assertEquals("\\N", values[0]);
        Assert.assertEquals("abc", values[1]);
    }

    @Test
    public void quotedSeparatorFieldMustStayOneField() throws Exception {
        String[] values = parseLine("\"a|b\"|c");
        Assert.assertEquals(2, values.length);
        Assert.assertEquals("a|b", values[0]);
        Assert.assertEquals("c", values[1]);
    }

    @Test
    public void embeddedQuoteMustBeUnescaped() throws Exception {
        String[] values = parseLine("\"say \"\"hi\"\"\"|x");
        Assert.assertEquals("say \"hi\"", values[0]);
        Assert.assertEquals("x", values[1]);
    }
}
