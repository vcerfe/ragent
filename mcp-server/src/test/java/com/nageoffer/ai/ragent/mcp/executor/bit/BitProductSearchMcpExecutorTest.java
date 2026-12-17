/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.nageoffer.ai.ragent.mcp.executor.bit;

import org.junit.jupiter.api.Test;

import com.nageoffer.ai.ragent.mcp.dao.mapper.ProductMapper;
import com.nageoffer.ai.ragent.mcp.dao.mapper.ProductSkuMapper;
import com.nageoffer.ai.ragent.mcp.dao.result.SkuDetailResult;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import java.math.BigDecimal;
import java.util.Map;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.*;

/**
 * 截断了要在抬头说出来，模型才不会把部分结果当成全部
 */
class BitProductSearchMcpExecutorTest {

    @Test
    void structuredQuotePreservesSkuAndExactPrice() {
        var skus = mock(ProductSkuMapper.class);
        var item = new SkuDetailResult();
        item.setSpuName("降噪耳机");
        item.setSpuCode("H20");
        item.setSkuCode("H20-W");
        item.setPrice(new BigDecimal("649.00"));
        item.setCategory("耳机音频");
        item.setSpecs("{\"颜色\":\"白色\"}");
        item.setSpuSpecs("{}");
        item.setStock(3);
        item.setStatus("在售");
        when(skus.selectDetails(List.of(),List.of("H20-W"),false,41)).thenReturn(List.of(item));
        var tool = new BitProductSearchMcpExecutor(mock(ProductMapper.class),skus).searchProductToolSpecification();
        var result = tool.callHandler().apply(null,new CallToolRequest("search_product",Map.of("skuCodes","H20-W"),Map.of()));
        assertFalse(result.isError());
        var page = (Map<?,?>)result.structuredContent();
        assertEquals("SKU", page.get("level"));
        assertEquals("CNY", page.get("currency"));
        assertEquals(List.of(item),page.get("items"));
    }

    @Test
    void filtersBeforePaginationUsingServerMetadata() {
        var products = mock(ProductMapper.class);
        var tool = new BitProductSearchMcpExecutor(products,mock(ProductSkuMapper.class)).searchProductToolSpecification();
        var result = tool.callHandler().apply(null,new CallToolRequest("search_product",Map.of("category","耳机音频",
                "maxPrice",700,"offset",10),Map.of("com.nageoffer.ragent/excludeInEar",true)));
        assertFalse(result.isError());
        verify(products).selectSummaries("耳机音频",null,List.of(),null,new BigDecimal("700"),false,10,10,true);
        assertEquals("SPU",((Map<?,?>)result.structuredContent()).get("level"));
    }

    @Test
    void headerReportsTotalOnlyWhenTruncated() {
        assertEquals("【命中 3 款】", BitProductSearchMcpExecutor.spuHeader(3, 3));
        assertEquals("【共 163 款，列出前 20 款】", BitProductSearchMcpExecutor.spuHeader(20, 163));
    }
}
