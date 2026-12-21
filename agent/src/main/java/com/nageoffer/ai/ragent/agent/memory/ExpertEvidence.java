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

package com.nageoffer.ai.ragent.agent.memory;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** 一次专家执行的业务来源。只采集工具实际返回的标识，不从任务描述或模型结论提取依据。 */
public final class ExpertEvidence {
    // 兼容 H20-W、P1004-S2 等带数字的商城编码，中文标点和汉字可直接紧邻编码。
    private static final Pattern CODE = Pattern.compile(
            "(?<![a-zA-Z0-9_-])(?=[A-Z0-9_-]*[0-9])[A-Z][A-Z0-9]*(?:[-_][A-Z0-9]+)*(?![a-zA-Z0-9_-])");
    private static final Pattern REF = Pattern.compile("#(\\d+)");
    private static final Pattern ORDER_IN_LIST = Pattern.compile("订单(?:号)?[\\s:：]*(\\d{15,20})(?!\\d)");
    private static final Pattern LONG_ID = Pattern.compile("(?<![#a-zA-Z0-9])\\d{15,20}(?![a-zA-Z0-9])");
    private static final List<String> LINE_FIELDS = List.of("orderNo", "skuCode", "afterSaleNo");

    public record Source(String tool, String ref, List<String> codes, List<String> references) {
    }

    private final List<Source> observations = new ArrayList<>();

    synchronized void observe(String tool, String ref, Iterable<JsonNode> items, String level) {
        Set<String> codes = new LinkedHashSet<>();
        Set<String> references = new LinkedHashSet<>();
        String displayKey = "SKU".equals(level) ? "skuCode" : "spuCode";
        for (JsonNode item : items) {
            if (item.hasNonNull("spuCode")) codes.add(item.get("spuCode").asText());
            if (item.hasNonNull("skuCode")) codes.add(item.get("skuCode").asText());
            if ("search_product".equals(tool) && item.hasNonNull(displayKey)) {
                references.add(ref + ":" + item.get(displayKey).asText());
            }
        }
        observations.add(new Source(tool, ref, List.copyOf(codes), List.copyOf(references)));
    }

    /** 订单明细用白名单字段，列表、物流等纯文本回执仅摘取编码，不转发地址和电话。 */
    public synchronized void trade(String tool, Object lines, List<String> text) {
        Set<String> codes = new LinkedHashSet<>();
        if (lines instanceof List<?> rows) {
            for (Object row : rows) {
                if (row instanceof Map<?, ?> fields) {
                    for (String key : LINE_FIELDS) {
                        if (fields.get(key) instanceof String id) codes.add(id);
                    }
                }
            }
        } else {
            for (String line : text) {
                CODE.matcher(line).results().forEach(match -> codes.add(match.group()));
                ORDER_IN_LIST.matcher(line).results().forEach(match -> codes.add(match.group(1)));
            }
        }
        observations.add(new Source(tool, null, List.copyOf(codes), List.of()));
    }

    public synchronized List<Source> sources() {
        return List.copyOf(observations);
    }

    public static List<String> unknown(String summary, List<Source> sources) {
        Set<String> known = new LinkedHashSet<>();
        for (Source source : sources) {
            known.addAll(source.codes());
            if (source.ref() != null) known.add("#" + source.ref());
        }
        Set<String> mentioned = new LinkedHashSet<>();
        CODE.matcher(summary).results().forEach(match -> mentioned.add(match.group()));
        REF.matcher(summary).results().forEach(match -> mentioned.add(match.group()));
        LONG_ID.matcher(summary).results().forEach(match -> mentioned.add(match.group()));
        mentioned.removeAll(known);
        return List.copyOf(mentioned);
    }
}
