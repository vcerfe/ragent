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

import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.List;
import java.util.regex.Pattern;

/** 每个字段都有原始发言来源。预算、排除与选中仅属于一笔业务。 */
final class ShoppingProgress {
    private static final Pattern BUDGET = Pattern.compile(
            "(?:预算(?:改成|改为|调整到|是|为|上限)?|改成|改为|调整到|不超过)\\s*(\\d+(?:\\.\\d{1,2})?)\\s*元");
    private static final Pattern ORDER = Pattern.compile("(?:订单号|订单编号)\\s*[:：]?\\s*([a-zA-Z0-9-]+)");
    private static final List<String> CATEGORIES = List.of("耳机","手机","平板","电脑","智能手表","配件");

    static ObjectNode apply(ObjectNode previous, String message, String question) {
        ObjectNode data = previous.deepCopy();
        String subject = null;
        String category = null;
        String scene = null;
        for (String clause : question.split("(?<=[，,。；;？?\\n])")) {
            if (clause.matches(".*(退货|售后|没声音|退款|维修|换货|坏了).*")) scene = "售后";
            if (clause.matches(".*(给朋友|帮朋友|送人|送给|给家人).*")) subject = "赠礼";
            else if (clause.matches(".*(我自己|给自己|本人|自用).*")) subject = "本人";
            for (String candidate : CATEGORIES) if (clause.contains(candidate)) category = candidate;
            if (clause.matches(".*(帮我挑|再买|另外买|帮朋友挑|重新选).*")) scene = "选购";
        }
        var order = ORDER.matcher(question);
        String orderRef = order.find() ? order.group(1) : null;
        boolean newOrder = changed(data,"orderRef",orderRef);
        if (newOrder || changed(data,"subject",subject) || changed(data,"category",category)
                || changed(data,"scene",scene) || changed(data,"orderHint",orderRef)
                || question.matches(".*(另买|另外买|重新选|换一件).*")) {
            data.removeAll();
        }
        if (!data.has("workId")) {
            data.put("workId",message);
            put(data,"scene",scene==null ? "选购" : scene,message);
            put(data,"subject",subject==null ? "本人" : subject,message);
        }
        if (category!=null) put(data,"category",category,message);
        if (orderRef!=null) put(data,"orderHint",orderRef,message);
        for (String clause : question.split("(?<=[，,。；;？?\\n])")) {
            if (isQuestion(clause)) continue;
            var budget = BUDGET.matcher(clause);
            if (budget.find()) put(data,"budget",budget.group(1),message);
            if (clause.contains("取消预算")) forget(data,"budget");
            if (clause.matches(".*(入耳式也可以|可以接受入耳式|不限佩戴方式|不再参考入耳式限制).*")) {
                put(data,"wear","允许入耳式",message);
            } else if (clause.matches(".*(不要|拒绝|不接受|排除)入耳式.*")) {
                put(data,"wear","排除入耳式",message);
            }
            if (clause.contains("取消选择")) forget(data,"selected");
            if (clause.matches(".*(已|过|试了).*") && clause.contains("重新配对")
                    && !clause.matches(".*(没|未|不曾).*")) put(data,"pairedAgain","已尝试",message);
        }
        return data;
    }

    private static boolean isQuestion(String clause) {
        return clause.matches(".*(吗|是不是|多少|之前|当时|如果|假如|\\?|？).*");
    }

    private static boolean changed(ObjectNode data,String field,String value) {
        return value!=null && data.has(field) && !value.equals(data.path(field).asText());
    }

    static void put(ObjectNode data,String field,String value,String source) {
        data.put(field,value);
        data.withObject("/sources").put(field,source);
    }

    private static void forget(ObjectNode data,String field) {
        data.remove(field);
        data.withObject("/sources").remove(field);
    }
}
