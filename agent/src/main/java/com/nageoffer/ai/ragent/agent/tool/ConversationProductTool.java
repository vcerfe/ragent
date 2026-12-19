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

package com.nageoffer.ai.ragent.agent.tool;

import com.nageoffer.ai.ragent.agent.memory.ShoppingContext;
import com.nageoffer.ai.ragent.agent.trace.AgentToolBodyTracer;
import com.nageoffer.ai.ragent.framework.exception.ClientException;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.Map;

public record ConversationProductTool(boolean present) implements AgentTool {
    static final String PRESENT = "present_products";
    static final String LOOKUP = "conversation_fact_lookup";

    @Override
    public String getName() {
        return present ? PRESENT : LOOKUP;
    }

    @Override
    public boolean isReadOnly() {
        return !present;
    }

    @Override
    public String getDescription() {
        return present ? "展示商品前按答复顺序一次提交完整清单。references 传 证据号:编码,证据号:编码。"
                + "款证据填 spuCode，配置证据填 skuCode。只接受本次 search_product 的证据，不下单。"
                : "回查本会话历史。batch 和 position 均从 1 开始，返回该次实际展示字段。"
                + "或传 evidence 查询某个工具证据，offset 从 0 开始每页 5 条。不可用来回答实时价格库存。";
    }

    @Override
    public Map<String,Object> getParameters() {
        var number = Map.of("type","integer");
        var string = Map.of("type","string");
        if (present) return Map.of("type","object","properties",Map.of("references",string),
                "required",List.of("references"),"additionalProperties",false);
        return Map.of("type","object","properties",Map.of("batch",number,"position",number,
                "evidence",string,"offset",number),"additionalProperties",false);
    }

    @Override
    public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
        return AgentToolBodyTracer.trace(this,param,() -> Mono.fromCallable(() -> {
            var run = ShoppingContext.from(param.getRuntimeContext());
            if (run==null) return ToolResultBlock.error("缺少会话运行信息");
            Map<String,Object> args = param.getInput();
            try {
                String result = present ? run.present(String.valueOf(args.get("references"))) :
                        run.lookup(number(args,"batch"),number(args,"position"),(String)args.get("evidence"),
                                number(args,"offset"));
                return ToolResultBlock.text(result);
            } catch (ClientException | NumberFormatException ex) {
                return ToolResultBlock.error(ex.getMessage());
            }
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    private int number(Map<String,Object> args,String key) {
        return Integer.parseInt(String.valueOf(args.getOrDefault(key,0)));
    }
}
