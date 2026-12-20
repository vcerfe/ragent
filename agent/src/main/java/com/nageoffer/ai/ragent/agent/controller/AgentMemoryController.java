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

package com.nageoffer.ai.ragent.agent.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.nageoffer.ai.ragent.agent.config.ConditionalOnAgentEngine;
import com.nageoffer.ai.ragent.agent.memory.MemoryLedger;
import com.nageoffer.ai.ragent.agent.memory.ShoppingContext;
import com.nageoffer.ai.ragent.framework.context.UserContext;
import com.nageoffer.ai.ragent.framework.convention.Result;
import com.nageoffer.ai.ragent.framework.web.Results;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@ConditionalOnAgentEngine
@RequiredArgsConstructor
@RequestMapping("/agent/v1")
public class AgentMemoryController {
    private final MemoryLedger ledger;
    private final ShoppingContext context;

    @GetMapping("/memories")
    public Result<Map<String,?>> list() {
        return Results.success(ledger.list(UserContext.getUserId()));
    }

    @PostMapping("/memories")
    public Result<MemoryLedger.Receipt> create(@RequestBody MemoryLedger.Change request) {
        return Results.success(ledger.change(UserContext.getUserId(),null,"ADD",request));
    }

    @PatchMapping("/memories/{id}")
    public Result<MemoryLedger.Receipt> update(@PathVariable String id,@RequestBody MemoryLedger.Change request) {
        return Results.success(ledger.change(UserContext.getUserId(),id,"UPDATE",request));
    }

    @DeleteMapping("/memories/{id}")
    public Result<MemoryLedger.Receipt> delete(@PathVariable String id,@RequestParam long version,
                                               @RequestParam String requestId) {
        var request = new MemoryLedger.Change(requestId,version,null,null,null);
        return Results.success(ledger.change(UserContext.getUserId(),id,"DELETE",request));
    }

    @PostMapping("/memories/{id}/reinforce")
    public Result<MemoryLedger.Receipt> reinforce(@PathVariable String id,
                                                  @RequestBody MemoryLedger.Reinforcement request) {
        return Results.success(ledger.reinforce(UserContext.getUserId(), id, request));
    }

    @PostMapping("/memory-proposals/{id}/decision")
    public Result<MemoryLedger.Receipt> decide(@PathVariable String id,@RequestBody MemoryLedger.Decision request) {
        return Results.success(ledger.decide(UserContext.getUserId(),id,request));
    }

    @GetMapping("/conversations/{id}/context")
    public Result<Map<String,Object>> view(@PathVariable String id) {
        return Results.success(context.view(UserContext.getUserId(),id));
    }

    @GetMapping("/conversations/{id}/batches/{number}")
    public Result<JsonNode> batch(@PathVariable String id,@PathVariable int number) {
        return Results.success(context.batch(UserContext.getUserId(),id,number));
    }
}
