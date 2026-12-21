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

import com.nageoffer.ai.ragent.agent.memory.ExpertEvidence.Source;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** 只允许依赖先声明的节点。每个执行器只订阅一次，结果可供多个后继读取。 */
record ExpertPlan(List<Task> tasks) {
    static final int MAX_TASKS = 6;
    private static final int PARALLELISM = 3;
    private static final Set<String> FIELDS = Set.of("key", "role", "demands", "dependsOn");

    record Task(String key, String role, String demands, List<String> dependsOn) {
    }

    record Ready(Task task, List<Result> inputs) {
    }

    record Result(String key, String role, String status, String summary,
                  List<Source> sources, List<String> unverifiedIds) {
        static Result problem(Task task, String status, String reason) {
            return new Result(task.key(), task.role(), status, reason, List.of(), List.of());
        }

        boolean completed() {
            return "completed".equals(status);
        }
    }

    static ExpertPlan parse(Map<String, Object> parameters, Set<String> roles) {
        if (parameters == null || !parameters.keySet().equals(Set.of("tasks"))
                || !(parameters.get("tasks") instanceof List<?> rows)
                || rows.isEmpty() || rows.size() > MAX_TASKS) {
            throw new IllegalArgumentException("tasks 需要 1 至 " + MAX_TASKS + " 项任务");
        }
        List<Task> tasks = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (Object row : rows) {
            if (!(row instanceof Map<?, ?> fields) || !FIELDS.containsAll(fields.keySet())) {
                throw new IllegalArgumentException("任务只接受 key、role、demands、dependsOn");
            }
            String key = required(fields, "key");
            String role = required(fields, "role");
            if (!roles.contains(role)) throw new IllegalArgumentException("专家角色未注册");
            List<String> deps = new ArrayList<>();
            if (fields.containsKey("dependsOn")) {
                if (!(fields.get("dependsOn") instanceof List<?> keys)) {
                    throw new IllegalArgumentException("dependsOn 必须是任务标识数组");
                }
                for (Object dependency : keys) {
                    if (!(dependency instanceof String id) || !seen.contains(id) || deps.contains(id)) {
                        throw new IllegalArgumentException("依赖只能引用前面任务的 key，且不能重复");
                    }
                    deps.add(id);
                }
            }
            if (!seen.add(key)) throw new IllegalArgumentException("任务 key 不能重复");
            tasks.add(new Task(key, role, required(fields, "demands"), List.copyOf(deps)));
        }
        return new ExpertPlan(List.copyOf(tasks));
    }

    private static String required(Map<?, ?> fields, String name) {
        if (fields.get(name) instanceof String value && !value.isBlank()) return value.strip();
        throw new IllegalArgumentException("任务字段 " + name + " 需要非空文本");
    }

    Mono<List<Result>> execute(Function<Ready, Mono<Result>> worker) {
        return Mono.defer(() -> {
            Map<String, Sinks.One<Result>> signals = new HashMap<>();
            tasks.forEach(t -> signals.put(t.key(), Sinks.one()));
            // 等待前置结果不占并发名额，不能让排在依赖后面的独立查询被阻塞。
            return Flux.fromIterable(tasks)
                    .flatMap(t -> Flux.fromIterable(t.dependsOn())
                            .concatMap(id -> signals.get(id).asMono())
                            .collectList().map(inputs -> new Ready(t, inputs)))
                    .flatMap(ready -> {
                        Task task = ready.task();
                        Mono<Result> result = ready.inputs().stream().allMatch(Result::completed)
                                ? worker.apply(ready)
                                : Mono.just(Result.problem(task, "skipped", "前置任务未通过，未启动"));
                        return result.doOnNext(value -> signals.get(task.key()).emitValue(value,
                                Sinks.EmitFailureHandler.FAIL_FAST));
                    }, PARALLELISM)
                    .collectMap(Result::key)
                    .map(results -> tasks.stream().map(t -> results.get(t.key())).toList());
        });
    }
}
