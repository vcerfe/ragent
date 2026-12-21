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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** 只允许依赖先声明的节点。每个执行器只订阅一次，结果可供多个后继读取。 */
record ExpertPlan(List<Task> tasks, Set<Reason> dispatchReasons, int estimatedRounds) {
    static final int MAX_TASKS = 6;
    static final int DEEP_ROUNDS = 3;
    static final List<String> PARAMETERS = List.of("dispatchReasons", "estimatedRounds", "tasks");
    private static final int PARALLELISM = 3;
    private static final Set<String> FIELDS = Set.of("key", "role", "demands", "dependsOn");

    enum Reason {
        PARALLEL_SPEEDUP, CONTEXT_ISOLATION, DEEP_REASONING
    }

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
        if (parameters == null || !parameters.keySet().equals(Set.copyOf(PARAMETERS))) {
            throw new IllegalArgumentException("派发必须且只能提交 dispatchReasons、estimatedRounds、tasks，无明确收益请直接调工具");
        }
        if (!(parameters.get("tasks") instanceof List<?> rows)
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
        if (!(parameters.get("dispatchReasons") instanceof List<?> reasons) || reasons.isEmpty()) {
            throw new IllegalArgumentException("dispatchReasons 至少需要一项派发理由，无明确收益请直接调工具");
        }
        var selected = EnumSet.noneOf(Reason.class);
        for (Object value : reasons) {
            if (!(value instanceof String name)) throw new IllegalArgumentException("派发理由必须为枚举名称");
            Reason reason;
            try {
                reason = Reason.valueOf(name);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("dispatchReasons 包含未知的派发理由");
            }
            if (!selected.add(reason)) throw new IllegalArgumentException("dispatchReasons 不得重复");
        }
        if (!(parameters.get("estimatedRounds") instanceof Number number)
                || number.intValue() < 1 || number.doubleValue() != number.intValue()) {
            throw new IllegalArgumentException("estimatedRounds 必须为正整数，取单项任务预计工具交互轮数的最大值");
        }
        int rounds = number.intValue();
        if (selected.contains(Reason.DEEP_REASONING) && rounds < DEEP_ROUNDS) {
            throw new IllegalArgumentException("DEEP_REASONING 要求单项任务预计至少 " + DEEP_ROUNDS + " 轮");
        }
        if (selected.contains(Reason.PARALLEL_SPEEDUP) && (rounds < 2 || !canOverlap(tasks))) {
            throw new IllegalArgumentException("PARALLEL_SPEEDUP 需要可并行的独立探索任务，单轮并行请直接调工具");
        }
        return new ExpertPlan(List.copyOf(tasks), Set.copyOf(selected), rounds);
    }

    // 声明顺序已是拓扑序。相邻节点间没有中间节点，缺少直接依赖就代表两者可并行。
    private static boolean canOverlap(List<Task> tasks) {
        for (int i = 1; i < tasks.size(); i++) {
            if (!tasks.get(i).dependsOn().contains(tasks.get(i - 1).key())) return true;
        }
        return false;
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
