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

import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.ModelCallEndEvent;
import io.agentscope.core.event.ModelCallStartEvent;
import io.agentscope.core.event.ToolResultStartEvent;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.Span;

import java.util.List;
import java.util.concurrent.TimeUnit;

/** 只记录决策枚举和执行统计。任务标识、需求以及证据正文不进入指标。 */
final class DispatchTrace {
    private final Span span;
    private final ExpertPlan plan;
    private int started;
    private int maxRounds;
    private long toolCalls;
    private long inputTokens;
    private long outputTokens;
    private boolean completeUsage = true;

    DispatchTrace(Span span, ExpertPlan plan) {
        this.span = span;
        this.plan = plan;
        span.setAttribute("ragent.dispatch.accepted", true);
        span.setAttribute(AttributeKey.stringArrayKey("ragent.dispatch.reasons"),
                plan.dispatchReasons().stream().sorted().map(Enum::name).toList());
        span.setAttribute("ragent.dispatch.estimated_rounds", plan.estimatedRounds());
        span.setAttribute("ragent.dispatch.task_count", plan.tasks().size());
    }

    synchronized Expert start(ExpertPlan.Task task) {
        span.setAttribute("ragent.dispatch.expert_count", ++started);
        return new Expert(plan.tasks().indexOf(task));
    }

    void complete(List<ExpertPlan.Result> reports) {
        for (int i = 0; i < reports.size(); i++) {
            if ("skipped".equals(reports.get(i).status())) {
                span.addEvent("ragent.expert", attributes(i, "skipped").build());
            }
        }
    }

    private AttributesBuilder attributes(int index, String status) {
        return Attributes.builder().put("index", index).put("role", plan.tasks().get(index).role()).put("status", status);
    }

    private synchronized void aggregate(Expert expert) {
        maxRounds = Math.max(maxRounds, expert.rounds);
        toolCalls += expert.calls;
        inputTokens += expert.input;
        outputTokens += expert.output;
        completeUsage &= expert.usageComplete();
        span.setAttribute("ragent.dispatch.actual_rounds", maxRounds);
        span.setAttribute("ragent.dispatch.tool_call_count", toolCalls);
        span.setAttribute("ragent.dispatch.usage_complete", completeUsage);
        span.setAttribute("ragent.dispatch.input_tokens", inputTokens);
        span.setAttribute("ragent.dispatch.output_tokens", outputTokens);
    }

    final class Expert {
        private final int index;
        private final long start = System.nanoTime();
        private boolean inBatch;
        private int rounds;
        private int calls;
        private long input;
        private long output;
        private boolean hasUsage = true;
        private boolean modelPending;

        private Expert(int index) {
            this.index = index;
        }

        // 同一模型回复中的多个工具共享一轮。只返回文字的最终回复仅计入用量。
        synchronized void observe(AgentEvent event) {
            if (event instanceof ModelCallStartEvent) {
                modelPending = true;
            } else if (event instanceof ModelCallEndEvent end) {
                modelPending = false;
                inBatch = false;
                var usage = end.getUsage();
                if (usage == null) {
                    hasUsage = false;
                } else {
                    input += usage.getInputTokens();
                    output += usage.getOutputTokens();
                }
            } else if (event instanceof ToolResultStartEvent) {
                if (!inBatch) rounds++;
                inBatch = true;
                calls++;
            }
        }

        private boolean usageComplete() {
            return hasUsage && !modelPending;
        }

        synchronized void finish(String status) {
            span.addEvent("ragent.expert", attributes(index, status)
                    .put("execution_ms", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
                    .put("actual_rounds", rounds).put("tool_call_count", calls)
                    .put("usage_complete", usageComplete()).put("input_tokens", input).put("output_tokens", output).build());
            aggregate(this);
        }
    }
}
