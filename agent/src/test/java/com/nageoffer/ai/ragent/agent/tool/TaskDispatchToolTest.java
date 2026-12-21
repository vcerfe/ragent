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

import com.nageoffer.ai.ragent.agent.config.AgentProperties;
import com.nageoffer.ai.ragent.agent.confirm.AgentConfirmDenialMiddleware;
import com.nageoffer.ai.ragent.agent.memory.AgentMemoryProperties;
import com.nageoffer.ai.ragent.agent.memory.ExpertEvidence;
import com.nageoffer.ai.ragent.agent.memory.ShoppingContext;
import com.nageoffer.ai.ragent.agent.skill.AgentSkillMaskingMiddleware;
import com.nageoffer.ai.ragent.agent.skill.AgentSkillProperties;
import com.nageoffer.ai.ragent.agent.tool.AgentToolCatalog.McpToolBinding;
import com.nageoffer.ai.ragent.agent.tool.ExpertPlan.Result;
import com.nageoffer.ai.ragent.rag.core.skill.AgentSkillRegistry;
import com.nageoffer.ai.ragent.rag.service.KnowledgeSearchFacade;
import io.agentscope.core.ReActAgent;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.ConfirmResult;
import io.agentscope.core.event.RequireUserConfirmEvent;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolCallState;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.ChatUsage;
import io.agentscope.core.model.Model;
import io.agentscope.core.tool.ToolCallParam;
import io.agentscope.core.tool.mcp.McpClientWrapper;
import io.agentscope.core.tool.mcp.McpMeta;
import io.agentscope.core.util.JsonUtils;
import io.modelcontextprotocol.spec.McpSchema;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskDispatchToolTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final String ORDER = "2134714523548942336";
    private static final Map<String, Object> ARGS = Map.of("orderNo", ORDER);

    private final Model model = mock(Model.class);
    private final McpClientWrapper client = mock(McpClientWrapper.class);
    private final AgentToolCatalog catalog = new AgentToolCatalog(mock(KnowledgeSearchFacade.class), null, null,
            new AgentMemoryProperties(), null, mock(AgentSkillRegistry.class), new AgentSkillProperties());
    private final ShoppingContext.Run run = mock(ShoppingContext.Run.class);
    private final AgentToolExecutionFacts facts = new AgentToolExecutionFacts("team", Clock.systemUTC());

    private AgentToolCatalog.ResolvedCatalog snapshot() {
        when(client.getName()).thenReturn("mall");
        return new AgentToolCatalog.ResolvedCatalog("知识", null, List.of(
                binding("query_order", true, false), binding("query_logistics", true, true),
                binding("cancel_order", false, true), binding("search_product", true, false)),
                List.of(), List.of());
    }

    private McpToolBinding binding(String name, boolean readOnly, boolean confirm) {
        var tool = McpSchema.Tool.builder().name(name).description(name)
                .inputSchema(new McpSchema.JsonSchema("object", Map.of(), List.of(), null, null, null)).build();
        return new McpToolBinding(name, name, name, Map.of("type", "object", "properties", Map.of()),
                readOnly, confirm, new AgentMcpClients.RemoteTool(tool, client));
    }

    private TaskDispatchTool dispatch(AgentToolCatalog.ResolvedCatalog snapshot) {
        return dispatch(snapshot, new AgentProperties());
    }

    private TaskDispatchTool dispatch(AgentToolCatalog.ResolvedCatalog snapshot, AgentProperties properties) {
        when(model.getModelName()).thenReturn("test");
        when(run.forExpert(anyString(), eq(false))).thenAnswer(invocation -> {
            var child = mock(ShoppingContext.Run.class);
            when(child.evidence()).thenReturn(new ExpertEvidence());
            when(child.expertContext(false)).thenReturn("");
            return child;
        });
        return new TaskDispatchTool(model, properties,
                (allowed, masked) -> catalog.expertToolkit(snapshot, allowed, masked));
    }

    private RuntimeContext runtime() {
        return RuntimeContext.builder().userId("buyer").sessionId("conversation")
                .put(ShoppingContext.Run.class, run)
                .put(McpMeta.class, new McpMeta(AgentMcpMeta.ofUser("buyer")))
                .put(AgentSkillMaskingMiddleware.MASKED_TOOLS_ATTRIBUTE, Set.of())
                .put(AgentToolExecutionFacts.RUNTIME_CONTEXT_KEY, facts).build();
    }

    private Map<String, Object> task(String key, String... deps) {
        return Map.of("key", key, "role", "trade_agent", "demands", "核实订单" + key, "dependsOn", List.of(deps));
    }

    private ToolCallParam request(RuntimeContext context, List<?> tasks) {
        return request(context, plan(tasks, 1, "CONTEXT_ISOLATION"));
    }

    private Map<String, Object> plan(List<?> tasks, Number rounds, String... reasons) {
        return Map.of("tasks", tasks, "estimatedRounds", rounds, "dispatchReasons", List.of(reasons));
    }

    private ToolCallParam request(RuntimeContext context, Map<String, Object> input) {
        return ToolCallParam.builder().runtimeContext(context).input(input)
                .toolUseBlock(ToolUseBlock.builder().id("d").name("task_dispatch").input(input).build()).build();
    }

    @Test
    void requiresDeclaredBenefitsAndChecksThemBeforeCreatingExperts() {
        var tool = dispatch(snapshot());
        assertThat(tool.getDescription()).contains("优先自行执行", "至少 3 轮", "单轮并行直接调工具");
        assertThat(tool.getParameters().get("required")).isEqualTo(List.of("dispatchReasons", "estimatedRounds", "tasks"));
        assertThat(JsonUtils.getJsonCodec().toJson(tool.getParameters()))
                .contains("PARALLEL_SPEEDUP", "CONTEXT_ISOLATION", "DEEP_REASONING");
        var one = List.of(task("a"));
        var two = List.of(task("a"), task("b"));
        for (Map<String, Object> input : List.of(Map.<String, Object>of("tasks", one),
                plan(one, 1), plan(one, 2, "UNKNOWN"), plan(one, 3, "DEEP_REASONING", "DEEP_REASONING"),
                plan(one, 0, "CONTEXT_ISOLATION"), plan(one, 3.5, "DEEP_REASONING"),
                plan(one, 2, "DEEP_REASONING"), plan(two, 2, "DEEP_REASONING", "CONTEXT_ISOLATION"),
                plan(one, 3, "PARALLEL_SPEEDUP"), plan(two, 1, "PARALLEL_SPEEDUP"),
                plan(List.of(task("a"), task("b", "a"), task("c", "b")), 3, "PARALLEL_SPEEDUP"))) {
            assertThat(tool.callAsync(request(runtime(), input)).block(WAIT).getState())
                    .as("拒绝 %s", input).isEqualTo(ToolResultState.ERROR);
        }
        verify(run, never()).forExpert(anyString(), eq(false));
        verify(model, never()).stream(anyList(), any(), any());
    }

    @Test
    void acceptsEachBenefitIndependentlyAndAllowsParallelBranchesAfterOneRoot() {
        var roles = Set.of("trade_agent");
        var one = List.of(task("a"));
        assertThat(ExpertPlan.parse(plan(one, 1, "CONTEXT_ISOLATION"), roles).estimatedRounds()).isOne();
        assertThat(ExpertPlan.parse(plan(one, 3, "DEEP_REASONING"), roles).estimatedRounds()).isEqualTo(3);
        var branch = List.of(task("a"), task("b", "a"), task("c", "a"));
        assertThat(ExpertPlan.parse(plan(branch, 2, "PARALLEL_SPEEDUP"), roles).tasks()).hasSize(3);
        assertThat(ExpertPlan.parse(plan(branch, 3, "DEEP_REASONING", "PARALLEL_SPEEDUP"), roles)
                .dispatchReasons()).hasSize(2);
    }

    @Test
    void refusesInvalidPlanBeforeStartingAnyWork() {
        var tool = dispatch(snapshot());
        for (var invalid : List.of(List.of(), List.of(task("x"), task("x")), List.of(task("x", "x")),
                List.of(task("x", "z"), task("z", "x")), List.of(task("x"), task("y", "x", "x")),
                List.of(task("x"), Map.of("key", "z", "role", "admin", "demands", "重设权限")),
                List.of(Map.of("key", "z", "role", "trade_agent", "demands", "查询", "userId", "other")),
                List.of(task("a"), task("b"), task("c"), task("d"), task("e"), task("f"), task("g")))) {
            assertThat(tool.callAsync(request(runtime(), invalid)).block(WAIT).getState()).isEqualTo(ToolResultState.ERROR);
        }
        verify(run, never()).forExpert(anyString(), eq(false));
        var props = new AgentProperties();
        props.setExperts(Map.of("writer", new AgentProperties.Expert("越权", List.of("cancel_order"), true)));
        assertThatThrownBy(() -> new TaskDispatchTool(model, props, (a, b) -> null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void enforcesReadOnlyPermissionAndCurrentSkillMaskEvenForDirectCalls() {
        var snapshot = snapshot();
        var expert = catalog.expertToolkit(snapshot, Set.of("query_order", "query_logistics",
                "search_product", "cancel_order", "load_skill", "task_dispatch", "present_products", "flush_memory"),
                Set.of("search_product"));
        assertThat(expert.getToolNames()).containsExactly("query_order");
        var tool = dispatch(snapshot);
        var context = runtime();
        context.put(AgentSkillMaskingMiddleware.MASKED_TOOLS_ATTRIBUTE, Set.of("query_order"));
        assertThat(tool.callAsync(request(context, List.of(task("a")))).block(WAIT).getState())
                .isEqualTo(ToolResultState.ERROR);
        var noMask = RuntimeContext.builder().userId("buyer").sessionId("conversation")
                .put(ShoppingContext.Run.class, run).build();
        assertThat(tool.callAsync(request(noMask, List.of(task("a")))).block(WAIT).getState())
                .isEqualTo(ToolResultState.ERROR);
        verify(model, never()).stream(anyList(), any(), any());
    }

    @Test
    void sharedDependenciesRunOnceAndDoNotOccupyAWorkerWhileWaiting() throws Exception {
        var plan = ExpertPlan.parse(plan(List.of(task("a"), task("b", "a"), task("c", "a"),
                task("d", "b", "c"), task("e"), task("f")), 2, "PARALLEL_SPEEDUP"), Set.of("trade_agent"));
        var started = new ArrayList<String>();
        Sinks.One<Void> gate = Sinks.one();
        var work = plan.execute(ready -> {
            String key = ready.task().key();
            started.add(key);
            assertThat(ready.inputs()).extracting(Result::key).containsExactlyElementsOf(ready.task().dependsOn());
            return gate.asMono().thenReturn(new Result(key, "trade_agent", "completed", "", List.of(), List.of()));
        }).toFuture();
        assertThat(started).containsExactly("a", "e", "f");
        gate.tryEmitEmpty();
        assertThat(work.get(5, TimeUnit.SECONDS)).extracting(Result::key).containsExactly("a", "b", "c", "d", "e", "f");
        assertThat(started).containsExactlyInAnyOrder("a", "b", "c", "d", "e", "f");
    }

    @Test
    void onlyThreeIndependentNodesStartBeforeCapacityIsReleased() throws Exception {
        var plan = ExpertPlan.parse(plan(List.of(task("a"), task("b"), task("c"),
                task("d"), task("e"), task("f")), 2, "PARALLEL_SPEEDUP"), Set.of("trade_agent"));
        var started = new ArrayList<String>();
        Sinks.One<Void> gate = Sinks.one();
        var work = plan.execute(ready -> {
            started.add(ready.task().key());
            return gate.asMono().thenReturn(Result.problem(ready.task(), "failed", "此项无结果"));
        }).toFuture();
        assertThat(started).containsExactly("a", "b", "c");
        gate.tryEmitEmpty();
        assertThat(work.get(5, TimeUnit.SECONDS)).hasSize(6);
    }

    @Test
    void countsOnlyObservedIdentifiersAsEvidence() {
        var evidence = new ExpertEvidence();
        evidence.trade("query_order", null, List.of("订单 " + ORDER + " | 地址 单元楼 13801234567"));
        assertThat(evidence.sources().get(0).codes()).containsExactly(ORDER);
        assertThat(ExpertEvidence.unknown("订单 " + ORDER + " 报价 649 元，H20-W #111 订单 2134714523548942337",
                evidence.sources())).containsExactlyInAnyOrder("H20-W", "#111", "2134714523548942337");
    }

    private Flux<ChatResponse> call(String name, Map<String, Object> args) {
        var block = ToolUseBlock.builder().id("call-" + name).name(name).input(args)
                .content(JsonUtils.getJsonCodec().toJson(args)).build();
        return Flux.just(ChatResponse.builder().finishReason("tool_calls").content(List.of(block)).build());
    }

    private Flux<ChatResponse> answer(String text) {
        return Flux.just(ChatResponse.builder().finishReason("stop")
                .content(List.of(TextBlock.builder().text(text).build())).build());
    }

    private Mono<McpSchema.CallToolResult> reply(String text) {
        return Mono.just(McpSchema.CallToolResult.builder().addTextContent(text).isError(false).build());
    }

    @Test
    void mainCanQueryDirectlyAfterARejectedShallowDispatch() {
        var snapshot = snapshot();
        var tools = catalog.buildToolkit(snapshot);
        tools.registerAgentTool(dispatch(snapshot));
        when(client.callTool(eq("query_order"), anyMap(), anyMap())).thenReturn(reply("订单 " + ORDER + " 待发货"));
        var turns = new AtomicInteger();
        when(model.stream(anyList(), any(), any())).thenAnswer(invocation -> {
            List<Msg> messages = invocation.getArgument(0);
            var results = messages.stream().flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream()).toList();
            return switch (turns.incrementAndGet()) {
                case 1 -> call("task_dispatch", plan(List.of(task("a")), 2, "DEEP_REASONING"));
                case 2 -> {
                    assertThat(results).singleElement().satisfies(error -> {
                        assertThat(error.getState()).isEqualTo(ToolResultState.ERROR);
                        assertThat(((TextBlock) error.getOutput().get(0)).getText()).contains("至少 3 轮");
                    });
                    yield call("query_order", ARGS);
                }
                default -> answer(((TextBlock) results.get(results.size() - 1).getOutput().get(0)).getText());
            };
        });
        try (var main = ReActAgent.builder().name("shop").model(model).sysPrompt(TaskDispatchTool.POLICY)
                .toolkit(tools).build()) {
            var answer = main.call(List.of(new UserMessage("查订单 " + ORDER)), runtime()).block(WAIT);
            assertThat(answer.getTextContent()).contains(ORDER, "待发货");
            verify(run, never()).forExpert(anyString(), eq(false));
            verify(client).callTool(eq("query_order"), eq(ARGS), anyMap());
        }
    }

    @Test
    void tracesObservedBatchesSeparatelyFromEstimatesCallsAndFinalText() {
        var tool = dispatch(snapshot());
        when(client.callTool(eq("query_order"), anyMap(), anyMap())).thenReturn(reply("订单 " + ORDER));
        var turn = new AtomicInteger();
        when(model.stream(anyList(), any(), any())).thenAnswer(invocation -> {
            var response = ChatResponse.builder().usage(ChatUsage.builder().inputTokens(10).outputTokens(2).build());
            int n = turn.incrementAndGet();
            if (n == 3) return Flux.just(response.finishReason("stop")
                    .content(List.of(TextBlock.builder().text("订单 " + ORDER).build())).build());
            var first = ToolUseBlock.builder().id("order-" + n).name("query_order").input(ARGS).build();
            var second = ToolUseBlock.builder().id("more").name("query_order").input(ARGS).build();
            return Flux.just(response.finishReason("tool_calls")
                    .content(n == 1 ? List.of(first, second) : List.of(first)).build());
        });
        var processor = mock(SpanProcessor.class);
        when(processor.isEndRequired()).thenReturn(true);
        when(processor.shutdown()).thenReturn(CompletableResultCode.ofSuccess());
        GlobalOpenTelemetry.resetForTest();
        try (var provider = SdkTracerProvider.builder().addSpanProcessor(processor).build()) {
            GlobalOpenTelemetry.set(OpenTelemetrySdk.builder().setTracerProvider(provider).build());
            var parent = provider.get("test").spanBuilder("batch").startSpan();
            try (var ignored = parent.makeCurrent()) {
                var input = plan(List.of(task("a")), 3, "DEEP_REASONING");
                var result = tool.callAsync(request(runtime(), input)).block(WAIT);
                assertThat(result.getState()).as("%s", result.getOutput()).isEqualTo(ToolResultState.SUCCESS);
                var ended = ArgumentCaptor.forClass(ReadableSpan.class);
                verify(processor).onEnd(ended.capture());
                var span = ended.getValue().toSpanData();
                assertThat(span.getName()).isEqualTo("execute_tool task_dispatch");
                var data = span.getAttributes();
                assertThat(data.get(AttributeKey.stringArrayKey("ragent.dispatch.reasons"))).containsExactly("DEEP_REASONING");
                assertThat(data.get(AttributeKey.longKey("ragent.dispatch.estimated_rounds"))).isEqualTo(3);
                assertThat(data.get(AttributeKey.longKey("ragent.dispatch.actual_rounds"))).isEqualTo(2);
                assertThat(data.get(AttributeKey.longKey("ragent.dispatch.expert_count"))).isOne();
                assertThat(data.get(AttributeKey.longKey("ragent.dispatch.tool_call_count"))).isEqualTo(3);
                assertThat(data.get(AttributeKey.longKey("ragent.dispatch.input_tokens"))).isEqualTo(30);
                assertThat(data.get(AttributeKey.longKey("ragent.dispatch.output_tokens"))).isEqualTo(6);
                assertThat(span.getEvents()).singleElement().satisfies(event -> {
                    assertThat(event.getAttributes().get(AttributeKey.stringKey("status"))).isEqualTo("completed");
                    assertThat(event.getAttributes().get(AttributeKey.longKey("execution_ms"))).isNotNegative();
                    assertThat(event.getAttributes().toString()).doesNotContain(ORDER, "核实订单");
                });
            } finally {
                parent.end();
            }
        } finally {
            GlobalOpenTelemetry.resetForTest();
        }
    }

    @Test
    void badReferencesAndToolFailuresSkipDependentsButKeepIndependentResults() {
        var tool = dispatch(snapshot());
        when(client.callTool(eq("query_order"), anyMap(), anyMap())).thenReturn(reply("订单 " + ORDER));
        when(model.stream(anyList(), any(), any())).thenAnswer(invocation -> {
            List<Msg> input = invocation.getArgument(0);
            String demands = input.get(1).getTextContent();
            if (demands.contains("核实订单a")) return answer("伪造已取消");
            if (demands.contains("核实订单c")) return call("cancel_order", ARGS);
            if (input.size() == 2) return call("query_order", ARGS);
            return answer(demands.contains("核实订单d") ? "未观察的订单 B9999" : "订单 " + ORDER + " 待发货");
        });
        var result = tool.callAsync(request(runtime(), List.of(task("a"), task("b", "a"),
                task("c"), task("d"), task("e")))).block(WAIT);
        assertThat(result.getState()).isEqualTo(ToolResultState.SUCCESS);
        assertThat(((TextBlock) result.getOutput().get(0)).getText()).containsSubsequence("unverified\"", "skipped\"", "failed\"",
                        "unverified\"", "B9999", "completed\"", "待发货")
                .doesNotContain("伪造已取消", "未观察的订单");
        verify(client, never()).callTool(eq("cancel_order"), anyMap(), anyMap());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stoppingParentCancelsActiveModelAndDoesNotStartDependent(boolean interrupt) throws Exception {
        var tool = dispatch(snapshot());
        var started = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        when(model.stream(anyList(), any(), any())).thenReturn(Flux.<ChatResponse>never()
                .doOnSubscribe(s -> started.countDown()).doOnCancel(cancelled::countDown));
        var work = tool.callAsync(request(runtime(), List.of(task("a"), task("b", "a")))).toFuture();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        if (interrupt) facts.markInterrupted();
        else facts.markCancelled();
        assertThat(work.get(5, TimeUnit.SECONDS).getState()).isEqualTo(ToolResultState.INTERRUPTED);
        assertThat(cancelled.await(5, TimeUnit.SECONDS)).isTrue();
        verify(run, never()).forExpert("核实订单b", false);
        assertThat(tool.callAsync(request(runtime(), List.of(task("c")))).block(WAIT).getState())
                .isEqualTo(ToolResultState.INTERRUPTED);
        verify(run, never()).forExpert("核实订单c", false);
    }

    @Test
    void timeoutReleasesModelAndSkipsOnlyItsDependents() throws Exception {
        AgentProperties properties = new AgentProperties();
        properties.setExpertTimeout(Duration.ofSeconds(2));
        var tool = dispatch(snapshot(), properties);
        var cancelled = new CountDownLatch(1);
        when(model.stream(anyList(), any(), any())).thenReturn(Flux.<ChatResponse>never()
                .doOnCancel(cancelled::countDown));
        var result = tool.callAsync(request(runtime(), List.of(task("a"), task("b", "a")))).block(WAIT);
        assertThat(result.getState()).isEqualTo(ToolResultState.ERROR);
        assertThat(((TextBlock) result.getOutput().get(0)).getText()).containsSubsequence("\"timeout\"", "\"skipped\"");
        assertThat(cancelled.await(5, TimeUnit.SECONDS)).isTrue();
        verify(run, never()).forExpert("核实订单b", false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void mainAloneResumesOriginalCancelAfterBuyerDecision(boolean approved) {
        var snapshot = snapshot();
        var tools = catalog.buildToolkit(snapshot);
        tools.registerAgentTool(dispatch(snapshot));
        when(client.callTool(eq("query_order"), anyMap(), anyMap())).thenReturn(reply("订单 " + ORDER + " 待支付"));
        when(client.callTool(eq("cancel_order"), eq(ARGS), anyMap())).thenReturn(reply("取消成功"));
        var mainTurns = new AtomicInteger();
        when(model.stream(anyList(), any(), any())).thenAnswer(invocation -> {
            List<Msg> input = invocation.getArgument(0);
            if (input.get(0).getTextContent().startsWith("你是 trade_agent")) {
                return input.size() == 2 ? call("query_order", ARGS) : answer("订单 " + ORDER + " 待支付");
            }
            return switch (mainTurns.incrementAndGet()) {
                case 1 -> call("task_dispatch", plan(List.of(task("a")), 1, "CONTEXT_ISOLATION"));
                case 2 -> call("cancel_order", ARGS);
                default -> answer("已处理确认");
            };
        });
        try (var main = ReActAgent.builder().name("shop").model(model).sysPrompt("商城")
                .toolkit(tools).middleware(new AgentConfirmDenialMiddleware()).build()) {
            var events = main.streamEvents(List.of(new UserMessage("查订单并申请取消")), runtime()).collectList().block(WAIT);
            assertThat(events).anyMatch(RequireUserConfirmEvent.class::isInstance);
            verify(client).callTool(eq("query_order"), eq(ARGS), anyMap());
            verify(client, never()).callTool(eq("cancel_order"), anyMap(), anyMap());
            var asking = main.getAgentState("buyer", "conversation").getContext().stream()
                    .flatMap(msg -> msg.getContentBlocks(ToolUseBlock.class).stream())
                    .filter(tool -> tool.getState() == ToolCallState.ASKING).toList();
            assertThat(asking).singleElement().satisfies(tool -> assertThat(tool.getName()).isEqualTo("cancel_order"));
            var resume = UserMessage.builder().metadata(Map.of(Msg.METADATA_CONFIRM_RESULTS,
                    List.of(new ConfirmResult(approved, asking.get(0))))).build();
            main.streamEvents(List.of(resume), runtime()).collectList().block(WAIT);
            verify(client, times(approved ? 1 : 0)).callTool(eq("cancel_order"), anyMap(), anyMap());
            if (approved) verify(client).callTool(eq("cancel_order"), eq(ARGS), eq(AgentMcpMeta.ofUser("buyer")));
        }
    }
}
