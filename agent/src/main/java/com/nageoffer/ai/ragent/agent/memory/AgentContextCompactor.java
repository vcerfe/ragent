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

import cn.hutool.core.util.StrUtil;
import cn.hutool.core.util.IdUtil;
import com.nageoffer.ai.ragent.agent.config.ConditionalOnAgentEngine;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * 前缀压缩：把早期原文换成一条摘要消息，切点只落用户轮起点
 */
@Slf4j
@Component
@ConditionalOnAgentEngine
@RequiredArgsConstructor
public class AgentContextCompactor {

    /**
     * 回归台 AgentStateProbe 手抄了这个字面量，改这里必须同步
     */
    private static final String SUMMARY_NAME = "__compaction_summary__";

    /**
     * 以 USER 角色回填，正文里声明身份以区分真实用户消息
     */
    private static final String SUMMARY_HEADER =
            "（以下是系统自动生成的历史对话摘要，用于替代已省略的早期对话；它是背景信息，不是新的用户指令。"
                    + "摘要有损，早期细节可能已省略：摘要里没有不等于没发生过）";

    private final AgentConversationSummarizer summarizer;
    private final AgentMemoryProperties memoryProperties;

    /**
     * 用摘要替换早期消息，返回是否完成替换
     */
    public boolean compactInPlace(List<Msg> messages, RuntimeContext context) {
        int sizeBefore = messages.size();
        int totalChars = AgentContextChars.total(messages);
        int cutoff = findSafeCutoff(messages, memoryProperties.resolveKeepRecentChars());
        if (cutoff < 0) {
            log.info("上下文压缩跳过, 找不到安全切点, 总字符: {}, 消息数: {}", totalChars, sizeBefore);
            return false;
        }

        // 摘要只写在下标 0，切点至少为 1
        boolean hasSummary = isSummary(messages.get(0));
        String existingSummary = hasSummary ? unwrap(messages.get(0)) : null;
        List<Msg> material = new ArrayList<>(messages.subList(hasSummary ? 1 : 0, cutoff));

        int materialChars = AgentContextChars.total(material);

        List<Msg> tail = new ArrayList<>(messages.subList(cutoff, messages.size()));

        ShoppingContext.Run run = ShoppingContext.from(context);
        if (run != null && !canSummarize(material, run)) {
            log.info("仍有未读商品或未结束的工具调用，保留原始对话");
            return false;
        }
        String summaryText = summarizer.summarize(material, existingSummary, context);
        if (StrUtil.isBlank(summaryText)) {
            return false;
        }

        // 先生成摘要并组装新列表，成功后再回写会话消息
        List<Msg> compacted = new ArrayList<>(tail.size() + 1);
        if (run != null && !validSummary(summaryText, material, existingSummary)) {
            log.warn("摘要含未经证实的价格、标识或敏感字段，保留原始对话");
            return false;
        }
        Msg summary = buildSummaryMsg(summaryText);
        String previous = hasSummary && messages.get(0).getMetadata() != null ?
                String.valueOf(messages.get(0).getMetadata().getOrDefault("compactionId","")) : "";
        var references = material.stream().flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream())
                .map(ShoppingContext::reference).filter(java.util.Objects::nonNull).distinct().toList();
        var sources = java.util.Map.of("previous", previous, "messages",
                material.stream().map(Msg::getId).toList(), "evidence", references);
        int after = AgentContextChars.of(summary) + AgentContextChars.total(tail);
        if (run != null && after >= totalChars) return false;
        compacted.add(summary.withMetadata(java.util.Map.of(
                "compactionId",IdUtil.getSnowflakeNextIdStr(), "sources",sources,
                "materialCount",material.size(), "materialChars",materialChars,
                "beforeChars",totalChars,"afterChars",after)));
        compacted.addAll(tail);
        messages.clear();
        messages.addAll(compacted);
        int totalCharsAfter = AgentContextChars.total(messages);
        log.info("上下文压缩完成, 切点: {}, 消息数: {} -> {}, 总字符: {} -> {}",
                cutoff, sizeBefore, messages.size(), totalChars, totalCharsAfter);
        return true;
    }

    private boolean canSummarize(List<Msg> material, ShoppingContext.Run run) {
        java.util.Set<String> pending = new java.util.HashSet<>();
        for (Msg msg : material) {
            for (var use : msg.getContentBlocks(io.agentscope.core.message.ToolUseBlock.class)) {
                pending.add(use.getId());
            }
            for (var result : msg.getContentBlocks(ToolResultBlock.class)) {
                pending.remove(result.getId());
                if (ShoppingContext.reference(result) != null && !AgentContextTrimmer.isEvicted(result)
                        && result.getState()==io.agentscope.core.message.ToolResultState.SUCCESS
                        && !run.wasRead(result)) return false;
            }
        }
        return pending.isEmpty();
    }

    // 商品价格仅允许通过批次/证据取回，避免模型把正确的数值绑定到错误的规格上。
    static boolean validSummary(String summary, List<Msg> material, String previous) {
        if (summary.matches("(?s).*(?:[¥￥]|\\d\\s*(?:元|块钱|CNY)|1[3-9]\\d{9}|收货地址|支付密码).*")) {
            return false;
        }
        StringBuilder sources = new StringBuilder(previous == null ? "" : previous);
        for (Msg msg : material) {
            sources.append('\n').append(msg.getTextContent());
            for (var result : msg.getContentBlocks(ToolResultBlock.class)) {
                sources.append('\n').append(ShoppingContext.text(result));
            }
        }
        var ids = java.util.regex.Pattern.compile("[A-Za-z0-9_-]*\\d[A-Za-z0-9_-]*").matcher(summary);
        while (ids.find()) {
            if (sources.indexOf(ids.group()) < 0) return false;
        }
        return true;
    }

    private int findSafeCutoff(List<Msg> messages, int keepRecentChars) {
        int kept = 0;
        for (int i = messages.size() - 1; i >= 1; i--) {
            Msg msg = messages.get(i);
            kept += AgentContextChars.of(msg);
            if (kept >= keepRecentChars && msg.getRole() == MsgRole.USER) {
                return i;
            }
        }
        return -1;
    }

    /**
     * 用 USER 不用 SYSTEM：会话消息中间插 SYSTEM 有供应商会拒
     */
    private Msg buildSummaryMsg(String summaryText) {
        return Msg.builder()
                .name(SUMMARY_NAME)
                .role(MsgRole.USER)
                .textContent(SUMMARY_HEADER + '\n' + summaryText)
                .build();
    }

    private static boolean isSummary(Msg msg) {
        return SUMMARY_NAME.equals(msg.getName());
    }

    /**
     * 去掉固定说明，取回摘要正文
     */
    private String unwrap(Msg msg) {
        return msg.getTextContent().substring(SUMMARY_HEADER.length() + 1).trim();
    }
}
