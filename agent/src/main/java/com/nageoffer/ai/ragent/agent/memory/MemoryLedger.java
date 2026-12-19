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

import cn.hutool.core.util.IdUtil;
import cn.hutool.crypto.digest.DigestUtil;
import com.nageoffer.ai.ragent.agent.config.ConditionalOnAgentEngine;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentMemoryCursorMapper;
import com.nageoffer.ai.ragent.framework.exception.ClientException;
import com.nageoffer.ai.ragent.infra.embedding.EmbeddingService;
import io.agentscope.core.util.JsonUtils;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Service
@ConditionalOnAgentEngine
@RequiredArgsConstructor
public class MemoryLedger {
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final AgentMemoryCursorMapper cursors;
    private final EmbeddingService embedding;
    private final AgentMemoryProperties properties;

    public enum Kind { AVOID, PREFER, FACT }
    public record Change(String requestId, Long version, String content, Kind kind, String scope) {}
    public record Decision(String requestId, Boolean accept) {
        public Decision {
            if (accept == null) throw new ClientException("请明确接受或拒绝建议");
        }
    }
    public record Receipt(String operation, String factId, Long version) {}
    public record Reinforcement(String requestId, Long version) {}
    public record Selection(long revision, AgentMemorySnapshot snapshot, boolean excludeInEar) {}

    private record Draft(String action, String target, Long version, String content, Kind kind,
                         String scope, String topic, String source, String origin) {}

    public long revision(String user) {
        return db.queryForObject("select coalesce(max(memory_revision),0) from t_agent_memory_cursor where user_id=?",
                Long.class, user);
    }

    private long lock(String user) {
        cursors.insertIfAbsent(user);
        return db.queryForObject("select memory_revision from t_agent_memory_cursor where user_id=? for update",
                Long.class, user);
    }

    // 同一个原始表达在主动整理和后续批次之间共享来源键。
    List<String> propose(String user, String origin, AgentMemoryEdit edit) {
        if (lock(user) != edit.revision()) {
            throw new IllegalStateException("提炼期间记忆版本已变更");
        }
        List<String> submitted = new ArrayList<>();
        for (AgentMemoryDecision decision : edit.effective()) {
            var source = db.queryForMap("""
                    select conversation_id,content,create_time from t_agent_message
                    where id=? and user_id=? and role='user' and deleted=0 for share
                    """, decision.sourceMessageId(), user);
            String raw = (String) source.get("content");
            String quote = decision.quote();
            if (quote == null || quote.isBlank() || !raw.contains(quote)) {
                throw new IllegalStateException("建议来源已变化");
            }
            int start = raw.indexOf(quote);
            String action = decision.action().name();
            String target = decision.targetId();
            Map<String,Object> old = target == null ? Map.of() : active(user, target);
            String content = decision.content() == null ? (String) old.get("content") : decision.content();
            String scope = content.matches("(?s).*(耳机|入耳|头戴式).*") ? "耳机" : "通用";
            Kind kind = content.matches("(?s).*(不接受|不要|拒绝|不喜欢|排斥|不能用).*") ? Kind.AVOID
                    : content.matches("(?s).*(喜欢|偏好|优先).*") ? Kind.PREFER : Kind.FACT;
            // 同一正文的再次表达仍需本人批准。不能仅凭向量相似或同一主题激活其他事实。
            if ("ADD".equals(action)) {
                var matches = db.queryForList("""
                        select id from t_agent_memory where user_id=? and scope=? and content=?
                          and invalid_at is null and approval_state='CONFIRMED'
                        """, String.class, user, scope, content);
                if (matches.size() > 1) throw new ClientException("同一偏好有多条记录，请按编号确认");
                if (matches.size() == 1) {
                    target = matches.get(0);
                    old = active(user, target);
                }
            }
            if (target != null && !"DELETE".equals(action) && content.equals(old.get("content"))) {
                if (decision.sourceMessageId().equals(old.get("source_message_id"))
                        || (old.get("expressed_at") instanceof java.util.Date last
                        && ((java.util.Date)source.get("create_time")).before(last))) continue;
                action = "REINFORCE";
                kind = Kind.valueOf((String) old.get("kind"));
                scope = (String) old.get("scope");
            }
            String topic = target == null ? topic(content, scope) : (String) old.get("topic");
            String key = DigestUtil.sha256Hex(decision.sourceMessageId() + "/" + topic
                    + (target == null ? "" : "/" + target));
            boolean transientOnly = raw.matches("(?s).*(帮朋友|送给|给朋友|这一次|这次|假如|如果).*")
                    && !quote.matches("(?s).*(我自己|本人|一直|长期|以后都).*");
            String id = IdUtil.getSnowflakeNextIdStr();
            int inserted = db.update("""
                    insert into t_agent_memory_proposal(id,user_id,conversation_id,source_key,source_id,origin,
                        action,target_id,target_version,content,kind,scope,topic,status,source_start,source_length,source_digest)
                    select ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
                    where not exists (select 1 from t_agent_memory_audit where user_id=? and topic=? and cutoff>=?)
                    on conflict (user_id,source_key) do nothing
                    """, id,user,source.get("conversation_id"),key,decision.sourceMessageId(),origin,action,
                    target,old.get("version"),content,kind.name(),scope,topic,transientOnly ? "NO_CHANGE" : "PENDING",
                    start,quote.length(),DigestUtil.sha256Hex(raw),user,topic,decision.sourceMessageId());
            if (inserted == 1 && !transientOnly) {
                submitted.add(id + " " + action + " " + content);
            }
        }
        return submitted;
    }

    static String topic(String content, String scope) {
        if (content.contains("半入耳")) return "耳机/半入耳式";
        if (content.contains("入耳")) return "耳机/入耳式";
        return scope + "/" + content.replaceAll("[\\s，。！]", "");
    }

    private MemoryDecay.Weight weight(Map<String,Object> row) {
        return properties.getDecay().evaluate(Kind.valueOf((String) row.get("kind")),
                ((Number) row.get("age_seconds")).doubleValue());
    }

    /** 无购物任务的模型入口也不注入冷项。记忆提炼仍可读到所有已确认的条目。 */
    AgentMemorySnapshot unscopedSnapshot(String user) {
        var records = db.queryForList("""
                select id,kind,content,version,source_message_id,
                       extract(epoch from statement_timestamp()-last_activated_at) as age_seconds
                from t_agent_memory
                where user_id=? and invalid_at is null and approval_state='CONFIRMED'
                order by create_time,id
                """,user);
        return new AgentMemorySnapshot(records.stream()
                .filter(row -> weight(row).tier() != MemoryDecay.Tier.COLD)
                .map(MemoryLedger::item).toList());
    }

    public Map<String,?> list(String user) {
        var active = db.queryForList("""
                select id,content,kind,scope,version,source_type,last_activated_at,reinforcement_count,
                       extract(epoch from statement_timestamp()-last_activated_at) as age_seconds
                from t_agent_memory
                where user_id=? and invalid_at is null and approval_state='CONFIRMED' order by id
                """,user);
        for (var row : active) {
            var weight = weight(row);
            row.remove("age_seconds");
            row.put("confidence", weight.confidence());
            row.put("tier", weight.tier().name());
            row.put("half_life_days", weight.halfLifeDays());
        }
        return Map.of("revision",revision(user), "active",active, "pending",db.queryForList("""
                select id,action,content,kind,scope,target_id,target_version,origin,source_id,source_start,source_length
                from t_agent_memory_proposal where user_id=? and status='PENDING' order by id
                """,user), "withdrawn",db.queryForList("""
                select fact_id,created_at from t_agent_memory_audit where user_id=? and operation='DELETE'
                order by created_at desc
                """,user));
    }

    private Map<String,Object> active(String user, String id) {
        var rows = db.queryForList("""
                select content,kind,scope,topic,version,source_message_id,expressed_at from t_agent_memory
                where user_id=? and id=? and invalid_at is null and approval_state='CONFIRMED'
                """,user,id);
        if (rows.isEmpty()) throw new ClientException("记忆不存在或已失效");
        return rows.get(0);
    }

    public Receipt reinforce(String user, String id, Reinforcement input) {
        String fingerprint = DigestUtil.sha256Hex("REINFORCE/" + id + "/" + input.version());
        var previous = receipt(user, input.requestId(), fingerprint);
        if (previous != null) return previous;
        var old = active(user, id);
        return submit(user, input.requestId(), fingerprint, null, true,
                new Draft("REINFORCE", id, input.version(), (String) old.get("content"),
                        Kind.valueOf((String) old.get("kind")), (String) old.get("scope"),
                        (String) old.get("topic"), null, "MANUAL"));
    }

    public Receipt change(String user, String id, String action, Change input) {
        String fingerprint = DigestUtil.sha256Hex(action + "/" + id + "/" + input);
        var previous = receipt(user,input.requestId(),fingerprint);
        if (previous != null) return previous;
        if ("DELETE".equals(action)) {
            var old = active(user,id);
            return submit(user,input.requestId(),fingerprint,null,true,new Draft(action,id,input.version(),
                    (String)old.get("content"),Kind.valueOf((String)old.get("kind")),(String)old.get("scope"),
                    (String)old.get("topic"),null,"MANUAL"));
        }
        if (input.content()==null || input.content().isBlank() || input.content().length()>500
                || input.kind()==null || input.scope()==null || input.scope().isBlank()) {
            throw new ClientException("请指定事实内容（1 至 500 字符）、类型与适用品类");
        }
        String content = input.content().strip();
        return submit(user,input.requestId(),fingerprint,null,true,new Draft(action,id,input.version(),content,
                input.kind(),input.scope(),topic(content,input.scope()),null,"MANUAL"));
    }

    public Receipt decide(String user, String id, Decision decision) {
        String fingerprint = DigestUtil.sha256Hex(id + "/" + decision.accept());
        Receipt previous = receipt(user,decision.requestId(),fingerprint);
        if (previous != null) return previous;
        var rows = db.queryForList("select * from t_agent_memory_proposal where user_id=? and id=? and status='PENDING'",user,id);
        if (rows.isEmpty()) throw new ClientException("建议不存在或已处理");
        var p = rows.get(0);
        if (decision.accept() && p.get("source_digest") != null) {
            var texts = db.queryForList("""
                    select content from t_agent_message where user_id=? and id=? and deleted=0 and role='user'
                    """,String.class,user,p.get("source_id"));
            if (texts.size()!=1 || !DigestUtil.sha256Hex(texts.get(0)).equals(p.get("source_digest"))) {
                throw new ClientException("来源消息已变化，请重新确认");
            }
        }
        Draft draft = new Draft((String)p.get("action"),(String)p.get("target_id"),(Long)p.get("target_version"),
                (String)p.get("content"),Kind.valueOf((String)p.get("kind")),(String)p.get("scope"),
                (String)p.get("topic"),(String)p.get("source_id"),(String)p.get("origin"));
        return submit(user,decision.requestId(),fingerprint,id,decision.accept(),draft);
    }

    private Receipt receipt(String user, String key, String fingerprint) {
        if (key == null || key.isBlank()) throw new ClientException("缺少请求编号");
        var rows = db.queryForList("select * from t_agent_memory_audit where user_id=? and request_id=?",user,key);
        if (rows.isEmpty()) return null;
        var row = rows.get(0);
        if (!fingerprint.equals(row.get("fingerprint"))) throw new ClientException("请求编号已被其他操作使用");
        return new Receipt((String)row.get("operation"),(String)row.get("fact_id"),(Long)row.get("version"));
    }

    private Receipt submit(String user,String key,String fingerprint,String proposal,boolean accept,Draft draft) {
        String action = accept ? draft.action() : "REJECTED";
        boolean needsVector = ("ADD".equals(action) || "UPDATE".equals(action)) && draft.kind()!=Kind.AVOID;
        String vector = needsVector ? embed(draft.content()) : null;
        return tx.execute(status -> {
            lock(user);
            Receipt previous = receipt(user,key,fingerprint);
            if (previous != null) return previous;
            if (proposal!=null) {
                check(db.update("""
                        update t_agent_memory_proposal set status=? where id=? and user_id=? and status='PENDING'
                        """,accept?"APPLIED":"REJECTED",proposal,user));
            }
            String fact = draft.target();
            Long version = draft.version();
            if (accept) {
                if ("ADD".equals(action)) {
                    fact = IdUtil.getSnowflakeNextIdStr();
                    version = 1L;
                } else {
                    if (version == null) throw new ClientException("缺少记忆版本");
                    version++;
                }
                persist(user,fact,version,draft,vector);
                db.update("update t_agent_memory_cursor set memory_revision=memory_revision+1 where user_id=?",user);
            } else if ("REVIEW".equals(draft.origin())) {
                check(db.update("""
                        update t_agent_memory set invalid_at=now()
                        where id=? and user_id=? and invalid_at is null and approval_state='REVIEW_REQUIRED'
                        """,fact,user));
            }
            String cutoff = "DELETE".equals(action) ? db.queryForObject(
                    "select max(id) from t_agent_message where user_id=? and role='user'",String.class,user) : null;
            db.update("""
                    insert into t_agent_memory_audit(user_id,request_id,operation,fingerprint,fact_id,version,topic,cutoff)
                    values(?,?,?,?,?,?,?,?)
                    """,user,key,action,fingerprint,fact,version,draft.topic(),cutoff);
            return new Receipt(action,fact,version);
        });
    }

    private void persist(String user,String id,long version,Draft draft,String vector) {
        String digest = DigestUtil.sha256Hex(draft.content());
        if ("ADD".equals(draft.action())) {
            db.update("""
                    insert into t_agent_memory(id,user_id,content,kind,scope,topic,source_type,source_message_id,
                        expressed_at,approval_state,digest) values(?,?,?,?,?,?,?,?,
                        coalesce((select create_time from t_agent_message where id=? and user_id=?),now()),'CONFIRMED',?)
                    """,id,user,draft.content(),draft.kind().name(),draft.scope(),draft.topic(),draft.origin(),
                    draft.source(),draft.source(),user,digest);
        } else if ("REINFORCE".equals(draft.action())) {
            check(db.update("""
                    update t_agent_memory set last_activated_at=now(),reinforcement_count=reinforcement_count+1,
                        version=version+1,update_time=now(),source_message_id=?,source_type=?,
                        expressed_at=coalesce((select create_time from t_agent_message where id=? and user_id=?),now())
                    where user_id=? and id=? and version=? and invalid_at is null and approval_state='CONFIRMED'
                    """,draft.source(),draft.origin(),draft.source(),user,user,id,draft.version()));
        } else if ("DELETE".equals(draft.action())) {
            check(db.update("""
                    update t_agent_memory set invalid_at=now(),update_time=now(),version=version+1
                    where user_id=? and id=? and version=? and invalid_at is null and approval_state='CONFIRMED'
                    """,user,id,draft.version()));
        } else {
            check(db.update("""
                    update t_agent_memory set content=?,kind=?,scope=?,topic=?,digest=?,version=version+1,
                        last_activated_at=now(),reinforcement_count=0,
                        update_time=now(),source_message_id=?,source_type=?,approval_state='CONFIRMED',
                        expressed_at=coalesce((select create_time from t_agent_message where id=? and user_id=?),now())
                    where user_id=? and id=? and version=? and invalid_at is null and approval_state=?
                    """,draft.content(),draft.kind().name(),draft.scope(),draft.topic(),digest,draft.source(),
                    draft.origin(),draft.source(),user,user,id,draft.version(),
                    "REVIEW".equals(draft.origin())?"REVIEW_REQUIRED":"CONFIRMED"));
        }
        if ("REINFORCE".equals(draft.action())) {
            // 正文没变，只推进向量对应的版本。索引不一致时整个强化事务回滚。
            if (draft.kind()!=Kind.AVOID) {
                check(db.update("""
                        update t_agent_memory_embedding set version=?
                        where user_id=? and fact_id=? and version=? and digest=? and space=?
                        """,version,user,id,draft.version(),digest,space()));
            }
        } else {
            db.update("delete from t_agent_memory_embedding where user_id=? and fact_id=?",user,id);
        }
        if (vector!=null) {
            db.update("""
                    insert into t_agent_memory_embedding(user_id,fact_id,version,space,digest,embedding)
                    values(?,?,?,?,?,?::vector)
                    """,user,id,version,space(),digest,vector);
        }
        db.update("""
                update t_agent_memory_proposal set status='SUPERSEDED'
                where user_id=? and status='PENDING' and (target_id=? or topic=?)
                """,user,id,draft.topic());
    }

    private static void check(int rows) {
        if (rows!=1) throw new ClientException("记忆或建议已变化，请刷新后重试");
    }

    private String space() {
        return properties.getEmbeddingModel()+"/1536/v1";
    }

    private String embed(String text) {
        List<Float> values = embedding.embed(text,properties.getEmbeddingModel());
        if (values==null || values.size()!=1536 || values.stream().anyMatch(v -> v==null || !Float.isFinite(v))
                || values.stream().allMatch(v -> v==0)) {
            throw new IllegalStateException("记忆向量必须为 1536 维非零有限向量");
        }
        return values.toString();
    }

    public Selection select(String user,String category,String query,boolean gift,boolean allowInEar) {
        long revision = revision(user);
        if (gift || !properties.isLongTermEnabled()) {
            return new Selection(revision,AgentMemorySnapshot.empty(),false);
        }
        String base = """
                from t_agent_memory m where m.user_id=? and m.invalid_at is null and m.approval_state='CONFIRMED'
                and m.scope in ('通用',?)
                """;
        List<AgentMemoryItem> selected = new ArrayList<>();
        boolean exclude = false;
        for (var row : db.queryForList("select m.* "+base+" and kind='AVOID' order by id",user,category)) {
            if ("耳机/入耳式".equals(row.get("topic"))) {
                if (allowInEar) continue;
                exclude = true;
            }
            selected.add(item(row));
        }
        if (length(selected)>properties.resolveMemoryMaxChars()) {
            throw new ClientException("适用的硬性条件超出本轮记忆预算，请缩小商品范围");
        }
        // 先按时间分级，冷项不进入向量检索。数据库对全部合格项加权后再取 Top K。
        Map<String,Double> weights = new HashMap<>();
        for (var candidate : db.queryForList("""
                select id,kind,extract(epoch from statement_timestamp()-last_activated_at) as age_seconds
                """ + base + " and kind<>'AVOID'", user, category)) {
            var weight = weight(candidate);
            if (weight.tier() != MemoryDecay.Tier.COLD) {
                weights.put((String) candidate.get("id"), weight.confidence());
            }
        }
        if (!weights.isEmpty()) {
            String vector = embed(category+" "+query);
            var rows = db.queryForList("""
                    select m.*,count(*) over() as covered from t_agent_memory m
                    join jsonb_each_text(?::jsonb) w on w.key=m.id
                    join t_agent_memory_embedding e on e.user_id=m.user_id and e.fact_id=m.id
                        and e.version=m.version and e.digest=m.digest and e.space=?
                    where m.user_id=? and m.invalid_at is null and m.approval_state='CONFIRMED'
                        and m.scope in ('通用',?) and m.kind<>'AVOID'
                    order by (1 - (e.embedding <=> ?::vector) / 2) * w.value::double precision desc,m.id limit ?
                    """,JsonUtils.getJsonCodec().toJson(weights),space(),user,category,vector,properties.getRecallTopK());
            if (rows.isEmpty() || ((Number)rows.get(0).get("covered")).intValue()!=weights.size()) {
                throw new IllegalStateException("当前模型空间的记忆索引不完整");
            }
            for (var row : rows) {
                selected.add(item(row));
                if (length(selected)>properties.resolveMemoryMaxChars()) selected.remove(selected.size()-1);
            }
        }
        if (revision!=revision(user)) throw new ClientException("检索期间记忆已变化，请重试");
        return new Selection(revision,new AgentMemorySnapshot(selected),exclude);
    }

    private static int length(List<AgentMemoryItem> items) {
        return AgentMemoryBlock.render(items.stream().map(AgentMemoryItem::content).toList()).length();
    }

    private static AgentMemoryItem item(Map<String,Object> row) {
        return new AgentMemoryItem((String)row.get("id"),"["+row.get("kind")+" "+row.get("id")+" v"+
                row.get("version")+"] "+row.get("content"),(String)row.get("source_message_id"),null);
    }
}
