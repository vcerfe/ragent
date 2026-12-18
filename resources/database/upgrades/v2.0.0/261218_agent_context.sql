-- 会话内的工作进度与历史观察独立于 AgentScope 状态。
ALTER TABLE t_agent_conversation ADD COLUMN active_work_id varchar(20),
    ADD COLUMN run_epoch bigint NOT NULL DEFAULT 0,
    ADD COLUMN context_usage jsonb,
    ADD COLUMN batch_number integer NOT NULL DEFAULT 0;
ALTER TABLE t_agent_message ADD COLUMN run_id varchar(20), ADD COLUMN work_id varchar(20);
CREATE UNIQUE INDEX uk_agent_assistant_run ON t_agent_message(user_id,conversation_id,run_id)
    WHERE role='assistant' AND run_id IS NOT NULL;
CREATE TABLE t_agent_working_state (
    user_id varchar(20) NOT NULL, conversation_id varchar(20) NOT NULL, work_id varchar(20) NOT NULL,
    revision bigint NOT NULL, source_id varchar(20) NOT NULL, progress jsonb NOT NULL,
    PRIMARY KEY(user_id,conversation_id,work_id)
);
CREATE TABLE t_agent_context_evidence (
    id varchar(20) PRIMARY KEY, user_id varchar(20) NOT NULL, conversation_id varchar(20) NOT NULL,
    work_id varchar(20) NOT NULL, run_id varchar(20) NOT NULL, call_id text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(), body jsonb NOT NULL, digest text NOT NULL,
    UNIQUE(user_id,conversation_id,run_id,call_id)
);
CREATE TABLE t_agent_evidence_read (
    evidence_id varchar(20) REFERENCES t_agent_context_evidence ON DELETE CASCADE,
    output_digest text NOT NULL, run_id varchar(20) NOT NULL, read_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(evidence_id,output_digest)
);
CREATE TABLE t_agent_display_batch (
    user_id varchar(20) NOT NULL, conversation_id varchar(20) NOT NULL, work_id varchar(20) NOT NULL,
    batch_number integer NOT NULL, message_id varchar(20) UNIQUE NOT NULL, items jsonb NOT NULL,
    PRIMARY KEY(user_id,conversation_id,batch_number)
);
ALTER TABLE t_agent_context_compaction ADD COLUMN compaction_id varchar(20) UNIQUE,
    ADD COLUMN sources jsonb;
ALTER TABLE t_agent_memory ADD COLUMN approval_state text NOT NULL DEFAULT 'REVIEW_REQUIRED',
    ADD COLUMN kind text, ADD COLUMN scope text, ADD COLUMN topic text,
    ADD COLUMN version bigint NOT NULL DEFAULT 1, ADD COLUMN digest text;
ALTER TABLE t_agent_memory_cursor ADD COLUMN memory_revision bigint NOT NULL DEFAULT 0;
CREATE TABLE t_agent_memory_proposal (
    id varchar(20) PRIMARY KEY, user_id varchar(20) NOT NULL, conversation_id varchar(20),
    source_key text NOT NULL, source_id varchar(20), origin varchar(16) NOT NULL,
    source_start integer, source_length integer, source_digest text,
    action text NOT NULL, target_id varchar(20), target_version bigint,
    content varchar(500), kind text NOT NULL, scope text NOT NULL, topic text NOT NULL,
    status text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(user_id,source_key)
);
CREATE TABLE t_agent_memory_audit (
    user_id varchar(20) NOT NULL, request_id text NOT NULL, operation text NOT NULL,
    fingerprint text NOT NULL, fact_id varchar(20), version bigint, topic text NOT NULL,
    cutoff varchar(20), created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(user_id,request_id)
);
CREATE INDEX idx_agent_memory_revoked ON t_agent_memory_audit(user_id,topic,cutoff) WHERE cutoff IS NOT NULL;
CREATE TABLE t_agent_memory_embedding (
    fact_id varchar(20) REFERENCES t_agent_memory ON DELETE CASCADE,
    user_id varchar(20) NOT NULL, version bigint NOT NULL, space text NOT NULL, digest text NOT NULL,
    embedding vector(1536) NOT NULL,
    PRIMARY KEY(fact_id,space)
);
CREATE INDEX idx_agent_embedding_scope ON t_agent_memory_embedding(user_id,space);
-- 老数据必须逐条确认后才能参与召回。已有游标保持原值。
INSERT INTO t_agent_memory_proposal(id,user_id,source_key,source_id,origin,action,target_id,
    target_version,content,kind,scope,topic,status)
SELECT m.id,m.user_id,'review:'||m.id,m.source_message_id,'REVIEW','UPDATE',m.id,
    m.version,m.content,CASE WHEN m.content ~ '不接受|不要|拒绝|不喜欢' THEN 'AVOID' ELSE 'FACT' END,
    CASE WHEN m.content ~ '耳机|入耳' THEN '耳机' ELSE '通用' END,
    CASE WHEN m.content LIKE '%半入耳%' THEN '耳机/半入耳式'
         WHEN m.content LIKE '%入耳%' THEN '耳机/入耳式'
         ELSE (CASE WHEN m.content LIKE '%耳机%' THEN '耳机/' ELSE '通用/' END)
           || regexp_replace(m.content,'[[:space:]，。！]','','g') END,'PENDING'
FROM t_agent_memory m WHERE m.invalid_at IS NULL;
UPDATE t_agent_memory_proposal p SET conversation_id=m.conversation_id FROM t_agent_message m
WHERE p.user_id=m.user_id AND p.source_id=m.id AND m.deleted=0;
-- 逻辑删除和物理删除共用清理事务。已确认的个人事实独立管理。
CREATE FUNCTION agent_clear_context() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' OR NEW.deleted=1 THEN
        DELETE FROM t_agent_display_batch WHERE user_id=OLD.user_id AND conversation_id=OLD.conversation_id;
        DELETE FROM t_agent_context_evidence WHERE user_id=OLD.user_id AND conversation_id=OLD.conversation_id;
        DELETE FROM t_agent_working_state WHERE user_id=OLD.user_id AND conversation_id=OLD.conversation_id;
        DELETE FROM t_agent_context_compaction WHERE user_id=OLD.user_id AND conversation_id=OLD.conversation_id;
        UPDATE t_agent_memory_proposal SET status='SUPERSEDED',content=NULL
            WHERE user_id=OLD.user_id AND conversation_id=OLD.conversation_id AND status='PENDING';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER agent_clear_context_on_delete AFTER DELETE OR UPDATE OF deleted ON t_agent_conversation
    FOR EACH ROW EXECUTE FUNCTION agent_clear_context();

-- 仅修改内置模板，保留用户自定义智能体。
UPDATE t_agent_prompt SET content=replace(content,
    '这份记忆的总量上限是 {memory_max_chars} 个字符，满了由系统从最早写入、这批没有改动的条目开始移除，不会替你合并。不必为省空间少记该记的事，但也不要把一件事摊成好几条',
    '每次召回的提示块预算为 {memory_max_chars} 个字符，存储不受该预算限制。同一件事合并表达，禁止为腾出提示空间删除事实。所有决定经用户确认后才生效') || E'\n' || $policy$每个决策另加 quote 字段，逐字引用 sourceMessageId 对应用户发言中支持该项决定的连续片段。多项事实分别引用，不要省略否定、条件、对象或时间限定。$policy$,update_time=now()
WHERE agent_id='2001523723396309001' AND slot_key='AGENT_MEMORY_EXTRACTION' AND deleted=0;
UPDATE t_agent_prompt SET content=$policy$将本轮用户明确表达的稳定个人事实、偏好或撤回要求整理为待确认建议。用户要求记住、更正、忘掉或清空时调用。无参数，服务端按原始发言核对依据。临时需求、赠礼对象的要求、订单及实时商品事实不写入长期记忆。
每轮最多调用一次。新增、更新和删除均需用户通过独立记忆接口逐项确认。返回建议编号与内容时只说明待确认，禁止声称已记住、已忘记或已清空。没有新建议时如实说明，失败时不要推断已经保存。$policy$,update_time=now()
WHERE agent_id='2001523723396309001' AND slot_key='AGENT_MEMORY_TOOL_DESCRIPTION' AND deleted=0;
UPDATE t_agent_prompt SET content=split_part(content,'# 长期记忆',1) || $policy$# 长期记忆
- 本轮长期偏好只以当前注入的有效记忆为准，用户明确的本次例外优先。未注入某项不能推断它不存在。记忆整理只提交建议，须逐项确认后生效。记忆决定与交易确认相互独立。
- 按推荐顺序调用 present_products 提交完整商品清单，再按返回顺序作答。历史批次、位置和证据使用 conversation_fact_lookup 回查。款的价格区间不能充当具体配置历史报价。现价、库存、订单行、退款与签收状态必须重新调用相应商城工具。
$policy$,update_time=now()
WHERE agent_id='2001523723396309001' AND slot_key='AGENT_MAIN' AND deleted=0;
UPDATE t_agent_prompt SET content=content || E'\n' || $policy$商品价格、库存、收货地址、手机号、支付信息不得进入摘要。保留购买对象、办理进度、已尝试的排障步骤和待核对项。预算与品类从工作状态读取，历史报价按批次回查。不要根据旧工具结果授予任何执行权限。$policy$,update_time=now()
WHERE agent_id='2001523723396309001' AND slot_key='AGENT_CONTEXT_COMPACTION' AND deleted=0;
