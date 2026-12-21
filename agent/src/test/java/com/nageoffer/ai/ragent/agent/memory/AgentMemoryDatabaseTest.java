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

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.config.GlobalConfig;
import com.baomidou.mybatisplus.core.toolkit.GlobalConfigUtils;
import com.baomidou.mybatisplus.core.toolkit.IdWorker;
import com.baomidou.mybatisplus.spring.MybatisSqlSessionFactoryBean;
import com.nageoffer.ai.ragent.agent.skill.AgentSkillMaskingMiddleware;
import com.nageoffer.ai.ragent.agent.skill.AgentSkillProperties;
import com.nageoffer.ai.ragent.agent.tool.AgentMcpClients;
import com.nageoffer.ai.ragent.agent.tool.AgentMcpMeta;
import com.nageoffer.ai.ragent.agent.tool.AgentToolCatalog;
import com.nageoffer.ai.ragent.agent.tool.TaskDispatchTool;
import com.nageoffer.ai.ragent.rag.core.intent.IntentNodeRegistry;
import com.nageoffer.ai.ragent.rag.core.skill.AgentSkillRegistry;
import com.nageoffer.ai.ragent.rag.service.KnowledgeSearchFacade;
import org.springframework.boot.context.properties.bind.Binder;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import com.nageoffer.ai.ragent.agent.controller.AgentMemoryController;
import com.nageoffer.ai.ragent.framework.context.LoginUser;
import com.nageoffer.ai.ragent.framework.context.UserContext;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import com.nageoffer.ai.ragent.framework.exception.ClientException;
import com.nageoffer.ai.ragent.infra.embedding.EmbeddingService;
import io.agentscope.core.message.MsgRole;
import com.nageoffer.ai.ragent.agent.tool.AgentMcpClients.RemoteTool;
import com.nageoffer.ai.ragent.agent.tool.AgentToolCatalog.McpToolBinding;
import com.nageoffer.ai.ragent.agent.tool.ConversationProductTool;
import com.nageoffer.ai.ragent.agent.tool.McpToolProxy;
import io.agentscope.core.ReActAgent;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.core.tool.mcp.McpClientWrapper;
import io.modelcontextprotocol.spec.McpSchema;
import io.agentscope.core.state.AgentState;
import io.agentscope.core.middleware.ReasoningInput;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentStateMapper;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentContextCompactionMapper;
import com.nageoffer.ai.ragent.agent.state.PgAgentStateStore;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import org.springframework.transaction.support.TransactionTemplate;
import com.nageoffer.ai.ragent.agent.config.AgentProperties;
import com.nageoffer.ai.ragent.agent.dao.entity.AgentMessageDO;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentMemoryCursorMapper;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentMemoryMapper;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentMessageMapper;
import com.nageoffer.ai.ragent.framework.database.MyMetaObjectHandler;
import com.nageoffer.ai.ragent.rag.core.prompt.AgentPromptResolver;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.Model;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.mockito.ArgumentCaptor;
import org.mybatis.spring.SqlSessionTemplate;
import org.redisson.api.RLock;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import reactor.core.publisher.Flux;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 真实 PostgreSQL 上的批次机制：门槛按用户跨会话累计，A→B→A 的积压是一批、一次仲裁
 * 模型与锁是桩，只验取数、排序、会话编号与游标；语义交给同级仓 ragenteval 的 agent/agent_eval/functional/long_term_memory 在线回归
 * RAGENT_LIVE_MEMORY_TEST=true 时运行，数据库取当前 application.yaml，测试用户收尾删除
 */
@EnabledIfEnvironmentVariable(named = "RAGENT_LIVE_MEMORY_TEST", matches = "true")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AgentMemoryDatabaseTest {

    private final List<String> users = new ArrayList<>();
    private AnnotationConfigApplicationContext context;
    private AgentMemoryRepository repository;
    private JdbcTemplate jdbc;
    private AgentMemoryProperties memory;
    private MemoryLedger ledger;
    private ShoppingContext shopping;
    private final EmbeddingService embedding = mock(EmbeddingService.class);

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement(proxyTargetClass = true)
    static class Transactions {
    }

    @BeforeAll
    void setUp() throws Exception {
        StandardEnvironment environment = new StandardEnvironment();
        for (var source : new YamlPropertySourceLoader().load("application",
                new FileSystemResource(root().resolve("bootstrap/src/main/resources/application.yaml")))) {
            environment.getPropertySources().addLast(source);
        }
        memory = new AgentMemoryProperties();
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setDriverClassName("org.postgresql.Driver");
        source.setUrl(environment.getRequiredProperty("spring.datasource.url"));
        source.setUsername(environment.getRequiredProperty("spring.datasource.username"));
        source.setPassword(environment.getRequiredProperty("spring.datasource.password"));
        jdbc = new JdbcTemplate(source);

        MybatisConfiguration configuration = new MybatisConfiguration();
        configuration.setMapUnderscoreToCamelCase(true);
        GlobalConfig globalConfig = GlobalConfigUtils.defaults().setMetaObjectHandler(new MyMetaObjectHandler());
        GlobalConfigUtils.setGlobalConfig(configuration, globalConfig);
        configuration.addMapper(AgentMemoryMapper.class);
        configuration.addMapper(AgentMemoryCursorMapper.class);
        configuration.addMapper(AgentMessageMapper.class);
        configuration.addMapper(AgentStateMapper.class);
        configuration.addMapper(AgentContextCompactionMapper.class);
        MybatisSqlSessionFactoryBean factory = new MybatisSqlSessionFactoryBean();
        factory.setDataSource(source);
        factory.setConfiguration(configuration);
        factory.setGlobalConfig(globalConfig);
        SqlSessionTemplate session = new SqlSessionTemplate(factory.getObject());
        context = new AnnotationConfigApplicationContext();
        context.setEnvironment(environment);
        context.register(Transactions.class);
        context.registerBean("transactionManager", DataSourceTransactionManager.class,
                () -> new DataSourceTransactionManager(source));
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        ledger = new MemoryLedger(jdbc,tx,session.getMapper(AgentMemoryCursorMapper.class),embedding,memory);
        context.registerBean(AgentMemoryRepository.class, () -> new AgentMemoryRepository(
                session.getMapper(AgentMemoryMapper.class), session.getMapper(AgentMemoryCursorMapper.class),
                session.getMapper(AgentMessageMapper.class), memory,ledger));
        context.registerBean(ShoppingContext.class, () -> new ShoppingContext(jdbc, tx,
                Jackson2ObjectMapperBuilder.json().build(), ledger));
        context.registerBean(PgAgentStateStore.class, () -> new PgAgentStateStore(
                session.getMapper(AgentStateMapper.class),session.getMapper(AgentContextCompactionMapper.class)));
        context.refresh();
        shopping=context.getBean(ShoppingContext.class);
        repository = context.getBean(AgentMemoryRepository.class);
    }

    @AfterAll
    void cleanUp() {
        for (String user : users) {
            for (String table : List.of("t_agent_conversation","t_agent_state","t_agent_memory_audit",
                    "t_agent_memory_proposal", "t_agent_memory", "t_agent_message", "t_agent_memory_cursor")) {
                jdbc.update("delete from " + table + " where user_id = ?", user);
            }
        }
        if (context != null) context.close();
    }

    /**
     * 主动整理只看本轮请求及同会话背景：别的对话里的积压不进材料，后台游标不动；新行带上请求消息 id 与表达时间
     */
    @Test
    void flushShouldHandleOnlyTheRequestAndRecordItsSource() {
        Seed seed = seed(List.of(new Step("A", "user", "我一直喜欢大屏"), new Step("T", "assistant", "您平时戴眼镜吗？"),
                new Step("T", "user", "对，一直戴，记住")));
        Model model = answering("{\"decisions\":[{\"action\":\"ADD\",\"content\":\"用户戴眼镜\",\"sourceMessageId\":\""
                + seed.lastUserMessage + "\"}],\"explanation\":\"结合助手的问题确认了戴眼镜\"}");

        AgentMemoryOutcome outcome = flusher(model).flush(seed.user, seed.lastUserMessage);

        assertThat(outcome.status()).isEqualTo(AgentMemoryOutcome.Status.COMMITTED);
        assertThat(outcome.changes()).singleElement().asString().endsWith(" ADD 用户戴眼镜");
        assertThat(cursor(seed.user)).isNull();
        String material = judgeInput(model).get(1);
        assertThat(material).contains("您平时戴眼镜吗？", "对，一直戴，记住").doesNotContain("我一直喜欢大屏");
        assertThat(jdbc.queryForObject("select source_id from t_agent_memory_proposal where user_id=? and status='PENDING'",
                String.class, seed.user)).isEqualTo(seed.lastUserMessage);
        assertThat(repository.listActiveItems(seed.user)).isEmpty();
    }

    /**
     * 后台门槛数的是用户跨会话的待处理条数：两条不抽，第三条一到就三条一起抽
     */
    @Test
    void backgroundShouldWaitForThreeAcrossConversationsThenTakeThemAll() throws Exception {
        Seed seed = seed(List.of(new Step("A", "user", "一"), new Step("B", "user", "二")));
        assertThat(learner(answering(EMPTY)).learn(seed.user).status())
                .isEqualTo(AgentMemoryOutcome.Status.BELOW_THRESHOLD);
        assertThat(cursor(seed.user)).isNull();

        String third = insert(seed.user, seed.conversations.get("A"), "user", "三");
        AgentMemoryOutcome outcome = learner(answering(EMPTY)).learn(seed.user);

        assertThat(outcome.status()).isEqualTo(AgentMemoryOutcome.Status.COMMITTED);
        assertThat(cursor(seed.user)).isEqualTo(third);
    }

    /**
     * 游标初值是建行那一刻已有的最后一条用户发言，之后再调不动；没有发言时为 NULL
     */
    @Test
    void ensureCursorShouldStopAtExistingMessagesAndNeverMove() {
        String user = IdWorker.getIdStr();
        users.add(user);
        String conversation = IdWorker.getIdStr();
        String history = insert(user, conversation, "user", "接入前的旧发言");

        repository.ensureCursor(user);
        insert(user, conversation, "user", "接入后的第一句");
        repository.ensureCursor(user);

        assertThat(cursor(user)).isEqualTo(history);
        assertThat(repository.loadUserMessagesAfter(user, cursor(user), 40)).extracting(AgentMessageDO::getContent)
                .containsExactly("接入后的第一句");
    }

    /**
     * 游标推进和记忆修改在同一个事务里：后面一步落空，前面已执行的删除和游标推进一起回滚
     */
    @Test
    void failedWriteShouldRollBackCursorAndEarlierChanges() {
        Seed seed = seed(List.of(new Step("A", "user", "忘掉我住杭州")));
        String memoryId = IdWorker.getIdStr();
        jdbc.update("insert into t_agent_memory (id,user_id,content,source_type) values (?,?,?,?)",
                memoryId, seed.user, "用户住在杭州", "FLUSH");
        AgentMemoryEdit edit = AgentMemoryEdit.plan(List.of(), List.of(), 99);

        assertThatThrownBy(() -> repository.commitBackground(seed.user, null, seed.lastUserMessage, edit))
                .isInstanceOf(IllegalStateException.class);

        assertThat(cursor(seed.user)).isNull();
        assertThat(jdbc.queryForObject("select count(*) from t_agent_memory where user_id=? and invalid_at is null",
                Integer.class, seed.user)).isOne();
    }

    @Test
    void rejectionApprovalWithdrawalAndScopeSurviveBackgroundReplay() {
        Seed seed = seed(List.of(new Step("A","user","我不接受入耳式耳机")));
        String user = seed.user;
        String session = seed.conversations.get("A");
        var first = propose(user,seed.lastUserMessage,"不接受入耳式耳机");
        assertThat(repository.listActiveItems(user)).isEmpty();
        assertThatThrownBy(() -> ledger.decide("other",first,new MemoryLedger.Decision("bad",true)))
                .isInstanceOf(ClientException.class);
        ledger.decide(user,first,new MemoryLedger.Decision("reject",false));
        assertThat(proposeAgain(user,seed.lastUserMessage,"用户拒绝入耳式")).isEmpty();
        String second = insert(user,session,"user","我确实不接受入耳式耳机");
        String proposal = propose(user,second,"不接受入耳式耳机");
        var decision = new MemoryLedger.Decision("ok",true);
        var receipt = ledger.decide(user,proposal,decision);
        assertThat(ledger.decide(user,proposal,decision)).isEqualTo(receipt);
        assertThat(ledger.select(user,"耳机","推荐",false,false).excludeInEar()).isTrue();
        assertThat(ledger.select(user,"耳机","送朋友",true,false).snapshot().hasItems()).isFalse();
        assertThat(ledger.select(user,"耳机","这次可以",false,true).excludeInEar()).isFalse();
        assertThat(ledger.select(user,"手机","手机",false,false).excludeInEar()).isFalse();
        String backlog = insert(user,session,"user","我不要入耳式耳机");
        ledger.change(user,receipt.factId(),"DELETE",new MemoryLedger.Change("withdraw",1L,null,null,null));
        assertThat(proposeAgain(user,backlog,"不接受入耳式")).isEmpty();
        assertThat(ledger.select(user,"耳机","重新选购",false,false).snapshot().hasItems()).isFalse();
        assertThat(ledger.revision(user)).isEqualTo(2);
    }

    @Test
    void exactCosineIsIsolatedByUserVersionAndModelAndDeleteNeedsNoModel() {
        String user = seed(List.of()).user;
        String other = seed(List.of()).user;
        var model = memory.getEmbeddingModel();
        when(embedding.embed(anyString(),org.mockito.ArgumentMatchers.eq(model))).thenAnswer(call -> {
            List<Float> values = new ArrayList<>(java.util.Collections.nCopies(1536,0f));
            values.set(call.<String>getArgument(0).contains("续航") ? 0 : 1,1f);
            return values;
        });
        var a = new MemoryLedger.Change("one",null,"喜欢长续航",MemoryLedger.Kind.PREFER,"耳机");
        var fact = ledger.change(user,null,"ADD",a);
        ledger.change(other,null,"ADD",a);
        ledger.change(user,null,"ADD",new MemoryLedger.Change("two",null,"戴眼镜",MemoryLedger.Kind.FACT,"通用"));
        var hit = ledger.select(user,"耳机","续航",false,false).snapshot();
        assertThat(hit.contents()).hasSize(2);
        assertThat(hit.contents().get(0)).contains("喜欢长续航");
        assertThatThrownBy(() -> ledger.change(other,fact.factId(),"UPDATE",
                new MemoryLedger.Change("foreign",1L,"喜欢降噪",MemoryLedger.Kind.PREFER,"耳机")))
                .isInstanceOf(ClientException.class);
        ledger.change(user,fact.factId(),"UPDATE",
                new MemoryLedger.Change("editor",1L,"喜欢降噪",MemoryLedger.Kind.PREFER,"耳机"));
        assertThatThrownBy(() -> ledger.change(user,fact.factId(),"UPDATE",
                new MemoryLedger.Change("stale",1L,"喜欢音质",MemoryLedger.Kind.PREFER,"耳机")))
                .isInstanceOf(ClientException.class);
        jdbc.update("update t_agent_memory_embedding set space='other' where user_id=?",user);
        assertThatThrownBy(() -> ledger.select(user,"耳机","续航",false,false))
                .isInstanceOf(IllegalStateException.class);
        org.mockito.Mockito.reset(embedding);
        assertThatThrownBy(() -> ledger.change(user,null,"ADD",new MemoryLedger.Change(
                "broken",null,"喜欢蓝色",MemoryLedger.Kind.PREFER,"通用"))).isInstanceOf(IllegalStateException.class);
        ledger.change(user,fact.factId(),"DELETE",new MemoryLedger.Change("remove",2L,null,null,null));
        assertThat(repository.listActiveItems(user)).hasSize(1);
        assertThat(jdbc.queryForObject("select count(*) from t_agent_memory_embedding where fact_id=?",
                Integer.class,fact.factId())).isZero();
    }

    private void prepareDecayEmbeddings() {
        org.mockito.Mockito.reset(embedding);
        when(embedding.embed(anyString(), org.mockito.ArgumentMatchers.eq(memory.getEmbeddingModel())))
                .thenAnswer(call -> {
                    // 查询向量和红色相同，白色与查询正交，确保新白色能反超旧红色。
                    var vector = new ArrayList<>(java.util.Collections.nCopies(1536, 0f));
                    vector.set(call.<String>getArgument(0).contains("白色") ? 1 : 0, 1f);
                    return vector;
                });
    }

    private void age(String fact, int days) {
        assertThat(jdbc.update("""
                update t_agent_memory set last_activated_at=now() - ? * interval '1 day' where id=?
                """, days, fact)).isOne();
    }

    private Map<?,?> listed(String user, String fact) {
        return ((List<?>) ledger.list(user).get("active")).stream()
                .map(Map.class::cast).filter(row -> fact.equals(row.get("id"))).findFirst().orElseThrow();
    }

    @Test
    void rankBeforeLimitingAndKeepAvoidEvenWhenAllOtherMemoriesAreCold() {
        prepareDecayEmbeddings();
        String user = seed(List.of()).user;
        var red = ledger.change(user,null,"ADD",new MemoryLedger.Change(
                "red",null,"我喜欢红色耳机",MemoryLedger.Kind.PREFER,"耳机"));
        var white = ledger.change(user,null,"ADD",new MemoryLedger.Change(
                "white",null,"我喜欢白色耳机",MemoryLedger.Kind.PREFER,"耳机"));
        var restriction = ledger.change(user,null,"ADD",new MemoryLedger.Change(
                "no",null,"不接受入耳式耳机",MemoryLedger.Kind.AVOID,"耳机"));
        age(red.factId(),180);
        age(restriction.factId(),1500);
        int previous = memory.getRecallTopK();
        try {
            memory.setRecallTopK(1);
            var chosen = ledger.select(user,"耳机","挑选",false,false);
            assertThat(chosen.excludeInEar()).isTrue();
            assertThat(chosen.snapshot().contents()).hasSize(2);
            assertThat(chosen.snapshot().contents().get(1)).contains("白色");
            assertThat(listed(user,red.factId()).get("tier")).isEqualTo("WARM");
            assertThat(listed(user,restriction.factId()).get("tier")).isEqualTo("PROTECTED");
            memory.getDecay().setEnabled(false);
            assertThat(ledger.select(user,"耳机","挑选",false,false).snapshot().contents().get(1)).contains("红色");
        } finally {
            memory.getDecay().setEnabled(true);
            memory.setRecallTopK(previous);
        }

        age(red.factId(),300);
        age(white.factId(),300);
        org.mockito.Mockito.reset(embedding);
        assertThat(ledger.select(user,"耳机","挑选",false,false).snapshot().contents()).hasSize(1);
        assertThat(ledger.select(user,"耳机","送朋友",true,false).snapshot().hasItems()).isFalse();
        assertThat(ledger.select(user,"耳机","允许入耳式",false,true).snapshot().hasItems()).isFalse();
        assertThat(repository.loadSnapshot(user).contents()).hasSize(1);
        assertThat(repository.listActiveItems(user)).hasSize(3);
        assertThat(listed(user,red.factId()).get("tier")).isEqualTo("COLD");
        assertThat(ledger.revision(user)).isEqualTo(3);
        org.mockito.Mockito.verifyNoInteractions(embedding);
    }

    @Test
    void manualReinforcementRestoresRecallWithoutReembeddingAndUpdatesOpenTask() {
        prepareDecayEmbeddings();
        Seed seed = seed(List.of(new Step("A","user","我自己想买耳机")));
        String user = seed.user;
        var id = ledger.change(user,null,"ADD",new MemoryLedger.Change(
                "add",null,"我喜欢红色耳机",MemoryLedger.Kind.PREFER,"耳机")).factId();
        age(id,365);
        var run = shopping.open(user, conversation(seed), "run1",seed.lastUserMessage,false);
        assertThat(run.recall().hasItems()).isFalse();

        org.mockito.Mockito.reset(embedding);
        var request = new MemoryLedger.Reinforcement("again",1L);
        assertThatThrownBy(() -> ledger.reinforce(seed(List.of()).user,id,request))
                .isInstanceOf(ClientException.class);
        var receipt = ledger.reinforce(user,id,request);
        assertThat(receipt.operation()).isEqualTo("REINFORCE");
        assertThat(receipt.version()).isEqualTo(2);
        assertThat(ledger.reinforce(user,id,request)).isEqualTo(receipt);
        assertThatThrownBy(() -> ledger.reinforce(user,id,new MemoryLedger.Reinforcement("stale",1L)))
                .isInstanceOf(ClientException.class);
        org.mockito.Mockito.verifyNoInteractions(embedding);
        assertThat(ledger.revision(user)).isEqualTo(2);
        var record = listed(user,id);
        assertThat(record.get("tier")).isEqualTo("HOT");
        assertThat(record.get("reinforcement_count")).isEqualTo(1);
        assertThat(((Number)record.get("confidence")).doubleValue()).isGreaterThan(0.999);
        prepareDecayEmbeddings();
        assertThat(run.recall().contents().get(0)).contains("红色");
        ledger.change(user,id,"UPDATE",new MemoryLedger.Change(
                "blue",2L,"我喜欢蓝色耳机",MemoryLedger.Kind.PREFER,"耳机"));
        assertThat(listed(user,id).get("reinforcement_count")).isEqualTo(0);
        ledger.change(user,id,"DELETE",new MemoryLedger.Change("remove",3L,null,null,null));
        assertThatThrownBy(() -> ledger.reinforce(user,id,new MemoryLedger.Reinforcement("gone",4L)))
                .isInstanceOf(ClientException.class);
        assertThat(run.recall().hasItems()).isFalse();
    }

    @Test
    void repeatedExpressionNeedsApprovalAndReplayingTheSourceCannotReinforceTwice() {
        prepareDecayEmbeddings();
        String content = "我喜欢白色耳机";
        Seed seed = seed(List.of(new Step("A","user",content)));
        String user = seed.user;
        String first = propose(user,seed.lastUserMessage,content);
        String id = ledger.decide(user,first,new MemoryLedger.Decision("ok",true)).factId();
        age(id,400);
        String session = seed.conversations.get("A");
        String temporary = insert(user,session,"user","这次给朋友买白色耳机");
        assertThat(proposeAgain(user,temporary,content)).isEmpty();
        String second = insert(user,session,"user",content);
        String reject = propose(user,second,content);
        ledger.decide(user,reject,new MemoryLedger.Decision("no",false));
        assertThat(proposeAgain(user,second,content)).isEmpty();
        assertThat(listed(user,id).get("tier")).isEqualTo("COLD");

        String third = insert(user,session,"user",content);
        var decision = new AgentMemoryDecision(AgentMemoryDecision.Action.UPDATE,id,content,third,
                new java.util.Date(),content);
        var edit = AgentMemoryEdit.plan(repository.listActiveItems(user),List.of(decision),ledger.revision(user));
        var proposal = repository.commitFlush(user,edit).get(0).split(" ");
        assertThat(proposal[1]).isEqualTo("REINFORCE");
        assertThat(ledger.select(user,"耳机","选耳机",false,false).snapshot().hasItems()).isFalse();
        assertThat(ledger.decide(user,proposal[0],new MemoryLedger.Decision("yes",true)).factId()).isEqualTo(id);
        assertThat(proposeAgain(user,third,content)).isEmpty();
        assertThat(repository.listActiveItems(user)).hasSize(1);
        assertThat(listed(user,id).get("reinforcement_count")).isEqualTo(1);
        assertThat(ledger.select(user,"耳机","选耳机",false,false).snapshot().contents().get(0)).contains("白色");
    }

    @Test
    void reinforcementRollsBackWhenTheVectorIsStale() {
        prepareDecayEmbeddings();
        String user = seed(List.of()).user;
        var id = ledger.change(user,null,"ADD",new MemoryLedger.Change(
                "one",null,"戴眼镜",MemoryLedger.Kind.FACT,"通用")).factId();
        age(id,1200);
        jdbc.update("update t_agent_memory_embedding set digest='obsolete' where fact_id=?",id);
        assertThatThrownBy(() -> ledger.reinforce(user,id,new MemoryLedger.Reinforcement("again",1L)))
                .isInstanceOf(ClientException.class);
        assertThat(listed(user,id).get("tier")).isEqualTo("COLD");
        assertThat(ledger.revision(user)).isOne();
        assertThat(jdbc.queryForObject("select count(*) from t_agent_memory_audit where user_id=?",
                Integer.class,user)).isOne();
    }

    @Test
    void memoryEndpointsShowColdFactsAndAllowExplicitReactivation() throws Exception {
        prepareDecayEmbeddings();
        String user = seed(List.of()).user;
        String id = ledger.change(user,null,"ADD",new MemoryLedger.Change(
                "red",null,"我喜欢红色耳机",MemoryLedger.Kind.PREFER,"耳机")).factId();
        age(id,300);
        var mvc = MockMvcBuilders.standaloneSetup(new AgentMemoryController(ledger,shopping)).build();
        UserContext.set(LoginUser.builder().userId(user).build());
        try {
            mvc.perform(get("/agent/v1/memories"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.active[0].tier").value("COLD"))
                    .andExpect(jsonPath("$.data.active[0].half_life_days").value(90))
                    .andExpect(jsonPath("$.data.active[0].confidence").isNumber());
            mvc.perform(post("/agent/v1/memories/{id}/reinforce",id)
                            .contentType("application/json")
                            .content("{\"requestId\":\"confirm-red-1\",\"version\":1}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.operation").value("REINFORCE"))
                    .andExpect(jsonPath("$.data.version").value(2));
            mvc.perform(get("/agent/v1/memories"))
                    .andExpect(jsonPath("$.data.active[0].tier").value("HOT"))
                    .andExpect(jsonPath("$.data.active[0].reinforcement_count").value(1));
        } finally {
            UserContext.clear();
        }
    }

    private String propose(String user,String source,String text) {
        return proposeAgain(user,source,text).get(0).split(" ")[0];
    }

    private List<String> proposeAgain(String user,String source,String text) {
        var add = new AgentMemoryDecision(AgentMemoryDecision.Action.ADD,null,text,source,new java.util.Date(),
                repository.loadUserMessage(user,source).getContent());
        return repository.commitFlush(user,AgentMemoryEdit.plan(repository.listActiveItems(user),
                List.of(add),ledger.revision(user)));
    }

    private String conversation(Seed seed) {
        String id = seed.conversations.get("A");
        jdbc.update("insert into t_agent_conversation(id,user_id,conversation_id,title) values(?,?,?,?)",
                id,seed.user,id,"测试会话");
        return id;
    }

    private static Map<String,Object> sku(int price) {
        return Map.of("level","SKU","currency","CNY","items",List.of(Map.of("skuCode","H20-W",
                "spuCode","H20","specs","白色","price",price,"status","在售","category","耳机音频")));
    }

    @Test
    void preserveDisplayOrderAcrossTurnsAndBlockCrossSessionOrDeletedReads() {
        Seed seed=seed(List.of(new Step("A","user","给朋友挑耳机，预算800元")));
        String user=seed.user;
        String session=conversation(seed);
        var run=shopping.open(user,session,"r1",seed.lastUserMessage,false);
        run.recall();
        String white=ShoppingContext.text(run.observe("second",sku(649)));
        String ref=white.split("\\n")[0].split("#")[1];
        String first=ShoppingContext.text(run.observe("first",Map.of("currency","CNY","level","SPU",
                "items",List.of(Map.of("spuCode","H10","minPrice",599,"maxPrice",699)))));
        String firstId=first.split("\\n")[0].split("#")[1];
        assertThatThrownBy(() -> run.present(ref+":H20-B")).isInstanceOf(ClientException.class);
        run.present(firstId+":H10,"+ref+":H20-W");
        assertThatThrownBy(() -> shopping.batch(user,session,1)).isInstanceOf(ClientException.class);
        String answer=run.persist(true, () -> insert(user,session,"assistant","两款"));
        assertThat(run.persist(true, () -> {throw new AssertionError("重复发布");})).isEqualTo(answer);
        assertThat(shopping.batch(user,session,1).get(0).has("price")).isFalse();
        assertThatThrownBy(() -> shopping.batch("other",session,1)).isInstanceOf(ClientException.class);
        String next=insert(user,session,"user","之前是800吗？现在改成700元，第一批第二款白色先留着");
        var second=shopping.open(user,session,"r2",next,false);
        second.recall();
        assertThat(second.criteria(Map.of())).containsEntry("maxPrice",new java.math.BigDecimal("700"));
        assertThat(second.prompt()).contains("H20-W","赠礼");
        assertThat(second.lookup(1,2,null,0)).contains("H20-W","649").doesNotContain("679");
        assertThat(ShoppingContext.text(second.observe("now",sku(679)))).contains("679");
        assertThat(second.lookup(1,2,null,0)).contains("649");
        assertThatThrownBy(() -> second.present(ref+":H20-W")).isInstanceOf(ClientException.class);
        assertThatThrownBy(() -> run.observe("late",sku(620))).isInstanceOf(ClientException.class);
        var resumed=shopping.open(user,session,"r3",next,true);
        assertThat(resumed.prompt()).contains("H20-W","700");
        String pending=propose(user,next,"买耳机");
        jdbc.update("update t_agent_conversation set deleted=1 where id=?",session);
        assertThatThrownBy(() -> resumed.lookup(1,2,null,0)).isInstanceOf(ClientException.class);
        assertThatThrownBy(() -> resumed.lookup(0,0,ref,0)).isInstanceOf(ClientException.class);
        assertThatThrownBy(() -> ledger.decide(user,pending,new MemoryLedger.Decision("expired",true)))
                .isInstanceOf(ClientException.class);
    }

    @Test
    void onlyConsumedEvidenceIsReclaimableAndChangedTextDoesNotMatch() {
        Seed seed=seed(List.of(new Step("A","user","看耳机")));
        String session=conversation(seed);
        var run=shopping.open(seed.user,session,"read",seed.lastUserMessage,false);
        run.recall();
        String text=ShoppingContext.text(run.observe("call",sku(649)));
        var result=productResult(text);
        assertThat(run.canTrim(result)).isFalse();
        run.recordRead(List.of(Msg.builder().name("tool").role(MsgRole.TOOL).content(result).build()));
        var later=shopping.open(seed.user,session,"later",insert(seed.user,session,"user","还有呢"),false);
        assertThat(later.canTrim(result)).isTrue();
        assertThat(later.canTrim(productResult(text+"changed"))).isFalse();
    }

    @Test
    void knowledgeTrimmingRequiresSuccessfulReadAndPreservesTheReference() {
        Seed seed = seed(List.of(new Step("A","user","问退货政策")));
        String session = conversation(seed);
        var run = shopping.open(seed.user,session,"archive",seed.lastUserMessage,false);
        run.recall();
        var messages = new ArrayList<Msg>();
        for (int i=0;i<3;i++) {
            String call = "kb-"+i;
            messages.add(Msg.builder().role(MsgRole.ASSISTANT).name("assistant")
                    .content(ToolUseBlock.builder().id(call).name("search_knowledge").input(Map.of()).build()).build());
            var result = run.knowledge(call,"退货政策第"+i+"条"+"正文".repeat(100));
            messages.add(Msg.builder().role(MsgRole.TOOL).name("tool").content(result).build());
        }
        messages.add(Msg.builder().role(MsgRole.USER).name("user").textContent("接着查").build());
        var trimmer = new AgentContextTrimmer(memory);
        assertThat(trimmer.trim(messages,true,run).changed()).isFalse();
        run.recordRead(messages);
        var result = trimmer.trim(messages,true,run);
        assertThat(result.replacements()).hasSize(1);
        var placeholder = messages.get(1).getContentBlocks(ToolResultBlock.class).get(0);
        assertThat(placeholder.getMetadata().get("evicted")).isEqualTo(true);
        assertThat(run.lookup(0,0,ShoppingContext.reference(placeholder),0)).contains("退货政策第0条");
        assertThat(trimmer.trim(messages,true,run).changed()).isFalse();
    }

    @Test
    void interruptedAndFailedRepliesCannotPublishBatches() {
        Seed seed = seed(List.of(new Step("A","user","我自己挑耳机，预算700元")));
        String session = conversation(seed);
        var run = shopping.open(seed.user,session,"interrupted",seed.lastUserMessage,false);
        run.recall();
        String ref = ShoppingContext.reference(run.observe("q",sku(649)));
        run.present(ref+":H20-W");
        assertThatThrownBy(() -> run.persist(true, () -> {
            insert(seed.user,session,"assistant","未提交");
            throw new IllegalStateException("写入中断");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(jdbc.queryForObject("select count(*) from t_agent_message where user_id=? and role='assistant'",
                Integer.class,seed.user)).isZero();
        run.persist(false, () -> insert(seed.user,session,"assistant","已停止"));
        assertThat(shopping.view(seed.user,session).get("batchCount")).isEqualTo(0);
        assertThatThrownBy(() -> shopping.batch(seed.user,session,1)).isInstanceOf(ClientException.class);
    }

    private ToolResultBlock productResult(String text) {
        return ToolResultBlock.builder().id("call").name("search_product")
                .state(ToolResultState.SUCCESS).output(TextBlock.builder().text(text).build()).build();
    }

    @Test
    void compactTwiceReloadAndRejectStaleState() {
        Seed seed = seed(List.of(new Step("A","user","耳机没声音，已经试过重新配对了")));
        String session = conversation(seed);
        var run = shopping.open(seed.user,session,"first",seed.lastUserMessage,false);
        run.orderLines(List.of(Map.of("orderNo","A1","skuCode","H20-W"),Map.of("orderNo","A2","skuCode","H20-W")));
        assertThat(run.prompt()).doesNotContain("orderRef");
        run.orderLines(List.of(Map.of("orderNo","A2","skuCode","H20-W","phone","secret")));
        assertThat(run.prompt()).contains("A2","H20-W","已尝试").doesNotContain("secret");
        AgentMemoryProperties limits = new AgentMemoryProperties();
        limits.setContextWindowChars(8000);
        var summarizer = mock(AgentConversationSummarizer.class);
        when(summarizer.summarize(anyList(),any(),any())).thenReturn("用户已尝试重新配对","待核对售后进度");
        var compaction = new AgentContextCompactionMiddleware(new AgentContextTrimmer(limits),
                new AgentContextCompactor(summarizer,limits),limits);
        var store = context.getBean(PgAgentStateStore.class);
        var runtime = RuntimeContext.builder().userId(seed.user).sessionId(session).build();
        runtime.put(ShoppingContext.Run.class,run);
        var state=AgentState.builder().userId(seed.user).sessionId(session).context(new ArrayList<Msg>()).build();
        for (int i=1;i<=2;i++) {
            state.contextMutable().add(Msg.builder().role(MsgRole.USER).name("user").textContent("之前").build());
            state.contextMutable().add(Msg.builder().role(MsgRole.ASSISTANT).name("assistant")
                    .textContent("背景".repeat(4200)).build());
            state.contextMutable().add(Msg.builder().role(MsgRole.USER).name("user").textContent("继续".repeat(900)).build());
            runtime.setAgentState(state);
            compaction.onReasoning(null,runtime,new ReasoningInput(List.copyOf(state.contextMutable()),null,null),
                    input -> Flux.empty()).blockLast();
            assertThat(state.contextMutable().get(0).getName()).isEqualTo("__compaction_summary__");
            store.save(seed.user,session,"main",state);
            store.save(seed.user,session,"main",state);
            state=store.get(seed.user,session,"main",AgentState.class).orElseThrow();
            assertThat(jdbc.queryForObject("select count(*) from t_agent_context_compaction where user_id=?",
                    Integer.class,seed.user)).isEqualTo(i);
        }
        AgentState stale=state;
        assertThat(shopping.open(seed.user,session,"second",insert(seed.user,session,"user","接下来呢"),false).prompt())
                .contains("A2","H20-W","已尝试");
        assertThatThrownBy(() -> store.save(seed.user,session,"main",stale)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void sdkCarriesEvidenceThroughModelToolLoopWithoutPersistingPromptBlocks() {
        Seed seed = seed(List.of(new Step("A","user","给朋友挑耳机，预算700元")));
        String session = conversation(seed);
        var run = shopping.open(seed.user, session, "sdk", seed.lastUserMessage, false);
        var runtime = RuntimeContext.builder().userId(seed.user).sessionId(session).build();
        runtime.put(ShoppingContext.Run.class, run);
        var client = mock(McpClientWrapper.class);
        when(client.getName()).thenReturn("test-mall");
        when(client.callTool(anyString(), anyMap(), anyMap())).thenReturn(reactor.core.publisher.Mono.just(
                McpSchema.CallToolResult.builder().addTextContent("白色耳机").structuredContent(sku(649))
                        .isError(false).build()));
        var definition = McpSchema.Tool.builder().name("search_product").description("商品查询")
                .inputSchema(new McpSchema.JsonSchema("object", Map.of(), List.of(), null, null, null)).build();
        var toolkit = new Toolkit();
        toolkit.registerAgentTool(new McpToolProxy(new McpToolBinding("search_product", "查询", "商品查询",
                Map.of("type","object","properties", Map.of()), true, false, new RemoteTool(definition,client))));
        toolkit.registerAgentTool(new ConversationProductTool(true));
        var model = mock(Model.class);
        when(model.getModelName()).thenReturn("shopping-loop-test");
        var count = new java.util.concurrent.atomic.AtomicInteger();
        when(model.stream(anyList(),any(),any())).thenAnswer(invocation -> {
            List<Msg> input = invocation.getArgument(0);
            assertThat(input.stream().filter(m -> "__shopping_task__".equals(m.getName())).count()).isOne();
            var results = input.stream().flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream()).toList();
            int call = count.incrementAndGet();
            if (call==1) return requestTool("search_product","search",Map.of());
            if (call==2) {
                assertThat(results).hasSize(1);
                assertThat(ShoppingContext.text(results.get(0))).contains("649");
                String evidence = ShoppingContext.reference(results.get(0));
                assertThat(evidence).isNotBlank();
                return requestTool("present_products","show",Map.of("references",evidence+":H20-W"));
            }
            assertThat(results).hasSize(2);
            assertThat(ShoppingContext.text(results.get(1))).contains("待发布清单");
            return Flux.just(ChatResponse.builder().finishReason("stop")
                    .content(List.of(TextBlock.builder().text("白色款 649 元").build())).build());
        });
        var store = context.getBean(PgAgentStateStore.class);
        var agent = ReActAgent.builder().name("customer-service").sysPrompt("商城导购").model(model)
                .toolkit(toolkit).stateStore(store).middleware(new AgentUserMemoryMiddleware(repository))
                .middleware(new AgentContextCompactionMiddleware(new AgentContextTrimmer(memory),
                        new AgentContextCompactor(mock(AgentConversationSummarizer.class),memory),memory)).build();
        var question = Msg.builder().role(MsgRole.USER).name("user").textContent("给朋友挑耳机，预算700元").build();
        var reply = agent.call(List.of(question),runtime).block(java.time.Duration.ofSeconds(20));
        assertThat(count.get()).isEqualTo(3);
        var metrics = (com.fasterxml.jackson.databind.JsonNode) shopping.view(seed.user,session).get("lastModelInput");
        assertThat(metrics.path("toolSchemaChars").asInt()).isPositive();
        assertThat(metrics.path("model").asText()).isEqualTo("shopping-loop-test");
        assertThat(reply).isNotNull();
        run.persist(true, () -> insert(seed.user,session,"assistant",reply.getTextContent()));
        assertThat(shopping.batch(seed.user,session,1).get(0).path("price").asInt()).isEqualTo(649);
        assertThat(jdbc.queryForObject("""
                select count(*) from t_agent_evidence_read r join t_agent_context_evidence e
                on r.evidence_id=e.id where e.user_id=?
                """,Integer.class,seed.user)).isOne();
        agent.saveAgentState(seed.user,session);
        assertThat(jdbc.queryForList("select payload::text from t_agent_state where user_id=?",String.class,seed.user))
                .isNotEmpty().allSatisfy(s -> assertThat(s).doesNotContain("__shopping_task__", "__user_memory__"));
    }

    @Test
    void parallelExpertsShareOnlyVerifiedEvidenceAndMainControlsDisplayOrder() throws Exception {
        Seed seed = seed(List.of(new Step("A", "user", "我不接受入耳式耳机")));
        String session = conversation(seed);
        ledger.decide(seed.user, propose(seed.user, seed.lastUserMessage, "不接受入耳式耳机"),
                new MemoryLedger.Decision("approve", true));
        String question = "我自己用，帮我挑耳机，预算700元，查订单号 A1";
        var run = shopping.open(seed.user, session, "team", insert(seed.user, session, "user", question), false);
        var runtime = RuntimeContext.builder().userId(seed.user).sessionId(session)
                .put(ShoppingContext.Run.class, run).build();
        var client = mock(McpClientWrapper.class);
        when(client.getName()).thenReturn("test-mall");
        var seenMeta = new ConcurrentHashMap<String, Map<String, Object>>();
        var criteria = new AtomicReference<Map<String, Object>>();
        var arrivals = new AtomicInteger();
        Sinks.One<Void> bothStarted = Sinks.one();
        when(client.callTool(anyString(), anyMap(), anyMap())).thenAnswer(invocation -> {
            String name = invocation.getArgument(0);
            seenMeta.put(name, invocation.getArgument(2));
            boolean search = name.equals("search_product");
            if (search) criteria.set(invocation.getArgument(1));
            var reply = search
                    ? McpSchema.CallToolResult.builder().addTextContent("商品")
                    .structuredContent(Map.of("level", "SKU", "currency", "CNY", "items", List.of(
                            Map.of("skuCode", "H20-W", "spuCode", "H20", "price", 649, "status", "在售",
                                    "category", "耳机音频", "spuSpecs", "{\"佩戴方式\":\"开放式\"}", "details", "内部候选原文"),
                            Map.of("skuCode", "H10-B", "spuCode", "H10", "price", 599, "status", "在售",
                                    "category", "耳机音频", "spuSpecs", "{\"佩戴方式\":\"头戴式\"}")))).isError(false).build()
                    : McpSchema.CallToolResult.builder().addTextContent("订单 A1 待发货，内部收货信息")
                    .meta(Map.of("com.nageoffer.ragent/orderLines", List.of(Map.of("orderNo", "A1", "skuCode", "K9"))))
                    .isError(false).build();
            // 两个 MCP 订阅都已开始才能发回任一结果，串行执行将超时。
            return Mono.defer(() -> {
                if (arrivals.incrementAndGet() == 2) bothStarted.tryEmitEmpty();
                return bothStarted.asMono().timeout(Duration.ofSeconds(8)).thenReturn(reply);
            });
        });
        var registry = mock(AgentSkillRegistry.class);
        var skillProperties = new AgentSkillProperties();
        var catalog = new AgentToolCatalog(mock(KnowledgeSearchFacade.class), mock(IntentNodeRegistry.class),
                mock(AgentMcpClients.class), memory, mock(AgentMemoryFlusher.class), registry, skillProperties);
        var snapshot = new AgentToolCatalog.ResolvedCatalog("知识", null,
                List.of(readBinding(client, "search_product"), readBinding(client, "query_order")), List.of(), List.of());
        var tools = catalog.buildToolkit(snapshot);
        var model = mock(Model.class);
        when(model.getModelName()).thenReturn("expert-loop-test");
        AgentProperties properties = Binder.get(context.getEnvironment()).bind("agent", AgentProperties.class).get();
        assertThat(properties.getExperts()).containsKey("compare_agent");
        tools.registerAgentTool(new TaskDispatchTool(model, properties,
                (allowed, masked) -> catalog.expertToolkit(snapshot, allowed, masked)));
        var inputs = new ConcurrentHashMap<String, String>();
        var reports = new AtomicReference<String>();
        String followUp = "第一批第二款当时多少钱";
        var historyResult = new AtomicReference<String>();
        var mapper = Jackson2ObjectMapperBuilder.json().build();
        when(model.stream(anyList(), any(), any())).thenAnswer(invocation -> {
            List<Msg> messages = invocation.getArgument(0);
            var results = messages.stream().flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream()).toList();
            String prompt = messages.get(0).getTextContent();
            String text = messages.stream().map(Msg::getTextContent).collect(java.util.stream.Collectors.joining());
            if (prompt.startsWith("你是 search_agent")) {
                if (text.contains("按批次回查")) {
                    if (results.isEmpty()) return requestTool("conversation_fact_lookup", "lookup",
                            Map.of("batch", 1, "position", 2));
                    String result = ShoppingContext.text(results.get(0));
                    var displayed = mapper.readTree(result.substring(result.indexOf('{')));
                    return answer(displayed.path("skuCode").asText() + " 当时 "
                            + displayed.path("price").asInt() + " 元");
                }
                inputs.putIfAbsent("search", text);
                if (results.isEmpty()) return requestTool("search_product", "call-1", Map.of());
                return answer("H20-W 649元，H10-B 599元");
            }
            if (prompt.startsWith("你是 trade_agent")) {
                inputs.putIfAbsent("trade", text);
                if (results.isEmpty()) return requestTool("query_order", "call-1", Map.of("orderNo", "A1"));
                return answer("A1 待发货");
            }
            if (prompt.startsWith("你是 compare_agent")) {
                inputs.put("compare", text);
                return answer("H10-B 更便宜");
            }
            if (text.contains(followUp)) {
                var recheck = results.stream().filter(r -> "recheck".equals(r.getId())).findFirst();
                if (recheck.isEmpty()) return requestTool("task_dispatch", "recheck", Map.of("tasks", List.of(
                        Map.of("key", "past", "role", "search_agent", "demands", "按批次回查第一批第二款原价"))));
                historyResult.set(ShoppingContext.text(recheck.get()));
                return answer(mapper.readTree(historyResult.get()).path("tasks").path(0).path("summary").asText());
            }
            if (results.isEmpty()) return requestTool("task_dispatch", "dispatch", Map.of("tasks", List.of(
                    Map.of("key", "goods", "role", "search_agent", "demands", "选通勤耳机"),
                    Map.of("key", "order", "role", "trade_agent", "demands", "查订单 A1"),
                    Map.of("key", "compare", "role", "compare_agent", "demands", "比较两款", "dependsOn", List.of("goods")))));
            if (results.size() == 1) {
                reports.set(ShoppingContext.text(results.get(0)));
                var tasks = mapper.readTree(reports.get()).path("tasks");
                var refs = tasks.path(0).path("sources").path(0).path("references");
                return requestTool("present_products", "show",
                        Map.of("references", refs.path(1).asText() + "," + refs.path(0).asText()));
            }
            return answer("黑色 599 元，白色 649 元。订单待发货。");
        });
        try (var agent = ReActAgent.builder().name("customer-service").sysPrompt("商城导购").model(model)
                .toolkit(tools).stateStore(context.getBean(PgAgentStateStore.class))
                .middleware(new AgentUserMemoryMiddleware(repository))
                .middleware(new AgentSkillMaskingMiddleware(registry, skillProperties)).build()) {
            var reply = agent.call(List.of(new io.agentscope.core.message.UserMessage(question)), runtime)
                    .block(Duration.ofSeconds(25));
            assertThat(arrivals.get()).as("派发回执 %s", reports.get()).isEqualTo(2);
            assertThat(seenMeta.values()).allSatisfy(meta -> assertThat(meta)
                    .containsEntry(AgentMcpMeta.USER_ID_KEY, seed.user));
            assertThat(seenMeta.get("search_product")).containsEntry("com.nageoffer.ragent/excludeInEar", true);
            assertThat(seenMeta.get("query_order")).doesNotContainKey("com.nageoffer.ragent/excludeInEar");
            assertThat(criteria.get()).containsEntry("maxPrice", new java.math.BigDecimal("700"));
            assertThat(inputs.get("search")).contains("入耳式", "700").doesNotContain("A1");
            assertThat(inputs.get("trade")).doesNotContain("入耳式", "700", "选通勤耳机");
            assertThat(inputs.get("compare")).contains("H20-W", "H10-B").doesNotContain("A1", "内部候选原文");
            assertThat(reports.get()).containsSubsequence("goods", "order", "compare")
                    .contains("H10-B 更便宜", "A1 待发货").doesNotContain("内部");
            var tasks = mapper.readTree(reports.get()).path("tasks");
            assertThat(tasks.findValuesAsText("status")).containsExactly("completed", "completed", "completed");
            run.persist(true, () -> insert(seed.user, session, "assistant", reply.getTextContent()));
            agent.saveAgentState(seed.user, session);
        }
        assertThat(jdbc.queryForList("select payload::text from t_agent_state where user_id=?", String.class, seed.user))
                .isNotEmpty().allSatisfy(s -> assertThat(s).doesNotContain("内部收货信息", "内部候选原文", "你是 trade_agent"));
        var next = shopping.open(seed.user, session, "next", insert(seed.user, session, "user", followUp), false);
        var resumed = RuntimeContext.builder().userId(seed.user).sessionId(session)
                .put(ShoppingContext.Run.class, next).build();
        try (var agent = ReActAgent.builder().name("customer-service").sysPrompt("商城导购").model(model)
                .toolkit(tools).stateStore(context.getBean(PgAgentStateStore.class))
                .middleware(new AgentUserMemoryMiddleware(repository))
                .middleware(new AgentSkillMaskingMiddleware(registry, skillProperties)).build()) {
            var reply = agent.call(List.of(new io.agentscope.core.message.UserMessage(followUp)), resumed)
                    .block(Duration.ofSeconds(20));
            assertThat(reply.getTextContent()).as("回查回执 %s", historyResult.get()).isEqualTo("H20-W 当时 649 元");
            var source = mapper.readTree(historyResult.get()).path("tasks").path(0).path("sources").path(0);
            assertThat(source.path("tool").asText()).isEqualTo("conversation_fact_lookup");
            assertThat(source.path("references").size()).isZero();
            assertThat(arrivals.get()).as("回查不得调用实时商品接口").isEqualTo(2);
        }
        var history = next.forExpert("回查第一批第二款", true);
        var gift = shopping.open(seed.user, session, "gift", insert(seed.user, session, "user", "给朋友挑耳机"), false);
        gift.recall();
        var child = gift.forExpert("买耳机", true);
        assertThatThrownBy(history::verifyExpertRevision).isInstanceOf(ClientException.class);
        assertThatThrownBy(() -> next.forExpert("查旧单", false)).isInstanceOf(ClientException.class);
        assertThat(child.expertContext(true)).contains("赠礼").doesNotContain("入耳式");
        assertThat(child.metadata(Map.of())).containsEntry("com.nageoffer.ragent/excludeInEar", false);
    }

    private McpToolBinding readBinding(McpClientWrapper client, String name) {
        var definition = McpSchema.Tool.builder().name(name).description(name)
                .inputSchema(new McpSchema.JsonSchema("object", Map.of(), List.of(), null, null, null)).build();
        return new McpToolBinding(name, name, name, Map.of("type", "object", "properties", Map.of()),
                true, false, new RemoteTool(definition, client));
    }

    private Flux<ChatResponse> answer(String text) {
        return Flux.just(ChatResponse.builder().finishReason("stop")
                .content(List.of(TextBlock.builder().text(text).build())).build());
    }

    private Flux<ChatResponse> requestTool(String name, String id, Map<String,Object> args) throws Exception {
        var call = ToolUseBlock.builder().id(id).name(name).input(args)
                .content(Jackson2ObjectMapperBuilder.json().build().writeValueAsString(args)).build();
        return Flux.just(ChatResponse.builder().finishReason("tool_calls").content(List.of(call)).build());
    }

    private static final String EMPTY = "{\"decisions\":[],\"explanation\":\"没有需要长期记住的内容\"}";

    private AgentMemoryFlusher flusher(Model model) {
        return new AgentMemoryFlusher(grantingLock(), repository, judge(model), memory);
    }

    private AgentMemoryLearner learner(Model model) {
        return new AgentMemoryLearner(grantingLock(), repository, judge(model), memory);
    }

    private AgentMemoryJudge judge(Model model) {
        AgentPromptResolver resolver = mock(AgentPromptResolver.class);
        when(resolver.render(any(), anyMap())).thenReturn("抽取提示词");
        return new AgentMemoryJudge(model, new AgentProperties(), resolver, memory, Jackson2ObjectMapperBuilder.json().build());
    }

    private AgentMemoryLock grantingLock() {
        AgentMemoryLock lock = mock(AgentMemoryLock.class);
        when(lock.tryAcquire(anyString())).thenReturn(mock(RLock.class));
        return lock;
    }

    private Model answering(String raw) {
        Model model = mock(Model.class);
        when(model.stream(anyList(), any(), any())).thenReturn(Flux.just(ChatResponse.builder().finishReason("stop")
                .content(List.of(TextBlock.builder().text(raw).build())).build()));
        return model;
    }

    @SuppressWarnings("unchecked")
    private List<String> judgeInput(Model model) {
        ArgumentCaptor<List<Msg>> messages = ArgumentCaptor.forClass(List.class);
        verify(model).stream(messages.capture(), any(), any());
        return messages.getValue().stream().map(Msg::getTextContent).toList();
    }

    private Seed seed(List<Step> steps) {
        String user = IdWorker.getIdStr();
        users.add(user);
        // 与聊天入口同序：先建游标再写消息，种子全部算待整理
        repository.ensureCursor(user);
        Map<String, String> conversations = new LinkedHashMap<>();
        String last = null;
        for (Step step : steps) {
            String conversation = conversations.computeIfAbsent(step.conversation, ignored -> IdWorker.getIdStr());
            String id = insert(user, conversation, step.role, step.content);
            if (step.role.equals("user")) {
                last = id;
            }
        }
        return new Seed(user, conversations, last);
    }

    private String insert(String user, String conversation, String role, String content) {
        String id = IdWorker.getIdStr();
        jdbc.update("insert into t_agent_message (id,conversation_id,user_id,role,content) values (?,?,?,?,?)",
                id, conversation, user, role, content);
        return id;
    }

    private String cursor(String user) {
        return jdbc.queryForObject("select last_message_id from t_agent_memory_cursor where user_id=?", String.class, user);
    }

    private static Path root() {
        Path path = Path.of("").toAbsolutePath();
        while (path != null && !Files.exists(path.resolve("bootstrap/src/main/resources/application.yaml"))) path = path.getParent();
        if (path == null) throw new IllegalStateException("找不到当前应用配置");
        return path;
    }

    private record Seed(String user, Map<String, String> conversations, String lastUserMessage) {
    }

    private record Step(String conversation, String role, String content) {
    }
}
