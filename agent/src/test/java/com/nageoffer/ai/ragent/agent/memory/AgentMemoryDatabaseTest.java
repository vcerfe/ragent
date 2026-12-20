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
import com.nageoffer.ai.ragent.agent.controller.AgentMemoryController;
import com.nageoffer.ai.ragent.framework.context.LoginUser;
import com.nageoffer.ai.ragent.framework.context.UserContext;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import com.nageoffer.ai.ragent.framework.exception.ClientException;
import com.nageoffer.ai.ragent.infra.embedding.EmbeddingService;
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
