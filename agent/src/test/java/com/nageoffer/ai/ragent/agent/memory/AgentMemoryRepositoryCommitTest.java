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

import com.nageoffer.ai.ragent.agent.dao.mapper.AgentMemoryCursorMapper;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentMemoryMapper;
import com.nageoffer.ai.ragent.agent.dao.mapper.AgentMessageMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class AgentMemoryRepositoryCommitTest {
    private final MemoryLedger ledger = mock(MemoryLedger.class);
    private final AgentMemoryCursorMapper cursors = mock(AgentMemoryCursorMapper.class);
    private final AgentMemoryMapper facts = mock(AgentMemoryMapper.class);
    private final AgentMemoryRepository repository = new AgentMemoryRepository(facts, cursors,
            mock(AgentMessageMapper.class), new AgentMemoryProperties(), ledger);
    private final AgentMemoryEdit edit = AgentMemoryEdit.plan(List.of(), List.of(), 1);

    @Test
    void flushOnlySubmitsProposals() {
        when(ledger.propose("u", "FLUSH", edit)).thenReturn(List.of("a"));
        assertThat(repository.commitFlush("u", edit)).containsExactly("a");
        verifyNoInteractions(cursors, facts);
    }

    @Test
    void staleCursorCannotSubmit() {
        assertThat(repository.commitBackground("u", "1", "3", edit)).isFalse();
        verifyNoInteractions(ledger, facts);
    }

    @Test
    void backgroundAdvancesBeforeSubmitting() {
        when(cursors.advance("u", "1", "3")).thenReturn(1);
        assertThat(repository.commitBackground("u", "1", "3", edit)).isTrue();
        var order = inOrder(cursors, ledger);
        order.verify(cursors).advance("u", "1", "3");
        order.verify(ledger).propose("u", "BACKGROUND", edit);
        verifyNoInteractions(facts);
    }

    @Test
    void proposalFailuresEscapeTheTransaction() {
        when(ledger.propose("u", "FLUSH", edit)).thenThrow(IllegalStateException.class);
        assertThatThrownBy(() -> repository.commitFlush("u", edit)).isInstanceOf(IllegalStateException.class);
    }
}
