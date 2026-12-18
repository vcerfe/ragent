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

package com.nageoffer.ai.ragent.agent.dao.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import com.nageoffer.ai.ragent.agent.dao.entity.AgentContextCompactionDO;

public interface AgentContextCompactionMapper extends BaseMapper<AgentContextCompactionDO> {
    @Select("""
            SELECT run_epoch FROM t_agent_conversation
            WHERE user_id=#{user} AND conversation_id=#{session} AND deleted=0 FOR UPDATE
            """)
    Long lockEpoch(@Param("user") String user, @Param("session") String session);

    @Insert("""
            INSERT INTO t_agent_context_compaction(id,user_id,conversation_id,generation,summary,
                material_msg_count,material_chars,summary_chars,context_chars_before,context_chars_after,
                compaction_id,sources)
            SELECT #{meta.compactionId},#{user},#{session},coalesce(max(generation),0)+1,#{summary},
                #{meta.materialCount},#{meta.materialChars},#{length},#{meta.beforeChars},#{meta.afterChars},
                #{meta.compactionId},#{sources}::jsonb
            FROM t_agent_context_compaction WHERE user_id=#{user} AND conversation_id=#{session}
            ON CONFLICT(compaction_id) DO NOTHING
            """)
    int archive(@Param("user") String user, @Param("session") String session,
                @Param("summary") String summary, @Param("length") int length,
                @Param("meta") java.util.Map<String,Object> metadata, @Param("sources") String sources);
}
