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

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.util.Map;

import static com.nageoffer.ai.ragent.agent.memory.MemoryDecay.Tier.*;
import static com.nageoffer.ai.ragent.agent.memory.MemoryLedger.Kind.*;
import static org.assertj.core.api.Assertions.assertThat;

class MemoryDecayTest {
    private static final double DAY = 86400;
    private final MemoryDecay policy = new MemoryDecay();

    @Test
    void tiersFollowTheElapsedTimeIncludingExactBoundaries() {
        assertThat(policy.evaluate(PREFER, -1).confidence()).isEqualTo(1);
        assertThat(policy.evaluate(PREFER, 90 * DAY)).isEqualTo(new MemoryDecay.Weight(0.5, HOT, 90));
        assertThat(policy.evaluate(PREFER, 90 * DAY + 1).tier()).isEqualTo(WARM);
        assertThat(policy.evaluate(PREFER, 180 * DAY).confidence()).isEqualTo(0.25);
        assertThat(policy.evaluate(PREFER, 270 * DAY)).isEqualTo(new MemoryDecay.Weight(0.125, WARM, 90));
        assertThat(policy.evaluate(PREFER, 270 * DAY + 1).tier()).isEqualTo(COLD);
        assertThat(policy.evaluate(FACT, 365 * DAY)).isEqualTo(new MemoryDecay.Weight(0.5, HOT, 365));
        assertThat(policy.evaluate(AVOID, 9999 * DAY)).isEqualTo(new MemoryDecay.Weight(1, PROTECTED, null));
    }

    @Test
    void thresholdsAndHalfLivesAreConfigurable() {
        policy.setPreferenceHalfLifeDays(7);
        policy.setHotThreshold(0.8);
        policy.setColdThreshold(0.3);
        assertThat(policy.evaluate(PREFER, 7 * DAY).tier()).isEqualTo(WARM);
        assertThat(policy.evaluate(PREFER, 14 * DAY).tier()).isEqualTo(COLD);
        policy.setColdThreshold(0.8);
        assertThat(policy.isThresholdOrderValid()).isFalse();
        policy.setColdThreshold(-1);
        assertThat(policy.isThresholdOrderValid()).isFalse();
    }

    @Test
    void applicationPropertiesConfigureThePolicyUsedByTheLedger() {
        var source = new MapConfigurationPropertySource(Map.of(
                "agent.memory.decay.preference-half-life-days", "14",
                "agent.memory.decay.fact-half-life-days", "180",
                "agent.memory.decay.cold-threshold", "0.2",
                "agent.memory.decay.hot-threshold", "0.7"));
        var configured = new Binder(source).bind("agent.memory",AgentMemoryProperties.class).get().getDecay();
        assertThat(configured.evaluate(PREFER,14 * DAY).tier()).isEqualTo(WARM);
        assertThat(configured.evaluate(PREFER,42 * DAY).tier()).isEqualTo(COLD);
        assertThat(configured.evaluate(FACT,180 * DAY).confidence()).isEqualTo(0.5);
    }

    @Test
    void disablingDecayKeepsRestrictionsAndIgnoresAge() {
        policy.setEnabled(false);
        assertThat(policy.evaluate(AVOID, 3000 * DAY).tier()).isEqualTo(PROTECTED);
        assertThat(policy.evaluate(PREFER, 3000 * DAY)).isEqualTo(new MemoryDecay.Weight(1, HOT, null));
    }
}
