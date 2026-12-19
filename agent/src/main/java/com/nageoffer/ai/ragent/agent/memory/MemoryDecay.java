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

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import lombok.Data;

/** 用户确认时置信度为 1。每次读取根据经过时间计算，查询和模型使用都不续期。 */
@Data
public class MemoryDecay {
    private boolean enabled = true;
    @Min(1)
    private int preferenceHalfLifeDays = 90;
    @Min(1)
    private int factHalfLifeDays = 365;
    private double hotThreshold = 0.5;
    private double coldThreshold = 0.125;

    @AssertTrue(message = "记忆衰减阈值必须满足 0 < cold-threshold < hot-threshold <= 1")
    public boolean isThresholdOrderValid() {
        return 0 < coldThreshold && coldThreshold < hotThreshold && hotThreshold <= 1;
    }

    public enum Tier { PROTECTED, HOT, WARM, COLD }
    public record Weight(double confidence, Tier tier, Integer halfLifeDays) {}

    public Weight evaluate(MemoryLedger.Kind kind, double elapsedSeconds) {
        if (kind == MemoryLedger.Kind.AVOID) {
            return new Weight(1, Tier.PROTECTED, null);
        }
        if (!enabled) {
            return new Weight(1, Tier.HOT, null);
        }
        int days = kind == MemoryLedger.Kind.PREFER ? preferenceHalfLifeDays : factHalfLifeDays;
        double confidence = Math.pow(0.5, Math.max(0, elapsedSeconds) / (days * 86400.0));
        Tier tier = confidence >= hotThreshold ? Tier.HOT : confidence >= coldThreshold ? Tier.WARM : Tier.COLD;
        return new Weight(confidence, tier, days);
    }
}
