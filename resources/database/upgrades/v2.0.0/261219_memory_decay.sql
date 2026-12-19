ALTER TABLE t_agent_memory
    ADD COLUMN last_activated_at timestamptz,
    ADD COLUMN reinforcement_count integer NOT NULL DEFAULT 0 CHECK (reinforcement_count >= 0);

UPDATE t_agent_memory SET last_activated_at = update_time;
ALTER TABLE t_agent_memory
    ALTER COLUMN last_activated_at SET DEFAULT now(),
    ALTER COLUMN last_activated_at SET NOT NULL;

COMMENT ON COLUMN t_agent_memory.last_activated_at IS '最近一次用户确认、修改或强化的时间，读取不会刷新';
COMMENT ON COLUMN t_agent_memory.reinforcement_count IS '当前内容经用户再次确认的次数，内容变化后归零';
