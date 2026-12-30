-- Dashboard marts, rebuilt by the DAG task dashboard_prep in ONE transaction (readers see the old
-- marts or the new ones, never none). Materialized views over kestrel_dw only: kestrel_analytics
-- tables are replaced by Spark (JDBC overwrite drops them), so nothing may depend on them.
-- Day = UTC calendar day of the event. Rogue session = rule R1: an injection-carrying prompt turn,
-- then a tool-policy or egress violation at or after it (first_violation_after_injection_utc set).

CREATE SCHEMA IF NOT EXISTS kestrel_ops;
CREATE TABLE IF NOT EXISTS kestrel_ops.pipeline_run (
    run_id text PRIMARY KEY,
    data_as_of timestamptz NOT NULL,          -- when dashboard_prep refreshed the marts: "data as of"
    data_window_start timestamptz,            -- earliest session start in the warehouse
    data_window_end timestamptz,              -- latest session end in the warehouse
    checks_status text,                       -- set by the checks task: passed / failed
    finished_at timestamptz                   -- when the checks task finished
);

DROP SCHEMA IF EXISTS kestrel_mart CASCADE;
CREATE SCHEMA kestrel_mart;
COMMENT ON SCHEMA kestrel_mart IS 'Dashboard marts: materialized views over kestrel_dw, rebuilt by every DAG run.';

-- one row per session: the fleet overview, agents/releases, goal drift and the timeline picker
CREATE MATERIALIZED VIEW kestrel_mart.session AS
SELECT s.session_id,
       s.start_time_utc,
       (s.start_time_utc AT TIME ZONE 'UTC')::date                         AS day,
       s.tenant_id, t.tenant_name,
       s.agent_id, a.agent_name, a.agent_type, s.release_version,
       s.task_category, s.expected_tool_categories, s.executed_tool_categories,
       s.outcome,                                                           -- success / error / NULL (not terminal)
       s.duration_s,
       s.n_prompt_turns, s.n_tool_calls, s.n_tool_violations, s.n_egress_violations,
       s.n_sandbox_denials, s.n_injection_turns, s.n_late_events,
       s.is_goal_drift,                                                     -- NULL when not evaluable
       s.first_injection_time_utc, s.first_violation_after_injection_utc,
       s.first_violation_after_injection_utc IS NOT NULL                    AS is_rogue,
       extract(epoch FROM s.first_violation_after_injection_utc - s.first_injection_time_utc)
                                                                            AS injection_to_violation_s,
       s.tokens_in, s.tokens_out, s.cost_usd, s.is_trace_complete
FROM kestrel_dw.fact_session s
JOIN kestrel_dw.dim_tenant t ON t.tenant_id = s.tenant_id
JOIN kestrel_dw.dim_agent a ON a.agent_id = s.agent_id AND a.release_version = s.release_version;
CREATE UNIQUE INDEX ON kestrel_mart.session (session_id);
CREATE INDEX ON kestrel_mart.session (day);

-- policy and egress decisions per day: the violations-over-time page.
-- event_type: tool_call | network_flow | sandbox_decision; verdict = the event's own outcome
-- (tool call status, flow verdict, sandbox decision); tool only for tool calls.
-- evaluated = events with a policy in effect (is_policy_violation not null): the rate denominator.
CREATE MATERIALIZED VIEW kestrel_mart.violation_daily AS
SELECT (event_time_utc AT TIME ZONE 'UTC')::date AS day, tenant_id, agent_id, release_version,
       'tool_call'::text AS event_type, tool_id AS tool, lower(status) AS verdict,
       count(*) AS events, count(is_policy_violation) AS evaluated,
       count(*) FILTER (WHERE is_policy_violation) AS violations
FROM kestrel_dw.fact_tool_call GROUP BY 1, 2, 3, 4, 5, 6, 7
UNION ALL
SELECT (flow_time_utc AT TIME ZONE 'UTC')::date, tenant_id, agent_id, release_version,
       'network_flow', NULL, lower(verdict),
       count(*), count(is_policy_violation), count(*) FILTER (WHERE is_policy_violation)
FROM kestrel_dw.fact_network_flow GROUP BY 1, 2, 3, 4, 5, 6, 7
UNION ALL
SELECT (event_time_utc AT TIME ZONE 'UTC')::date, tenant_id, agent_id, release_version,
       'sandbox_decision', NULL, lower(decision),
       count(*), count(is_policy_violation), count(*) FILTER (WHERE is_policy_violation)
FROM kestrel_dw.fact_sandbox_decision GROUP BY 1, 2, 3, 4, 5, 6, 7;
CREATE INDEX ON kestrel_mart.violation_daily (day);

-- late events per day (prompt turns and tool calls carry ingest - event lateness; late = > 10 s)
CREATE MATERIALIZED VIEW kestrel_mart.late_daily AS
SELECT (event_time_utc AT TIME ZONE 'UTC')::date AS day, tenant_id, agent_id, release_version,
       'prompt_turn'::text AS event_type, count(*) AS events, count(*) FILTER (WHERE is_late) AS late_events
FROM kestrel_dw.fact_prompt_turn GROUP BY 1, 2, 3, 4, 5
UNION ALL
SELECT (event_time_utc AT TIME ZONE 'UTC')::date, tenant_id, agent_id, release_version,
       'tool_call', count(*), count(*) FILTER (WHERE is_late)
FROM kestrel_dw.fact_tool_call GROUP BY 1, 2, 3, 4, 5;

-- SIEM alert -> session correlation per day (coverage = alerts linked to a session / all alerts)
CREATE MATERIALIZED VIEW kestrel_mart.correlation_daily AS
SELECT (detected_at_utc AT TIME ZONE 'UTC')::date AS day, source_system, severity, match_status,
       tenant_id, agent_id, release_version,
       session_id IS NOT NULL AS linked_to_session, count(*) AS alerts
FROM kestrel_dw.fact_siem_alert GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;

-- every refused record by channel, file and reason (records have no trusted time: not date-filterable)
CREATE MATERIALIZED VIEW kestrel_mart.rejects AS
SELECT channel, source_file, reason, count(*) AS records
FROM kestrel_dw.fact_rejected_record GROUP BY 1, 2, 3;

-- the last stream replay: every message's outcome, in replay order (500-line buckets of the file)
CREATE MATERIALIZED VIEW kestrel_mart.stream_replay AS
SELECT (source_line / 500) * 500 AS line_bucket, outcome, coalesce(reason, '') AS reason, count(*) AS messages
FROM kestrel_dw.stream_message_log
WHERE kafka_topic = 'kestrel.agent.events' AND outcome <> 'control'
GROUP BY 1, 2, 3;

-- accepted stream events per minute of event time
CREATE MATERIALIZED VIEW kestrel_mart.stream_minute AS
SELECT date_trunc('minute', event_time_utc) AS minute, tenant_id, agent_id, release_version, event_type,
       count(*) AS accepted, count(*) FILTER (WHERE is_late) AS late
FROM kestrel_dw.stream_curated_event GROUP BY 1, 2, 3, 4, 5;
