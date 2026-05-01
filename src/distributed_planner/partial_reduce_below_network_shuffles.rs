use crate::distributed_planner::distributed_config::DistributedConfig;
use datafusion::common::DataFusionError;
use datafusion::config::ConfigOptions;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// Inserts [`AggregateMode::PartialReduce`] above the hash [`RepartitionExec`] in each
/// producer stage, merging partial-aggregate rows after hash repartitioning has grouped
/// same keys into the same partition.
pub(crate) fn partial_reduce_below_network_shuffles(
    plan: Arc<dyn ExecutionPlan>,
    cfg: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let _partial_reduce_enabled = DistributedConfig::from_config_options(cfg)?.partial_reduce;
    // DataFusion 51 does not expose AggregateMode::PartialReduce. Preserve the plan unchanged
    // during the downgrade rather than synthesizing a semantically different aggregate mode.
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use crate::distributed_planner::session_state_builder_ext::SessionStateBuilderExt;
    use crate::test_utils::in_memory_channel_resolver::InMemoryWorkerResolver;
    use crate::test_utils::parquet::register_parquet_tables;
    use crate::{DistributedExt, assert_snapshot, display_plan_ascii};
    use datafusion::common::assert_not_contains;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    #[tokio::test]
    async fn grouped_aggregation() {
        let explain =
            sql_to_explain(r#"SELECT "RainToday", COUNT(*) FROM weather GROUP BY "RainToday""#)
                .await;
        assert_snapshot!(explain, @r"
        ┌───── DistributedExec ── Tasks: t0:[p0]
        │ CoalescePartitionsExec
        │   [Stage 2] => NetworkCoalesceExec: output_partitions=8, input_tasks=2
        └──────────────────────────────────────────────────
          ┌───── Stage 2 ── Tasks: t0:[p0..p3] t1:[p0..p3]
          │ ProjectionExec: expr=[RainToday@0 as RainToday, count(Int64(1))@1 as count(*)]
          │   AggregateExec: mode=FinalPartitioned, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
          │     CoalesceBatchesExec: target_batch_size=8192
          │       [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
          └──────────────────────────────────────────────────
            ┌───── Stage 1 ── Tasks: t0:[p0..p7] t1:[p0..p7] t2:[p0..p7]
            │ RepartitionExec: partitioning=Hash([RainToday@0], 8), input_partitions=4
            │   RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
            │     AggregateExec: mode=Partial, gby=[RainToday@0 as RainToday], aggr=[count(Int64(1))]
            │       PartitionIsolatorExec: tasks=3 partitions=3
            │         DataSourceExec: file_groups={3 groups: [[/testdata/weather/result-000000.parquet], [/testdata/weather/result-000001.parquet], [/testdata/weather/result-000002.parquet]]}, projection=[RainToday], file_type=parquet
            └──────────────────────────────────────────────────
        ");
    }

    #[tokio::test]
    async fn non_aggregation() {
        let explain = sql_to_explain(r#"SELECT * FROM weather LIMIT 10"#).await;
        assert_not_contains!(explain, "PartialReduce");
    }

    #[tokio::test]
    async fn global_aggregation() {
        let explain = sql_to_explain(r#"SELECT COUNT(*) FROM weather"#).await;
        assert_not_contains!(explain, "PartialReduce");
    }

    #[tokio::test]
    async fn partial_reduce_disabled_by_default() {
        let explain = sql_to_explain_default(
            r#"SELECT "RainToday", COUNT(*) FROM weather GROUP BY "RainToday""#,
        )
        .await;
        assert_not_contains!(explain, "PartialReduce");
    }

    async fn sql_to_explain(query: &str) -> String {
        sql_to_explain_impl(query, true).await
    }

    async fn sql_to_explain_default(query: &str) -> String {
        sql_to_explain_impl(query, false).await
    }

    async fn sql_to_explain_impl(query: &str, partial_reduce: bool) -> String {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(4))
            .with_distributed_planner()
            .with_distributed_worker_resolver(InMemoryWorkerResolver::new(3))
            .with_distributed_partial_reduce(partial_reduce)
            .unwrap()
            .build();

        let ctx = SessionContext::new_with_state(state);
        register_parquet_tables(&ctx).await.unwrap();
        let df = ctx.sql(query).await.unwrap();
        let physical_plan = df.create_physical_plan().await.unwrap();
        display_plan_ascii(physical_plan.as_ref(), false)
    }
}
