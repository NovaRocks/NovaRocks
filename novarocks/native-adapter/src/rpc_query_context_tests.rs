#[cfg(test)]
mod tests {
    use crate::rpc_query_context::{
        QueryMemoryRequest, RpcQueryContextRuntime, RpcTaskAdmissionResources,
    };
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::execution_runtime::{
        ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig,
    };
    use novarocks_execution::runtime::function_set::{
        ExecutionFunctionSetBuilder, SealedExecutionFunctionSet,
    };
    use novarocks_execution::runtime::mem_tracker::{self, MemTracker};
    use novarocks_execution::runtime::participation_resources::ParticipationResources;
    use novarocks_execution::runtime::query_options::QueryOptions;
    use novarocks_execution::runtime::runtime_state::RuntimeState;
    use novarocks_execution_types::QueryId;
    use novarocks_memory::{LocalMemoryManager, MemoryScope};
    use novarocks_rpc_codec::lifecycle::{AttemptId, QueryExecutionId};
    use std::sync::Arc;

    fn execution(query: QueryId, attempt: u64) -> QueryExecutionId {
        QueryExecutionId::new(query, AttemptId::new(attempt).unwrap()).unwrap()
    }
    fn admit(
        runtime: &RpcQueryContextRuntime,
        context: &Arc<ParticipationResources>,
        task: UniqueId,
        limit: Option<i64>,
    ) -> Result<RpcTaskAdmissionResources, String> {
        let memory = runtime
            .prepare_query_memory_typed(context, request(limit))
            .map_err(|error| error.to_string())?;
        Ok(runtime.prepare_admission_with_memory(task, memory, None))
    }
    fn manager(limit: u64) -> Arc<LocalMemoryManager> {
        Arc::new(LocalMemoryManager::for_worker(64 << 20, 16 << 20, limit).unwrap())
    }

    fn request(limit: Option<i64>) -> QueryMemoryRequest {
        QueryMemoryRequest::from(&QueryOptions {
            node_query_memory_limit_bytes: limit,
            ..Default::default()
        })
    }

    fn memory(context: &ParticipationResources) -> &MemoryScope {
        context.memory_binding().memory_scope().unwrap()
    }

    fn execution_runtime(manager: Arc<LocalMemoryManager>) -> Arc<ExecutionRuntime> {
        let config = ExecutionRuntimeConfig {
            driver_threads: 1,
            driver_time_slice:
                novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
            exchange_send_buffer_bytes: 1,
            partitioning_buffer_bytes:
                novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
            operator_buffer_chunks: 1,
            local_exchange_buffer_mem_limit_per_driver: 1,
            local_exchange_max_buffered_rows: -1,
            runtime_filter_scan_wait_time_ms_override: None,
            runtime_filter_wait_timeout_ms_override: None,
            sink_io_worker_threads: 1,
            sink_io_max_blocking_threads: 1,
        };
        let mut builder = ExecutionFunctionSetBuilder::new();
        novarocks_builtin_functions::contribute_builtin_functions(builder.catalog_builder_mut())
            .expect("builtin function metadata");
        let function_set: Arc<SealedExecutionFunctionSet> =
            Arc::new(builder.seal().expect("builtin execution function set"));
        Arc::new(
            ExecutionRuntime::new_worker(
                config,
                function_set,
                manager,
                ExchangeFlowLimits::default(),
            )
            .expect("execution runtime"),
        )
    }

    fn process_root_children_labelled(label: &str) -> Vec<Arc<MemTracker>> {
        mem_tracker::process_mem_tracker()
            .children()
            .into_iter()
            .filter(|child| child.label() == label)
            .collect()
    }

    #[test]
    fn participation_freezes_the_node_or_narrower_session_limit() {
        let runtime = RpcQueryContextRuntime::new(manager(4096));
        for (index, session, expected) in [
            (1, None, 4096),
            (2, Some(2048), 2048),
            (3, Some(8192), 4096),
        ] {
            let context = runtime
                .establish_query_resources(
                    execution(QueryId::new(91200, index), 1),
                    request(session),
                )
                .unwrap();
            let query = memory(&context).query();
            assert_eq!(query.limit_bytes(), expected);
            assert!(
                runtime
                    .prepare_query_memory_typed(&context, request(session))
                    .is_ok()
            );
            assert!(
                runtime
                    .prepare_query_memory_typed(&context, request(Some(1024)))
                    .is_err()
            );
            assert_eq!(query.limit_bytes(), expected);
        }
        assert!(
            runtime
                .establish_query_resources(execution(QueryId::new(91200, 4), 1), request(Some(0)))
                .is_ok()
        );
    }

    #[test]
    fn preparation_rollback_releases_only_its_task_reference_and_keeps_the_participation_owner() {
        let runtime = RpcQueryContextRuntime::new(manager(16 << 20));
        let context = runtime
            .establish_query_resources(execution(QueryId::new(91411, 91412), 1), request(None))
            .unwrap();
        let running = context.task_guard();
        let first_preparation = runtime
            .prepare_query_memory_typed(&context, request(None))
            .unwrap();
        let last_preparation = runtime
            .prepare_query_memory_typed(&context, request(None))
            .unwrap();
        assert_eq!(context.active_tasks(), 3);
        drop(first_preparation);
        assert_eq!(context.active_tasks(), 2);
        drop(running);
        assert_eq!(context.active_tasks(), 1);
        drop(last_preparation);
        assert_eq!(context.active_tasks(), 0);
        let weak = Arc::downgrade(&context);
        assert!(
            weak.upgrade().is_some(),
            "the original Participation still owns its resources"
        );
        drop(context);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn releasing_the_participation_keeps_the_query_limit_until_its_last_task_exits() {
        let manager = manager(16 << 20);
        let runtime = RpcQueryContextRuntime::new(manager.clone());
        let id = QueryId::new(91111, 91112);
        let context = runtime
            .establish_query_resources(execution(id, 1), request(Some(4096)))
            .unwrap();
        let original_scope = memory(&context).record_ref();
        let generation = memory(&context).query().generation();
        let weak = Arc::downgrade(&context);
        let (task_memory, guard) = context.prepare_task_memory(3).unwrap();
        let task_scope = task_memory.memory_scope().unwrap().record_ref();
        assert_ne!(task_scope, original_scope);
        assert_eq!(guard.memory_scope().unwrap().record_ref(), task_scope);
        assert_eq!(context.active_tasks(), 1);
        drop(task_memory);
        drop(context);
        assert!(weak.upgrade().is_none());

        assert_eq!(
            guard.memory_scope().unwrap().query().generation(),
            generation
        );
        assert!(
            runtime
                .establish_query_resources(execution(id, 2), request(Some(8192)))
                .is_err()
        );
        assert_eq!(manager.live_queries(), 1);
        drop(guard);
        assert!(weak.upgrade().is_none());
        assert_eq!(manager.live_queries(), 0);

        let successor = runtime
            .establish_query_resources(execution(id, 2), request(Some(8192)))
            .unwrap();
        assert_eq!(memory(&successor).query().limit_bytes(), 8192);
        assert_ne!(memory(&successor).query().generation(), generation);
        assert_eq!(successor.active_tasks(), 0);
    }

    #[test]
    fn equal_execution_keys_do_not_replace_the_original_participation_resource_reference() {
        let runtime = RpcQueryContextRuntime::new(manager(16 << 20));
        let execution = execution(QueryId::new(91421, 91422), 1);
        let request = request(Some(1024));
        let first = runtime
            .establish_query_resources(execution, request)
            .unwrap();
        let second = runtime
            .establish_query_resources(execution, request)
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        assert!(memory(&first).query().same_query(memory(&second).query()));

        let original = admit(&runtime, &first, UniqueId::new(91423, 1), Some(1024)).unwrap();
        assert!(Arc::ptr_eq(&original.query_mem_tracker(), &first.tracker()));
        assert!(!Arc::ptr_eq(
            &original.query_mem_tracker(),
            &second.tracker()
        ));
        assert_eq!(first.active_tasks(), 1);
        assert_eq!(second.active_tasks(), 0);
    }

    #[test]
    fn rpc_admission_shares_only_the_query_limit_and_preserves_the_original_attempt() {
        let runtime = RpcQueryContextRuntime::new(manager(16 << 20));
        let id = QueryId::new(91101, 91102);
        let context = runtime
            .establish_query_resources(execution(id, 1), request(Some(1024)))
            .unwrap();
        let overlapping = runtime
            .establish_query_resources(execution(id, 2), request(Some(1024)))
            .unwrap();
        assert!(
            memory(&overlapping)
                .query()
                .same_query(memory(&context).query())
        );
        let first = admit(&runtime, &context, UniqueId::new(91103, 1), Some(1024)).unwrap();
        let second = admit(&runtime, &context, UniqueId::new(91103, 2), Some(1024)).unwrap();
        assert!(Arc::ptr_eq(
            &first.query_mem_tracker(),
            &second.query_mem_tracker()
        ));
        assert_eq!(first.query_memory().unwrap().execution(), execution(id, 1));
        assert_eq!(overlapping.memory_binding().execution(), execution(id, 2));

        let held = memory(&context).try_prepaid(800).unwrap();
        assert!(memory(&overlapping).try_prepaid(225).is_err());
        assert!(admit(&runtime, &context, UniqueId::new(91103, 3), Some(2048)).is_err());
        assert_eq!(context.active_tasks(), 2);
        assert_eq!(overlapping.active_tasks(), 0);
        drop(held);
        assert_eq!(memory(&overlapping).query().accounted_bytes(), 0);
    }

    #[test]
    fn worker_tracker_observations_do_not_consume_query_capacity() {
        let runtime = RpcQueryContextRuntime::new(manager(16 << 20));
        let context = runtime
            .establish_query_resources(
                execution(QueryId::new(91301, 91302), 1),
                request(Some(4096)),
            )
            .unwrap();
        let admitted = admit(&runtime, &context, UniqueId::new(91303, 1), Some(4096)).unwrap();
        let tracker = admitted.query_mem_tracker();
        assert_eq!(tracker.limit(), -1);
        tracker.consume(8192);
        let scope = memory(&context);
        assert_eq!(scope.query().accounted_bytes(), 0);
        let credit = scope.try_prepaid(4096).unwrap();
        assert_eq!(scope.query().accounted_bytes(), 4096);
        tracker.release(8192);
        assert_eq!(scope.query().accounted_bytes(), 4096);
        drop(credit);
        assert_eq!(scope.query().accounted_bytes(), 0);
    }

    #[test]
    fn worker_query_tracker_and_execution_fallback_share_parent_and_label() {
        let query_id = QueryId::new(0x6d65_6d31, 0x6d65_6d32);
        let label = mem_tracker::query_tracker_label(query_id.high(), query_id.low());
        assert!(process_root_children_labelled(&label).is_empty());
        let manager = manager(16 << 20);
        let runtime = RpcQueryContextRuntime::new(manager.clone());
        let context = runtime
            .establish_query_resources(execution(query_id, 1), request(None))
            .unwrap();
        let admitted = admit(&runtime, &context, UniqueId::new(0x6d65_6d33, 1), None).unwrap();
        let from_context = admitted.query_mem_tracker();
        assert_eq!(from_context.label(), label);
        let after_context = process_root_children_labelled(&label);
        assert_eq!(after_context.len(), 1);
        assert!(Arc::ptr_eq(&after_context[0], &from_context));
        let _state = RuntimeState::for_local_execution(
            None,
            None,
            Some(query_id),
            Some(UniqueId::new(0x6d65_6d33, 0x6d65_6d34)),
            None,
            None,
            Some(execution_runtime(manager)),
        );
        let after_state = process_root_children_labelled(&label);
        assert_eq!(after_state.len(), 2);
        assert!(
            after_state
                .iter()
                .any(|child| Arc::ptr_eq(child, &from_context))
        );
    }
}
