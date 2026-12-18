#[cfg(test)]
mod tests {
    use crate::rpc_query_context::{
        QueryMemoryRequest, RpcQueryContextRuntime, RpcTaskAdmissionResources,
    };
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::node_execution_resources::NodeExecutionResources;
    use novarocks_execution::runtime::query_options::QueryOptions;

    use novarocks_execution_types::QueryId;
    use novarocks_memory::{LocalMemoryManager, MemoryTrackingContext};
    use novarocks_rpc_codec::lifecycle::{AttemptId, QueryExecutionId};
    use std::sync::Arc;

    fn execution(query: QueryId, attempt: u64) -> QueryExecutionId {
        QueryExecutionId::new(query, AttemptId::new(attempt).unwrap()).unwrap()
    }
    fn admit(
        runtime: &RpcQueryContextRuntime,
        context: &Arc<NodeExecutionResources>,
        _task: UniqueId,
        limit: Option<i64>,
    ) -> Result<RpcTaskAdmissionResources, String> {
        let memory = runtime
            .prepare_query_memory_typed(context, request(limit))
            .map_err(|error| error.to_string())?;
        Ok(runtime.prepare_admission_with_memory(memory, None))
    }
    fn manager(limit: u64) -> Arc<LocalMemoryManager> {
        Arc::new(LocalMemoryManager::for_worker(64 << 20, 16 << 20, limit).unwrap())
    }

    fn request(limit: Option<i64>) -> QueryMemoryRequest {
        QueryMemoryRequest::from(&QueryOptions {
            query_memory_limit_per_node_bytes: limit,
            ..Default::default()
        })
    }

    fn memory(context: &NodeExecutionResources) -> &MemoryTrackingContext {
        context.memory_binding().memory_context()
    }

    #[test]
    fn node_execution_freezes_the_node_or_narrower_session_limit() {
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
    fn preparation_rollback_releases_only_its_task_reference_and_keeps_the_node_execution_owner() {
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
            "the original NodeExecution still owns its resources"
        );
        drop(context);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn releasing_the_node_execution_keeps_the_query_limit_until_its_last_task_exits() {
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
        let task_scope = task_memory.memory_context().record_ref();
        assert_ne!(task_scope, original_scope);
        assert_eq!(guard.memory_context().unwrap().record_ref(), task_scope);
        assert_eq!(context.active_tasks(), 1);
        drop(task_memory);
        drop(context);
        assert!(weak.upgrade().is_none());

        assert_eq!(
            guard.memory_context().unwrap().query().generation(),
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
    fn equal_execution_keys_do_not_replace_the_original_node_execution_resource_reference() {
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
        assert!(
            original
                .query_memory()
                .unwrap()
                .memory_context()
                .same_context(memory(&first))
        );
        assert!(!memory(&first).same_context(memory(&second)));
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
        assert!(
            first
                .query_memory()
                .unwrap()
                .memory_context()
                .same_context(second.query_memory().unwrap().memory_context())
        );
        assert_eq!(first.query_memory().unwrap().execution(), execution(id, 1));
        assert_eq!(overlapping.memory_binding().execution(), execution(id, 2));

        let mut held = memory(&context).growth();
        held.set_bytes(800).unwrap();
        assert!(memory(&overlapping).growth().set_bytes(225).is_err());
        assert!(admit(&runtime, &context, UniqueId::new(91103, 3), Some(2048)).is_err());
        assert_eq!(context.active_tasks(), 2);
        assert_eq!(overlapping.active_tasks(), 0);
        drop(held);
        assert_eq!(memory(&overlapping).query().accounted_bytes(), 0);
    }
}
