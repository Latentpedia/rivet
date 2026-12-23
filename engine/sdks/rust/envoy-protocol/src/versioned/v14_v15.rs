//! Converters between envoy protocol v14 and v15. v15 adds `ToRivetCypherQueryRequest`,
//! `ToRivetCypherSyncRequest`, `ToEnvoyCypherQueryResponse`, and `ToEnvoyCypherSyncResponse`
//! for co-located 1:1 LadybugDB CSR querying and synchronization.

use anyhow::Result;

use crate::generated::{v14, v15};

pub fn convert_kv_metadata_v14_to_v15(x: v14::KvMetadata) -> Result<v15::KvMetadata> {
	Ok(v15::KvMetadata {
		version: x.version,
		update_ts: x.update_ts,
	})
}

pub fn convert_kv_list_range_query_v14_to_v15(
	x: v14::KvListRangeQuery,
) -> Result<v15::KvListRangeQuery> {
	Ok(v15::KvListRangeQuery {
		start: x.start,
		end: x.end,
		exclusive: x.exclusive,
	})
}

pub fn convert_kv_list_prefix_query_v14_to_v15(
	x: v14::KvListPrefixQuery,
) -> Result<v15::KvListPrefixQuery> {
	Ok(v15::KvListPrefixQuery { key: x.key })
}

pub fn convert_kv_list_query_v14_to_v15(x: v14::KvListQuery) -> Result<v15::KvListQuery> {
	Ok(match x {
		v14::KvListQuery::KvListAllQuery => v15::KvListQuery::KvListAllQuery,
		v14::KvListQuery::KvListRangeQuery(v) => {
			v15::KvListQuery::KvListRangeQuery(convert_kv_list_range_query_v14_to_v15(v)?)
		}
		v14::KvListQuery::KvListPrefixQuery(v) => {
			v15::KvListQuery::KvListPrefixQuery(convert_kv_list_prefix_query_v14_to_v15(v)?)
		}
	})
}

pub fn convert_kv_get_request_v14_to_v15(x: v14::KvGetRequest) -> Result<v15::KvGetRequest> {
	Ok(v15::KvGetRequest { keys: x.keys })
}

pub fn convert_kv_list_request_v14_to_v15(x: v14::KvListRequest) -> Result<v15::KvListRequest> {
	Ok(v15::KvListRequest {
		query: convert_kv_list_query_v14_to_v15(x.query)?,
		reverse: x.reverse,
		limit: x.limit,
	})
}

pub fn convert_kv_put_request_v14_to_v15(x: v14::KvPutRequest) -> Result<v15::KvPutRequest> {
	Ok(v15::KvPutRequest {
		keys: x.keys,
		values: x.values,
	})
}

pub fn convert_kv_delete_request_v14_to_v15(
	x: v14::KvDeleteRequest,
) -> Result<v15::KvDeleteRequest> {
	Ok(v15::KvDeleteRequest { keys: x.keys })
}

pub fn convert_kv_delete_range_request_v14_to_v15(
	x: v14::KvDeleteRangeRequest,
) -> Result<v15::KvDeleteRangeRequest> {
	Ok(v15::KvDeleteRangeRequest {
		start: x.start,
		end: x.end,
	})
}

pub fn convert_kv_error_response_v14_to_v15(
	x: v14::KvErrorResponse,
) -> Result<v15::KvErrorResponse> {
	Ok(v15::KvErrorResponse { message: x.message })
}

pub fn convert_kv_get_response_v14_to_v15(x: v14::KvGetResponse) -> Result<v15::KvGetResponse> {
	Ok(v15::KvGetResponse {
		keys: x.keys,
		values: x.values,
		metadata: x
			.metadata
			.into_iter()
			.map(|v| convert_kv_metadata_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_kv_list_response_v14_to_v15(x: v14::KvListResponse) -> Result<v15::KvListResponse> {
	Ok(v15::KvListResponse {
		keys: x.keys,
		values: x.values,
		metadata: x
			.metadata
			.into_iter()
			.map(|v| convert_kv_metadata_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_kv_request_data_v14_to_v15(x: v14::KvRequestData) -> Result<v15::KvRequestData> {
	Ok(match x {
		v14::KvRequestData::KvGetRequest(v) => {
			v15::KvRequestData::KvGetRequest(convert_kv_get_request_v14_to_v15(v)?)
		}
		v14::KvRequestData::KvListRequest(v) => {
			v15::KvRequestData::KvListRequest(convert_kv_list_request_v14_to_v15(v)?)
		}
		v14::KvRequestData::KvPutRequest(v) => {
			v15::KvRequestData::KvPutRequest(convert_kv_put_request_v14_to_v15(v)?)
		}
		v14::KvRequestData::KvDeleteRequest(v) => {
			v15::KvRequestData::KvDeleteRequest(convert_kv_delete_request_v14_to_v15(v)?)
		}
		v14::KvRequestData::KvDeleteRangeRequest(v) => {
			v15::KvRequestData::KvDeleteRangeRequest(convert_kv_delete_range_request_v14_to_v15(v)?)
		}
		v14::KvRequestData::KvDropRequest => v15::KvRequestData::KvDropRequest,
	})
}

pub fn convert_kv_response_data_v14_to_v15(x: v14::KvResponseData) -> Result<v15::KvResponseData> {
	Ok(match x {
		v14::KvResponseData::KvErrorResponse(v) => {
			v15::KvResponseData::KvErrorResponse(convert_kv_error_response_v14_to_v15(v)?)
		}
		v14::KvResponseData::KvGetResponse(v) => {
			v15::KvResponseData::KvGetResponse(convert_kv_get_response_v14_to_v15(v)?)
		}
		v14::KvResponseData::KvListResponse(v) => {
			v15::KvResponseData::KvListResponse(convert_kv_list_response_v14_to_v15(v)?)
		}
		v14::KvResponseData::KvPutResponse => v15::KvResponseData::KvPutResponse,
		v14::KvResponseData::KvDeleteResponse => v15::KvResponseData::KvDeleteResponse,
		v14::KvResponseData::KvDropResponse => v15::KvResponseData::KvDropResponse,
	})
}

pub fn convert_sqlite_dirty_page_v14_to_v15(
	x: v14::SqliteDirtyPage,
) -> Result<v15::SqliteDirtyPage> {
	Ok(v15::SqliteDirtyPage {
		pgno: x.pgno,
		bytes: x.bytes,
	})
}

pub fn convert_sqlite_fetched_page_v14_to_v15(
	x: v14::SqliteFetchedPage,
) -> Result<v15::SqliteFetchedPage> {
	Ok(v15::SqliteFetchedPage {
		pgno: x.pgno,
		bytes: x.bytes,
	})
}

pub fn convert_sqlite_get_pages_request_v14_to_v15(
	x: v14::SqliteGetPagesRequest,
) -> Result<v15::SqliteGetPagesRequest> {
	Ok(v15::SqliteGetPagesRequest {
		actor_id: x.actor_id,
		pgnos: x.pgnos,
		expected_generation: x.expected_generation,
		expected_head_txid: x.expected_head_txid,
	})
}

pub fn convert_sqlite_get_pages_ok_v14_to_v15(
	x: v14::SqliteGetPagesOk,
) -> Result<v15::SqliteGetPagesOk> {
	Ok(v15::SqliteGetPagesOk {
		pages: x
			.pages
			.into_iter()
			.map(|v| convert_sqlite_fetched_page_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
		head_txid: x.head_txid,
	})
}

pub fn convert_sqlite_error_response_v14_to_v15(
	x: v14::SqliteErrorResponse,
) -> Result<v15::SqliteErrorResponse> {
	Ok(v15::SqliteErrorResponse {
		group: x.group,
		code: x.code,
		message: x.message,
	})
}

pub fn convert_sqlite_get_pages_response_v14_to_v15(
	x: v14::SqliteGetPagesResponse,
) -> Result<v15::SqliteGetPagesResponse> {
	Ok(match x {
		v14::SqliteGetPagesResponse::SqliteGetPagesOk(v) => {
			v15::SqliteGetPagesResponse::SqliteGetPagesOk(convert_sqlite_get_pages_ok_v14_to_v15(
				v,
			)?)
		}
		v14::SqliteGetPagesResponse::SqliteErrorResponse(v) => {
			v15::SqliteGetPagesResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_request_v14_to_v15(
	x: v14::SqliteCommitRequest,
) -> Result<v15::SqliteCommitRequest> {
	Ok(v15::SqliteCommitRequest {
		actor_id: x.actor_id,
		dirty_pages: x
			.dirty_pages
			.into_iter()
			.map(|v| convert_sqlite_dirty_page_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
		db_size_pages: x.db_size_pages,
		now_ms: x.now_ms,
		expected_generation: x.expected_generation,
		expected_head_txid: x.expected_head_txid,
	})
}

pub fn convert_sqlite_commit_ok_v14_to_v15(x: v14::SqliteCommitOk) -> Result<v15::SqliteCommitOk> {
	Ok(v15::SqliteCommitOk {
		head_txid: x.head_txid,
	})
}

pub fn convert_sqlite_commit_response_v14_to_v15(
	x: v14::SqliteCommitResponse,
) -> Result<v15::SqliteCommitResponse> {
	Ok(match x {
		v14::SqliteCommitResponse::SqliteCommitOk(v) => {
			v15::SqliteCommitResponse::SqliteCommitOk(convert_sqlite_commit_ok_v14_to_v15(v)?)
		}
		v14::SqliteCommitResponse::SqliteErrorResponse(v) => {
			v15::SqliteCommitResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_stage_begin_request_v14_to_v15(
	x: v14::SqliteCommitStageBeginRequest,
) -> Result<v15::SqliteCommitStageBeginRequest> {
	Ok(v15::SqliteCommitStageBeginRequest {
		actor_id: x.actor_id,
		expected_generation: x.expected_generation,
		expected_head_txid: x.expected_head_txid,
	})
}

pub fn convert_sqlite_commit_stage_begin_ok_v14_to_v15(
	x: v14::SqliteCommitStageBeginOk,
) -> Result<v15::SqliteCommitStageBeginOk> {
	Ok(v15::SqliteCommitStageBeginOk { txid: x.txid })
}

pub fn convert_sqlite_commit_stage_begin_response_v14_to_v15(
	x: v14::SqliteCommitStageBeginResponse,
) -> Result<v15::SqliteCommitStageBeginResponse> {
	Ok(match x {
		v14::SqliteCommitStageBeginResponse::SqliteCommitStageBeginOk(v) => {
			v15::SqliteCommitStageBeginResponse::SqliteCommitStageBeginOk(
				convert_sqlite_commit_stage_begin_ok_v14_to_v15(v)?,
			)
		}
		v14::SqliteCommitStageBeginResponse::SqliteErrorResponse(v) => {
			v15::SqliteCommitStageBeginResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_stage_segment_request_v14_to_v15(
	x: v14::SqliteCommitStageSegmentRequest,
) -> Result<v15::SqliteCommitStageSegmentRequest> {
	Ok(v15::SqliteCommitStageSegmentRequest {
		actor_id: x.actor_id,
		expected_generation: x.expected_generation,
		txid: x.txid,
		first_pgno: x.first_pgno,
		dirty_pages: x
			.dirty_pages
			.into_iter()
			.map(|v| convert_sqlite_dirty_page_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_commit_stage_segment_ok_v14_to_v15(
	x: v14::SqliteCommitStageSegmentOk,
) -> Result<v15::SqliteCommitStageSegmentOk> {
	Ok(v15::SqliteCommitStageSegmentOk {
		staged_bytes: x.staged_bytes,
	})
}

pub fn convert_sqlite_commit_stage_segment_response_v14_to_v15(
	x: v14::SqliteCommitStageSegmentResponse,
) -> Result<v15::SqliteCommitStageSegmentResponse> {
	Ok(match x {
		v14::SqliteCommitStageSegmentResponse::SqliteCommitStageSegmentOk(v) => {
			v15::SqliteCommitStageSegmentResponse::SqliteCommitStageSegmentOk(
				convert_sqlite_commit_stage_segment_ok_v14_to_v15(v)?,
			)
		}
		v14::SqliteCommitStageSegmentResponse::SqliteErrorResponse(v) => {
			v15::SqliteCommitStageSegmentResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_finalize_request_v14_to_v15(
	x: v14::SqliteCommitFinalizeRequest,
) -> Result<v15::SqliteCommitFinalizeRequest> {
	Ok(v15::SqliteCommitFinalizeRequest {
		actor_id: x.actor_id,
		expected_generation: x.expected_generation,
		txid: x.txid,
		new_db_size_pages: x.new_db_size_pages,
		now_ms: x.now_ms,
		segment_first_pgnos: x.segment_first_pgnos,
	})
}

pub fn convert_sqlite_commit_finalize_ok_v14_to_v15(
	x: v14::SqliteCommitFinalizeOk,
) -> Result<v15::SqliteCommitFinalizeOk> {
	Ok(v15::SqliteCommitFinalizeOk {
		head_txid: x.head_txid,
	})
}

pub fn convert_sqlite_commit_finalize_response_v14_to_v15(
	x: v14::SqliteCommitFinalizeResponse,
) -> Result<v15::SqliteCommitFinalizeResponse> {
	Ok(match x {
		v14::SqliteCommitFinalizeResponse::SqliteCommitFinalizeOk(v) => {
			v15::SqliteCommitFinalizeResponse::SqliteCommitFinalizeOk(
				convert_sqlite_commit_finalize_ok_v14_to_v15(v)?,
			)
		}
		v14::SqliteCommitFinalizeResponse::SqliteErrorResponse(v) => {
			v15::SqliteCommitFinalizeResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_sqlite_value_integer_v14_to_v15(
	x: v14::SqliteValueInteger,
) -> Result<v15::SqliteValueInteger> {
	Ok(v15::SqliteValueInteger { value: x.value })
}

pub fn convert_sqlite_value_float_v14_to_v15(
	x: v14::SqliteValueFloat,
) -> Result<v15::SqliteValueFloat> {
	Ok(v15::SqliteValueFloat { value: x.value })
}

pub fn convert_sqlite_value_text_v14_to_v15(
	x: v14::SqliteValueText,
) -> Result<v15::SqliteValueText> {
	Ok(v15::SqliteValueText { value: x.value })
}

pub fn convert_sqlite_value_blob_v14_to_v15(
	x: v14::SqliteValueBlob,
) -> Result<v15::SqliteValueBlob> {
	Ok(v15::SqliteValueBlob { value: x.value })
}

pub fn convert_sqlite_bind_param_v14_to_v15(
	x: v14::SqliteBindParam,
) -> Result<v15::SqliteBindParam> {
	Ok(match x {
		v14::SqliteBindParam::SqliteValueNull => v15::SqliteBindParam::SqliteValueNull,
		v14::SqliteBindParam::SqliteValueInteger(v) => {
			v15::SqliteBindParam::SqliteValueInteger(convert_sqlite_value_integer_v14_to_v15(v)?)
		}
		v14::SqliteBindParam::SqliteValueFloat(v) => {
			v15::SqliteBindParam::SqliteValueFloat(convert_sqlite_value_float_v14_to_v15(v)?)
		}
		v14::SqliteBindParam::SqliteValueText(v) => {
			v15::SqliteBindParam::SqliteValueText(convert_sqlite_value_text_v14_to_v15(v)?)
		}
		v14::SqliteBindParam::SqliteValueBlob(v) => {
			v15::SqliteBindParam::SqliteValueBlob(convert_sqlite_value_blob_v14_to_v15(v)?)
		}
	})
}

pub fn convert_sqlite_column_value_v14_to_v15(
	x: v14::SqliteColumnValue,
) -> Result<v15::SqliteColumnValue> {
	Ok(match x {
		v14::SqliteColumnValue::SqliteValueNull => v15::SqliteColumnValue::SqliteValueNull,
		v14::SqliteColumnValue::SqliteValueInteger(v) => {
			v15::SqliteColumnValue::SqliteValueInteger(convert_sqlite_value_integer_v14_to_v15(v)?)
		}
		v14::SqliteColumnValue::SqliteValueFloat(v) => {
			v15::SqliteColumnValue::SqliteValueFloat(convert_sqlite_value_float_v14_to_v15(v)?)
		}
		v14::SqliteColumnValue::SqliteValueText(v) => {
			v15::SqliteColumnValue::SqliteValueText(convert_sqlite_value_text_v14_to_v15(v)?)
		}
		v14::SqliteColumnValue::SqliteValueBlob(v) => {
			v15::SqliteColumnValue::SqliteValueBlob(convert_sqlite_value_blob_v14_to_v15(v)?)
		}
	})
}

pub fn convert_sqlite_query_result_v14_to_v15(
	x: v14::SqliteQueryResult,
) -> Result<v15::SqliteQueryResult> {
	Ok(v15::SqliteQueryResult {
		columns: x.columns,
		rows: x
			.rows
			.into_iter()
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_column_value_v14_to_v15(v))
					.collect::<Result<Vec<_>>>()
			})
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_execute_result_v14_to_v15(
	x: v14::SqliteExecuteResult,
) -> Result<v15::SqliteExecuteResult> {
	Ok(v15::SqliteExecuteResult {
		columns: x.columns,
		rows: x
			.rows
			.into_iter()
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_column_value_v14_to_v15(v))
					.collect::<Result<Vec<_>>>()
			})
			.collect::<Result<Vec<_>>>()?,
		changes: x.changes,
		last_insert_row_id: x.last_insert_row_id,
	})
}

pub fn convert_sqlite_exec_request_v14_to_v15(
	x: v14::SqliteExecRequest,
) -> Result<v15::SqliteExecRequest> {
	Ok(v15::SqliteExecRequest {
		namespace_id: x.namespace_id,
		actor_id: x.actor_id,
		generation: x.generation,
		sql: x.sql,
	})
}

pub fn convert_sqlite_execute_request_v14_to_v15(
	x: v14::SqliteExecuteRequest,
) -> Result<v15::SqliteExecuteRequest> {
	Ok(v15::SqliteExecuteRequest {
		namespace_id: x.namespace_id,
		actor_id: x.actor_id,
		generation: x.generation,
		sql: x.sql,
		params: x
			.params
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_bind_param_v14_to_v15(v))
					.collect::<Result<Vec<_>>>()
			})
			.transpose()?,
	})
}

pub fn convert_sqlite_batch_statement_v14_to_v15(
	x: v14::SqliteBatchStatement,
) -> Result<v15::SqliteBatchStatement> {
	Ok(v15::SqliteBatchStatement {
		sql: x.sql,
		params: x
			.params
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_bind_param_v14_to_v15(v))
					.collect::<Result<Vec<_>>>()
			})
			.transpose()?,
	})
}

pub fn convert_sqlite_execute_batch_request_v14_to_v15(
	x: v14::SqliteExecuteBatchRequest,
) -> Result<v15::SqliteExecuteBatchRequest> {
	Ok(v15::SqliteExecuteBatchRequest {
		namespace_id: x.namespace_id,
		actor_id: x.actor_id,
		generation: x.generation,
		statements: x
			.statements
			.into_iter()
			.map(|v| convert_sqlite_batch_statement_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_exec_ok_v14_to_v15(x: v14::SqliteExecOk) -> Result<v15::SqliteExecOk> {
	Ok(v15::SqliteExecOk {
		result: convert_sqlite_query_result_v14_to_v15(x.result)?,
	})
}

pub fn convert_sqlite_execute_ok_v14_to_v15(
	x: v14::SqliteExecuteOk,
) -> Result<v15::SqliteExecuteOk> {
	Ok(v15::SqliteExecuteOk {
		result: convert_sqlite_execute_result_v14_to_v15(x.result)?,
	})
}

pub fn convert_sqlite_execute_batch_ok_v14_to_v15(
	x: v14::SqliteExecuteBatchOk,
) -> Result<v15::SqliteExecuteBatchOk> {
	Ok(v15::SqliteExecuteBatchOk {
		results: x
			.results
			.into_iter()
			.map(|v| convert_sqlite_execute_result_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_exec_response_v14_to_v15(
	x: v14::SqliteExecResponse,
) -> Result<v15::SqliteExecResponse> {
	Ok(match x {
		v14::SqliteExecResponse::SqliteExecOk(v) => {
			v15::SqliteExecResponse::SqliteExecOk(convert_sqlite_exec_ok_v14_to_v15(v)?)
		}
		v14::SqliteExecResponse::SqliteErrorResponse(v) => {
			v15::SqliteExecResponse::SqliteErrorResponse(convert_sqlite_error_response_v14_to_v15(
				v,
			)?)
		}
	})
}

pub fn convert_sqlite_execute_response_v14_to_v15(
	x: v14::SqliteExecuteResponse,
) -> Result<v15::SqliteExecuteResponse> {
	Ok(match x {
		v14::SqliteExecuteResponse::SqliteExecuteOk(v) => {
			v15::SqliteExecuteResponse::SqliteExecuteOk(convert_sqlite_execute_ok_v14_to_v15(v)?)
		}
		v14::SqliteExecuteResponse::SqliteErrorResponse(v) => {
			v15::SqliteExecuteResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_sqlite_execute_batch_response_v14_to_v15(
	x: v14::SqliteExecuteBatchResponse,
) -> Result<v15::SqliteExecuteBatchResponse> {
	Ok(match x {
		v14::SqliteExecuteBatchResponse::SqliteExecuteBatchOk(v) => {
			v15::SqliteExecuteBatchResponse::SqliteExecuteBatchOk(
				convert_sqlite_execute_batch_ok_v14_to_v15(v)?,
			)
		}
		v14::SqliteExecuteBatchResponse::SqliteErrorResponse(v) => {
			v15::SqliteExecuteBatchResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_stop_code_v14_to_v15(x: v14::StopCode) -> Result<v15::StopCode> {
	Ok(match x {
		v14::StopCode::Ok => v15::StopCode::Ok,
		v14::StopCode::Error => v15::StopCode::Error,
	})
}

pub fn convert_actor_name_v14_to_v15(x: v14::ActorName) -> Result<v15::ActorName> {
	Ok(v15::ActorName {
		metadata: x.metadata,
	})
}

pub fn convert_actor_config_v14_to_v15(x: v14::ActorConfig) -> Result<v15::ActorConfig> {
	Ok(v15::ActorConfig {
		name: x.name,
		key: x.key,
		create_ts: x.create_ts,
		input: x.input,
	})
}

pub fn convert_actor_checkpoint_v14_to_v15(
	x: v14::ActorCheckpoint,
) -> Result<v15::ActorCheckpoint> {
	Ok(v15::ActorCheckpoint {
		actor_id: x.actor_id,
		generation: x.generation,
		index: x.index,
	})
}

pub fn convert_actor_intent_v14_to_v15(x: v14::ActorIntent) -> Result<v15::ActorIntent> {
	Ok(match x {
		v14::ActorIntent::ActorIntentSleep => v15::ActorIntent::ActorIntentSleep,
		v14::ActorIntent::ActorIntentStop => v15::ActorIntent::ActorIntentStop,
	})
}

pub fn convert_actor_state_stopped_v14_to_v15(
	x: v14::ActorStateStopped,
) -> Result<v15::ActorStateStopped> {
	Ok(v15::ActorStateStopped {
		code: convert_stop_code_v14_to_v15(x.code)?,
		message: x.message,
	})
}

pub fn convert_actor_state_v14_to_v15(x: v14::ActorState) -> Result<v15::ActorState> {
	Ok(match x {
		v14::ActorState::ActorStateRunning => v15::ActorState::ActorStateRunning,
		v14::ActorState::ActorStateStopped(v) => {
			v15::ActorState::ActorStateStopped(convert_actor_state_stopped_v14_to_v15(v)?)
		}
	})
}

pub fn convert_event_actor_intent_v14_to_v15(
	x: v14::EventActorIntent,
) -> Result<v15::EventActorIntent> {
	Ok(v15::EventActorIntent {
		intent: convert_actor_intent_v14_to_v15(x.intent)?,
	})
}

pub fn convert_event_actor_state_update_v14_to_v15(
	x: v14::EventActorStateUpdate,
) -> Result<v15::EventActorStateUpdate> {
	Ok(v15::EventActorStateUpdate {
		state: convert_actor_state_v14_to_v15(x.state)?,
	})
}

pub fn convert_event_actor_set_alarm_v14_to_v15(
	x: v14::EventActorSetAlarm,
) -> Result<v15::EventActorSetAlarm> {
	Ok(v15::EventActorSetAlarm {
		alarm_ts: x.alarm_ts,
	})
}

pub fn convert_event_actor_ack_alarm_v14_to_v15(
	x: v14::EventActorAckAlarm,
) -> Result<v15::EventActorAckAlarm> {
	Ok(v15::EventActorAckAlarm {
		through_ts: x.through_ts,
	})
}

pub fn convert_event_v14_to_v15(x: v14::Event) -> Result<v15::Event> {
	Ok(match x {
		v14::Event::EventActorIntent(v) => {
			v15::Event::EventActorIntent(convert_event_actor_intent_v14_to_v15(v)?)
		}
		v14::Event::EventActorStateUpdate(v) => {
			v15::Event::EventActorStateUpdate(convert_event_actor_state_update_v14_to_v15(v)?)
		}
		v14::Event::EventActorSetAlarm(v) => {
			v15::Event::EventActorSetAlarm(convert_event_actor_set_alarm_v14_to_v15(v)?)
		}
		v14::Event::EventActorAckAlarm(v) => {
			v15::Event::EventActorAckAlarm(convert_event_actor_ack_alarm_v14_to_v15(v)?)
		}
		v14::Event::EventActorAlarmProgress => v15::Event::EventActorAlarmProgress,
	})
}

pub fn convert_event_wrapper_v14_to_v15(x: v14::EventWrapper) -> Result<v15::EventWrapper> {
	Ok(v15::EventWrapper {
		checkpoint: convert_actor_checkpoint_v14_to_v15(x.checkpoint)?,
		inner: convert_event_v14_to_v15(x.inner)?,
	})
}

pub fn convert_preloaded_kv_entry_v14_to_v15(
	x: v14::PreloadedKvEntry,
) -> Result<v15::PreloadedKvEntry> {
	Ok(v15::PreloadedKvEntry {
		key: x.key,
		value: x.value,
		metadata: convert_kv_metadata_v14_to_v15(x.metadata)?,
	})
}

pub fn convert_preloaded_kv_v14_to_v15(x: v14::PreloadedKv) -> Result<v15::PreloadedKv> {
	Ok(v15::PreloadedKv {
		entries: x
			.entries
			.into_iter()
			.map(|v| convert_preloaded_kv_entry_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
		requested_get_keys: x.requested_get_keys,
		requested_prefixes: x.requested_prefixes,
	})
}

pub fn convert_hibernating_request_v14_to_v15(
	x: v14::HibernatingRequest,
) -> Result<v15::HibernatingRequest> {
	Ok(v15::HibernatingRequest {
		gateway_id: x.gateway_id,
		request_id: x.request_id,
	})
}

pub fn convert_actor_fork_link_v14_to_v15(x: v14::ActorForkLink) -> Result<v15::ActorForkLink> {
	Ok(v15::ActorForkLink {
		actor_id: x.actor_id,
		key: x.key,
		forked_at: x.forked_at,
	})
}

pub fn convert_actor_fork_v14_to_v15(x: v14::ActorFork) -> Result<v15::ActorFork> {
	Ok(v15::ActorFork {
		fork_id: x.fork_id,
		actor_id: x.actor_id,
		key: x.key,
		forked_at: x.forked_at,
		chain: x
			.chain
			.into_iter()
			.map(|v| convert_actor_fork_link_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_command_start_actor_v14_to_v15(
	x: v14::CommandStartActor,
) -> Result<v15::CommandStartActor> {
	Ok(v15::CommandStartActor {
		config: convert_actor_config_v14_to_v15(x.config)?,
		hibernating_requests: x
			.hibernating_requests
			.into_iter()
			.map(|v| convert_hibernating_request_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
		preloaded_kv: x
			.preloaded_kv
			.map(|v| convert_preloaded_kv_v14_to_v15(v))
			.transpose()?,
		fork: x
			.fork
			.map(|v| convert_actor_fork_v14_to_v15(v))
			.transpose()?,
	})
}

pub fn convert_stop_actor_reason_v14_to_v15(
	x: v14::StopActorReason,
) -> Result<v15::StopActorReason> {
	Ok(match x {
		v14::StopActorReason::SleepIntent => v15::StopActorReason::SleepIntent,
		v14::StopActorReason::StopIntent => v15::StopActorReason::StopIntent,
		v14::StopActorReason::Destroy => v15::StopActorReason::Destroy,
		v14::StopActorReason::GoingAway => v15::StopActorReason::GoingAway,
		v14::StopActorReason::Lost => v15::StopActorReason::Lost,
	})
}

pub fn convert_command_stop_actor_v14_to_v15(
	x: v14::CommandStopActor,
) -> Result<v15::CommandStopActor> {
	Ok(v15::CommandStopActor {
		reason: convert_stop_actor_reason_v14_to_v15(x.reason)?,
	})
}

pub fn convert_command_v14_to_v15(x: v14::Command) -> Result<v15::Command> {
	Ok(match x {
		v14::Command::CommandStartActor(v) => {
			v15::Command::CommandStartActor(convert_command_start_actor_v14_to_v15(v)?)
		}
		v14::Command::CommandStopActor(v) => {
			v15::Command::CommandStopActor(convert_command_stop_actor_v14_to_v15(v)?)
		}
	})
}

pub fn convert_command_wrapper_v14_to_v15(x: v14::CommandWrapper) -> Result<v15::CommandWrapper> {
	Ok(v15::CommandWrapper {
		checkpoint: convert_actor_checkpoint_v14_to_v15(x.checkpoint)?,
		inner: convert_command_v14_to_v15(x.inner)?,
		group: x.group,
	})
}

pub fn convert_message_id_v14_to_v15(x: v14::MessageId) -> Result<v15::MessageId> {
	Ok(v15::MessageId {
		gateway_id: x.gateway_id,
		request_id: x.request_id,
		message_index: x.message_index,
	})
}

pub fn convert_to_envoy_request_start_v14_to_v15(
	x: v14::ToEnvoyRequestStart,
) -> Result<v15::ToEnvoyRequestStart> {
	Ok(v15::ToEnvoyRequestStart {
		actor_id: x.actor_id,
		actor_generation: x.actor_generation,
		method: x.method,
		path: x.path,
		headers: x.headers,
		body: x.body,
		stream: x.stream,
		response_stream: x.response_stream,
		group: x.group,
	})
}

pub fn convert_to_envoy_request_chunk_v14_to_v15(
	x: v14::ToEnvoyRequestChunk,
) -> Result<v15::ToEnvoyRequestChunk> {
	Ok(v15::ToEnvoyRequestChunk {
		body: x.body,
		finish: x.finish,
	})
}

pub fn convert_to_rivet_request_body_window_update_v14_to_v15(
	x: v14::ToRivetRequestBodyWindowUpdate,
) -> Result<v15::ToRivetRequestBodyWindowUpdate> {
	Ok(v15::ToRivetRequestBodyWindowUpdate {
		consumed_bytes: x.consumed_bytes,
	})
}

pub fn convert_http_stream_abort_reason_kind_v14_to_v15(
	x: v14::HttpStreamAbortReasonKind,
) -> Result<v15::HttpStreamAbortReasonKind> {
	Ok(match x {
		v14::HttpStreamAbortReasonKind::Unknown => v15::HttpStreamAbortReasonKind::Unknown,
		v14::HttpStreamAbortReasonKind::Cancelled => v15::HttpStreamAbortReasonKind::Cancelled,
		v14::HttpStreamAbortReasonKind::HandlerError => {
			v15::HttpStreamAbortReasonKind::HandlerError
		}
		v14::HttpStreamAbortReasonKind::InternalError => {
			v15::HttpStreamAbortReasonKind::InternalError
		}
	})
}

pub fn convert_http_stream_abort_reason_v14_to_v15(
	x: v14::HttpStreamAbortReason,
) -> Result<v15::HttpStreamAbortReason> {
	Ok(v15::HttpStreamAbortReason {
		kind: convert_http_stream_abort_reason_kind_v14_to_v15(x.kind)?,
		detail: x.detail,
	})
}

pub fn convert_to_envoy_request_abort_v14_to_v15(
	x: v14::ToEnvoyRequestAbort,
) -> Result<v15::ToEnvoyRequestAbort> {
	Ok(v15::ToEnvoyRequestAbort {
		actor_id: x.actor_id,
		actor_generation: x.actor_generation,
		reason: convert_http_stream_abort_reason_v14_to_v15(x.reason)?,
	})
}

pub fn convert_admission_refusal_v14_to_v15(
	x: v14::AdmissionRefusal,
) -> Result<v15::AdmissionRefusal> {
	Ok(match x {
		v14::AdmissionRefusal::ActorNotFound => v15::AdmissionRefusal::ActorNotFound,
		v14::AdmissionRefusal::ActorGenerationMismatch => {
			v15::AdmissionRefusal::ActorGenerationMismatch
		}
	})
}

pub fn convert_to_rivet_response_start_v14_to_v15(
	x: v14::ToRivetResponseStart,
) -> Result<v15::ToRivetResponseStart> {
	Ok(v15::ToRivetResponseStart {
		status: x.status,
		headers: x.headers,
		body: x.body,
		stream: x.stream,
		refusal: x
			.refusal
			.map(|v| convert_admission_refusal_v14_to_v15(v))
			.transpose()?,
	})
}

pub fn convert_to_rivet_response_chunk_v14_to_v15(
	x: v14::ToRivetResponseChunk,
) -> Result<v15::ToRivetResponseChunk> {
	Ok(v15::ToRivetResponseChunk {
		body: x.body,
		finish: x.finish,
	})
}

pub fn convert_to_envoy_response_body_window_update_v14_to_v15(
	x: v14::ToEnvoyResponseBodyWindowUpdate,
) -> Result<v15::ToEnvoyResponseBodyWindowUpdate> {
	Ok(v15::ToEnvoyResponseBodyWindowUpdate {
		consumed_bytes: x.consumed_bytes,
	})
}

pub fn convert_to_rivet_response_abort_v14_to_v15(
	x: v14::ToRivetResponseAbort,
) -> Result<v15::ToRivetResponseAbort> {
	Ok(v15::ToRivetResponseAbort {
		reason: convert_http_stream_abort_reason_v14_to_v15(x.reason)?,
	})
}

pub fn convert_to_envoy_web_socket_open_v14_to_v15(
	x: v14::ToEnvoyWebSocketOpen,
) -> Result<v15::ToEnvoyWebSocketOpen> {
	Ok(v15::ToEnvoyWebSocketOpen {
		actor_id: x.actor_id,
		actor_generation: x.actor_generation,
		path: x.path,
		headers: x.headers,
		group: x.group,
	})
}

pub fn convert_to_envoy_web_socket_message_v14_to_v15(
	x: v14::ToEnvoyWebSocketMessage,
) -> Result<v15::ToEnvoyWebSocketMessage> {
	Ok(v15::ToEnvoyWebSocketMessage {
		data: x.data,
		binary: x.binary,
	})
}

pub fn convert_to_envoy_web_socket_close_v14_to_v15(
	x: v14::ToEnvoyWebSocketClose,
) -> Result<v15::ToEnvoyWebSocketClose> {
	Ok(v15::ToEnvoyWebSocketClose {
		code: x.code,
		reason: x.reason,
	})
}

pub fn convert_to_rivet_web_socket_open_v14_to_v15(
	x: v14::ToRivetWebSocketOpen,
) -> Result<v15::ToRivetWebSocketOpen> {
	Ok(v15::ToRivetWebSocketOpen {
		can_hibernate: x.can_hibernate,
	})
}

pub fn convert_to_rivet_web_socket_message_v14_to_v15(
	x: v14::ToRivetWebSocketMessage,
) -> Result<v15::ToRivetWebSocketMessage> {
	Ok(v15::ToRivetWebSocketMessage {
		data: x.data,
		binary: x.binary,
	})
}

pub fn convert_to_rivet_web_socket_message_ack_v14_to_v15(
	x: v14::ToRivetWebSocketMessageAck,
) -> Result<v15::ToRivetWebSocketMessageAck> {
	Ok(v15::ToRivetWebSocketMessageAck { index: x.index })
}

pub fn convert_to_rivet_web_socket_close_v14_to_v15(
	x: v14::ToRivetWebSocketClose,
) -> Result<v15::ToRivetWebSocketClose> {
	Ok(v15::ToRivetWebSocketClose {
		code: x.code,
		reason: x.reason,
		hibernate: x.hibernate,
		refusal: x
			.refusal
			.map(|v| convert_admission_refusal_v14_to_v15(v))
			.transpose()?,
	})
}

pub fn convert_to_rivet_tunnel_message_kind_v14_to_v15(
	x: v14::ToRivetTunnelMessageKind,
) -> Result<v15::ToRivetTunnelMessageKind> {
	Ok(match x {
		v14::ToRivetTunnelMessageKind::ToRivetResponseStart(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetResponseStart(
				convert_to_rivet_response_start_v14_to_v15(v)?,
			)
		}
		v14::ToRivetTunnelMessageKind::ToRivetResponseChunk(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetResponseChunk(
				convert_to_rivet_response_chunk_v14_to_v15(v)?,
			)
		}
		v14::ToRivetTunnelMessageKind::ToRivetResponseAbort(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetResponseAbort(
				convert_to_rivet_response_abort_v14_to_v15(v)?,
			)
		}
		v14::ToRivetTunnelMessageKind::ToRivetRequestBodyWindowUpdate(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetRequestBodyWindowUpdate(
				convert_to_rivet_request_body_window_update_v14_to_v15(v)?,
			)
		}
		v14::ToRivetTunnelMessageKind::ToRivetRequestBodyCancel => {
			v15::ToRivetTunnelMessageKind::ToRivetRequestBodyCancel
		}
		v14::ToRivetTunnelMessageKind::ToRivetWebSocketOpen(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetWebSocketOpen(
				convert_to_rivet_web_socket_open_v14_to_v15(v)?,
			)
		}
		v14::ToRivetTunnelMessageKind::ToRivetWebSocketMessage(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetWebSocketMessage(
				convert_to_rivet_web_socket_message_v14_to_v15(v)?,
			)
		}
		v14::ToRivetTunnelMessageKind::ToRivetWebSocketMessageAck(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetWebSocketMessageAck(
				convert_to_rivet_web_socket_message_ack_v14_to_v15(v)?,
			)
		}
		v14::ToRivetTunnelMessageKind::ToRivetWebSocketClose(v) => {
			v15::ToRivetTunnelMessageKind::ToRivetWebSocketClose(
				convert_to_rivet_web_socket_close_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_to_rivet_tunnel_message_v14_to_v15(
	x: v14::ToRivetTunnelMessage,
) -> Result<v15::ToRivetTunnelMessage> {
	Ok(v15::ToRivetTunnelMessage {
		message_id: convert_message_id_v14_to_v15(x.message_id)?,
		message_kind: convert_to_rivet_tunnel_message_kind_v14_to_v15(x.message_kind)?,
	})
}

pub fn convert_to_envoy_tunnel_message_kind_v14_to_v15(
	x: v14::ToEnvoyTunnelMessageKind,
) -> Result<v15::ToEnvoyTunnelMessageKind> {
	Ok(match x {
		v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestStart(v) => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestStart(
				convert_to_envoy_request_start_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestChunk(v) => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestChunk(
				convert_to_envoy_request_chunk_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestAbort(v) => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestAbort(
				convert_to_envoy_request_abort_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestBodyCancel => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestBodyCancel
		}
		v14::ToEnvoyTunnelMessageKind::ToEnvoyResponseBodyWindowUpdate(v) => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyResponseBodyWindowUpdate(
				convert_to_envoy_response_body_window_update_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketOpen(v) => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketOpen(
				convert_to_envoy_web_socket_open_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketMessage(v) => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketMessage(
				convert_to_envoy_web_socket_message_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketClose(v) => {
			v15::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketClose(
				convert_to_envoy_web_socket_close_v14_to_v15(v)?,
			)
		}
	})
}

pub fn convert_to_envoy_tunnel_message_v14_to_v15(
	x: v14::ToEnvoyTunnelMessage,
) -> Result<v15::ToEnvoyTunnelMessage> {
	Ok(v15::ToEnvoyTunnelMessage {
		message_id: convert_message_id_v14_to_v15(x.message_id)?,
		message_kind: convert_to_envoy_tunnel_message_kind_v14_to_v15(x.message_kind)?,
	})
}

pub fn convert_to_envoy_ping_v14_to_v15(x: v14::ToEnvoyPing) -> Result<v15::ToEnvoyPing> {
	Ok(v15::ToEnvoyPing { ts: x.ts })
}

pub fn convert_to_rivet_metadata_v14_to_v15(
	x: v14::ToRivetMetadata,
) -> Result<v15::ToRivetMetadata> {
	Ok(v15::ToRivetMetadata {
		prepopulate_actor_names: x
			.prepopulate_actor_names
			.map(|v| {
				v.into_iter()
					.map(|(k, v)| -> Result<_> { Ok((k, convert_actor_name_v14_to_v15(v)?)) })
					.collect::<Result<_>>()
			})
			.transpose()?,
		metadata: x.metadata,
		actor_count: x.actor_count,
	})
}

pub fn convert_to_rivet_events_v14_to_v15(x: v14::ToRivetEvents) -> Result<v15::ToRivetEvents> {
	Ok(x.into_iter()
		.map(|v| convert_event_wrapper_v14_to_v15(v))
		.collect::<Result<Vec<_>>>()?)
}

pub fn convert_to_rivet_ack_commands_v14_to_v15(
	x: v14::ToRivetAckCommands,
) -> Result<v15::ToRivetAckCommands> {
	Ok(v15::ToRivetAckCommands {
		last_command_checkpoints: x
			.last_command_checkpoints
			.into_iter()
			.map(|v| convert_actor_checkpoint_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_to_rivet_pong_v14_to_v15(x: v14::ToRivetPong) -> Result<v15::ToRivetPong> {
	Ok(v15::ToRivetPong {
		ts: x.ts,
		actor_count: x.actor_count,
	})
}

pub fn convert_to_rivet_kv_request_v14_to_v15(
	x: v14::ToRivetKvRequest,
) -> Result<v15::ToRivetKvRequest> {
	Ok(v15::ToRivetKvRequest {
		actor_id: x.actor_id,
		request_id: x.request_id,
		data: convert_kv_request_data_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_get_pages_request_v14_to_v15(
	x: v14::ToRivetSqliteGetPagesRequest,
) -> Result<v15::ToRivetSqliteGetPagesRequest> {
	Ok(v15::ToRivetSqliteGetPagesRequest {
		request_id: x.request_id,
		data: convert_sqlite_get_pages_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_request_v14_to_v15(
	x: v14::ToRivetSqliteCommitRequest,
) -> Result<v15::ToRivetSqliteCommitRequest> {
	Ok(v15::ToRivetSqliteCommitRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_stage_begin_request_v14_to_v15(
	x: v14::ToRivetSqliteCommitStageBeginRequest,
) -> Result<v15::ToRivetSqliteCommitStageBeginRequest> {
	Ok(v15::ToRivetSqliteCommitStageBeginRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_begin_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_stage_segment_request_v14_to_v15(
	x: v14::ToRivetSqliteCommitStageSegmentRequest,
) -> Result<v15::ToRivetSqliteCommitStageSegmentRequest> {
	Ok(v15::ToRivetSqliteCommitStageSegmentRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_segment_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_finalize_request_v14_to_v15(
	x: v14::ToRivetSqliteCommitFinalizeRequest,
) -> Result<v15::ToRivetSqliteCommitFinalizeRequest> {
	Ok(v15::ToRivetSqliteCommitFinalizeRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_finalize_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_exec_request_v14_to_v15(
	x: v14::ToRivetSqliteExecRequest,
) -> Result<v15::ToRivetSqliteExecRequest> {
	Ok(v15::ToRivetSqliteExecRequest {
		request_id: x.request_id,
		data: convert_sqlite_exec_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_execute_request_v14_to_v15(
	x: v14::ToRivetSqliteExecuteRequest,
) -> Result<v15::ToRivetSqliteExecuteRequest> {
	Ok(v15::ToRivetSqliteExecuteRequest {
		request_id: x.request_id,
		data: convert_sqlite_execute_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_execute_batch_request_v14_to_v15(
	x: v14::ToRivetSqliteExecuteBatchRequest,
) -> Result<v15::ToRivetSqliteExecuteBatchRequest> {
	Ok(v15::ToRivetSqliteExecuteBatchRequest {
		request_id: x.request_id,
		data: convert_sqlite_execute_batch_request_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_rivet_v14_to_v15(x: v14::ToRivet) -> Result<v15::ToRivet> {
	Ok(match x {
		v14::ToRivet::ToRivetMetadata(v) => {
			v15::ToRivet::ToRivetMetadata(convert_to_rivet_metadata_v14_to_v15(v)?)
		}
		v14::ToRivet::ToRivetEvents(v) => {
			v15::ToRivet::ToRivetEvents(convert_to_rivet_events_v14_to_v15(v)?)
		}
		v14::ToRivet::ToRivetAckCommands(v) => {
			v15::ToRivet::ToRivetAckCommands(convert_to_rivet_ack_commands_v14_to_v15(v)?)
		}
		v14::ToRivet::ToRivetStopping => v15::ToRivet::ToRivetStopping,
		v14::ToRivet::ToRivetPong(v) => {
			v15::ToRivet::ToRivetPong(convert_to_rivet_pong_v14_to_v15(v)?)
		}
		v14::ToRivet::ToRivetKvRequest(v) => {
			v15::ToRivet::ToRivetKvRequest(convert_to_rivet_kv_request_v14_to_v15(v)?)
		}
		v14::ToRivet::ToRivetTunnelMessage(v) => {
			v15::ToRivet::ToRivetTunnelMessage(convert_to_rivet_tunnel_message_v14_to_v15(v)?)
		}
		v14::ToRivet::ToRivetSqliteGetPagesRequest(v) => {
			v15::ToRivet::ToRivetSqliteGetPagesRequest(
				convert_to_rivet_sqlite_get_pages_request_v14_to_v15(v)?,
			)
		}
		v14::ToRivet::ToRivetSqliteCommitRequest(v) => v15::ToRivet::ToRivetSqliteCommitRequest(
			convert_to_rivet_sqlite_commit_request_v14_to_v15(v)?,
		),
		v14::ToRivet::ToRivetSqliteCommitStageBeginRequest(v) => {
			v15::ToRivet::ToRivetSqliteCommitStageBeginRequest(
				convert_to_rivet_sqlite_commit_stage_begin_request_v14_to_v15(v)?,
			)
		}
		v14::ToRivet::ToRivetSqliteCommitStageSegmentRequest(v) => {
			v15::ToRivet::ToRivetSqliteCommitStageSegmentRequest(
				convert_to_rivet_sqlite_commit_stage_segment_request_v14_to_v15(v)?,
			)
		}
		v14::ToRivet::ToRivetSqliteCommitFinalizeRequest(v) => {
			v15::ToRivet::ToRivetSqliteCommitFinalizeRequest(
				convert_to_rivet_sqlite_commit_finalize_request_v14_to_v15(v)?,
			)
		}
		v14::ToRivet::ToRivetSqliteExecRequest(v) => v15::ToRivet::ToRivetSqliteExecRequest(
			convert_to_rivet_sqlite_exec_request_v14_to_v15(v)?,
		),
		v14::ToRivet::ToRivetSqliteExecuteRequest(v) => v15::ToRivet::ToRivetSqliteExecuteRequest(
			convert_to_rivet_sqlite_execute_request_v14_to_v15(v)?,
		),
		v14::ToRivet::ToRivetSqliteExecuteBatchRequest(v) => {
			v15::ToRivet::ToRivetSqliteExecuteBatchRequest(
				convert_to_rivet_sqlite_execute_batch_request_v14_to_v15(v)?,
			)
		}
		v14::ToRivet::ToRivetRouteClosed => v15::ToRivet::ToRivetRouteClosed,
	})
}

pub fn convert_protocol_metadata_v14_to_v15(
	x: v14::ProtocolMetadata,
) -> Result<v15::ProtocolMetadata> {
	Ok(v15::ProtocolMetadata {
		envoy_lost_threshold: x.envoy_lost_threshold,
		actor_stop_threshold: x.actor_stop_threshold,
		max_response_payload_size: x.max_response_payload_size,
		envoy_drain_period: x.envoy_drain_period,
		alarm_ack_timeout: x.alarm_ack_timeout,
	})
}

pub fn convert_to_envoy_init_v14_to_v15(x: v14::ToEnvoyInit) -> Result<v15::ToEnvoyInit> {
	Ok(v15::ToEnvoyInit {
		metadata: convert_protocol_metadata_v14_to_v15(x.metadata)?,
	})
}

pub fn convert_to_envoy_commands_v14_to_v15(
	x: v14::ToEnvoyCommands,
) -> Result<v15::ToEnvoyCommands> {
	Ok(x.into_iter()
		.map(|v| convert_command_wrapper_v14_to_v15(v))
		.collect::<Result<Vec<_>>>()?)
}

pub fn convert_to_envoy_ack_events_v14_to_v15(
	x: v14::ToEnvoyAckEvents,
) -> Result<v15::ToEnvoyAckEvents> {
	Ok(v15::ToEnvoyAckEvents {
		last_event_checkpoints: x
			.last_event_checkpoints
			.into_iter()
			.map(|v| convert_actor_checkpoint_v14_to_v15(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_to_envoy_kv_response_v14_to_v15(
	x: v14::ToEnvoyKvResponse,
) -> Result<v15::ToEnvoyKvResponse> {
	Ok(v15::ToEnvoyKvResponse {
		request_id: x.request_id,
		data: convert_kv_response_data_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_get_pages_response_v14_to_v15(
	x: v14::ToEnvoySqliteGetPagesResponse,
) -> Result<v15::ToEnvoySqliteGetPagesResponse> {
	Ok(v15::ToEnvoySqliteGetPagesResponse {
		request_id: x.request_id,
		data: convert_sqlite_get_pages_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_response_v14_to_v15(
	x: v14::ToEnvoySqliteCommitResponse,
) -> Result<v15::ToEnvoySqliteCommitResponse> {
	Ok(v15::ToEnvoySqliteCommitResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_stage_begin_response_v14_to_v15(
	x: v14::ToEnvoySqliteCommitStageBeginResponse,
) -> Result<v15::ToEnvoySqliteCommitStageBeginResponse> {
	Ok(v15::ToEnvoySqliteCommitStageBeginResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_begin_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_stage_segment_response_v14_to_v15(
	x: v14::ToEnvoySqliteCommitStageSegmentResponse,
) -> Result<v15::ToEnvoySqliteCommitStageSegmentResponse> {
	Ok(v15::ToEnvoySqliteCommitStageSegmentResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_segment_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_finalize_response_v14_to_v15(
	x: v14::ToEnvoySqliteCommitFinalizeResponse,
) -> Result<v15::ToEnvoySqliteCommitFinalizeResponse> {
	Ok(v15::ToEnvoySqliteCommitFinalizeResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_finalize_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_exec_response_v14_to_v15(
	x: v14::ToEnvoySqliteExecResponse,
) -> Result<v15::ToEnvoySqliteExecResponse> {
	Ok(v15::ToEnvoySqliteExecResponse {
		request_id: x.request_id,
		data: convert_sqlite_exec_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_execute_response_v14_to_v15(
	x: v14::ToEnvoySqliteExecuteResponse,
) -> Result<v15::ToEnvoySqliteExecuteResponse> {
	Ok(v15::ToEnvoySqliteExecuteResponse {
		request_id: x.request_id,
		data: convert_sqlite_execute_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_execute_batch_response_v14_to_v15(
	x: v14::ToEnvoySqliteExecuteBatchResponse,
) -> Result<v15::ToEnvoySqliteExecuteBatchResponse> {
	Ok(v15::ToEnvoySqliteExecuteBatchResponse {
		request_id: x.request_id,
		data: convert_sqlite_execute_batch_response_v14_to_v15(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_prove_tail_v14_to_v15(
	x: v14::ToEnvoySqliteProveTail,
) -> Result<v15::ToEnvoySqliteProveTail> {
	Ok(v15::ToEnvoySqliteProveTail {
		actor_id: x.actor_id,
		generation: x.generation,
	})
}

pub fn convert_to_envoy_pre_connect_v14_to_v15(
	x: v14::ToEnvoyPreConnect,
) -> Result<v15::ToEnvoyPreConnect> {
	Ok(v15::ToEnvoyPreConnect {
		worker_id: x.worker_id,
		envoy_connections: x.envoy_connections,
	})
}

pub fn convert_to_envoy_route_bind_v14_to_v15(
	x: v14::ToEnvoyRouteBind,
) -> Result<v15::ToEnvoyRouteBind> {
	Ok(v15::ToEnvoyRouteBind {
		actor_id: x.actor_id,
		generation: x.generation,
		group: x.group,
	})
}

pub fn convert_to_envoy_v14_to_v15(x: v14::ToEnvoy) -> Result<v15::ToEnvoy> {
	Ok(match x {
		v14::ToEnvoy::ToEnvoyInit(v) => {
			v15::ToEnvoy::ToEnvoyInit(convert_to_envoy_init_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoyCommands(v) => {
			v15::ToEnvoy::ToEnvoyCommands(convert_to_envoy_commands_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoyAckEvents(v) => {
			v15::ToEnvoy::ToEnvoyAckEvents(convert_to_envoy_ack_events_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoyKvResponse(v) => {
			v15::ToEnvoy::ToEnvoyKvResponse(convert_to_envoy_kv_response_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoyTunnelMessage(v) => {
			v15::ToEnvoy::ToEnvoyTunnelMessage(convert_to_envoy_tunnel_message_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoyPing(v) => {
			v15::ToEnvoy::ToEnvoyPing(convert_to_envoy_ping_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoySqliteGetPagesResponse(v) => {
			v15::ToEnvoy::ToEnvoySqliteGetPagesResponse(
				convert_to_envoy_sqlite_get_pages_response_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoy::ToEnvoySqliteCommitResponse(v) => v15::ToEnvoy::ToEnvoySqliteCommitResponse(
			convert_to_envoy_sqlite_commit_response_v14_to_v15(v)?,
		),
		v14::ToEnvoy::ToEnvoySqliteCommitStageBeginResponse(v) => {
			v15::ToEnvoy::ToEnvoySqliteCommitStageBeginResponse(
				convert_to_envoy_sqlite_commit_stage_begin_response_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoy::ToEnvoySqliteCommitStageSegmentResponse(v) => {
			v15::ToEnvoy::ToEnvoySqliteCommitStageSegmentResponse(
				convert_to_envoy_sqlite_commit_stage_segment_response_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoy::ToEnvoySqliteCommitFinalizeResponse(v) => {
			v15::ToEnvoy::ToEnvoySqliteCommitFinalizeResponse(
				convert_to_envoy_sqlite_commit_finalize_response_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoy::ToEnvoySqliteExecResponse(v) => v15::ToEnvoy::ToEnvoySqliteExecResponse(
			convert_to_envoy_sqlite_exec_response_v14_to_v15(v)?,
		),
		v14::ToEnvoy::ToEnvoySqliteExecuteResponse(v) => {
			v15::ToEnvoy::ToEnvoySqliteExecuteResponse(
				convert_to_envoy_sqlite_execute_response_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoy::ToEnvoySqliteExecuteBatchResponse(v) => {
			v15::ToEnvoy::ToEnvoySqliteExecuteBatchResponse(
				convert_to_envoy_sqlite_execute_batch_response_v14_to_v15(v)?,
			)
		}
		v14::ToEnvoy::ToEnvoySqliteProveTail(v) => {
			v15::ToEnvoy::ToEnvoySqliteProveTail(convert_to_envoy_sqlite_prove_tail_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoyPreConnect(v) => {
			v15::ToEnvoy::ToEnvoyPreConnect(convert_to_envoy_pre_connect_v14_to_v15(v)?)
		}
		v14::ToEnvoy::ToEnvoyRouteBind(v) => {
			v15::ToEnvoy::ToEnvoyRouteBind(convert_to_envoy_route_bind_v14_to_v15(v)?)
		}
	})
}

pub fn convert_kv_metadata_v15_to_v14(x: v15::KvMetadata) -> Result<v14::KvMetadata> {
	Ok(v14::KvMetadata {
		version: x.version,
		update_ts: x.update_ts,
	})
}

pub fn convert_kv_list_range_query_v15_to_v14(
	x: v15::KvListRangeQuery,
) -> Result<v14::KvListRangeQuery> {
	Ok(v14::KvListRangeQuery {
		start: x.start,
		end: x.end,
		exclusive: x.exclusive,
	})
}

pub fn convert_kv_list_prefix_query_v15_to_v14(
	x: v15::KvListPrefixQuery,
) -> Result<v14::KvListPrefixQuery> {
	Ok(v14::KvListPrefixQuery { key: x.key })
}

pub fn convert_kv_list_query_v15_to_v14(x: v15::KvListQuery) -> Result<v14::KvListQuery> {
	Ok(match x {
		v15::KvListQuery::KvListAllQuery => v14::KvListQuery::KvListAllQuery,
		v15::KvListQuery::KvListRangeQuery(v) => {
			v14::KvListQuery::KvListRangeQuery(convert_kv_list_range_query_v15_to_v14(v)?)
		}
		v15::KvListQuery::KvListPrefixQuery(v) => {
			v14::KvListQuery::KvListPrefixQuery(convert_kv_list_prefix_query_v15_to_v14(v)?)
		}
	})
}

pub fn convert_kv_get_request_v15_to_v14(x: v15::KvGetRequest) -> Result<v14::KvGetRequest> {
	Ok(v14::KvGetRequest { keys: x.keys })
}

pub fn convert_kv_list_request_v15_to_v14(x: v15::KvListRequest) -> Result<v14::KvListRequest> {
	Ok(v14::KvListRequest {
		query: convert_kv_list_query_v15_to_v14(x.query)?,
		reverse: x.reverse,
		limit: x.limit,
	})
}

pub fn convert_kv_put_request_v15_to_v14(x: v15::KvPutRequest) -> Result<v14::KvPutRequest> {
	Ok(v14::KvPutRequest {
		keys: x.keys,
		values: x.values,
	})
}

pub fn convert_kv_delete_request_v15_to_v14(
	x: v15::KvDeleteRequest,
) -> Result<v14::KvDeleteRequest> {
	Ok(v14::KvDeleteRequest { keys: x.keys })
}

pub fn convert_kv_delete_range_request_v15_to_v14(
	x: v15::KvDeleteRangeRequest,
) -> Result<v14::KvDeleteRangeRequest> {
	Ok(v14::KvDeleteRangeRequest {
		start: x.start,
		end: x.end,
	})
}

pub fn convert_kv_error_response_v15_to_v14(
	x: v15::KvErrorResponse,
) -> Result<v14::KvErrorResponse> {
	Ok(v14::KvErrorResponse { message: x.message })
}

pub fn convert_kv_get_response_v15_to_v14(x: v15::KvGetResponse) -> Result<v14::KvGetResponse> {
	Ok(v14::KvGetResponse {
		keys: x.keys,
		values: x.values,
		metadata: x
			.metadata
			.into_iter()
			.map(|v| convert_kv_metadata_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_kv_list_response_v15_to_v14(x: v15::KvListResponse) -> Result<v14::KvListResponse> {
	Ok(v14::KvListResponse {
		keys: x.keys,
		values: x.values,
		metadata: x
			.metadata
			.into_iter()
			.map(|v| convert_kv_metadata_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_kv_request_data_v15_to_v14(x: v15::KvRequestData) -> Result<v14::KvRequestData> {
	Ok(match x {
		v15::KvRequestData::KvGetRequest(v) => {
			v14::KvRequestData::KvGetRequest(convert_kv_get_request_v15_to_v14(v)?)
		}
		v15::KvRequestData::KvListRequest(v) => {
			v14::KvRequestData::KvListRequest(convert_kv_list_request_v15_to_v14(v)?)
		}
		v15::KvRequestData::KvPutRequest(v) => {
			v14::KvRequestData::KvPutRequest(convert_kv_put_request_v15_to_v14(v)?)
		}
		v15::KvRequestData::KvDeleteRequest(v) => {
			v14::KvRequestData::KvDeleteRequest(convert_kv_delete_request_v15_to_v14(v)?)
		}
		v15::KvRequestData::KvDeleteRangeRequest(v) => {
			v14::KvRequestData::KvDeleteRangeRequest(convert_kv_delete_range_request_v15_to_v14(v)?)
		}
		v15::KvRequestData::KvDropRequest => v14::KvRequestData::KvDropRequest,
	})
}

pub fn convert_kv_response_data_v15_to_v14(x: v15::KvResponseData) -> Result<v14::KvResponseData> {
	Ok(match x {
		v15::KvResponseData::KvErrorResponse(v) => {
			v14::KvResponseData::KvErrorResponse(convert_kv_error_response_v15_to_v14(v)?)
		}
		v15::KvResponseData::KvGetResponse(v) => {
			v14::KvResponseData::KvGetResponse(convert_kv_get_response_v15_to_v14(v)?)
		}
		v15::KvResponseData::KvListResponse(v) => {
			v14::KvResponseData::KvListResponse(convert_kv_list_response_v15_to_v14(v)?)
		}
		v15::KvResponseData::KvPutResponse => v14::KvResponseData::KvPutResponse,
		v15::KvResponseData::KvDeleteResponse => v14::KvResponseData::KvDeleteResponse,
		v15::KvResponseData::KvDropResponse => v14::KvResponseData::KvDropResponse,
	})
}

pub fn convert_sqlite_dirty_page_v15_to_v14(
	x: v15::SqliteDirtyPage,
) -> Result<v14::SqliteDirtyPage> {
	Ok(v14::SqliteDirtyPage {
		pgno: x.pgno,
		bytes: x.bytes,
	})
}

pub fn convert_sqlite_fetched_page_v15_to_v14(
	x: v15::SqliteFetchedPage,
) -> Result<v14::SqliteFetchedPage> {
	Ok(v14::SqliteFetchedPage {
		pgno: x.pgno,
		bytes: x.bytes,
	})
}

pub fn convert_sqlite_get_pages_request_v15_to_v14(
	x: v15::SqliteGetPagesRequest,
) -> Result<v14::SqliteGetPagesRequest> {
	Ok(v14::SqliteGetPagesRequest {
		actor_id: x.actor_id,
		pgnos: x.pgnos,
		expected_generation: x.expected_generation,
		expected_head_txid: x.expected_head_txid,
	})
}

pub fn convert_sqlite_get_pages_ok_v15_to_v14(
	x: v15::SqliteGetPagesOk,
) -> Result<v14::SqliteGetPagesOk> {
	Ok(v14::SqliteGetPagesOk {
		pages: x
			.pages
			.into_iter()
			.map(|v| convert_sqlite_fetched_page_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
		head_txid: x.head_txid,
	})
}

pub fn convert_sqlite_error_response_v15_to_v14(
	x: v15::SqliteErrorResponse,
) -> Result<v14::SqliteErrorResponse> {
	Ok(v14::SqliteErrorResponse {
		group: x.group,
		code: x.code,
		message: x.message,
	})
}

pub fn convert_sqlite_get_pages_response_v15_to_v14(
	x: v15::SqliteGetPagesResponse,
) -> Result<v14::SqliteGetPagesResponse> {
	Ok(match x {
		v15::SqliteGetPagesResponse::SqliteGetPagesOk(v) => {
			v14::SqliteGetPagesResponse::SqliteGetPagesOk(convert_sqlite_get_pages_ok_v15_to_v14(
				v,
			)?)
		}
		v15::SqliteGetPagesResponse::SqliteErrorResponse(v) => {
			v14::SqliteGetPagesResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_request_v15_to_v14(
	x: v15::SqliteCommitRequest,
) -> Result<v14::SqliteCommitRequest> {
	Ok(v14::SqliteCommitRequest {
		actor_id: x.actor_id,
		dirty_pages: x
			.dirty_pages
			.into_iter()
			.map(|v| convert_sqlite_dirty_page_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
		db_size_pages: x.db_size_pages,
		now_ms: x.now_ms,
		expected_generation: x.expected_generation,
		expected_head_txid: x.expected_head_txid,
	})
}

pub fn convert_sqlite_commit_ok_v15_to_v14(x: v15::SqliteCommitOk) -> Result<v14::SqliteCommitOk> {
	Ok(v14::SqliteCommitOk {
		head_txid: x.head_txid,
	})
}

pub fn convert_sqlite_commit_response_v15_to_v14(
	x: v15::SqliteCommitResponse,
) -> Result<v14::SqliteCommitResponse> {
	Ok(match x {
		v15::SqliteCommitResponse::SqliteCommitOk(v) => {
			v14::SqliteCommitResponse::SqliteCommitOk(convert_sqlite_commit_ok_v15_to_v14(v)?)
		}
		v15::SqliteCommitResponse::SqliteErrorResponse(v) => {
			v14::SqliteCommitResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_stage_begin_request_v15_to_v14(
	x: v15::SqliteCommitStageBeginRequest,
) -> Result<v14::SqliteCommitStageBeginRequest> {
	Ok(v14::SqliteCommitStageBeginRequest {
		actor_id: x.actor_id,
		expected_generation: x.expected_generation,
		expected_head_txid: x.expected_head_txid,
	})
}

pub fn convert_sqlite_commit_stage_begin_ok_v15_to_v14(
	x: v15::SqliteCommitStageBeginOk,
) -> Result<v14::SqliteCommitStageBeginOk> {
	Ok(v14::SqliteCommitStageBeginOk { txid: x.txid })
}

pub fn convert_sqlite_commit_stage_begin_response_v15_to_v14(
	x: v15::SqliteCommitStageBeginResponse,
) -> Result<v14::SqliteCommitStageBeginResponse> {
	Ok(match x {
		v15::SqliteCommitStageBeginResponse::SqliteCommitStageBeginOk(v) => {
			v14::SqliteCommitStageBeginResponse::SqliteCommitStageBeginOk(
				convert_sqlite_commit_stage_begin_ok_v15_to_v14(v)?,
			)
		}
		v15::SqliteCommitStageBeginResponse::SqliteErrorResponse(v) => {
			v14::SqliteCommitStageBeginResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_stage_segment_request_v15_to_v14(
	x: v15::SqliteCommitStageSegmentRequest,
) -> Result<v14::SqliteCommitStageSegmentRequest> {
	Ok(v14::SqliteCommitStageSegmentRequest {
		actor_id: x.actor_id,
		expected_generation: x.expected_generation,
		txid: x.txid,
		first_pgno: x.first_pgno,
		dirty_pages: x
			.dirty_pages
			.into_iter()
			.map(|v| convert_sqlite_dirty_page_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_commit_stage_segment_ok_v15_to_v14(
	x: v15::SqliteCommitStageSegmentOk,
) -> Result<v14::SqliteCommitStageSegmentOk> {
	Ok(v14::SqliteCommitStageSegmentOk {
		staged_bytes: x.staged_bytes,
	})
}

pub fn convert_sqlite_commit_stage_segment_response_v15_to_v14(
	x: v15::SqliteCommitStageSegmentResponse,
) -> Result<v14::SqliteCommitStageSegmentResponse> {
	Ok(match x {
		v15::SqliteCommitStageSegmentResponse::SqliteCommitStageSegmentOk(v) => {
			v14::SqliteCommitStageSegmentResponse::SqliteCommitStageSegmentOk(
				convert_sqlite_commit_stage_segment_ok_v15_to_v14(v)?,
			)
		}
		v15::SqliteCommitStageSegmentResponse::SqliteErrorResponse(v) => {
			v14::SqliteCommitStageSegmentResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_sqlite_commit_finalize_request_v15_to_v14(
	x: v15::SqliteCommitFinalizeRequest,
) -> Result<v14::SqliteCommitFinalizeRequest> {
	Ok(v14::SqliteCommitFinalizeRequest {
		actor_id: x.actor_id,
		expected_generation: x.expected_generation,
		txid: x.txid,
		new_db_size_pages: x.new_db_size_pages,
		now_ms: x.now_ms,
		segment_first_pgnos: x.segment_first_pgnos,
	})
}

pub fn convert_sqlite_commit_finalize_ok_v15_to_v14(
	x: v15::SqliteCommitFinalizeOk,
) -> Result<v14::SqliteCommitFinalizeOk> {
	Ok(v14::SqliteCommitFinalizeOk {
		head_txid: x.head_txid,
	})
}

pub fn convert_sqlite_commit_finalize_response_v15_to_v14(
	x: v15::SqliteCommitFinalizeResponse,
) -> Result<v14::SqliteCommitFinalizeResponse> {
	Ok(match x {
		v15::SqliteCommitFinalizeResponse::SqliteCommitFinalizeOk(v) => {
			v14::SqliteCommitFinalizeResponse::SqliteCommitFinalizeOk(
				convert_sqlite_commit_finalize_ok_v15_to_v14(v)?,
			)
		}
		v15::SqliteCommitFinalizeResponse::SqliteErrorResponse(v) => {
			v14::SqliteCommitFinalizeResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_sqlite_value_integer_v15_to_v14(
	x: v15::SqliteValueInteger,
) -> Result<v14::SqliteValueInteger> {
	Ok(v14::SqliteValueInteger { value: x.value })
}

pub fn convert_sqlite_value_float_v15_to_v14(
	x: v15::SqliteValueFloat,
) -> Result<v14::SqliteValueFloat> {
	Ok(v14::SqliteValueFloat { value: x.value })
}

pub fn convert_sqlite_value_text_v15_to_v14(
	x: v15::SqliteValueText,
) -> Result<v14::SqliteValueText> {
	Ok(v14::SqliteValueText { value: x.value })
}

pub fn convert_sqlite_value_blob_v15_to_v14(
	x: v15::SqliteValueBlob,
) -> Result<v14::SqliteValueBlob> {
	Ok(v14::SqliteValueBlob { value: x.value })
}

pub fn convert_sqlite_bind_param_v15_to_v14(
	x: v15::SqliteBindParam,
) -> Result<v14::SqliteBindParam> {
	Ok(match x {
		v15::SqliteBindParam::SqliteValueNull => v14::SqliteBindParam::SqliteValueNull,
		v15::SqliteBindParam::SqliteValueInteger(v) => {
			v14::SqliteBindParam::SqliteValueInteger(convert_sqlite_value_integer_v15_to_v14(v)?)
		}
		v15::SqliteBindParam::SqliteValueFloat(v) => {
			v14::SqliteBindParam::SqliteValueFloat(convert_sqlite_value_float_v15_to_v14(v)?)
		}
		v15::SqliteBindParam::SqliteValueText(v) => {
			v14::SqliteBindParam::SqliteValueText(convert_sqlite_value_text_v15_to_v14(v)?)
		}
		v15::SqliteBindParam::SqliteValueBlob(v) => {
			v14::SqliteBindParam::SqliteValueBlob(convert_sqlite_value_blob_v15_to_v14(v)?)
		}
	})
}

pub fn convert_sqlite_column_value_v15_to_v14(
	x: v15::SqliteColumnValue,
) -> Result<v14::SqliteColumnValue> {
	Ok(match x {
		v15::SqliteColumnValue::SqliteValueNull => v14::SqliteColumnValue::SqliteValueNull,
		v15::SqliteColumnValue::SqliteValueInteger(v) => {
			v14::SqliteColumnValue::SqliteValueInteger(convert_sqlite_value_integer_v15_to_v14(v)?)
		}
		v15::SqliteColumnValue::SqliteValueFloat(v) => {
			v14::SqliteColumnValue::SqliteValueFloat(convert_sqlite_value_float_v15_to_v14(v)?)
		}
		v15::SqliteColumnValue::SqliteValueText(v) => {
			v14::SqliteColumnValue::SqliteValueText(convert_sqlite_value_text_v15_to_v14(v)?)
		}
		v15::SqliteColumnValue::SqliteValueBlob(v) => {
			v14::SqliteColumnValue::SqliteValueBlob(convert_sqlite_value_blob_v15_to_v14(v)?)
		}
	})
}

pub fn convert_sqlite_query_result_v15_to_v14(
	x: v15::SqliteQueryResult,
) -> Result<v14::SqliteQueryResult> {
	Ok(v14::SqliteQueryResult {
		columns: x.columns,
		rows: x
			.rows
			.into_iter()
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_column_value_v15_to_v14(v))
					.collect::<Result<Vec<_>>>()
			})
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_execute_result_v15_to_v14(
	x: v15::SqliteExecuteResult,
) -> Result<v14::SqliteExecuteResult> {
	Ok(v14::SqliteExecuteResult {
		columns: x.columns,
		rows: x
			.rows
			.into_iter()
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_column_value_v15_to_v14(v))
					.collect::<Result<Vec<_>>>()
			})
			.collect::<Result<Vec<_>>>()?,
		changes: x.changes,
		last_insert_row_id: x.last_insert_row_id,
	})
}

pub fn convert_sqlite_exec_request_v15_to_v14(
	x: v15::SqliteExecRequest,
) -> Result<v14::SqliteExecRequest> {
	Ok(v14::SqliteExecRequest {
		namespace_id: x.namespace_id,
		actor_id: x.actor_id,
		generation: x.generation,
		sql: x.sql,
	})
}

pub fn convert_sqlite_execute_request_v15_to_v14(
	x: v15::SqliteExecuteRequest,
) -> Result<v14::SqliteExecuteRequest> {
	Ok(v14::SqliteExecuteRequest {
		namespace_id: x.namespace_id,
		actor_id: x.actor_id,
		generation: x.generation,
		sql: x.sql,
		params: x
			.params
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_bind_param_v15_to_v14(v))
					.collect::<Result<Vec<_>>>()
			})
			.transpose()?,
	})
}

pub fn convert_sqlite_batch_statement_v15_to_v14(
	x: v15::SqliteBatchStatement,
) -> Result<v14::SqliteBatchStatement> {
	Ok(v14::SqliteBatchStatement {
		sql: x.sql,
		params: x
			.params
			.map(|v| {
				v.into_iter()
					.map(|v| convert_sqlite_bind_param_v15_to_v14(v))
					.collect::<Result<Vec<_>>>()
			})
			.transpose()?,
	})
}

pub fn convert_sqlite_execute_batch_request_v15_to_v14(
	x: v15::SqliteExecuteBatchRequest,
) -> Result<v14::SqliteExecuteBatchRequest> {
	Ok(v14::SqliteExecuteBatchRequest {
		namespace_id: x.namespace_id,
		actor_id: x.actor_id,
		generation: x.generation,
		statements: x
			.statements
			.into_iter()
			.map(|v| convert_sqlite_batch_statement_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_exec_ok_v15_to_v14(x: v15::SqliteExecOk) -> Result<v14::SqliteExecOk> {
	Ok(v14::SqliteExecOk {
		result: convert_sqlite_query_result_v15_to_v14(x.result)?,
	})
}

pub fn convert_sqlite_execute_ok_v15_to_v14(
	x: v15::SqliteExecuteOk,
) -> Result<v14::SqliteExecuteOk> {
	Ok(v14::SqliteExecuteOk {
		result: convert_sqlite_execute_result_v15_to_v14(x.result)?,
	})
}

pub fn convert_sqlite_execute_batch_ok_v15_to_v14(
	x: v15::SqliteExecuteBatchOk,
) -> Result<v14::SqliteExecuteBatchOk> {
	Ok(v14::SqliteExecuteBatchOk {
		results: x
			.results
			.into_iter()
			.map(|v| convert_sqlite_execute_result_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_sqlite_exec_response_v15_to_v14(
	x: v15::SqliteExecResponse,
) -> Result<v14::SqliteExecResponse> {
	Ok(match x {
		v15::SqliteExecResponse::SqliteExecOk(v) => {
			v14::SqliteExecResponse::SqliteExecOk(convert_sqlite_exec_ok_v15_to_v14(v)?)
		}
		v15::SqliteExecResponse::SqliteErrorResponse(v) => {
			v14::SqliteExecResponse::SqliteErrorResponse(convert_sqlite_error_response_v15_to_v14(
				v,
			)?)
		}
	})
}

pub fn convert_sqlite_execute_response_v15_to_v14(
	x: v15::SqliteExecuteResponse,
) -> Result<v14::SqliteExecuteResponse> {
	Ok(match x {
		v15::SqliteExecuteResponse::SqliteExecuteOk(v) => {
			v14::SqliteExecuteResponse::SqliteExecuteOk(convert_sqlite_execute_ok_v15_to_v14(v)?)
		}
		v15::SqliteExecuteResponse::SqliteErrorResponse(v) => {
			v14::SqliteExecuteResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_sqlite_execute_batch_response_v15_to_v14(
	x: v15::SqliteExecuteBatchResponse,
) -> Result<v14::SqliteExecuteBatchResponse> {
	Ok(match x {
		v15::SqliteExecuteBatchResponse::SqliteExecuteBatchOk(v) => {
			v14::SqliteExecuteBatchResponse::SqliteExecuteBatchOk(
				convert_sqlite_execute_batch_ok_v15_to_v14(v)?,
			)
		}
		v15::SqliteExecuteBatchResponse::SqliteErrorResponse(v) => {
			v14::SqliteExecuteBatchResponse::SqliteErrorResponse(
				convert_sqlite_error_response_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_stop_code_v15_to_v14(x: v15::StopCode) -> Result<v14::StopCode> {
	Ok(match x {
		v15::StopCode::Ok => v14::StopCode::Ok,
		v15::StopCode::Error => v14::StopCode::Error,
	})
}

pub fn convert_actor_name_v15_to_v14(x: v15::ActorName) -> Result<v14::ActorName> {
	Ok(v14::ActorName {
		metadata: x.metadata,
	})
}

pub fn convert_actor_config_v15_to_v14(x: v15::ActorConfig) -> Result<v14::ActorConfig> {
	Ok(v14::ActorConfig {
		name: x.name,
		key: x.key,
		create_ts: x.create_ts,
		input: x.input,
	})
}

pub fn convert_actor_checkpoint_v15_to_v14(
	x: v15::ActorCheckpoint,
) -> Result<v14::ActorCheckpoint> {
	Ok(v14::ActorCheckpoint {
		actor_id: x.actor_id,
		generation: x.generation,
		index: x.index,
	})
}

pub fn convert_actor_intent_v15_to_v14(x: v15::ActorIntent) -> Result<v14::ActorIntent> {
	Ok(match x {
		v15::ActorIntent::ActorIntentSleep => v14::ActorIntent::ActorIntentSleep,
		v15::ActorIntent::ActorIntentStop => v14::ActorIntent::ActorIntentStop,
	})
}

pub fn convert_actor_state_stopped_v15_to_v14(
	x: v15::ActorStateStopped,
) -> Result<v14::ActorStateStopped> {
	Ok(v14::ActorStateStopped {
		code: convert_stop_code_v15_to_v14(x.code)?,
		message: x.message,
	})
}

pub fn convert_actor_state_v15_to_v14(x: v15::ActorState) -> Result<v14::ActorState> {
	Ok(match x {
		v15::ActorState::ActorStateRunning => v14::ActorState::ActorStateRunning,
		v15::ActorState::ActorStateStopped(v) => {
			v14::ActorState::ActorStateStopped(convert_actor_state_stopped_v15_to_v14(v)?)
		}
	})
}

pub fn convert_event_actor_intent_v15_to_v14(
	x: v15::EventActorIntent,
) -> Result<v14::EventActorIntent> {
	Ok(v14::EventActorIntent {
		intent: convert_actor_intent_v15_to_v14(x.intent)?,
	})
}

pub fn convert_event_actor_state_update_v15_to_v14(
	x: v15::EventActorStateUpdate,
) -> Result<v14::EventActorStateUpdate> {
	Ok(v14::EventActorStateUpdate {
		state: convert_actor_state_v15_to_v14(x.state)?,
	})
}

pub fn convert_event_actor_set_alarm_v15_to_v14(
	x: v15::EventActorSetAlarm,
) -> Result<v14::EventActorSetAlarm> {
	Ok(v14::EventActorSetAlarm {
		alarm_ts: x.alarm_ts,
	})
}

pub fn convert_event_actor_ack_alarm_v15_to_v14(
	x: v15::EventActorAckAlarm,
) -> Result<v14::EventActorAckAlarm> {
	Ok(v14::EventActorAckAlarm {
		through_ts: x.through_ts,
	})
}

pub fn convert_event_v15_to_v14(x: v15::Event) -> Result<v14::Event> {
	Ok(match x {
		v15::Event::EventActorIntent(v) => {
			v14::Event::EventActorIntent(convert_event_actor_intent_v15_to_v14(v)?)
		}
		v15::Event::EventActorStateUpdate(v) => {
			v14::Event::EventActorStateUpdate(convert_event_actor_state_update_v15_to_v14(v)?)
		}
		v15::Event::EventActorSetAlarm(v) => {
			v14::Event::EventActorSetAlarm(convert_event_actor_set_alarm_v15_to_v14(v)?)
		}
		v15::Event::EventActorAckAlarm(v) => {
			v14::Event::EventActorAckAlarm(convert_event_actor_ack_alarm_v15_to_v14(v)?)
		}
		v15::Event::EventActorAlarmProgress => v14::Event::EventActorAlarmProgress,
	})
}

pub fn convert_event_wrapper_v15_to_v14(x: v15::EventWrapper) -> Result<v14::EventWrapper> {
	Ok(v14::EventWrapper {
		checkpoint: convert_actor_checkpoint_v15_to_v14(x.checkpoint)?,
		inner: convert_event_v15_to_v14(x.inner)?,
	})
}

pub fn convert_preloaded_kv_entry_v15_to_v14(
	x: v15::PreloadedKvEntry,
) -> Result<v14::PreloadedKvEntry> {
	Ok(v14::PreloadedKvEntry {
		key: x.key,
		value: x.value,
		metadata: convert_kv_metadata_v15_to_v14(x.metadata)?,
	})
}

pub fn convert_preloaded_kv_v15_to_v14(x: v15::PreloadedKv) -> Result<v14::PreloadedKv> {
	Ok(v14::PreloadedKv {
		entries: x
			.entries
			.into_iter()
			.map(|v| convert_preloaded_kv_entry_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
		requested_get_keys: x.requested_get_keys,
		requested_prefixes: x.requested_prefixes,
	})
}

pub fn convert_hibernating_request_v15_to_v14(
	x: v15::HibernatingRequest,
) -> Result<v14::HibernatingRequest> {
	Ok(v14::HibernatingRequest {
		gateway_id: x.gateway_id,
		request_id: x.request_id,
	})
}

pub fn convert_actor_fork_link_v15_to_v14(x: v15::ActorForkLink) -> Result<v14::ActorForkLink> {
	Ok(v14::ActorForkLink {
		actor_id: x.actor_id,
		key: x.key,
		forked_at: x.forked_at,
	})
}

pub fn convert_actor_fork_v15_to_v14(x: v15::ActorFork) -> Result<v14::ActorFork> {
	Ok(v14::ActorFork {
		fork_id: x.fork_id,
		actor_id: x.actor_id,
		key: x.key,
		forked_at: x.forked_at,
		chain: x
			.chain
			.into_iter()
			.map(|v| convert_actor_fork_link_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_command_start_actor_v15_to_v14(
	x: v15::CommandStartActor,
) -> Result<v14::CommandStartActor> {
	Ok(v14::CommandStartActor {
		config: convert_actor_config_v15_to_v14(x.config)?,
		hibernating_requests: x
			.hibernating_requests
			.into_iter()
			.map(|v| convert_hibernating_request_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
		preloaded_kv: x
			.preloaded_kv
			.map(|v| convert_preloaded_kv_v15_to_v14(v))
			.transpose()?,
		fork: x
			.fork
			.map(|v| convert_actor_fork_v15_to_v14(v))
			.transpose()?,
	})
}

pub fn convert_stop_actor_reason_v15_to_v14(
	x: v15::StopActorReason,
) -> Result<v14::StopActorReason> {
	Ok(match x {
		v15::StopActorReason::SleepIntent => v14::StopActorReason::SleepIntent,
		v15::StopActorReason::StopIntent => v14::StopActorReason::StopIntent,
		v15::StopActorReason::Destroy => v14::StopActorReason::Destroy,
		v15::StopActorReason::GoingAway => v14::StopActorReason::GoingAway,
		v15::StopActorReason::Lost => v14::StopActorReason::Lost,
	})
}

pub fn convert_command_stop_actor_v15_to_v14(
	x: v15::CommandStopActor,
) -> Result<v14::CommandStopActor> {
	Ok(v14::CommandStopActor {
		reason: convert_stop_actor_reason_v15_to_v14(x.reason)?,
	})
}

pub fn convert_command_v15_to_v14(x: v15::Command) -> Result<v14::Command> {
	Ok(match x {
		v15::Command::CommandStartActor(v) => {
			v14::Command::CommandStartActor(convert_command_start_actor_v15_to_v14(v)?)
		}
		v15::Command::CommandStopActor(v) => {
			v14::Command::CommandStopActor(convert_command_stop_actor_v15_to_v14(v)?)
		}
	})
}

pub fn convert_command_wrapper_v15_to_v14(x: v15::CommandWrapper) -> Result<v14::CommandWrapper> {
	Ok(v14::CommandWrapper {
		checkpoint: convert_actor_checkpoint_v15_to_v14(x.checkpoint)?,
		inner: convert_command_v15_to_v14(x.inner)?,
		group: x.group,
	})
}

pub fn convert_message_id_v15_to_v14(x: v15::MessageId) -> Result<v14::MessageId> {
	Ok(v14::MessageId {
		gateway_id: x.gateway_id,
		request_id: x.request_id,
		message_index: x.message_index,
	})
}

pub fn convert_to_envoy_request_start_v15_to_v14(
	x: v15::ToEnvoyRequestStart,
) -> Result<v14::ToEnvoyRequestStart> {
	Ok(v14::ToEnvoyRequestStart {
		actor_id: x.actor_id,
		actor_generation: x.actor_generation,
		method: x.method,
		path: x.path,
		headers: x.headers,
		body: x.body,
		stream: x.stream,
		response_stream: x.response_stream,
		group: x.group,
	})
}

pub fn convert_to_envoy_request_chunk_v15_to_v14(
	x: v15::ToEnvoyRequestChunk,
) -> Result<v14::ToEnvoyRequestChunk> {
	Ok(v14::ToEnvoyRequestChunk {
		body: x.body,
		finish: x.finish,
	})
}

pub fn convert_to_rivet_request_body_window_update_v15_to_v14(
	x: v15::ToRivetRequestBodyWindowUpdate,
) -> Result<v14::ToRivetRequestBodyWindowUpdate> {
	Ok(v14::ToRivetRequestBodyWindowUpdate {
		consumed_bytes: x.consumed_bytes,
	})
}

pub fn convert_http_stream_abort_reason_kind_v15_to_v14(
	x: v15::HttpStreamAbortReasonKind,
) -> Result<v14::HttpStreamAbortReasonKind> {
	Ok(match x {
		v15::HttpStreamAbortReasonKind::Unknown => v14::HttpStreamAbortReasonKind::Unknown,
		v15::HttpStreamAbortReasonKind::Cancelled => v14::HttpStreamAbortReasonKind::Cancelled,
		v15::HttpStreamAbortReasonKind::HandlerError => {
			v14::HttpStreamAbortReasonKind::HandlerError
		}
		v15::HttpStreamAbortReasonKind::InternalError => {
			v14::HttpStreamAbortReasonKind::InternalError
		}
	})
}

pub fn convert_http_stream_abort_reason_v15_to_v14(
	x: v15::HttpStreamAbortReason,
) -> Result<v14::HttpStreamAbortReason> {
	Ok(v14::HttpStreamAbortReason {
		kind: convert_http_stream_abort_reason_kind_v15_to_v14(x.kind)?,
		detail: x.detail,
	})
}

pub fn convert_to_envoy_request_abort_v15_to_v14(
	x: v15::ToEnvoyRequestAbort,
) -> Result<v14::ToEnvoyRequestAbort> {
	Ok(v14::ToEnvoyRequestAbort {
		actor_id: x.actor_id,
		actor_generation: x.actor_generation,
		reason: convert_http_stream_abort_reason_v15_to_v14(x.reason)?,
	})
}

pub fn convert_admission_refusal_v15_to_v14(
	x: v15::AdmissionRefusal,
) -> Result<v14::AdmissionRefusal> {
	Ok(match x {
		v15::AdmissionRefusal::ActorNotFound => v14::AdmissionRefusal::ActorNotFound,
		v15::AdmissionRefusal::ActorGenerationMismatch => {
			v14::AdmissionRefusal::ActorGenerationMismatch
		}
	})
}

pub fn convert_to_rivet_response_start_v15_to_v14(
	x: v15::ToRivetResponseStart,
) -> Result<v14::ToRivetResponseStart> {
	Ok(v14::ToRivetResponseStart {
		status: x.status,
		headers: x.headers,
		body: x.body,
		stream: x.stream,
		refusal: x
			.refusal
			.map(|v| convert_admission_refusal_v15_to_v14(v))
			.transpose()?,
	})
}

pub fn convert_to_rivet_response_chunk_v15_to_v14(
	x: v15::ToRivetResponseChunk,
) -> Result<v14::ToRivetResponseChunk> {
	Ok(v14::ToRivetResponseChunk {
		body: x.body,
		finish: x.finish,
	})
}

pub fn convert_to_envoy_response_body_window_update_v15_to_v14(
	x: v15::ToEnvoyResponseBodyWindowUpdate,
) -> Result<v14::ToEnvoyResponseBodyWindowUpdate> {
	Ok(v14::ToEnvoyResponseBodyWindowUpdate {
		consumed_bytes: x.consumed_bytes,
	})
}

pub fn convert_to_rivet_response_abort_v15_to_v14(
	x: v15::ToRivetResponseAbort,
) -> Result<v14::ToRivetResponseAbort> {
	Ok(v14::ToRivetResponseAbort {
		reason: convert_http_stream_abort_reason_v15_to_v14(x.reason)?,
	})
}

pub fn convert_to_envoy_web_socket_open_v15_to_v14(
	x: v15::ToEnvoyWebSocketOpen,
) -> Result<v14::ToEnvoyWebSocketOpen> {
	Ok(v14::ToEnvoyWebSocketOpen {
		actor_id: x.actor_id,
		actor_generation: x.actor_generation,
		path: x.path,
		headers: x.headers,
		group: x.group,
	})
}

pub fn convert_to_envoy_web_socket_message_v15_to_v14(
	x: v15::ToEnvoyWebSocketMessage,
) -> Result<v14::ToEnvoyWebSocketMessage> {
	Ok(v14::ToEnvoyWebSocketMessage {
		data: x.data,
		binary: x.binary,
	})
}

pub fn convert_to_envoy_web_socket_close_v15_to_v14(
	x: v15::ToEnvoyWebSocketClose,
) -> Result<v14::ToEnvoyWebSocketClose> {
	Ok(v14::ToEnvoyWebSocketClose {
		code: x.code,
		reason: x.reason,
	})
}

pub fn convert_to_rivet_web_socket_open_v15_to_v14(
	x: v15::ToRivetWebSocketOpen,
) -> Result<v14::ToRivetWebSocketOpen> {
	Ok(v14::ToRivetWebSocketOpen {
		can_hibernate: x.can_hibernate,
	})
}

pub fn convert_to_rivet_web_socket_message_v15_to_v14(
	x: v15::ToRivetWebSocketMessage,
) -> Result<v14::ToRivetWebSocketMessage> {
	Ok(v14::ToRivetWebSocketMessage {
		data: x.data,
		binary: x.binary,
	})
}

pub fn convert_to_rivet_web_socket_message_ack_v15_to_v14(
	x: v15::ToRivetWebSocketMessageAck,
) -> Result<v14::ToRivetWebSocketMessageAck> {
	Ok(v14::ToRivetWebSocketMessageAck { index: x.index })
}

pub fn convert_to_rivet_web_socket_close_v15_to_v14(
	x: v15::ToRivetWebSocketClose,
) -> Result<v14::ToRivetWebSocketClose> {
	Ok(v14::ToRivetWebSocketClose {
		code: x.code,
		reason: x.reason,
		hibernate: x.hibernate,
		refusal: x
			.refusal
			.map(|v| convert_admission_refusal_v15_to_v14(v))
			.transpose()?,
	})
}

pub fn convert_to_rivet_tunnel_message_kind_v15_to_v14(
	x: v15::ToRivetTunnelMessageKind,
) -> Result<v14::ToRivetTunnelMessageKind> {
	Ok(match x {
		v15::ToRivetTunnelMessageKind::ToRivetResponseStart(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetResponseStart(
				convert_to_rivet_response_start_v15_to_v14(v)?,
			)
		}
		v15::ToRivetTunnelMessageKind::ToRivetResponseChunk(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetResponseChunk(
				convert_to_rivet_response_chunk_v15_to_v14(v)?,
			)
		}
		v15::ToRivetTunnelMessageKind::ToRivetResponseAbort(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetResponseAbort(
				convert_to_rivet_response_abort_v15_to_v14(v)?,
			)
		}
		v15::ToRivetTunnelMessageKind::ToRivetRequestBodyWindowUpdate(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetRequestBodyWindowUpdate(
				convert_to_rivet_request_body_window_update_v15_to_v14(v)?,
			)
		}
		v15::ToRivetTunnelMessageKind::ToRivetRequestBodyCancel => {
			v14::ToRivetTunnelMessageKind::ToRivetRequestBodyCancel
		}
		v15::ToRivetTunnelMessageKind::ToRivetWebSocketOpen(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetWebSocketOpen(
				convert_to_rivet_web_socket_open_v15_to_v14(v)?,
			)
		}
		v15::ToRivetTunnelMessageKind::ToRivetWebSocketMessage(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetWebSocketMessage(
				convert_to_rivet_web_socket_message_v15_to_v14(v)?,
			)
		}
		v15::ToRivetTunnelMessageKind::ToRivetWebSocketMessageAck(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetWebSocketMessageAck(
				convert_to_rivet_web_socket_message_ack_v15_to_v14(v)?,
			)
		}
		v15::ToRivetTunnelMessageKind::ToRivetWebSocketClose(v) => {
			v14::ToRivetTunnelMessageKind::ToRivetWebSocketClose(
				convert_to_rivet_web_socket_close_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_to_rivet_tunnel_message_v15_to_v14(
	x: v15::ToRivetTunnelMessage,
) -> Result<v14::ToRivetTunnelMessage> {
	Ok(v14::ToRivetTunnelMessage {
		message_id: convert_message_id_v15_to_v14(x.message_id)?,
		message_kind: convert_to_rivet_tunnel_message_kind_v15_to_v14(x.message_kind)?,
	})
}

pub fn convert_to_envoy_tunnel_message_kind_v15_to_v14(
	x: v15::ToEnvoyTunnelMessageKind,
) -> Result<v14::ToEnvoyTunnelMessageKind> {
	Ok(match x {
		v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestStart(v) => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestStart(
				convert_to_envoy_request_start_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestChunk(v) => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestChunk(
				convert_to_envoy_request_chunk_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestAbort(v) => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestAbort(
				convert_to_envoy_request_abort_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoyTunnelMessageKind::ToEnvoyRequestBodyCancel => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyRequestBodyCancel
		}
		v15::ToEnvoyTunnelMessageKind::ToEnvoyResponseBodyWindowUpdate(v) => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyResponseBodyWindowUpdate(
				convert_to_envoy_response_body_window_update_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketOpen(v) => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketOpen(
				convert_to_envoy_web_socket_open_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketMessage(v) => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketMessage(
				convert_to_envoy_web_socket_message_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketClose(v) => {
			v14::ToEnvoyTunnelMessageKind::ToEnvoyWebSocketClose(
				convert_to_envoy_web_socket_close_v15_to_v14(v)?,
			)
		}
	})
}

pub fn convert_to_envoy_tunnel_message_v15_to_v14(
	x: v15::ToEnvoyTunnelMessage,
) -> Result<v14::ToEnvoyTunnelMessage> {
	Ok(v14::ToEnvoyTunnelMessage {
		message_id: convert_message_id_v15_to_v14(x.message_id)?,
		message_kind: convert_to_envoy_tunnel_message_kind_v15_to_v14(x.message_kind)?,
	})
}

pub fn convert_to_envoy_ping_v15_to_v14(x: v15::ToEnvoyPing) -> Result<v14::ToEnvoyPing> {
	Ok(v14::ToEnvoyPing { ts: x.ts })
}

pub fn convert_to_rivet_metadata_v15_to_v14(
	x: v15::ToRivetMetadata,
) -> Result<v14::ToRivetMetadata> {
	Ok(v14::ToRivetMetadata {
		prepopulate_actor_names: x
			.prepopulate_actor_names
			.map(|v| {
				v.into_iter()
					.map(|(k, v)| -> Result<_> { Ok((k, convert_actor_name_v15_to_v14(v)?)) })
					.collect::<Result<_>>()
			})
			.transpose()?,
		metadata: x.metadata,
		actor_count: x.actor_count,
	})
}

pub fn convert_to_rivet_events_v15_to_v14(x: v15::ToRivetEvents) -> Result<v14::ToRivetEvents> {
	Ok(x.into_iter()
		.map(|v| convert_event_wrapper_v15_to_v14(v))
		.collect::<Result<Vec<_>>>()?)
}

pub fn convert_to_rivet_ack_commands_v15_to_v14(
	x: v15::ToRivetAckCommands,
) -> Result<v14::ToRivetAckCommands> {
	Ok(v14::ToRivetAckCommands {
		last_command_checkpoints: x
			.last_command_checkpoints
			.into_iter()
			.map(|v| convert_actor_checkpoint_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_to_rivet_pong_v15_to_v14(x: v15::ToRivetPong) -> Result<v14::ToRivetPong> {
	Ok(v14::ToRivetPong {
		ts: x.ts,
		actor_count: x.actor_count,
	})
}

pub fn convert_to_rivet_kv_request_v15_to_v14(
	x: v15::ToRivetKvRequest,
) -> Result<v14::ToRivetKvRequest> {
	Ok(v14::ToRivetKvRequest {
		actor_id: x.actor_id,
		request_id: x.request_id,
		data: convert_kv_request_data_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_get_pages_request_v15_to_v14(
	x: v15::ToRivetSqliteGetPagesRequest,
) -> Result<v14::ToRivetSqliteGetPagesRequest> {
	Ok(v14::ToRivetSqliteGetPagesRequest {
		request_id: x.request_id,
		data: convert_sqlite_get_pages_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_request_v15_to_v14(
	x: v15::ToRivetSqliteCommitRequest,
) -> Result<v14::ToRivetSqliteCommitRequest> {
	Ok(v14::ToRivetSqliteCommitRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_stage_begin_request_v15_to_v14(
	x: v15::ToRivetSqliteCommitStageBeginRequest,
) -> Result<v14::ToRivetSqliteCommitStageBeginRequest> {
	Ok(v14::ToRivetSqliteCommitStageBeginRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_begin_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_stage_segment_request_v15_to_v14(
	x: v15::ToRivetSqliteCommitStageSegmentRequest,
) -> Result<v14::ToRivetSqliteCommitStageSegmentRequest> {
	Ok(v14::ToRivetSqliteCommitStageSegmentRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_segment_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_commit_finalize_request_v15_to_v14(
	x: v15::ToRivetSqliteCommitFinalizeRequest,
) -> Result<v14::ToRivetSqliteCommitFinalizeRequest> {
	Ok(v14::ToRivetSqliteCommitFinalizeRequest {
		request_id: x.request_id,
		data: convert_sqlite_commit_finalize_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_exec_request_v15_to_v14(
	x: v15::ToRivetSqliteExecRequest,
) -> Result<v14::ToRivetSqliteExecRequest> {
	Ok(v14::ToRivetSqliteExecRequest {
		request_id: x.request_id,
		data: convert_sqlite_exec_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_execute_request_v15_to_v14(
	x: v15::ToRivetSqliteExecuteRequest,
) -> Result<v14::ToRivetSqliteExecuteRequest> {
	Ok(v14::ToRivetSqliteExecuteRequest {
		request_id: x.request_id,
		data: convert_sqlite_execute_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_sqlite_execute_batch_request_v15_to_v14(
	x: v15::ToRivetSqliteExecuteBatchRequest,
) -> Result<v14::ToRivetSqliteExecuteBatchRequest> {
	Ok(v14::ToRivetSqliteExecuteBatchRequest {
		request_id: x.request_id,
		data: convert_sqlite_execute_batch_request_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_rivet_v15_to_v14(x: v15::ToRivet) -> Result<v14::ToRivet> {
	Ok(match x {
		v15::ToRivet::ToRivetMetadata(v) => {
			v14::ToRivet::ToRivetMetadata(convert_to_rivet_metadata_v15_to_v14(v)?)
		}
		v15::ToRivet::ToRivetEvents(v) => {
			v14::ToRivet::ToRivetEvents(convert_to_rivet_events_v15_to_v14(v)?)
		}
		v15::ToRivet::ToRivetAckCommands(v) => {
			v14::ToRivet::ToRivetAckCommands(convert_to_rivet_ack_commands_v15_to_v14(v)?)
		}
		v15::ToRivet::ToRivetStopping => v14::ToRivet::ToRivetStopping,
		v15::ToRivet::ToRivetPong(v) => {
			v14::ToRivet::ToRivetPong(convert_to_rivet_pong_v15_to_v14(v)?)
		}
		v15::ToRivet::ToRivetKvRequest(v) => {
			v14::ToRivet::ToRivetKvRequest(convert_to_rivet_kv_request_v15_to_v14(v)?)
		}
		v15::ToRivet::ToRivetTunnelMessage(v) => {
			v14::ToRivet::ToRivetTunnelMessage(convert_to_rivet_tunnel_message_v15_to_v14(v)?)
		}
		v15::ToRivet::ToRivetSqliteGetPagesRequest(v) => {
			v14::ToRivet::ToRivetSqliteGetPagesRequest(
				convert_to_rivet_sqlite_get_pages_request_v15_to_v14(v)?,
			)
		}
		v15::ToRivet::ToRivetSqliteCommitRequest(v) => v14::ToRivet::ToRivetSqliteCommitRequest(
			convert_to_rivet_sqlite_commit_request_v15_to_v14(v)?,
		),
		v15::ToRivet::ToRivetSqliteCommitStageBeginRequest(v) => {
			v14::ToRivet::ToRivetSqliteCommitStageBeginRequest(
				convert_to_rivet_sqlite_commit_stage_begin_request_v15_to_v14(v)?,
			)
		}
		v15::ToRivet::ToRivetSqliteCommitStageSegmentRequest(v) => {
			v14::ToRivet::ToRivetSqliteCommitStageSegmentRequest(
				convert_to_rivet_sqlite_commit_stage_segment_request_v15_to_v14(v)?,
			)
		}
		v15::ToRivet::ToRivetSqliteCommitFinalizeRequest(v) => {
			v14::ToRivet::ToRivetSqliteCommitFinalizeRequest(
				convert_to_rivet_sqlite_commit_finalize_request_v15_to_v14(v)?,
			)
		}
		v15::ToRivet::ToRivetSqliteExecRequest(v) => v14::ToRivet::ToRivetSqliteExecRequest(
			convert_to_rivet_sqlite_exec_request_v15_to_v14(v)?,
		),
		v15::ToRivet::ToRivetSqliteExecuteRequest(v) => v14::ToRivet::ToRivetSqliteExecuteRequest(
			convert_to_rivet_sqlite_execute_request_v15_to_v14(v)?,
		),
		v15::ToRivet::ToRivetSqliteExecuteBatchRequest(v) => {
			v14::ToRivet::ToRivetSqliteExecuteBatchRequest(
				convert_to_rivet_sqlite_execute_batch_request_v15_to_v14(v)?,
			)
		}
		v15::ToRivet::ToRivetRouteClosed => v14::ToRivet::ToRivetRouteClosed,
		v15::ToRivet::ToRivetCypherQueryRequest(_) => anyhow::bail!("ToRivetCypherQueryRequest requires envoy protocol v15"),
		v15::ToRivet::ToRivetCypherSyncRequest(_) => anyhow::bail!("ToRivetCypherSyncRequest requires envoy protocol v15"),
	})
}

pub fn convert_protocol_metadata_v15_to_v14(
	x: v15::ProtocolMetadata,
) -> Result<v14::ProtocolMetadata> {
	Ok(v14::ProtocolMetadata {
		envoy_lost_threshold: x.envoy_lost_threshold,
		actor_stop_threshold: x.actor_stop_threshold,
		max_response_payload_size: x.max_response_payload_size,
		envoy_drain_period: x.envoy_drain_period,
		alarm_ack_timeout: x.alarm_ack_timeout,
	})
}

pub fn convert_to_envoy_init_v15_to_v14(x: v15::ToEnvoyInit) -> Result<v14::ToEnvoyInit> {
	Ok(v14::ToEnvoyInit {
		metadata: convert_protocol_metadata_v15_to_v14(x.metadata)?,
	})
}

pub fn convert_to_envoy_commands_v15_to_v14(
	x: v15::ToEnvoyCommands,
) -> Result<v14::ToEnvoyCommands> {
	Ok(x.into_iter()
		.map(|v| convert_command_wrapper_v15_to_v14(v))
		.collect::<Result<Vec<_>>>()?)
}

pub fn convert_to_envoy_ack_events_v15_to_v14(
	x: v15::ToEnvoyAckEvents,
) -> Result<v14::ToEnvoyAckEvents> {
	Ok(v14::ToEnvoyAckEvents {
		last_event_checkpoints: x
			.last_event_checkpoints
			.into_iter()
			.map(|v| convert_actor_checkpoint_v15_to_v14(v))
			.collect::<Result<Vec<_>>>()?,
	})
}

pub fn convert_to_envoy_kv_response_v15_to_v14(
	x: v15::ToEnvoyKvResponse,
) -> Result<v14::ToEnvoyKvResponse> {
	Ok(v14::ToEnvoyKvResponse {
		request_id: x.request_id,
		data: convert_kv_response_data_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_get_pages_response_v15_to_v14(
	x: v15::ToEnvoySqliteGetPagesResponse,
) -> Result<v14::ToEnvoySqliteGetPagesResponse> {
	Ok(v14::ToEnvoySqliteGetPagesResponse {
		request_id: x.request_id,
		data: convert_sqlite_get_pages_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_response_v15_to_v14(
	x: v15::ToEnvoySqliteCommitResponse,
) -> Result<v14::ToEnvoySqliteCommitResponse> {
	Ok(v14::ToEnvoySqliteCommitResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_stage_begin_response_v15_to_v14(
	x: v15::ToEnvoySqliteCommitStageBeginResponse,
) -> Result<v14::ToEnvoySqliteCommitStageBeginResponse> {
	Ok(v14::ToEnvoySqliteCommitStageBeginResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_begin_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_stage_segment_response_v15_to_v14(
	x: v15::ToEnvoySqliteCommitStageSegmentResponse,
) -> Result<v14::ToEnvoySqliteCommitStageSegmentResponse> {
	Ok(v14::ToEnvoySqliteCommitStageSegmentResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_stage_segment_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_commit_finalize_response_v15_to_v14(
	x: v15::ToEnvoySqliteCommitFinalizeResponse,
) -> Result<v14::ToEnvoySqliteCommitFinalizeResponse> {
	Ok(v14::ToEnvoySqliteCommitFinalizeResponse {
		request_id: x.request_id,
		data: convert_sqlite_commit_finalize_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_exec_response_v15_to_v14(
	x: v15::ToEnvoySqliteExecResponse,
) -> Result<v14::ToEnvoySqliteExecResponse> {
	Ok(v14::ToEnvoySqliteExecResponse {
		request_id: x.request_id,
		data: convert_sqlite_exec_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_execute_response_v15_to_v14(
	x: v15::ToEnvoySqliteExecuteResponse,
) -> Result<v14::ToEnvoySqliteExecuteResponse> {
	Ok(v14::ToEnvoySqliteExecuteResponse {
		request_id: x.request_id,
		data: convert_sqlite_execute_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_execute_batch_response_v15_to_v14(
	x: v15::ToEnvoySqliteExecuteBatchResponse,
) -> Result<v14::ToEnvoySqliteExecuteBatchResponse> {
	Ok(v14::ToEnvoySqliteExecuteBatchResponse {
		request_id: x.request_id,
		data: convert_sqlite_execute_batch_response_v15_to_v14(x.data)?,
	})
}

pub fn convert_to_envoy_sqlite_prove_tail_v15_to_v14(
	x: v15::ToEnvoySqliteProveTail,
) -> Result<v14::ToEnvoySqliteProveTail> {
	Ok(v14::ToEnvoySqliteProveTail {
		actor_id: x.actor_id,
		generation: x.generation,
	})
}

pub fn convert_to_envoy_pre_connect_v15_to_v14(
	x: v15::ToEnvoyPreConnect,
) -> Result<v14::ToEnvoyPreConnect> {
	Ok(v14::ToEnvoyPreConnect {
		worker_id: x.worker_id,
		envoy_connections: x.envoy_connections,
	})
}

pub fn convert_to_envoy_route_bind_v15_to_v14(
	x: v15::ToEnvoyRouteBind,
) -> Result<v14::ToEnvoyRouteBind> {
	Ok(v14::ToEnvoyRouteBind {
		actor_id: x.actor_id,
		generation: x.generation,
		group: x.group,
	})
}

pub fn convert_to_envoy_v15_to_v14(x: v15::ToEnvoy) -> Result<v14::ToEnvoy> {
	Ok(match x {
		v15::ToEnvoy::ToEnvoyInit(v) => {
			v14::ToEnvoy::ToEnvoyInit(convert_to_envoy_init_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyCommands(v) => {
			v14::ToEnvoy::ToEnvoyCommands(convert_to_envoy_commands_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyAckEvents(v) => {
			v14::ToEnvoy::ToEnvoyAckEvents(convert_to_envoy_ack_events_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyKvResponse(v) => {
			v14::ToEnvoy::ToEnvoyKvResponse(convert_to_envoy_kv_response_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyTunnelMessage(v) => {
			v14::ToEnvoy::ToEnvoyTunnelMessage(convert_to_envoy_tunnel_message_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyPing(v) => {
			v14::ToEnvoy::ToEnvoyPing(convert_to_envoy_ping_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoySqliteGetPagesResponse(v) => {
			v14::ToEnvoy::ToEnvoySqliteGetPagesResponse(
				convert_to_envoy_sqlite_get_pages_response_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoy::ToEnvoySqliteCommitResponse(v) => v14::ToEnvoy::ToEnvoySqliteCommitResponse(
			convert_to_envoy_sqlite_commit_response_v15_to_v14(v)?,
		),
		v15::ToEnvoy::ToEnvoySqliteCommitStageBeginResponse(v) => {
			v14::ToEnvoy::ToEnvoySqliteCommitStageBeginResponse(
				convert_to_envoy_sqlite_commit_stage_begin_response_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoy::ToEnvoySqliteCommitStageSegmentResponse(v) => {
			v14::ToEnvoy::ToEnvoySqliteCommitStageSegmentResponse(
				convert_to_envoy_sqlite_commit_stage_segment_response_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoy::ToEnvoySqliteCommitFinalizeResponse(v) => {
			v14::ToEnvoy::ToEnvoySqliteCommitFinalizeResponse(
				convert_to_envoy_sqlite_commit_finalize_response_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoy::ToEnvoySqliteExecResponse(v) => v14::ToEnvoy::ToEnvoySqliteExecResponse(
			convert_to_envoy_sqlite_exec_response_v15_to_v14(v)?,
		),
		v15::ToEnvoy::ToEnvoySqliteExecuteResponse(v) => {
			v14::ToEnvoy::ToEnvoySqliteExecuteResponse(
				convert_to_envoy_sqlite_execute_response_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoy::ToEnvoySqliteExecuteBatchResponse(v) => {
			v14::ToEnvoy::ToEnvoySqliteExecuteBatchResponse(
				convert_to_envoy_sqlite_execute_batch_response_v15_to_v14(v)?,
			)
		}
		v15::ToEnvoy::ToEnvoySqliteProveTail(v) => {
			v14::ToEnvoy::ToEnvoySqliteProveTail(convert_to_envoy_sqlite_prove_tail_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyPreConnect(v) => {
			v14::ToEnvoy::ToEnvoyPreConnect(convert_to_envoy_pre_connect_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyRouteBind(v) => {
			v14::ToEnvoy::ToEnvoyRouteBind(convert_to_envoy_route_bind_v15_to_v14(v)?)
		}
		v15::ToEnvoy::ToEnvoyCypherQueryResponse(_) => anyhow::bail!("ToEnvoyCypherQueryResponse requires envoy protocol v15"),
		v15::ToEnvoy::ToEnvoyCypherSyncResponse(_) => anyhow::bail!("ToEnvoyCypherSyncResponse requires envoy protocol v15"),
	})
}

pub fn convert_to_pegboard_v14_to_v15(x: v14::ToPegboard) -> Result<v15::ToPegboard> {
	Ok(match x {
		v14::ToPegboard::ToPegboardCommandsReply(r) => {
			v15::ToPegboard::ToPegboardCommandsReply(v15::ToPegboardCommandsReply {
				outcome: match r.outcome {
					v14::ToPegboardCommandsOutcome::Delivered => v15::ToPegboardCommandsOutcome::Delivered,
					v14::ToPegboardCommandsOutcome::RefusedForeignGroup => v15::ToPegboardCommandsOutcome::RefusedForeignGroup,
					v14::ToPegboardCommandsOutcome::RefusedStopping => v15::ToPegboardCommandsOutcome::RefusedStopping,
				},
			})
		}
		v14::ToPegboard::ToPegboardTailProven => v15::ToPegboard::ToPegboardTailProven,
	})
}

pub fn convert_to_pegboard_v15_to_v14(x: v15::ToPegboard) -> Result<v14::ToPegboard> {
	Ok(match x {
		v15::ToPegboard::ToPegboardCommandsReply(r) => {
			v14::ToPegboard::ToPegboardCommandsReply(v14::ToPegboardCommandsReply {
				outcome: match r.outcome {
					v15::ToPegboardCommandsOutcome::Delivered => v14::ToPegboardCommandsOutcome::Delivered,
					v15::ToPegboardCommandsOutcome::RefusedForeignGroup => v14::ToPegboardCommandsOutcome::RefusedForeignGroup,
					v15::ToPegboardCommandsOutcome::RefusedStopping => v14::ToPegboardCommandsOutcome::RefusedStopping,
				},
			})
		}
		v15::ToPegboard::ToPegboardTailProven => v14::ToPegboard::ToPegboardTailProven,
	})
}
