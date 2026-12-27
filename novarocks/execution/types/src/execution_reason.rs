// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The Execution namespace's stable reason allocation. Rust rejects duplicate
//! discriminants. Producers retain classification and optional fact ownership;
//! this vocabulary contains no cross-domain classifier or diagnostic parsing.

use novarocks_failure_types::{FailureReason, domain};
use std::num::NonZeroU16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum ExecutionReason {
    // 1 and 2 were the retired scalar and preparation missing-memory reasons.
    PreparationStopped = 3,
    WriterMissingOutcome = 10,
    WriterPanicked = 11,
    WriterAbortTimeout = 12,
    WriterAcceptedRowsOverflow = 13,
    // 14 was WriterCommitFragmentLimit.
    WriterInterrupted = 15,
    SourceInputEdge = 16,
    SourceInputEos = 17,
    SourceRequestedInput = 18,
    // 19 retired with SourceMissingRuntimeBinding. Do not reuse.
    // 20 retired with SourceColumnCount. Do not reuse.
    // 21 retired with the Root input grant and must not be reused.
    // 24 was the Arrow record-batch filter failure.
    // 25 retired with SetInvalidStage. Do not reuse.
    // 26 retired with SetDuplicateCompletion. Do not reuse.
    ReceiverInputAfterFinish = 27,
    // 28 retired with JoinGroupUnavailable. Do not reuse.
    // 29 retired with JoinBuildRowUnavailable. Do not reuse.
    // 30 retired with JoinPresenceOnly. Do not reuse.
    // 31 retired with JoinRowIdExtent. Do not reuse.
    // 40-47 retired with the async sink operator and must not be reused.
    // 50 and 51 retired with the Root input grant and must not be reused.
    RootInvalidDop = 52,
    // 53 and 55 retired with the Root encoder pool and must not be reused.
    FragmentIoUnavailable = 70,
    FragmentIoTimeout = 71,
    FragmentIoRemoteRejected = 72,
    FragmentIoInvalidResponse = 73,
    FragmentIoCancelled = 74,
    FragmentIoInternal = 75,
    FanoutNotPrepared = 91,
    FanoutInputClosed = 92,
    FanoutBranchOutput = 93,
    FanoutInvalidRoute = 94,
    // 95 retired with the old operator exit and must not be reused.
    FanoutEmptyBranches = 96,
    ChildInputSlotOccupied = 121,
    ChildUnexpectedInputRequest = 122,
    // 123-124 retired with the old operator exit and must not be reused.
    WriterPartialDemandClosed = 125,
    TableFinishFinalInputClosed = 126,
    TableFinishEarlyFinalOutput = 127,
    DriverPanicked = 128,
    DriverExitHookPanicked = 129,
    // 130 retired with the old operator exit and must not be reused.
    DriverMissingOperator = 131,
    DriverTerminalOutput = 132,
    SourcePageChannels = 133,
    SourcePagePositions = 134,
    SourcePageBinding = 135,
    ExecutionRuntimeMissing = 136,
    DriverExecutorShutdown = 137,
    // 138 retired with the old operator exit and must not be reused.
    DriverDeadlineExceeded = 139,
    DriverMissingObservable = 140,
    DriverDependencyScheduleRefused = 141,
    WriterAlreadyBound = 142,
    PipelineMultipleEndpoint = 143,
    PipelineMissingEndpoint = 144,
    PipelineEndpointPosition = 145,
    // 146 and 147 retired with the Root sink layout estimate.
    BindingMissingAssignment = 152,
    BindingExtraAssignment = 153,
    BindingWrongAssignmentKind = 154,
    BindingInvalidAssignment = 155,
    BindingSchemaMismatch = 156,
    BindingLayoutMismatch = 157,
    BindingExpressionMismatch = 158,
    BindingRuntimeFilterMismatch = 159,
    BindingContractVersionMismatch = 160,
    PlanNodeInvariant = 161,
    PlanExpressionInvariant = 162,
    PlanLayoutInvariant = 163,
    PlanSchemaInvariant = 164,
    PlanSinkInvariant = 165,
    PlanInternalInvariant = 166,
    CacheEvictionProbability = 167,
    CachePriority = 168,
    CacheTtl = 169,
    QueryMemoryOwnerAttempt = 170,
    QueryMemoryTaskAttempt = 171,
    QueryMemoryMissingTask = 172,
    QueryMemoryQueryIdentity = 173,
    QueryMemoryMissingRuntime = 174,
    ValuesEmptyPort = 175,
    ValuesColumnAssembly = 176,
    // 177 retired with NestedLoopBuildNotReady. Do not reuse.
    // 178 retired with NestedLoopBuildNotLoaded. Do not reuse.
    // 179 retired with NestedLoopMissingProbe. Do not reuse.
    // 180 retired with NestedLoopMissingPredicate. Do not reuse.
    // 181 retired with NestedLoopUnsupportedJoin. Do not reuse.
    // 182 retired with NestedLoopRowIdExtent. Do not reuse.
    ChunkMissingSlot = 183,
    ChunkInvalidColumnIndex = 184,
    SeriesDuplicateBounds = 193,
    // 194 and 195 retired with runtime-configured series batch sizing.
    SeriesInputPort = 196,
    SeriesArrow = 197,
    SeriesAlreadyFailed = 198,
    // 199-203 and 205 retired with paged table cursor negotiation.
    TableArrow = 204,
    TableInputPort = 206,
    TableAlreadyFailed = 207,
    // 208 and 209 retired with runtime-configured table function batch sizing.
    ChunkSplitExceedsReservation = 211,
    // 212 retired with WriterInputBatchRows. Do not reuse.
    // 213 retired with WriterInputBatchBytes. Do not reuse.
    WriterQueueCapacity = 214,
    WriterAdditionalBytes = 215,
    WriterAfterTerminal = 216,
    WriterMailboxFull = 217,
    WriterMailboxClosed = 218,
    WindowNegativeOffset = 219,
    WindowRangeOffset = 220,
    WindowArrow = 221,
    ChangeEventPredicateType = 222,
    ChangeEventAssignmentType = 223,
    ChangeEventAlreadyFailed = 224,
    FilterMissingSession = 225,
    FilterUnauthorizedBinding = 226,
    FilterContractMismatch = 227,
    FilterRoleMismatch = 228,
    FilterInvalidPartitionCount = 229,
    FilterResourceLimit = 230,
    FilterSessionClosed = 231,
    FilterArrowApplication = 232,
    SchemaFieldBinding = 233,
    SchemaSlotRename = 234,
    SchemaLegacySlot = 235,
    SchemaDuplicateSlot = 236,
    SchemaCanonicalLayout = 237,
    SchemaIncompleteOccurrence = 238,
    SchemaMissingDerivedBinding = 239,
    SchemaDictionaryEncoding = 240,
    SchemaRunEndUnsupported = 241,
    SchemaViewUnsupported = 242,
    SchemaArrayRequest = 243,
    SchemaMetadataContract = 244,
    SchemaMutationContract = 245,
    SchemaLayoutContract = 246,
    SchemaProjectionContract = 247,
    SchemaReconciliationContract = 248,
    SchemaAssemblyContract = 249,
    SchemaTypeMismatch = 250,
    ChunkTypedChannels = 251,
    ChunkColumnRows = 252,
    ChunkColumnLayout = 253,
    ChunkColumnBinding = 254,
    // 255 retired: required values are authored by the shared value domain.
    ChunkBatchOccurrence = 256,
    ChunkSlice = 257,
    ChunkBatchLabels = 258,
    ChunkAccountingOwner = 259,
    ChunkOutputMetadata = 260,
    ChunkRecordBatch = 261,
    ChunkRecordBatchMemory = 262,
    ChunkHydrationBinding = 263,
    ChunkHydrationMapEntries = 264,
    ChunkHydrationMapArity = 265,
    // 266..=267 retired with the legacy hydration helpers.
    #[cfg(any(test, feature = "test-support"))]
    RepeatSchemaChannels = 268,
    #[cfg(any(test, feature = "test-support"))]
    RepeatSchemaMissingBinding = 269,
    #[cfg(any(test, feature = "test-support"))]
    RepeatSchemaNullDeclaration = 270,
    // 271..=279 retired with per-sort key encoding.
    FinishRelation = 280,
    FinishCoverage = 281,
    FinishFinalGroups = 282,
    FinishBinding = 284,
    FinishArrow = 285,
    FinishArrowMemory = 286,
    FinishArrowOffset = 287,
    FinishArrowUnexpected = 288,
    // 289 is reserved for the retired TableFinish output bound.
    WriteRelationLayout = 290,
    WriteRelationBinding = 291,
    WriteRelationNotPrepared = 292,
    WriteRelationColumn = 293,
    WriterFrozenContract = 294,
    WriterRowCountDrift = 295,
    // 296 is reserved for the retired writer row bound.
    WriterArrow = 297,
    WriterArrowMemory = 298,
    WriterArrowOffset = 299,
    WriterArrowUnexpected = 300,

    #[cfg(any(test, feature = "test-support"))]
    RepeatConfiguration = 310,
    #[cfg(any(test, feature = "test-support"))]
    RepeatMissingSlot = 311,
    #[cfg(any(test, feature = "test-support"))]
    RepeatMissingGrouping = 312,
    #[cfg(any(test, feature = "test-support"))]
    RepeatOutputNotPrepared = 313,
    AggregateGroupContract = 314,
    AssertRowsContract = 315,
    AssertRowsMismatch = 316,
    // Reason 317 is shared in failure-contract::execution_reason.
    AssertRowsCounter = 318,
    // Retired production formatting paths; keep their IDs in independent
    // diagnostic regression fixtures without reassigning either number.
    #[cfg(any(test, feature = "test-support"))]
    AssertRowsDisplayMemory = 319,
    #[cfg(any(test, feature = "test-support"))]
    AssertRowsDisplay = 320,
    FinalIdentityInput = 321,
    // 322 retired with HashJoinExecutionContract. Do not reuse.
    // 323 retired with JoinBuildCountExtent. Do not reuse.
    // 324 retired with JoinBuildKeyRows. Do not reuse.
    FilterContributionLength = 325,
    FilterContributionResource = 326,
    FilterContributionCodec = 327,
    FilterMembershipType = 328,
    FilterMembershipUnsupported = 329,
    FilterMembershipArray = 330,
    FilterProducerSequence = 331,
    TopNKeyArity = 332,
    TopNNonOrdered = 333,
    TopNKeyType = 334,
    TopNGroupSequence = 335,
    TopNCandidateContract = 336,
    TopNMissingKey = 337,
    TopNRowBounds = 338,
    TopNArrayType = 339,
    TopNCandidateValue = 340,
    TopNBoundLoosened = 341,
    TopNAfterFinish = 342,
    // 345 retired with AggregateViewWrapper. Do not reuse.
    // 346 retired with AggregateViewType. Do not reuse.
    RootStorageCarrier = 351,
    RootStorageOwner = 352,
    // 353 retired with the root storage quote.
    RootStorageWorkBound = 354,
    // 355..=357 retired with the old Exchange send queue; never reuse.
    ExchangeStreamContract = 358,
    ExchangePartitionAllocation = 359,
    ExchangePartitionOffset = 360,
    ExchangePartitionUnexpected = 361,
    ExchangePartitionArrow = 362,
    ExchangeDictionaryKey = 363,
    ExchangePartitionRowExtent = 364,
    GroupKeyEncodingContract = 365,
    GroupKeyComponentExtent = 366,
    // 367 retired with GroupKeyDictionaryAddress. Do not reuse.
    AggregateRequestExtent = 368,
    GroupKeyDecodeContract = 369,
    GroupKeyDecodeAllocation = 370,
    GroupKeyDecodeOffset = 371,
    GroupKeyDecodeUnexpected = 372,
    GroupKeyDecodeArrow = 373,
    GroupKeyDecodeUtf8 = 374,
    GroupKeyOutputExtent = 375,
    // 376 retired with CompressedKeyContract. Do not reuse.
    // 377 retired with AggregateBlockLayout. Do not reuse.
    // 378 retired with AggregateBlockAlignment. Do not reuse.
    // 380 retired with KeyColumnContract. Do not reuse.
    // 381 retired with KeyColumnNarrowing. Do not reuse.
    // 382 retired with KeyTableContract. Do not reuse.
    FilterOrderedTupleArity = 394,
    FilterOrderedTupleType = 395,
    RootStorageSchemaType = 396,
    RootStorageDowncast = 397,
    RootStorageOuterOwner = 398,
    OrderedFilterAllocation = 399,
    OrderedFilterOffset = 400,
    OrderedFilterUnexpected = 401,
    OrderedFilterArrow = 402,
    // 411 retired with JoinHashTableContract. Do not reuse.
    // 412 retired with JoinRowIndexCapacity. Do not reuse.
    // 413 retired with JoinMapContract. Do not reuse.
    // 414 retired with JoinMapExtent. Do not reuse.
    // 415 retired with JoinSelectionContract. Do not reuse.
    JoinGatherContract = 416,
    JoinGatherAllocation = 417,
    JoinGatherOffset = 418,
    JoinGatherUnexpected = 419,
    JoinGatherArrow = 420,
    // 422 retired with JoinArtifactContract. Do not reuse.
    #[cfg(any(test, feature = "test-support"))]
    JoinMatchContract = 423,
    #[cfg(any(test, feature = "test-support"))]
    JoinFinalizeContract = 424,
    // 425 retired with JoinStoreContract. Do not reuse.
    // 426 retired with JoinStoreRows. Do not reuse.
    JoinBuildStateContract = 428,
    MissingCompiledSchemaSite = 459,
    // 460 retired with NlJoinContract. Do not reuse.
    // 465 retired with DistinctSetZeroColumns. Do not reuse.
    // 466 retired with DistinctSetMissingRow. Do not reuse.
    // 467 retired with DistinctSetGroupSequence. Do not reuse.
    // 468 retired with DistinctSetGroupBounds. Do not reuse.
    // 469 retired with DistinctSetGatherAllocation. Do not reuse.
    // 470 retired with DistinctSetGatherOffsets. Do not reuse.
    // 471 retired with DistinctSetGatherIo. Do not reuse.
    // 472 retired with DistinctSetGatherContract. Do not reuse.
    SinkMaterializationContract = 490,
    SinkRootIdentityExtent = 491,
    // 492 is reserved: partition roots carry their checked ordinal directly.
    SortOperationArrow = 493,
    SortOperationAllocation = 494,
    #[cfg(any(test, feature = "test-support"))]
    SortRowIndexExtent = 496,
    CompiledWriterIndexExtent = 497,
    WriterRequiredValue = 498,
    WindowKernelOutputContract = 499,
    WindowArrowAllocation = 500,
    // 502-504 are reserved for the retired Variant getter kernel.
    #[cfg(any(test, feature = "test-support"))]
    AnalyticContract = 505,
    #[cfg(any(test, feature = "test-support"))]
    AnalyticKeyExtent = 507,
    AnalyticArrowContract = 508,
    AnalyticArrowAllocation = 509,
    #[cfg(any(test, feature = "test-support"))]
    AnalyticRowIndexExtent = 511,
    ExecutorDrainDeadline = 513,
    // 537 retired with the statistics result credit.
    // 544 is reserved for the retired derived Variant Scan output.
    FilterOperationContract = 546,
    FilterArrowContract = 547,
    FilterArrowAllocation = 548,
    FilterWireUtf8 = 549,
    FilterDeclaredWidth = 550,
    ScanOutputContract = 551,
    LocalPartitionContract = 554,
    FragmentStopRequested = 555,
    ValuesArrayBacking = 556,
    ValuesArrowAllocation = 557,
    InjectedCleanupFailure = 559,
    // 560-565 retired with the bounded observable and must not be reused.
    TaskControlObservedStop = 566,
    TaskControlIdentityMismatch = 567,
    SplitPlanNodeMismatch = 568,
    SplitSequenceConflict = 569,
    SplitAfterNoMore = 570,
    SplitQueueClosed = 571,
    SplitQueueBytes = 572,
    ExchangeDuplicateFrozenEdge = 573,
    ExchangeEdgeWithoutDestinations = 574,
    ExchangeDestinationClaimedTwice = 575,
    MissingTaskExecutionControl = 576,
    SplitConsumptionGateAlreadyHeld = 578,
    RootInputChunkDropPanicked = 587,
    // 588 and 589 retired with the Root input grant and must not be reused.
    ChildMissingFailurePort = 590,
    ChildFailurePortChanged = 591,
    FanoutMissingFailurePort = 592,
    FanoutFailurePortChanged = 593,
    // 594-595 retired with the old operator exit, 596 and 597 with the Root
    // input grant. They must not be reused.
    PipelineFinisherCallPanicked = 598,
    PipelineFinisherCaptureDropPanicked = 599,
    WallTimeCallPanicked = 600,
    WallTimeCaptureDropPanicked = 601,
    // 602-605 are retired.
    ProgressCallPanicked = 606,
    ProgressCaptureDropPanicked = 607,
    CompletionRoleBindingConflict = 608,
    // 609-612 are retired.
    SummaryCount = 613,
    SummaryContract = 614,
    FanoutRequiredBranchWithdrawn = 615,
    // 639 and 640 are retired.
    TaskExecutionOwnerRetired = 641,
    ReceiverConstructionClosed = 642,
    // 646-670 retired with the old operator exit and must not be reused.
    SetOperationStageContract = 671,
    #[cfg(any(test, feature = "test-support"))]
    MvAggregateStateInconsistent = 672,
    // 673 retired with per-sort key encoding.
    DriverNoProgressObligation = 674,
    DriverControlPageWithoutProgress = 675,
}
impl ExecutionReason {
    pub const fn code(self) -> NonZeroU16 {
        NonZeroU16::new(self as u16).unwrap()
    }
    pub const fn reason(self) -> FailureReason {
        FailureReason::new(domain::EXECUTION, self.code())
    }
}
