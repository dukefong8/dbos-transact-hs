{-# LANGUAGE DataKinds           #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings   #-}
{-# LANGUAGE QuasiQuotes         #-}
{-# LANGUAGE TypeFamilies        #-}
{-# OPTIONS_GHC -Wno-orphans #-}

-- | Statements for the Postgres backend: one statement per query the
-- @SystemDB@ instance runs, with explicit column lists. The port's own seam,
-- not a Rust module counterpart: Rust builds these queries with @format!@
-- over quoted identifiers, which Haskell spells as static SQL over the fixed
-- @dbos@ schema (ADR-0010).
--
-- Preference order for the SQL, per the port's rule: @[typedSql| ... |]@
-- wherever the shape allows it (ADR-0007 discipline, compile-time checking),
-- then plain hasql statements with the same explicit column lists — which is
-- what typedSql itself compiles to — for what typedSql cannot express: wide
-- rows (@workflow_status@ selects 38 columns and @SqlRow@ caps at 16) and
-- filters whose guards are @CASE@-and-null expressions rather than dynamic
-- SQL. @hasql-dynamic-statements@ is not used here at all.
--
-- Sessions decode rows into total raw shapes; fallible mapping
-- (@workflow_from_row@ and friends) lives in @DBOS.SystemDB.Postgres@.
-- Parameters are plain 'Text', as Rust's @&str@.
module DBOS.Internal.SystemDB.Postgres.Statements
  ( WorkflowRowRaw (..),
    WorkflowListParams (..),
    WorkflowStatusRaw,
    WorkflowInitRaw,
    getWorkflowSession,
    listWorkflowsSession,
    workflowStatusSession,
    firstSettledSession,
    settledIdsSession,
    recordWorkflowOutcomeStatement,
    recordWorkflowOutputStatement,
    StepCheckRaw (..),
    checkStepSession,
    checkStepStatement,
    checkStepAtOrAfterStatement,
    RecordStepParams (..),
    recordStepSession,
    recordStepStatement,
    VersionRowRaw (..),
    versionHolderSession,
    versionClaimSession,
    versionInsertSession,
    versionHolderStatement,
    versionClaimStatement,
    versionInsertStatement,
    listApplicationVersionsSession,
    latestApplicationVersionSession,
    promoteVersionTimestampStatement,
    directForksSession,
    directForksTxStatement,
    renameRowsStatement,
    renameBatchBoundStatement,
    renameBatchRangeStatement,
    StepRowRaw (..),
    listStepsSession,
    listStepsSql,
    ForkParams (..),
    forkTx,
    forkPointsStatement,
    transitionDelayedSession,
    cancelBatchSession,
    cancelBatchStatement,
    directChildrenStatement,
    workflowParentStatement,
    cancelIfTimedOutStatement,
    cancelTimedOutWorkflowsSession,
    deadLetterWorkflowsSession,
    existingWorkflowsSession,
    resumeWorkflowsSession,
    existingWorkflowsStatement,
    resumeWorkflowsStatement,
    deleteWorkflowsSession,
    deleteWorkflowsStatement,
    RecvTxResult (..),
    EncodedValueRaw (..),
    RecvParams (..),
    recvProbeSession,
    recvTx,
    recvStepRecord,
    SendMessagesParams (..),
    SendStep (..),
    sendMessagesTx,
    RewindParams (..),
    rewindTx,
    CallerStep (..),
    checkCallerStep,
    checkOwnerTx,
    checkOwnerClockTx,
    SetEventParams (..),
    setEventTx,
    EventValueRaw (..),
    eventValueSession,
    GetEventRecordParams (..),
    getEventRecordTx,
    claimExecutorSession,
    claimExecutorStatement,
    claimExecutorTx,
    setWorkflowDelaySession,
    callerOwnerSession,
    clearQueueAssignmentSession,
    updateWorkflowAttributesSession,
    mergeWorkflowAttributesSession,
    reenqueueForRecoverySession,
    InitWorkflowParams (..),
    initWorkflowInputStatement,
    initWorkflowStatement,
    descendantsSession,
    QueueRowRaw (..),
    queueByNameStatement,
    queueByNameForUpdateStatement,
    queueListStatement,
    queueOwnerStatement,
    queueInsertOnlyStatement,
    queueSelectForUpdateStatement,
    queueUpdateReturningStatement,
    QueueUpdateParams (..),
    queueUpdateStatement,
    dequeueRateLimitCountStatement,
    dequeuePartitionRateLimitCountStatement,
    dequeueConcurrencyCountStatement,
    dequeuePartitionConcurrencyCountStatement,
    showIdleTimeoutStatement,
    tryAdvisoryLockStatement,
    tryClaimLockStatement,
    latestVersionNamedStatement,
    latestVersionUnnamedStatement,
    latestVersionNameTx,
    dequeueCandidatesNowaitStatement,
    dequeueCandidatesSkipLockedStatement,
    dequeueClaimStatement,
    partitionSweepPartitionsStatement,
    partitionSweepRandomPartitionsStatement,
    partitionSweepHeadsStatement,
    partitionSweepHeldStatement,
    partitionSweepLockStatement,
    partitionSweepFlipStatement,
    DebounceBounceParams (..),
    debounceBounceStatement,
    debounceInputStatement,
    DebounceHolderRaw (..),
    debounceHolderStatement,
    NotificationRecordRaw (..),
    allNotificationsStatement,
    EventRecordRaw (..),
    allEventsStatement,
    StreamEntryRaw (..),
    StreamPageRaw (..),
    streamWriteStatement,
    streamPageStatement,
    allStreamEntriesStatement,
    RecordChildWorkflowParams (..),
    recordChildWorkflowStatement,
    rewoundChildStatement,
    QueueInsertParams (..),
    queueInsertStatement,
    queueDeleteStatement,
    queuePartitionsStatement,
    deduplicationHolderStatement,
    ScheduleRowRaw (..),
    scheduleOwnerStatement,
    ScheduleInsertParams (..),
    scheduleInsertStatement,
    scheduleUpsertStatement,
    scheduleByNameStatement,
    ScheduleListParams (..),
    scheduleListStatement,
    scheduleExistsStatement,
    ScheduleUpdateParams (..),
    scheduleUpdateStatement,
    setScheduleStatusStatement,
    updateScheduleLastFiredAtStatement,
    deleteScheduleStatement,
  )
where

import Data.Aeson (eitherDecodeStrict, encode)
import Data.ByteString.Lazy qualified as LBS
import Data.Int (Int32, Int64)
import Data.Set qualified as Set
import Data.Text qualified as Text
import Data.Text.Encoding (decodeUtf8)
import DBOS.Internal.Prelude
import DBOS.Internal.SystemDB.Error (Error (..), decodePortableError, encodePortableError, shouldRecord)
import DBOS.Internal.SystemDB.Types (OnExistingQueue (..), RenameFrom (..), StepCaller (..), WorkflowId (..), WorkflowOwner (..), WorkflowStatus (Cancelled), getEventStepName, isActiveStatus, parseWorkflowStatus, portableJsonSerialization, recvStepName, rewindStepName, setEventStepName, streamClosedSentinel, workflowStatusText)
import Hasql.Decoders qualified as Decoders
import Hasql.Encoders qualified as Encoders
import Hasql.Session qualified as Session
import Hasql.Statement qualified as Statement
import Hasql.Transaction qualified as Tx
import IHP.TypedSql.Hasql (sqlExecTypedSession, sqlExecTypedStatement, sqlQueryTypedSession, sqlQueryTypedStatement, typedSql)
import IHP.TypedSql.Id (Id' (..), PrimaryKey)
import IHP.TypedSql.RowType (SqlRow)

-- | Primary keys are plain text ids in the DBOS system schema, as everywhere
-- else in this port.
type instance PrimaryKey "workflow_status" = Text

type instance PrimaryKey "operation_outputs" = Int

type instance PrimaryKey "notifications" = Text

-- | A @workflow_status@ row as decoded: everything total, with nullability
-- following what Rust reads (@Option@ columns stay 'Maybe', directly-read
-- columns do not). Fallible conversions (status spelling, roles JSON,
-- timeout duration) are left to the mapping in @DBOS.SystemDB.Postgres@.
data WorkflowRowRaw = WorkflowRowRaw
  { workflow_uuid              :: Text,
    status                     :: Text,
    name                       :: Maybe Text,
    class_name                 :: Maybe Text,
    config_name                :: Maybe Text,
    serialization              :: Maybe Text,
    executor_id                :: Maybe Text,
    application_version        :: Maybe Text,
    recovery_attempts          :: Maybe Int64,
    queue_name                 :: Maybe Text,
    created_at                 :: Int64,
    updated_at                 :: Int64,
    started_at_epoch_ms        :: Maybe Int64,
    completed_at               :: Maybe Int64,
    forked_from                :: Maybe Text,
    parent_workflow_id         :: Maybe Text,
    was_forked_from            :: Maybe Bool,
    owner_xid                  :: Maybe Text,
    creator_xid                :: Maybe Text,
    application_id             :: Maybe Text,
    authenticated_user         :: Maybe Text,
    authenticated_roles        :: Maybe Text,
    assumed_role               :: Maybe Text,
    request                    :: Maybe Text,
    deduplication_id           :: Maybe Text,
    priority                   :: Maybe Int32,
    queue_partition_key        :: Maybe Text,
    rate_limited               :: Maybe Bool,
    schedule_name              :: Maybe Text,
    workflow_timeout_ms        :: Maybe Int64,
    workflow_deadline_epoch_ms :: Maybe Int64,
    delay_until_epoch_ms       :: Maybe Int64,
    debounce_deadline_epoch_ms :: Maybe Int64,
    is_debounced               :: Maybe Bool,
    application_name           :: Maybe Text,
    attributes                 :: Maybe Text,
    inputs                     :: Maybe Text,
    output                     :: Maybe Text,
    error                      :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Reads one workflow with its payloads, or nothing if there is no such
-- id. Mirrors @get_workflow@: @WORKFLOW_COLUMNS@ plus all three payload
-- columns, each read from its payload table first and the legacy
-- @workflow_status@ column second, as every SDK does.
getWorkflowSession :: Text -> Session.Session (Maybe WorkflowRowRaw)
getWorkflowSession workflowId =
  Session.statement workflowId (Statement.preparable sql encoder decoder)
  where
    sql =
      "select " <> workflowColumns <> ", "
        <> payloadColumn "workflow_input" "inputs"
        <> ", "
        <> payloadColumn "workflow_output" "output"
        <> ", "
        <> payloadColumn "workflow_output" "error"
        <> " \
      \from dbos.workflow_status where workflow_uuid = $1"
    encoder = Encoders.param (Encoders.nonNullable Encoders.text)
    decoder = Decoders.rowMaybe workflowRowDecoder

-- | One payload column as the payload table's value falling back to the
-- legacy @workflow_status@ column, for a query whose @FROM@ is
-- @workflow_status@ unaliased. A correlated subquery on the primary key
-- rather than a join, so @workflow_status@ stays the only table in scope
-- and no other column needs qualifying. Mirrors the oracle's
-- @payload_column@.
payloadColumn :: Text -> Text -> Text
payloadColumn table name =
  "coalesce((select p."
    <> name
    <> " from dbos."
    <> table
    <> " p where p.workflow_uuid = dbos.workflow_status.workflow_uuid), "
    <> name
    <> ") as "
    <> name

-- | @WORKFLOW_COLUMNS@: every column @workflow_from_row@ reads, in order.
-- Shared by every workflow read so the lists cannot drift.
workflowColumns :: Text
workflowColumns =
  "workflow_uuid, status, name, class_name, config_name, \
  \serialization, executor_id, application_version, recovery_attempts, \
  \queue_name, created_at, updated_at, started_at_epoch_ms, completed_at, \
  \forked_from, parent_workflow_id, was_forked_from, owner_xid, creator_xid, \
  \application_id, authenticated_user, authenticated_roles, assumed_role, \
  \request, deduplication_id, priority, queue_partition_key, rate_limited, \
  \schedule_name, workflow_timeout_ms, workflow_deadline_epoch_ms, \
  \delay_until_epoch_ms, debounce_deadline_epoch_ms, is_debounced, \
  \application_name, attributes::text as attributes"

-- | The shared @workflow_status@ row decoder: @WORKFLOW_COLUMNS@ plus
-- payloads, in the order every workflow read selects them.
workflowRowDecoder :: Decoders.Row WorkflowRowRaw
workflowRowDecoder =
  WorkflowRowRaw
    <$> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.varchar)
    <*> Decoders.column (Decoders.nullable Decoders.varchar)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.int8)
    <*> Decoders.column (Decoders.nonNullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.bool)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.int4)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.bool)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.bool)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)

-- | Where a listing's narrowing has been resolved to what the SQL binds:
-- empty lists mean "this filter is absent" (@cardinality(...) = 0@), and the
-- application scoping is pre-decided because it depends on both the filter
-- and the handle. Mirrors the parameters @list_workflows@ builds in Rust.
data WorkflowListParams = WorkflowListParams
  { listLoadInput           :: Bool,
    listLoadOutput          :: Bool,
    listWorkflowIds         :: [Text],
    listWorkflowIdPrefixes  :: [Text],
    listNamedAppScope       :: Maybe [Text],
    listUnsetApplication    :: Maybe Text,
    listNames               :: [Text],
    listClassNames          :: [Text],
    listConfigNames         :: [Text],
    listStatuses            :: [Text],
    listApplicationVersions :: [Text],
    listExecutorIds         :: [Text],
    listAuthenticatedUsers  :: [Text],
    listQueueNames          :: [Text],
    listScheduleNames       :: [Text],
    listDeduplicationIds    :: [Text],
    listParentWorkflowIds   :: [Text],
    listForkedFrom          :: [Text],
    listQueuesOnly          :: Bool,
    listIsFork              :: Maybe Bool,
    listHasParent           :: Maybe Bool,
    listWasForkedFrom       :: Maybe Bool,
    listIsDebounced         :: Maybe Bool,
    listCreatedAfter        :: Maybe Int64,
    listCreatedBefore       :: Maybe Int64,
    listCompletedAfter      :: Maybe Int64,
    listCompletedBefore     :: Maybe Int64,
    listStartedAfter        :: Maybe Int64,
    listStartedBefore       :: Maybe Int64,
    listAttributes          :: Maybe Text,
    listSortDesc            :: Bool,
    listLimit               :: Maybe Int64,
    listOffset              :: Maybe Int64
  }
  deriving stock (Eq, Show)

-- | Lists workflows: every filter is an ANDed guard, so the SQL is one
-- static statement whatever the filter says. Mirrors @list_workflows@
-- (Rust builds the same guards dynamically; the CASE-and-null-guard form
-- keeps typedSql's static-SQL discipline, see ADR-0010):
--
-- * @cardinality($n) = 0@ for an absent list, @= any($n)@ otherwise — one
--   placeholder per list, whatever its length.
-- * @$n is null or ...@ for absent scalars, including @LIMIT@\/@OFFSET@,
--   where Postgres treats @NULL@ as \"all\" and \"none\".
-- * @case when $n then column end@ declines payloads as typed NULLs.
-- * @created_at@ alone orders the rows, as every implementation does.
listWorkflowsSession :: WorkflowListParams -> Session.Session [WorkflowRowRaw]
listWorkflowsSession params =
  Session.statement params (Statement.preparable (listWorkflowsSql params.listSortDesc) listWorkflowsEncoder listWorkflowsDecoder)

-- | The ordering is chosen as one of two plain @ORDER BY@ variants, not a
-- @CASE@ over the direction: a CASE defeats the @created_at@ index and the
-- @LIMIT@ cannot be served from it. The sort flag therefore travels in the
-- statement, not as a bind parameter.
listWorkflowsSql :: Bool -> Text
listWorkflowsSql descending =
  "select "
    <> workflowColumns
    <> ", \
       \case when $1 then coalesce((select p.inputs from dbos.workflow_input p where p.workflow_uuid = dbos.workflow_status.workflow_uuid), inputs) end as inputs, \
       \case when $2 then coalesce((select p.output from dbos.workflow_output p where p.workflow_uuid = dbos.workflow_status.workflow_uuid), output) end as output, \
       \case when $2 then coalesce((select p.error from dbos.workflow_output p where p.workflow_uuid = dbos.workflow_status.workflow_uuid), error) end as error \
       \from dbos.workflow_status \
       \where \
       \(cardinality($3::text[]) = 0 or workflow_uuid = any($3)) \
       \and (cardinality($4::text[]) = 0 or workflow_uuid like any($4)) \
       \and ($5::text[] is null or application_name = any($5) or application_name is null) \
       \and ($6::text is null or application_name = $6 or application_name is null) \
       \and (cardinality($7::text[]) = 0 or name = any($7)) \
       \and (cardinality($8::text[]) = 0 or class_name = any($8)) \
       \and (cardinality($9::text[]) = 0 or config_name = any($9)) \
       \and (cardinality($10::text[]) = 0 or status = any($10)) \
       \and (cardinality($11::text[]) = 0 or application_version = any($11)) \
       \and (cardinality($12::text[]) = 0 or executor_id = any($12)) \
       \and (cardinality($13::text[]) = 0 or authenticated_user = any($13)) \
       \and (cardinality($14::text[]) = 0 or queue_name = any($14)) \
       \and (cardinality($15::text[]) = 0 or schedule_name = any($15)) \
       \and (cardinality($16::text[]) = 0 or deduplication_id = any($16)) \
       \and (cardinality($17::text[]) = 0 or parent_workflow_id = any($17)) \
       \and (cardinality($18::text[]) = 0 or forked_from = any($18)) \
       \and (not $19 or queue_name is not null) \
       \and ($20::boolean is null or (forked_from is not null) = $20) \
       \and ($21::boolean is null or (parent_workflow_id is not null) = $21) \
       \and ($22::boolean is null or was_forked_from = $22) \
       \and ($23::boolean is null or is_debounced = $23) \
       \and ($24::bigint is null or created_at >= $24) \
       \and ($25::bigint is null or created_at <= $25) \
       \and ($26::bigint is null or completed_at >= $26) \
       \and ($27::bigint is null or completed_at <= $27) \
       \and ($28::bigint is null or started_at_epoch_ms >= $28) \
       \and ($29::bigint is null or started_at_epoch_ms <= $29) \
       \and ($30::text is null or attributes @> $30::jsonb) \
       \order by created_at "
    <> (if descending then "desc" else "asc")
    <> " \
       \limit $31 offset $32"

listWorkflowsEncoder :: Encoders.Params WorkflowListParams
listWorkflowsEncoder =
  mconcat
    [ contramap (.listLoadInput) boolParam, -- $1
      contramap (.listLoadOutput) boolParam, -- $2
      contramap (.listWorkflowIds) textArrayParam, -- $3
      contramap (.listWorkflowIdPrefixes) textArrayParam, -- $4
      contramap (.listNamedAppScope) maybeTextArrayParam, -- $5
      contramap (.listUnsetApplication) maybeTextParam, -- $6
      contramap (.listNames) textArrayParam, -- $7
      contramap (.listClassNames) textArrayParam, -- $8
      contramap (.listConfigNames) textArrayParam, -- $9
      contramap (.listStatuses) textArrayParam, -- $10
      contramap (.listApplicationVersions) textArrayParam, -- $11
      contramap (.listExecutorIds) textArrayParam, -- $12
      contramap (.listAuthenticatedUsers) textArrayParam, -- $13
      contramap (.listQueueNames) textArrayParam, -- $14
      contramap (.listScheduleNames) textArrayParam, -- $15
      contramap (.listDeduplicationIds) textArrayParam, -- $16
      contramap (.listParentWorkflowIds) textArrayParam, -- $17
      contramap (.listForkedFrom) textArrayParam, -- $18
      contramap (.listQueuesOnly) boolParam, -- $19
      contramap (.listIsFork) maybeBoolParam, -- $20
      contramap (.listHasParent) maybeBoolParam, -- $21
      contramap (.listWasForkedFrom) maybeBoolParam, -- $22
      contramap (.listIsDebounced) maybeBoolParam, -- $23
      contramap (.listCreatedAfter) maybeInt8Param, -- $24
      contramap (.listCreatedBefore) maybeInt8Param, -- $25
      contramap (.listCompletedAfter) maybeInt8Param, -- $26
      contramap (.listCompletedBefore) maybeInt8Param, -- $27
      contramap (.listStartedAfter) maybeInt8Param, -- $28
      contramap (.listStartedBefore) maybeInt8Param, -- $29
      contramap (.listAttributes) maybeTextParam, -- $30
      contramap (.listLimit) maybeInt8Param, -- $31
      contramap (.listOffset) maybeInt8Param -- $32
    ]
  where
    boolParam = Encoders.param (Encoders.nonNullable Encoders.bool)
    maybeBoolParam = Encoders.param (Encoders.nullable Encoders.bool)
    maybeInt8Param = Encoders.param (Encoders.nullable Encoders.int8)
    maybeTextParam = Encoders.param (Encoders.nullable Encoders.text)
    textArrayParam = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    maybeTextArrayParam = Encoders.param (Encoders.nullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))

listWorkflowsDecoder :: Decoders.Result [WorkflowRowRaw]
listWorkflowsDecoder = Decoders.rowList workflowRowDecoder

-- | The narrow read a wait makes: four columns and the attempt count, not
-- the whole row, because this runs once per interval for as long as the
-- caller waits. Mirrors the oracle's @await_workflow_result@ select.
type WorkflowStatusRaw =
  SqlRow
    '[ '("status", Maybe Text),
       '("output", Maybe Text),
       '("error", Maybe Text),
       '("serialization", Maybe Text),
       '("recovery_attempts", Maybe Int64)
     ]

-- | Reads the columns a wait settles on, or nothing if the row is absent.
workflowStatusSession :: Text -> Session.Session (Maybe WorkflowStatusRaw)
workflowStatusSession workflowId =
  sqlQueryTypedSession [typedSql|
    select status, coalesce((select p.output from dbos.workflow_output p where p.workflow_uuid = dbos.workflow_status.workflow_uuid), output) as output, coalesce((select p.error from dbos.workflow_output p where p.workflow_uuid = dbos.workflow_status.workflow_uuid), error) as error, serialization, recovery_attempts
    from dbos.workflow_status
    where workflow_uuid = ${workflowId}
  |]

-- | The first settled member of a set, as the id alone. One row, because one
-- answer ends the wait; unsettled means @PENDING@, @ENQUEUED@ or @DELAYED@,
-- the same three every implementation excludes. Mirrors
-- @await_first_workflow_id@.
firstSettledSession :: [Text] -> Session.Session (Maybe Text)
firstSettledSession workflowIds =
  fmap unwrapId
    <$> sqlQueryTypedSession [typedSql|
      select workflow_uuid
      from dbos.workflow_status
      where workflow_uuid = any(${workflowIds})
        and status not in ('PENDING', 'ENQUEUED', 'DELAYED')
      limit 1
    |]

-- | Every settled member of a set: the next pass has to ask about the rest,
-- so a count would not do. Mirrors @await_workflow_ids@.
settledIdsSession :: [Text] -> Session.Session [Text]
settledIdsSession workflowIds =
  map unwrapId
    <$> sqlQueryTypedSession [typedSql|
      select workflow_uuid
      from dbos.workflow_status
      where workflow_uuid = any(${workflowIds})
        and status not in ('PENDING', 'ENQUEUED', 'DELAYED')
    |]

-- | The primary key out of its @Id'@ wrapper: this layer's ids are plain
-- text, and the wrapper is typedSql's convention for a key column.
unwrapId :: Id' "workflow_status" -> Text
unwrapId (Id key) = key

-- | Records a terminal outcome, but only while the workflow is still
-- pending: the @status = 'PENDING'@ gate is the whole mechanism, so a
-- superseded executor updates nothing and learns it lost rather than
-- clobbering the winner's result. Finishing also releases the deduplication
-- key, whose unique index spans every status — a key left on a finished row
-- would be held forever. The legacy @output@ and @error@ columns are cleared
-- rather than written: readers fall back to them, so a stale error must not
-- survive beside a new outcome. Only the row's current owner records:
-- the write predicates on @owner_xid@ and clears it, so a superseded
-- execution's outcome lands as no rows, never as a second result. Returns
-- the rows affected. Mirrors @record_workflow_outcome@'s status update.
recordWorkflowOutcomeStatement :: Text -> Text -> Maybe Text -> Maybe Text -> Text -> Statement.Statement () Int64
recordWorkflowOutcomeStatement workflowId statusText output errorText owner =
  sqlExecTypedStatement [typedSql|
    update dbos.workflow_status
    set status = ${statusText},
      output = null,
      error = null,
      owner_xid = null,
      updated_at = (extract(epoch from now()) * 1000)::bigint,
      completed_at = (extract(epoch from now()) * 1000)::bigint,
      deduplication_id = null
    where workflow_uuid = ${workflowId} and status = 'PENDING' and owner_xid = ${owner}
  |]

-- | Records a finished workflow's outcome in its own table, behind a status
-- change that landed: an outcome the gate refused leaves no orphan payload.
-- An upsert, because a resumed or rewound workflow finishes more than once.
-- Mirrors @record_workflow_outcome@'s payload write.
recordWorkflowOutputStatement :: Text -> Maybe Text -> Maybe Text -> Statement.Statement () Int64
recordWorkflowOutputStatement workflowId output errorText =
  sqlExecTypedStatement [typedSql|
    insert into dbos.workflow_output (workflow_uuid, output, error)
    values (${workflowId}, ${output}, ${errorText})
    on conflict (workflow_uuid) do update
    set output = excluded.output, error = excluded.error
  |]

-- | Everything @init_workflow@ binds, with the derived values already
-- resolved: the initial status, the attempt count and increment, the owner
-- identity, the clock reading, and the delay turned into an instant. Mirrors
-- the oracle's bind list, in its order.
data InitWorkflowParams = InitWorkflowParams
  { initParamWorkflowId         :: Text,
    initParamStatus             :: Text,
    initParamName               :: Maybe Text,
    initParamClassName          :: Maybe Text,
    initParamConfigName         :: Maybe Text,
    initParamQueueName          :: Maybe Text,
    initParamDeduplicationId    :: Maybe Text,
    initParamPriority           :: Int,
    initParamQueuePartitionKey  :: Maybe Text,
    initParamDelayMs            :: Maybe Int64,
    initParamAuthenticatedUser  :: Maybe Text,
    initParamAssumedRole        :: Maybe Text,
    initParamAuthenticatedRoles :: Maybe Text,
    initParamExecutorId         :: Maybe Text,
    initParamAppVersion         :: Maybe Text,
    initParamAppId              :: Maybe Text,
    initParamInitialAttempts    :: Int64,
    initParamTimeoutMs          :: Maybe Int64,
    initParamDeadline           :: Maybe Int64,
    initParamParentWorkflowId   :: Maybe Text,
    initParamCreatorXid         :: Text,
    initParamSerialization      :: Maybe Text,
    initParamAttributes         :: Maybe Text,
    initParamScheduleName       :: Maybe Text,
    initParamDebounceTimeoutMs     :: Maybe Int64,
    initParamIsDebounced        :: Bool,
    initParamAppName            :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | The columns @init_workflow@ reads back: enough to decide whether this
-- caller created the row. @inserted@ tells this statement's own insert
-- from a found row: the insert stamps @created_at@ with the transaction's
-- clock reading, so equality with it holds only for the row this attempt
-- wrote — a retry after a lost acknowledgement runs in a later
-- transaction and reads false. Mirrors the oracle's @inserted@.
type WorkflowInitRaw =
  SqlRow
    '[ '("recovery_attempts", Maybe Int64),
       '("status", Maybe Text),
       '("name", Maybe Text),
       '("class_name", Maybe Text),
       '("config_name", Maybe Text),
       '("queue_name", Maybe Text),
       '("deduplication_id", Maybe Text),
       '("workflow_deadline_epoch_ms", Maybe Int64),
       '("creator_xid", Maybe Text),
       '("serialization", Maybe Text),
       '("parent_workflow_id", Maybe Text),
       '("inserted", Maybe Bool),
       '("db_now", Maybe Int64)
     ]

-- | Records a workflow, reconciling with any row already under that id.
-- Two tokens, two roles: @creator_xid@ names the attempt that inserted the
-- row and never changes — how a start that finds the row tells its own
-- retried insert from another caller's; @owner_xid@ names the execution
-- that owns the workflow now (this attempt, for a row it inserts @PENDING@
-- and so runs at once, nobody for a queued or delayed one). @created_at@
-- is statement-stamped rather than bound: a retry after a lost
-- acknowledgement re-runs this statement in a later transaction, so only
-- the attempt that inserted reads @inserted@ — a bound stamp would repeat
-- across retries and defeat the flag. The conflict
-- arm changes nothing: it exists so @RETURNING@ reports the row that was
-- already there. The saturating adds below (release, deadline) share one
-- shape with the bounce's @SET@: a clamp change lands in all three
-- identically. Mirrors @init_workflow@.
-- | The statement behind the init transaction, exposed so the atomic child
-- start runs it on its own transaction.
initWorkflowStatement :: InitWorkflowParams -> Statement.Statement () WorkflowInitRaw
initWorkflowStatement params =
  sqlQueryTypedStatement [typedSql|
    insert into dbos.workflow_status
      (workflow_uuid, status, name, class_name, config_name,
       queue_name, deduplication_id, priority, queue_partition_key, delay_until_epoch_ms,
       authenticated_user, assumed_role, authenticated_roles,
       executor_id, application_version, application_id,
       created_at, updated_at, recovery_attempts,
       workflow_timeout_ms, workflow_deadline_epoch_ms,
       parent_workflow_id, owner_xid, serialization, attributes, schedule_name,
       debounce_deadline_epoch_ms, is_debounced, application_name, creator_xid)
    values
      (${initParamWorkflowId}, ${initParamStatus}, ${initParamName}, ${initParamClassName}, ${initParamConfigName},
       ${initParamQueueName}, ${initParamDeduplicationId}, ${initParamPriority}, ${initParamQueuePartitionKey}, case when ${initParamDelayMs}::bigint is null then null when ${initParamDebounceTimeoutMs}::bigint is null then case when (extract(epoch from now()) * 1000)::bigint > 9223372036854775807 - (${initParamDelayMs}::bigint) then 9223372036854775807 else (extract(epoch from now()) * 1000)::bigint + (${initParamDelayMs}::bigint) end else least(case when (extract(epoch from now()) * 1000)::bigint > 9223372036854775807 - (${initParamDelayMs}::bigint) then 9223372036854775807 else (extract(epoch from now()) * 1000)::bigint + (${initParamDelayMs}::bigint) end, case when (extract(epoch from now()) * 1000)::bigint > 9223372036854775807 - (${initParamDebounceTimeoutMs}::bigint) then 9223372036854775807 else (extract(epoch from now()) * 1000)::bigint + (${initParamDebounceTimeoutMs}::bigint) end) end,
       ${initParamAuthenticatedUser}, ${initParamAssumedRole}, ${initParamAuthenticatedRoles},
       ${initParamExecutorId}, ${initParamAppVersion}, ${initParamAppId},
       (extract(epoch from now()) * 1000)::bigint, (extract(epoch from now()) * 1000)::bigint, ${initParamInitialAttempts},
       ${initParamTimeoutMs},
       coalesce(${initParamDeadline}, case when ${initParamStatus} = 'PENDING'
           then case when ${initParamTimeoutMs}::bigint is null then null
             else least(greatest((extract(epoch from now()) * 1000)::numeric + (${initParamTimeoutMs}::bigint)::numeric, (-9223372036854775808)::numeric), 9223372036854775807::numeric)::bigint
           end
         end),
       ${initParamParentWorkflowId}, case when ${initParamStatus} = 'PENDING' then ${initParamCreatorXid} end, ${initParamSerialization}, ${initParamAttributes}::text::jsonb, ${initParamScheduleName},
       case when ${initParamDebounceTimeoutMs}::bigint is null then null when (extract(epoch from now()) * 1000)::bigint > 9223372036854775807 - (${initParamDebounceTimeoutMs}::bigint) then 9223372036854775807 else (extract(epoch from now()) * 1000)::bigint + (${initParamDebounceTimeoutMs}::bigint) end, ${initParamIsDebounced}, ${initParamAppName}, ${initParamCreatorXid})
    on conflict (workflow_uuid) do update set
      creator_xid = dbos.workflow_status.creator_xid
    returning recovery_attempts, status, name, class_name::text, config_name::text, queue_name,
      deduplication_id, workflow_deadline_epoch_ms, creator_xid, serialization, parent_workflow_id,
      created_at is not distinct from (extract(epoch from now()) * 1000)::bigint as inserted,
      (extract(epoch from clock_timestamp()) * 1000)::bigint as db_now
  |]
  where
    InitWorkflowParams {..} = params

-- | Records a workflow's input in its own table, replacing any orphaned row
-- a deleted status row left behind. The caller runs this only when its own
-- attempt created the status row: an attempt that found an existing row
-- must not touch the input the workflow was recorded with. Mirrors the
-- oracle's @workflow_input@ upsert in @init_workflow@.
initWorkflowInputStatement :: Statement.Statement (Text, Maybe Text) Int64
initWorkflowInputStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.workflow_input (workflow_uuid, inputs) values ($1, $2) \
      \on conflict (workflow_uuid) do update set inputs = excluded.inputs"
    encoder =
      contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nullable Encoders.text))

-- | A step's recorded result, as the replay gate reads it. The join's
-- columns are nullable because the step may not have run; @status@ is the
-- workflow's, read in the same statement so the two cannot straddle a
-- cancellation. Mirrors @step_from_row@'s fields.
data StepCheckRaw = StepCheckRaw
  { stepCheckStatus          :: Maybe Text,
    stepCheckStepId          :: Maybe Int32,
    stepCheckStepName        :: Maybe Text,
    stepCheckChildWorkflowId :: Maybe Text,
    stepCheckSerialization   :: Maybe Text,
    stepCheckStartedAt       :: Maybe Int64,
    stepCheckCompletedAt     :: Maybe Int64,
    stepCheckOutput          :: Maybe Text,
    stepCheckError           :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | The workflow's status and the recorded step at one position, in one
-- statement so the two come from a single snapshot: two queries could read
-- @PENDING@, then see a cancellation, then replay a step of a cancelled
-- workflow. No row at all means no such workflow — the outer table drives
-- the join. Mirrors @check_step_on@; hand-written rather than typedSql
-- because LEFT JOIN nullability is what the columns turn on.
checkStepSession :: Text -> Int -> Session.Session (Maybe StepCheckRaw)
checkStepSession workflowId stepId =
  Session.statement (workflowId, stepId) checkStepStatement

-- | The statement behind 'checkStepSession', exposed so the transaction
-- bodies (events) can read a step inside their own commit.
checkStepStatement :: Statement.Statement (Text, Int) (Maybe StepCheckRaw)
checkStepStatement = Statement.preparable sql encoder decoder
  where
    sql =
      "select s.status, o.function_id, o.function_name, o.child_workflow_id, \
      \o.serialization, o.started_at_epoch_ms, o.completed_at_epoch_ms, o.output, o.error \
      \from dbos.workflow_status s \
      \left join dbos.operation_outputs o \
      \  on o.workflow_uuid = s.workflow_uuid and o.function_id = $2 \
      \where s.workflow_uuid = $1"
    encoder =
      contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (fromIntegral . snd) (Encoders.param (Encoders.nonNullable Encoders.int4))
    decoder =
      Decoders.rowMaybe
        ( StepCheckRaw
            <$> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.int4)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.int8)
            <*> Decoders.column (Decoders.nullable Decoders.int8)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
        )

-- | The workflow's status and the first step recorded at or past a
-- position, in one statement so the two come from a single snapshot: the
-- cancellation check, the step and any gap share one read and one round
-- trip. The subquery names its workflow id rather than correlating on the
-- outer row: a correlated lateral would decode every step from the
-- position to the end of the history on engines that decorrelate it, while
-- the uncorrelated limit stays in the scan. Mirrors the oracle's
-- @check_step_at_or_after@ statement.
checkStepAtOrAfterStatement :: Statement.Statement (Text, Int) (Maybe (Maybe Text, Maybe Int, Maybe Text))
checkStepAtOrAfterStatement =
  Statement.preparable sql encoder decoder
  where
    sql =
      "select s.status, o.function_id, o.function_name \
      \from dbos.workflow_status s \
      \left join ( \
      \  select function_id, function_name from dbos.operation_outputs \
      \  where workflow_uuid = $1 and function_id >= $2 \
      \  order by function_id limit 1 \
      \) o on true \
      \where s.workflow_uuid = $1"
    encoder =
      contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (fromIntegral . snd) (Encoders.param (Encoders.nonNullable Encoders.int4))
    decoder =
      Decoders.rowMaybe
        ( (,,)
            <$> Decoders.column (Decoders.nullable Decoders.text)
            <*> (fmap fromIntegral <$> Decoders.column (Decoders.nullable Decoders.int4))
            <*> Decoders.column (Decoders.nullable Decoders.text)
        )

-- | Everything @record_step@ binds. Mirrors the oracle's statement, whose
-- parameter list is the union of the plain step and the child-result form.
data RecordStepParams = RecordStepParams
  { recordStepWorkflowId      :: Text,
    recordStepStepId          :: Int,
    recordStepStepName        :: Text,
    recordStepOutput          :: Maybe Text,
    recordStepError           :: Maybe Text,
    recordStepSerialization   :: Maybe Text,
    recordStepStartedAt       :: Maybe Int64,
    recordStepCompletedAt     :: Maybe Int64,
    recordStepAppName         :: Maybe Text,
    recordStepChildWorkflowId :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Records a step's result, and reports back the completion timestamp the
-- row holds — which is this caller's own when the insert won, and the
-- stored one when it lost. @DO UPDATE@ setting a column to itself is
-- deliberate: it makes @RETURNING@ fire on conflict, where @DO NOTHING@
-- would return no row and could not tell a rival execution from this
-- caller's retry. Mirrors @record_step_on@'s insert.
recordStepSession :: RecordStepParams -> Session.Session (Maybe Int64)
recordStepSession params =
  Session.statement () (recordStepStatement params)

-- | The statement behind 'recordStepSession', exposed for transaction bodies.
recordStepStatement :: RecordStepParams -> Statement.Statement () (Maybe Int64)
recordStepStatement params =
  sqlQueryTypedStatement [typedSql|
    insert into dbos.operation_outputs
      (workflow_uuid, function_id, function_name, output, error, serialization,
       started_at_epoch_ms, completed_at_epoch_ms, application_name, child_workflow_id)
    values
      (${recordStepWorkflowId}, ${recordStepStepId}, ${recordStepStepName}, ${recordStepOutput}, ${recordStepError}, ${recordStepSerialization},
       ${recordStepStartedAt}, ${recordStepCompletedAt}, ${recordStepAppName}, ${recordStepChildWorkflowId})
    on conflict (workflow_uuid, function_id) do update
    set completed_at_epoch_ms = dbos.operation_outputs.completed_at_epoch_ms
    returning completed_at_epoch_ms
  |]
  where
    RecordStepParams {..} = params

-- | Re-stamps the executor that is advancing the workflow, guarded so an
-- identical stamp writes nothing. Winning the checkpoint is what proves the
-- claim. Mirrors the oracle's conditional claim.
claimExecutorStatement :: Text -> Text -> Statement.Statement () Int64
claimExecutorStatement workflowId executorId =
  sqlExecTypedStatement [typedSql|
    update dbos.workflow_status
    set executor_id = ${executorId}
    where workflow_uuid = ${workflowId} and executor_id is distinct from ${executorId}
  |]

claimExecutorSession :: Text -> Text -> Session.Session Int64
claimExecutorSession workflowId executorId =
  Session.statement () (claimExecutorStatement workflowId executorId)

-- | Claims the workflow for this executor after a winning step record, in
-- the same transaction. No-op without an executor id, which is how the
-- oracle skips the claim. The claim is what proves this executor is
-- advancing the workflow: an executor that lost the checkpoint race does
-- not take it.
claimExecutorTx :: Maybe Text -> Text -> Tx.Transaction ()
claimExecutorTx Nothing _ = pure ()
claimExecutorTx (Just executorId) workflowId = void (Tx.statement () (claimExecutorStatement workflowId executorId))

-- | What a @recv@ transaction decided: an adopted rival's step, the
-- message this attempt took, or nothing to consume with time still left
-- (which records nothing — the wait goes on). Mirrors the oracle's take.
data RecvTxResult
  = RecvAdopted StepCheckRaw
  | RecvTook EncodedValueRaw
  | -- | The deadline passed with nothing to take, and the absence is now
    -- recorded in this transaction.
    RecvTimedOut
  | -- | A rival recorded this step with a different completion: the
    -- caller reports 'StepNondeterminism'.
    RecvNondeterministic
  | -- | Nothing to take and time left: the caller rolls back and waits.
    RecvMissed
  deriving stock (Eq, Show)

-- | A message's payload and format, as taking it reads them.
data EncodedValueRaw = EncodedValueRaw
  { encodedRawValue         :: Text,
    encodedRawSerialization :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | A registered application version, as the listing reads it.
data VersionRowRaw = VersionRowRaw
  { versionRowId              :: Text,
    versionRowName            :: Text,
    versionRowTimestamp       :: Int64,
    versionRowCreatedAt       :: Int64,
    versionRowAppName         :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | One version row, as the listing and the latest-lookup both decode it.
versionRowDecoder :: Decoders.Row VersionRowRaw
versionRowDecoder =
  VersionRowRaw
    <$> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.int8)
    <*> Decoders.column (Decoders.nonNullable Decoders.int8)
    <*> Decoders.column (Decoders.nullable Decoders.text)
-- | The versions this handle may see: its own application's plus the
-- unclaimed. One statement serves the listing and the holder read, since
-- they differ only in ordering and bounds. Hand-written rather
-- than typedSql: a select of the whole table would infer IHP's model type
-- for @application_versions@, which this layer does not have.
versionsStatement :: Text -> Bool -> Statement.Statement (Maybe Text) [VersionRowRaw]
versionsStatement orderClause limitOne =
  Statement.preparable sql encoder decoder
  where
    decoder = Decoders.rowList versionRowDecoder
    sql =
      "select version_id, version_name, version_timestamp, created_at, application_name \
      \from dbos.application_versions \
      \where ($1::text is null or application_name = $1 or application_name is null) "
        <> orderClause
        <> (if limitOne then " limit 1" else "")
    encoder = Encoders.param (Encoders.nullable Encoders.text)

-- | The application that holds a name, if any, so the caller can decide
-- whether to claim it. Mirrors @resolve_owning_application@'s read. The
-- statement form runs inside the caller's transaction, where the read and
-- the write it guards share one snapshot.
versionHolderStatement :: Statement.Statement Text (Maybe (Maybe Text))
versionHolderStatement =
  Statement.preparable
    "select application_name from dbos.application_versions where version_name = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe (Decoders.column (Decoders.nullable Decoders.text)))

versionHolderSession :: Text -> Session.Session (Maybe (Maybe Text))
versionHolderSession versionName = Session.statement versionName versionHolderStatement

-- | Claims a nameless version row, or inserts one when no row exists yet.
versionClaimStatement :: Statement.Statement (Text, Maybe Text) Int64
versionClaimStatement =
  Statement.preparable
    "update dbos.application_versions set application_name = $2 \
    \where version_name = $1 and application_name is null"
    ( contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nullable Encoders.text))
    )
    (Decoders.rowsAffected)

versionClaimSession :: Text -> Maybe Text -> Session.Session Int64
versionClaimSession versionName applicationName = Session.statement (versionName, applicationName) versionClaimStatement

versionInsertStatement :: Statement.Statement (Text, Text, Maybe Text) Int64
versionInsertStatement =
  Statement.preparable
    "insert into dbos.application_versions (version_id, version_name, application_name) \
    \values ($1, $2, $3) on conflict do nothing"
    ( contramap (\(a, _, _) -> a) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, b, _) -> b) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, c) -> c) (Encoders.param (Encoders.nullable Encoders.text))
    )
    (Decoders.rowsAffected)

versionInsertSession :: Text -> Text -> Maybe Text -> Session.Session ()
versionInsertSession versionId versionName applicationName =
  void (Session.statement (versionId, versionName, applicationName) versionInsertStatement)

-- | The versions this handle may see, newest first. Mirrors
-- @list_application_versions@.
listApplicationVersionsSession :: Maybe Text -> Session.Session [VersionRowRaw]
listApplicationVersionsSession applicationName =
  Session.statement applicationName (versionsStatement "order by version_timestamp desc" False)

-- | The newest version this handle may see, if any. Two probes rather than
-- one filter with an @OR@: the owned probe and the unclaimed probe each read
-- one entry of the @(application_name, version_timestamp)@ index, so the
-- lookup never walks past a peer's newer versions. An unnamed handle reads
-- one entry of the timestamp index instead. Mirrors @latest_version_sql@.
latestVersionNamedStatement :: Statement.Statement Text (Maybe VersionRowRaw)
latestVersionNamedStatement =
  Statement.preparable sql encoder decoder
  where
    sql =
      "(select version_id, version_name, version_timestamp, created_at, application_name \
      \from dbos.application_versions \
      \where application_name = $1 \
      \order by application_name, version_timestamp desc limit 1) \
      \union all \
      \(select version_id, version_name, version_timestamp, created_at, application_name \
      \from dbos.application_versions \
      \where application_name is null \
      \order by application_name, version_timestamp desc limit 1) \
      \order by version_timestamp desc limit 1"
    encoder = Encoders.param (Encoders.nonNullable Encoders.text)
    decoder = Decoders.rowMaybe versionRowDecoder

-- | The newest version any handle may see, if any: one entry of the
-- timestamp index. Mirrors the unnamed arm of @latest_version_sql@.
latestVersionUnnamedStatement :: Statement.Statement () (Maybe VersionRowRaw)
latestVersionUnnamedStatement =
  Statement.preparable sql encoder decoder
  where
    sql =
      "select version_id, version_name, version_timestamp, created_at, application_name \
      \from dbos.application_versions \
      \order by version_timestamp desc limit 1"
    encoder = Encoders.noParams
    decoder = Decoders.rowMaybe versionRowDecoder

-- | The newest version this handle may see, if any. Mirrors
-- @get_latest_application_version@.
latestApplicationVersionSession :: Maybe Text -> Session.Session (Maybe VersionRowRaw)
latestApplicationVersionSession applicationName =
  case applicationName of
    Nothing   -> Session.statement () latestVersionUnnamedStatement
    Just name -> Session.statement name latestVersionNamedStatement

-- | The newest visible version's name, for the dequeue's @is_latest@
-- check: a version row that is not the newest is only claimable when the
-- version predicate names it exactly.
latestVersionNameTx :: Maybe Text -> Tx.Transaction (Maybe Text)
latestVersionNameTx applicationName = do
  found <- case applicationName of
    Nothing   -> Tx.statement () latestVersionUnnamedStatement
    Just name -> Tx.statement name latestVersionNamedStatement
  pure ((.versionRowName) <$> found)

-- | Promotes a version by stamping it past every other version's. The
-- stamp is @GREATEST@ of the database's clock and the highest stamp plus
-- one, computed in the one statement that writes it: the maximum over the
-- rows the latest-version read considers for the caller's application. The
-- probes read the latest read's way — the caller's rows and the unclaimed
-- ones as two index entries, or every row for a nameless caller — rather
-- than one filter with an @OR@. Scoped by the caller's name, not the
-- version's resolved owner (which a nameless caller takes from the row):
-- the nameless latest read spans every application, so scoping to the
-- owner could report success while a peer's version stayed the latest.
-- Held below @bigint@'s ceiling before the @+ 1@, so a version pinned at
-- the largest value ties rather than overflowing. Hand-written rather than
-- typedSql: the probes differ by scoping, as @versionsStatement@ does.
-- Mirrors the oracle's promotion @UPDATE@.
promoteVersionTimestampStatement :: Maybe Text -> Statement.Statement (Text, Maybe Text, Maybe Text) Int64
promoteVersionTimestampStatement scope =
  Statement.preparable sql encoder Decoders.rowsAffected
  where
    probe scoped =
      "COALESCE((SELECT version_timestamp FROM dbos.application_versions "
        <> scoped
        <> " ORDER BY application_name, version_timestamp DESC LIMIT 1), 0)"
    highest = case scope of
      Just _ ->
        "GREATEST(" <> probe "WHERE application_name = $3" <> ", " <> probe "WHERE application_name IS NULL" <> ")"
      Nothing ->
        "COALESCE((SELECT version_timestamp FROM dbos.application_versions ORDER BY version_timestamp DESC LIMIT 1), 0)"
    sql =
      "UPDATE dbos.application_versions SET version_timestamp = "
        <> "GREATEST((EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint, LEAST("
        <> highest
        <> ", 9223372036854775806) + 1), "
        <> "application_name = $2 WHERE version_name = $1 "
        <> "AND (application_name IS NULL OR application_name = $2)"
    encoder =
      contramap (\(wid, _, _) -> wid) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, owner, _) -> owner) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, scopeName) -> scopeName) (Encoders.param (Encoders.nullable Encoders.text))

-- | The @application_name@ predicate a rename moves rows by. The parameter
-- index differs per statement, so it is passed in. Mirrors Rust
-- @rename_source_predicate@.
renameSourcePredicate :: RenameFrom -> Int -> Text
renameSourcePredicate source param =
  case source of
    RenameApplication _             -> "application_name = $" <> index
    RenameApplicationAndUnclaimed _ -> "(application_name = $" <> index <> " or application_name is null)"
    RenameUnclaimed                 -> "($" <> index <> "::text is null and application_name is null)"
  where
    index = Text.pack (show param)

-- | The direct forks of a set of workflows: one level of the fork tree, as
-- @(forked_id, forked_from)@ pairs. The walk itself is the caller's, level
-- by level. Mirrors @descendant_forks@'s per-level select.
directForksSession :: [Text] -> Session.Session [(Text, Text)]
directForksSession roots =
  fmap (map (\(row :: SqlRow '[ '("workflow_uuid", Id' "workflow_status"), '("forked_from", Maybe Text) ]) -> (unwrapId row.workflow_uuid, fromMaybe "" row.forked_from)))
    (sqlQueryTypedSession [typedSql|
      select workflow_uuid, forked_from
      from dbos.workflow_status
      where forked_from = any(${roots}) and forked_from is not null
    |])

-- | The same level as a composable statement, for fork walks inside a
-- caller's transaction: identical SQL through the transaction runner.
directForksTxStatement :: [Text] -> Statement.Statement () [(Text, Text)]
directForksTxStatement roots =
  fmap (map (\(row :: SqlRow '[ '("workflow_uuid", Id' "workflow_status"), '("forked_from", Maybe Text) ]) -> (unwrapId row.workflow_uuid, fromMaybe "" row.forked_from)))
    (sqlQueryTypedStatement [typedSql|
      select workflow_uuid, forked_from
      from dbos.workflow_status
      where forked_from = any(${roots}) and forked_from is not null
    |])

-- | Renames one table's rows in one statement: @$1@ is the new name, @$2@
-- the source application (null for unclaimed). Mirrors the oracle's
-- single-statement update.
renameRowsStatement :: Text -> RenameFrom -> Text -> Statement.Statement (Text, Maybe Text) Int64
renameRowsStatement table source guard =
  Statement.preparable
    ("update " <> table <> " set application_name = $1 where " <> renameSourcePredicate source 2 <> guard)
    ( contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nullable Encoders.text))
    )
    Decoders.rowsAffected

-- | The batched rename's upper watermark: the id at the batch's far edge,
-- or nothing when the table holds no more matching rows.
renameBatchBoundStatement :: Text -> RenameFrom -> Word32 -> Statement.Statement (Maybe Text, Maybe Text) (Maybe Text)
renameBatchBoundStatement table source batchSize =
  Statement.preparable
    ( "select distinct workflow_uuid from "
        <> table
        <> " where "
        <> renameSourcePredicate source 1
        <> " and workflow_uuid > coalesce($2, '') order by workflow_uuid limit 1 offset "
        <> Text.pack (show (max 0 (batchSize - 1)))
    )
    ( contramap fst (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nullable Encoders.text))
    )
    (Decoders.rowMaybe (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | Renames the rows inside one batch: above the watermark and no further
-- than the batch's far edge.
renameBatchRangeStatement :: Text -> RenameFrom -> Statement.Statement (Text, Maybe Text, Text) Int64
renameBatchRangeStatement table source =
  Statement.preparable
    ( "update "
        <> table
        <> " set application_name = $1 where "
        <> renameSourcePredicate source 3
        <> " and workflow_uuid > coalesce($2, '') and workflow_uuid <= $3"
    )
    ( contramap (\(a, _, _) -> a) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, b, _) -> b) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, c) -> c) (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    Decoders.rowsAffected

-- | A step row as the listing reads it: the recorded columns plus the
-- payloads, which are @NULL@ when the caller does not want them.
data StepRowRaw = StepRowRaw
  { stepRowId              :: Int32,
    stepRowName            :: Text,
    stepRowChildWorkflowId :: Maybe Text,
    stepRowSerialization   :: Maybe Text,
    stepRowStartedAt       :: Maybe Int64,
    stepRowCompletedAt     :: Maybe Int64,
    stepRowOutput          :: Maybe Text,
    stepRowError           :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | The steps of one workflow, in the order they were recorded. Hand-written
-- rather than typedSql: the composite primary key of @operation_outputs@
-- makes the workflow-id parameter's inferred type the table's key type,
-- which is not what this layer binds.
listStepsSession :: Text -> Bool -> Maybe Int64 -> Maybe Int64 -> Session.Session [StepRowRaw]
listStepsSession workflowId loadOutput limit offset =
  Session.statement (workflowId, limit, offset) (listStepsStatement loadOutput)

-- | The SQL a step listing sends. With @loadOutput@ off the payload columns
-- are not selected at all, so a large output costs no read; the decoder
-- fills them in as 'Nothing'. Exposed so a unit test pins that shape.
listStepsSql :: Bool -> Text
listStepsSql loadOutput
  | loadOutput =
      "select function_id, function_name, child_workflow_id, serialization, \
      \started_at_epoch_ms, completed_at_epoch_ms, output, error \
      \from dbos.operation_outputs \
      \where workflow_uuid = $1 \
      \order by function_id \
      \limit $2 offset $3"
  | otherwise =
      "select function_id, function_name, child_workflow_id, serialization, \
      \started_at_epoch_ms, completed_at_epoch_ms \
      \from dbos.operation_outputs \
      \where workflow_uuid = $1 \
      \order by function_id \
      \limit $2 offset $3"

listStepsStatement :: Bool -> Statement.Statement (Text, Maybe Int64, Maybe Int64) [StepRowRaw]
listStepsStatement loadOutput =
  Statement.preparable (listStepsSql loadOutput) encoder decoder
  where
    encoder =
      contramap (\(a, _, _) -> a) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, b, _) -> b) (Encoders.param (Encoders.nullable Encoders.int8))
        <> contramap (\(_, _, c) -> c) (Encoders.param (Encoders.nullable Encoders.int8))
    decoder =
      if loadOutput
        then
          Decoders.rowList
            ( StepRowRaw
                <$> Decoders.column (Decoders.nonNullable Decoders.int4)
                <*> Decoders.column (Decoders.nonNullable Decoders.text)
                <*> Decoders.column (Decoders.nullable Decoders.text)
                <*> Decoders.column (Decoders.nullable Decoders.text)
                <*> Decoders.column (Decoders.nullable Decoders.int8)
                <*> Decoders.column (Decoders.nullable Decoders.int8)
                <*> Decoders.column (Decoders.nullable Decoders.text)
                <*> Decoders.column (Decoders.nullable Decoders.text)
            )
        else
          Decoders.rowList
            ( StepRowRaw
                <$> Decoders.column (Decoders.nonNullable Decoders.int4)
                <*> Decoders.column (Decoders.nonNullable Decoders.text)
                <*> Decoders.column (Decoders.nullable Decoders.text)
                <*> Decoders.column (Decoders.nullable Decoders.text)
                <*> Decoders.column (Decoders.nullable Decoders.int8)
                <*> Decoders.column (Decoders.nullable Decoders.int8)
                <*> pure Nothing
                <*> pure Nothing
            )

-- | Everything a fork's transaction binds: the sources and their new ids
-- and start steps, the options the fork rows inherit, and the child
-- replacements a caller asked for.
data ForkParams = ForkParams
  { forkSources            :: [Text],
    forkIds                :: [Text],
    forkSteps              :: [Int32],
    forkAppVersion         :: Maybe Text,
    forkQueue              :: Maybe Text,
    forkPartitionKey       :: Maybe Text,
    forkTimeoutMs          :: Maybe Int64,
    forkAppName            :: Maybe Text,
    forkInternalQueue      :: Text,
    forkReplaceFrom        :: [Text],
    forkReplaceTo          :: [Text],
    forkCopiesAnything     :: Bool
  }
  deriving stock (Eq, Show)

-- | Creates the fork rows and, for every start step past the beginning,
-- copies the source's history forward: steps, per-step event history, the
-- latest event per key, and streams. One commit, so a fork cannot exist
-- half-copied. Returns the sources that do not exist, so the caller can
-- report them before anything is written. Mirrors @fork_on@ (fork points
-- are resolved by the caller, one statement earlier than the oracle's
-- in-transaction resolution).
forkTx :: ForkParams -> Tx.Transaction (Maybe [Text])
forkTx params = do
  present <- Tx.statement (params.forkSources) existingSourcesStatement
  let missing = [source | source <- params.forkSources, source `notElem` present]
  if not (null missing)
    then pure (Just missing)
    else do
      void (Tx.statement (forkInsertParams params) forkInsertStatement)
      void (Tx.statement (params.forkSources, params.forkIds) forkCopyInputStatement)
      void (Tx.statement (params.forkSources) markForkedFromStatement)
      if params.forkCopiesAnything
        then do
          void (Tx.statement (forkCopyStepsParams params) forkCopyStepsStatement)
          void (Tx.statement (forkCopyTripleParams params) forkCopyHistoryStatement)
          void (Tx.statement (forkCopyTripleParams params) forkCopyEventsStatement)
          void (Tx.statement (forkCopyTripleParams params) forkCopyStreamsStatement)
        else pure ()
      pure Nothing

-- | Everything a rewind binds: the target and the cut step, the resolved
-- re-enqueue queue (the internal queue when the options name none) with its
-- partition and version, the caller's step when a workflow is doing it, and
-- the timing fixed outside the retry. Mirrors the oracle's
-- @rewind_workflow@: options are validated before the transaction, the
-- fallback queue before it too.
data RewindParams = RewindParams
  { rewindWorkflowId    :: Text,
    rewindStartStep     :: Int32,
    rewindQueueName     :: Maybe Text,
    rewindPartitionKey  :: Maybe Text,
    rewindAppVersion    :: Maybe Text,
    rewindInternalQueue :: Text,
    rewindCaller        :: Maybe StepCaller,
    rewindStartedAt     :: Int64,
    rewindCompletedAt   :: Int64,
    rewindAppName       :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | The workflow a caller owns, as the text the statements bind.
callerText :: StepCaller -> Text
callerText caller = case caller.stepCallerOwner.ownerWorkflowId of WorkflowId text -> text

-- | Discards a finished workflow's history from the cut on and re-enqueues
-- it under the same id, in one transaction. Checked refusals settle
-- through 'refuseIfNeeded': a recordable failure commits a failure step
-- for the caller (nothing else has run, so the commit is safe) exactly as
-- @record_step_failure@ does through its own connection; anything else
-- condemns, rolling back with nothing written, as the in-transaction
-- sends behave. Statement failures propagate unchecked and abort the same
-- way. 'RewindInterrupted' is the one refusal raised after its deletes
-- ran, so it always condemns — the caller's failure step is recorded
-- through a separate session by the backend's rewind (see the rewind in
-- @DBOS.Internal.SystemDB.Postgres.Backend@), which is where the oracle's
-- separate-connection @record_step_failure@ lands too.
rewindTx :: Maybe Text -> RewindParams -> Tx.Transaction (Either Error ())
rewindTx executorId params = do
  outcome <- runExceptT $ do
    -- The owner check locks the caller's row before its step read, so a
    -- hand-off or a cancelled caller refuses the rewind before it touches
    -- the target. Mirrors @run_transactional_step@'s @check_owner_on@.
    case params.rewindCaller of
      Nothing -> pure ()
      Just caller -> do
        owned <- lift (checkOwnerTx (callerText caller) caller.stepCallerOwner.ownerToken)
        case owned of
          Left conflict -> lift Tx.condemn >> throwError conflict
          Right () -> pure ()
    verified <- lift (checkCallerStep rewindStepName params.rewindCaller)
    case verified of
      CallerReplayed replayed -> ExceptT (pure replayed)
      CallerRefused err -> ExceptT (refuseIfNeeded (Left err))
      _ -> do
        stored <- lift (Tx.statement params.rewindWorkflowId rewindStatusStatement)
        status <- ExceptT (refuseIfNeeded (rewindStatus stored))
        affected <- lift (rewindDeletes status)
        if affected /= 1
          then do
            lift Tx.condemn
            throwError (RewindInterrupted {workflowId = params.rewindWorkflowId, status = status})
          else do
            case params.rewindCaller of
              Just _ -> lift (recordCallerOutcome executorId params (Right ()))
              Nothing -> pure ()
            pure ()
  pure outcome
  where
    -- | The guarded status read: missing rows, unknown spellings, and
    -- running workflows are refused before anything is written. A status
    -- this build does not know is refused rather than guessed at; a
    -- workflow that may be running is refused too, since its own execution
    -- replays from the history this would delete.
    rewindStatus :: Maybe Text -> Either Error Text
    rewindStatus stored = case stored of
      Nothing -> Left (NonExistentWorkflow {workflowIds = [params.rewindWorkflowId]})
      Just raw -> case parseWorkflowStatus raw of
        Left _ -> Left (Malformed ("unknown workflow status \"" <> raw <> "\""))
        Right status
          | isActiveStatus status -> Left (WorkflowNotRewindable {workflowId = params.rewindWorkflowId, status = raw})
          | otherwise -> Right raw
    -- | Settles a pre-write refusal through the should-record gate: with a
    -- caller to record to, a recordable failure commits its failure step;
    -- otherwise the transaction condemns. Nothing has run at any call
    -- site, so committing is safe.
    refuseIfNeeded :: Either Error a -> Tx.Transaction (Either Error a)
    refuseIfNeeded (Left err) = case params.rewindCaller of
      Just _ | shouldRecord err -> recordCallerOutcome executorId params (Left err) >> pure (Left err)
      _ -> Tx.condemn >> pure (Left err)
    refuseIfNeeded ok = pure ok
    rewindDeletes :: Text -> Tx.Transaction Int64
    rewindDeletes status = do
      void (Tx.statement (params.rewindWorkflowId, params.rewindStartStep) rewindDeleteEventsStatement)
      void (Tx.statement (params.rewindWorkflowId, params.rewindStartStep) rewindRestoreEventsStatement)
      void (Tx.statement (params.rewindWorkflowId, params.rewindStartStep, streamClosedSentinel, portableJsonSerialization) rewindDeleteStreamCloseStatement)
      void (Tx.statement (params.rewindWorkflowId, params.rewindStartStep) rewindDeleteStepsStatement)
      void (Tx.statement (params.rewindWorkflowId, params.rewindStartStep) rewindDeleteHistoryStatement)
      void (Tx.statement (params.rewindWorkflowId, params.rewindStartStep) rewindDeleteNotificationsStatement)
      void (Tx.statement params.rewindWorkflowId rewindDeleteOutputStatement)
      Tx.statement
        ( params.rewindWorkflowId,
          status,
          params.rewindQueueName,
          params.rewindPartitionKey,
          params.rewindAppVersion,
          params.rewindInternalQueue
        )
        rewindUpdateStatement

-- | What a named caller step allows, verified in one snapshot before
-- anything runs. Shared by both backends so the live transaction and the
-- sim mirror judge the same verdicts; only 'checkCallerStep' (live) and
-- the sim's inline mirror build one, so skipping work, recording
-- outcomes, and refusing calls cannot bypass the existence,
-- cancellation, and name checks. Mirrors the guarantees around Rust's
-- @check_step_on@.
data CallerStep
  = CallerAbsent
  | CallerFresh
  | CallerReplayed (Either Error ())
  | CallerRefused Error

-- | Verifies the caller's step for a named call. A missing caller row, a
-- cancelled caller, and a step recorded under another name are refused; a
-- step recorded under our name replays its outcome (the recorded failure,
-- decoded, or success); anything else runs fresh. 'Nothing' — no caller —
-- carries no obligation.
checkCallerStep :: Text -> Maybe StepCaller -> Tx.Transaction CallerStep
checkCallerStep stepName caller =
  checkCallerStepAt stepName ((\c -> (callerText c, c.stepCallerStep)) <$> caller)

-- | The unfenced form for the send path, whose caller carries no owner
-- token (the send's owner is a separate argument, checked by the caller).
-- Its workflow id is already text, as the send step record holds it.
checkCallerStepUnfenced :: Text -> Maybe (Text, Int) -> Tx.Transaction CallerStep
checkCallerStepUnfenced = checkCallerStepAt

checkCallerStepAt :: Text -> Maybe (Text, Int) -> Tx.Transaction CallerStep
checkCallerStepAt _ Nothing = pure CallerAbsent
checkCallerStepAt stepName (Just (callerWid, callerStep)) = do
  found <- Tx.statement (callerWid, callerStep) checkStepStatement
  pure $ case found of
    Nothing -> CallerRefused (NonExistentWorkflow {workflowIds = [callerWid]})
    Just row -> case parseWorkflowStatus (fromMaybe "" row.stepCheckStatus) of
      Left _ -> CallerRefused (Malformed ("unknown workflow status \"" <> fromMaybe "" row.stepCheckStatus <> "\""))
      Right Cancelled -> CallerRefused (WorkflowCancelled {workflowId = callerWid})
      Right _ -> case row.stepCheckStepId of
        Nothing -> CallerFresh
        Just _ -> case row.stepCheckStepName of
          Just recorded | recorded /= stepName ->
            CallerRefused (UnexpectedStep {workflowId = callerWid, stepId = callerStep, expected = stepName, recorded = recorded})
          _ -> CallerReplayed (replayStep row)
  where
    replayStep row = case row.stepCheckError of
      Nothing -> Right ()
      Just text -> case callerEncoding row.stepCheckSerialization of
        Left err -> Left err
        Right CallerPortable -> case decodePortableError text of
          Right err -> Left err
          Left message -> Left (Malformed ("unreadable recorded step error: " <> message))
        Right CallerNative -> case eitherDecodeStrict (encodeUtf8 text) of
          Right err -> Left err
          Left _ -> Left (Malformed "unreadable recorded step error")

-- | Refuses the write unless @token@ still owns its workflow, and locks the
-- row until the transaction ends. A cancelled row is refused as
-- 'WorkflowCancelled' whoever asks — the status is read in the same
-- statement and tested before the token, since cancellation does not
-- clear the owner. A missing row, a cleared owner, and a token that is
-- not the row's all refuse as 'WorkflowConflict': the write that found
-- out rolled back, and the execution holding the token must stop and wait
-- for the owner's outcome. The sim judges the same verdicts with an inline
-- mirror, so skipping work, recording outcomes, and refusing calls cannot
-- bypass the ownership check. Mirrors Rust @check_owner_on@.
checkOwnerTx :: Text -> Text -> Tx.Transaction (Either Error ())
checkOwnerTx workflowId token = do
  held <- Tx.statement workflowId checkOwnerStatement
  pure $ case held of
    Just (_, status) | status == workflowStatusText Cancelled -> Left (WorkflowCancelled {workflowId = workflowId})
    Just (Just kept, _) | kept == token -> Right ()
    _ -> Left (WorkflowConflict {workflowId = workflowId})

checkOwnerStatement :: Statement.Statement Text (Maybe (Maybe Text, Text))
checkOwnerStatement =
  Statement.preparable
    "select owner_xid, status from dbos.workflow_status where workflow_uuid = $1 for no key update"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe ((,) <$> Decoders.column (Decoders.nullable Decoders.text) <*> Decoders.column (Decoders.nonNullable Decoders.text)))

-- | The owner check and the database clock in one locked read: the clock a
-- checkpointed sleep stamps its wake time from is the transaction's own,
-- read under the row lock the record rides. Mirrors the oracle's
-- @check_owner_on@, which returns the clock with the verdict.
checkOwnerClockTx :: Text -> Text -> Tx.Transaction (Either Error Int64)
checkOwnerClockTx workflowId token = do
  held <- Tx.statement workflowId checkOwnerClockStatement
  pure $ case held of
    Just (_, status, _) | status == workflowStatusText Cancelled -> Left (WorkflowCancelled {workflowId = workflowId})
    Just (Just kept, _, clock) | kept == token -> Right clock
    _ -> Left (WorkflowConflict {workflowId = workflowId})

checkOwnerClockStatement :: Statement.Statement Text (Maybe (Maybe Text, Text, Int64))
checkOwnerClockStatement =
  Statement.preparable
    "select owner_xid, status, (extract(epoch from clock_timestamp()) * 1000)::bigint \
    \from (select owner_xid, status from dbos.workflow_status where workflow_uuid = $1 for no key update) locked"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe ((,,) <$> Decoders.column (Decoders.nullable Decoders.text) <*> Decoders.column (Decoders.nonNullable Decoders.text) <*> Decoders.column (Decoders.nonNullable Decoders.int8)))

-- | How a caller step's recorded bytes are tagged. One codec writes portable
-- JSON; NULL, the empty string and legacy @rust_serde@ read as native. An
-- unreadable tag is reported, not guessed.
data CallerEncoding
  = CallerNative
  | CallerPortable

callerEncoding :: Maybe Text -> Either Error CallerEncoding
callerEncoding Nothing = Right CallerNative
callerEncoding (Just "") = Right CallerNative
callerEncoding (Just "rust_serde") = Right CallerNative
callerEncoding (Just tag)
  | tag == portableJsonSerialization = Right CallerPortable
callerEncoding (Just name) = Left (UnknownSerialization {name})

-- | Records the caller's step with the call's outcome: the unit output on
-- success, the structured error on a recordable refusal. The unit repeats
-- @record_step_output@'s shape (@\"null\"@ under @portable_json@) so any
-- SDK reads the row back; the error keeps our tagged wire format, which
-- the replay decodes. With no caller there is nothing to record.
recordCallerOutcome :: Maybe Text -> RewindParams -> Either Error () -> Tx.Transaction ()
recordCallerOutcome executorId params outcome = case params.rewindCaller of
  Nothing -> pure ()
  Just caller ->
    let callerWid = callerText caller
        callerStep = caller.stepCallerStep
     in void
      ( Tx.statement
          ()
          ( recordStepStatement
              RecordStepParams
                { recordStepWorkflowId = callerWid,
                  recordStepStepId = callerStep,
                  recordStepStepName = rewindStepName,
                  recordStepOutput = either (const Nothing) (const (Just "null")) outcome,
                  recordStepError = either (Just . errorJson) (const Nothing) outcome,
                  recordStepSerialization = Just portableJsonSerialization,
                  recordStepStartedAt = Just params.rewindStartedAt,
                  recordStepCompletedAt = Just params.rewindCompletedAt,
                  recordStepAppName = params.rewindAppName,
                  recordStepChildWorkflowId = Nothing
                }
          )
      )
    >> claimExecutorTx executorId callerWid
  where
    errorJson = encodePortableError

-- | The target's stored status, if it has a row.
rewindStatusStatement :: Statement.Statement Text (Maybe Text)
rewindStatusStatement =
  Statement.preparable
    "select status from dbos.workflow_status where workflow_uuid = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | A workflow id with its cut step.
widCutEncoder :: Encoders.Params (Text, Int32)
widCutEncoder =
  contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap snd (Encoders.param (Encoders.nonNullable Encoders.int4))

-- | A key published at or past the cut is deleted, to be restored below.
rewindDeleteEventsStatement :: Statement.Statement (Text, Int32) Int64
rewindDeleteEventsStatement =
  Statement.preparable sql widCutEncoder (Decoders.rowsAffected)
  where
    sql =
      "delete from dbos.workflow_events where workflow_uuid = $1 and key in \
      \(select key from dbos.workflow_events_history where workflow_uuid = $1 and function_id >= $2)"

-- | ...then restored from its last value below the cut, if it had one. A
-- key the discarded steps never published is left alone.
rewindRestoreEventsStatement :: Statement.Statement (Text, Int32) Int64
rewindRestoreEventsStatement =
  Statement.preparable sql widCutEncoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.workflow_events (workflow_uuid, key, value, serialization) \
      \select workflow_uuid, key, value, serialization from ( \
      \  select h.workflow_uuid, h.key, h.value, h.serialization, \
      \         row_number() over (partition by h.key order by h.function_id desc) as rn \
      \  from dbos.workflow_events_history h \
      \  where h.workflow_uuid = $1 and h.function_id < $2 \
      \    and h.key in (select key from dbos.workflow_events_history where workflow_uuid = $1 and function_id >= $2) \
      \) latest where rn = 1"

-- | Only the close: every other entry stays where a reader may already
-- have found it, and the replay appends after it.
rewindDeleteStreamCloseStatement :: Statement.Statement (Text, Int32, Text, Text) Int64
rewindDeleteStreamCloseStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "delete from dbos.streams where workflow_uuid = $1 and function_id >= $2 \
      \and value = $3 and serialization = $4"
    encoder =
      contramap (\(wid, _, _, _) -> wid) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, cut, _, _) -> cut) (Encoders.param (Encoders.nonNullable Encoders.int4))
        <> contramap (\(_, _, value, _) -> value) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, serialization) -> serialization) (Encoders.param (Encoders.nonNullable Encoders.text))

-- | The discarded steps and their event history go together.
rewindDeleteStepsStatement :: Statement.Statement (Text, Int32) Int64
rewindDeleteStepsStatement =
  Statement.preparable
    "delete from dbos.operation_outputs where workflow_uuid = $1 and function_id >= $2"
    widCutEncoder
    (Decoders.rowsAffected)

-- | See 'rewindDeleteStepsStatement'.
rewindDeleteHistoryStatement :: Statement.Statement (Text, Int32) Int64
rewindDeleteHistoryStatement =
  Statement.preparable
    "delete from dbos.workflow_events_history where workflow_uuid = $1 and function_id >= $2"
    widCutEncoder
    (Decoders.rowsAffected)

-- | A message consumed below the cut stays consumed, since its recv
-- replays. One still unconsumed goes whenever it was sent, so the replayed
-- recv cannot take a message meant for the run being discarded.
rewindDeleteNotificationsStatement :: Statement.Statement (Text, Int32) Int64
rewindDeleteNotificationsStatement =
  Statement.preparable sql widCutEncoder (Decoders.rowsAffected)
  where
    sql =
      "delete from dbos.notifications where destination_uuid = $1 \
      \and (consumed_by_function_id >= $2 or consumed = false)"

-- | The completed payload goes with the run.
rewindDeleteOutputStatement :: Statement.Statement Text Int64
rewindDeleteOutputStatement =
  Statement.preparable
    "delete from dbos.workflow_output where workflow_uuid = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowsAffected)

-- | Re-enqueues under the same id, guarded on the status read above: if
-- anything moved the row since, the rewind would re-enqueue a workflow in
-- a state it never checked. The timeout is kept so the dequeue derives a
-- fresh deadline.
rewindUpdateStatement :: Statement.Statement (Text, Text, Maybe Text, Maybe Text, Maybe Text, Text) Int64
rewindUpdateStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "update dbos.workflow_status set status = 'ENQUEUED', queue_name = coalesce($3, nullif(queue_name, ''), $6), \
      \queue_partition_key = coalesce($4, nullif(queue_partition_key, '')), \
      \application_version = coalesce($5, application_version), \
      \recovery_attempts = 0, owner_xid = null, \
      \workflow_deadline_epoch_ms = null, deduplication_id = null, \
      \started_at_epoch_ms = null, completed_at = null, \
      \output = null, error = null, updated_at = (extract(epoch from now()) * 1000)::bigint \
      \where workflow_uuid = $1 and status = $2"
    encoder =
      contramap (\(wid, _, _, _, _, _) -> wid) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, status, _, _, _, _) -> status) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, queue, _, _, _) -> queue) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, partitionKey, _, _) -> partitionKey) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, version, _) -> version) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, _, internal) -> internal) (Encoders.param (Encoders.nonNullable Encoders.text))

-- | The sources that exist, so a fork can report the rest.
existingSourcesStatement :: Statement.Statement [Text] [Text]
existingSourcesStatement =
  Statement.preparable
    "select workflow_uuid from dbos.workflow_status where workflow_uuid = any($1)"
    (Encoders.param (Encoders.nonNullable textArray))
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))
  where
    textArray = Encoders.foldableArray (Encoders.nonNullable Encoders.text)

-- | The fork rows: queued, inheriting the source's identity, pointed back
-- at the source, on the source's queue unless told otherwise. The input
-- travels separately, into @workflow_input@, so readers find it where they
-- look first.
forkInsertStatement :: Statement.Statement ([Text], [Text], [Int32], Maybe Text, Maybe Text, Maybe Text, Maybe Int64, Maybe Text, Text) Int64
forkInsertStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.workflow_status (workflow_uuid, status, name, class_name, config_name, \
      \application_version, application_id, authenticated_user, authenticated_roles, \
      \assumed_role, serialization, request, queue_name, \
      \queue_partition_key, priority, forked_from, attributes, workflow_timeout_ms, application_name) \
      \select m.fork_id, 'ENQUEUED', w.name, w.class_name, w.config_name, \
      \  coalesce($4, w.application_version), w.application_id, w.authenticated_user, \
      \  w.authenticated_roles, w.assumed_role, w.serialization, w.request, \
      \  coalesce($5, nullif(w.queue_name, ''), $9), \
      \  coalesce($6, nullif(w.queue_partition_key, '')), coalesce(w.priority, 0), \
      \  w.workflow_uuid, w.attributes, $7, coalesce(w.application_name, $8) \
      \from unnest($1::text[], $2::text[], $3::int4[]) as m(source_id, fork_id, start_step) \
      \join dbos.workflow_status w on w.workflow_uuid = m.source_id"
    textArray = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    int4Array = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.int4)))
    encoder =
      contramap (\(a, _, _, _, _, _, _, _, _) -> a) textArray
        <> contramap (\(_, b, _, _, _, _, _, _, _) -> b) textArray
        <> contramap (\(_, _, c, _, _, _, _, _, _) -> c) int4Array
        <> contramap (\(_, _, _, d, _, _, _, _, _) -> d) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, e, _, _, _, _) -> e) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, _, f, _, _, _) -> f) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, _, _, g, _, _) -> g) (Encoders.param (Encoders.nullable Encoders.int8))
        <> contramap (\(_, _, _, _, _, _, _, h, _) -> h) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, _, _, _, _, i) -> i) (Encoders.param (Encoders.nonNullable Encoders.text))

-- | Copies each fork's input under the fork's id, reading it the way
-- every reader reads it: the payload table first, the legacy column for a
-- source written before migration 109. An upsert for the same orphaned-row
-- reason the init write is. Mirrors the oracle's fork input copy.
forkCopyInputStatement :: Statement.Statement ([Text], [Text]) Int64
forkCopyInputStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.workflow_input (workflow_uuid, inputs) \
      \select m.fork_id, coalesce(i.inputs, w.inputs) \
      \from unnest($1::text[], $2::text[]) as m(source_id, fork_id) \
      \join dbos.workflow_status w on w.workflow_uuid = m.source_id \
      \left join dbos.workflow_input i on i.workflow_uuid = m.source_id \
      \on conflict (workflow_uuid) do update set inputs = excluded.inputs"
    textArray = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    encoder =
      contramap fst textArray
        <> contramap snd textArray

-- | Marks the sources as forked from, which is what a later fork walks.
markForkedFromStatement :: Statement.Statement [Text] Int64
markForkedFromStatement =
  Statement.preparable
    "update dbos.workflow_status set was_forked_from = true where workflow_uuid = any($1)"
    (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
    (Decoders.rowsAffected)

forkInsertParams :: ForkParams -> ([Text], [Text], [Int32], Maybe Text, Maybe Text, Maybe Text, Maybe Int64, Maybe Text, Text)
forkInsertParams params =
  ( params.forkSources,
    params.forkIds,
    params.forkSteps,
    params.forkAppVersion,
    params.forkQueue,
    params.forkPartitionKey,
    params.forkTimeoutMs,
    params.forkAppName,
    params.forkInternalQueue
  )

forkCopyStepsParams :: ForkParams -> ([Text], [Text], [Int32], [Text], [Text], Maybe Text)
forkCopyStepsParams params =
  ( params.forkSources,
    params.forkIds,
    params.forkSteps,
    params.forkReplaceFrom,
    params.forkReplaceTo,
    params.forkAppName
  )

forkCopyTripleParams :: ForkParams -> ([Text], [Text], [Int32])
forkCopyTripleParams params = (params.forkSources, params.forkIds, params.forkSteps)

-- | Copies the source's steps before the start step, replacing child
-- references the caller asked to replace.
forkCopyStepsStatement :: Statement.Statement ([Text], [Text], [Int32], [Text], [Text], Maybe Text) Int64
forkCopyStepsStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.operation_outputs (workflow_uuid, function_id, output, error, \
      \serialization, function_name, child_workflow_id, started_at_epoch_ms, \
      \completed_at_epoch_ms, application_name) \
      \select m.fork_id, o.function_id, o.output, o.error, o.serialization, o.function_name, \
      \  coalesce(r.replacement, o.child_workflow_id), o.started_at_epoch_ms, \
      \  o.completed_at_epoch_ms, coalesce(w.application_name, $6) \
      \from unnest($1::text[], $2::text[], $3::int4[]) as m(source_id, fork_id, start_step) \
      \join dbos.operation_outputs o on o.workflow_uuid = m.source_id and o.function_id < m.start_step \
      \join dbos.workflow_status w on w.workflow_uuid = m.source_id \
      \left join unnest($4::text[], $5::text[]) as r(original, replacement) on r.original = o.child_workflow_id"
    textArray = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    int4Array = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.int4)))
    encoder =
      contramap (\(a, _, _, _, _, _) -> a) textArray
        <> contramap (\(_, b, _, _, _, _) -> b) textArray
        <> contramap (\(_, _, c, _, _, _) -> c) int4Array
        <> contramap (\(_, _, _, d, _, _) -> d) textArray
        <> contramap (\(_, _, _, _, e, _) -> e) textArray
        <> contramap (\(_, _, _, _, _, f) -> f) (Encoders.param (Encoders.nullable Encoders.text))

-- | Copies the per-step event history forward.
forkCopyHistoryStatement :: Statement.Statement ([Text], [Text], [Int32]) Int64
forkCopyHistoryStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.workflow_events_history (workflow_uuid, function_id, key, value, serialization) \
      \select m.fork_id, h.function_id, h.key, h.value, h.serialization \
      \from unnest($1::text[], $2::text[], $3::int4[]) as m(source_id, fork_id, start_step) \
      \join dbos.workflow_events_history h on h.workflow_uuid = m.source_id and h.function_id < m.start_step"
    textArray = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    int4Array = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.int4)))
    encoder =
      contramap (\(a, _, _) -> a) textArray
        <> contramap (\(_, b, _) -> b) textArray
        <> contramap (\(_, _, c) -> c) int4Array

-- | Copies the latest event per key, which is what a reader sees.
forkCopyEventsStatement :: Statement.Statement ([Text], [Text], [Int32]) Int64
forkCopyEventsStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.workflow_events (workflow_uuid, key, value, serialization) \
      \select fork_id, key, value, serialization from ( \
      \  select m.fork_id, h.key, h.value, h.serialization, \
      \    row_number() over (partition by m.fork_id, h.key order by h.function_id desc) as rn \
      \  from unnest($1::text[], $2::text[], $3::int4[]) as m(source_id, fork_id, start_step) \
      \  join dbos.workflow_events_history h on h.workflow_uuid = m.source_id and h.function_id < m.start_step \
      \) latest where rn = 1"
    textArray = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    int4Array = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.int4)))
    encoder =
      contramap (\(a, _, _) -> a) textArray
        <> contramap (\(_, b, _) -> b) textArray
        <> contramap (\(_, _, c) -> c) int4Array

-- | Copies stream entries forward. Streams are otherwise deferred, but a
-- fork's copy is independent of the stream methods and keeps fork fidelity.
forkCopyStreamsStatement :: Statement.Statement ([Text], [Text], [Int32]) Int64
forkCopyStreamsStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.streams (workflow_uuid, function_id, key, value, serialization, \"offset\") \
      \select m.fork_id, s.function_id, s.key, s.value, s.serialization, s.\"offset\" \
      \from unnest($1::text[], $2::text[], $3::int4[]) as m(source_id, fork_id, start_step) \
      \join dbos.streams s on s.workflow_uuid = m.source_id and s.function_id < m.start_step"
    textArray = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    int4Array = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.int4)))
    encoder =
      contramap (\(a, _, _) -> a) textArray
        <> contramap (\(_, b, _) -> b) textArray
        <> contramap (\(_, _, c) -> c) int4Array

-- | The fork points of a batch, one row per source: the last step, or the
-- last failure with the last step as its fallback. Mirrors
-- @resolve_fork_points_on@ (the caller resolves, the oracle resolves inside
-- its transaction).
forkPointsStatement :: Text -> Statement.Statement ([Text], Maybe Text) [(Text, Int32)]
forkPointsStatement aggregate =
  Statement.preparable
    ( "select workflow_uuid, "
        <> aggregate
        <> " as start_step from dbos.operation_outputs "
        <> "where workflow_uuid = any($1) and ($2::text is null or function_name = $2) "
        <> "group by workflow_uuid"
    )
    encoder
    ( Decoders.rowList
        ( (,)
            <$> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nonNullable Decoders.int4)
        )
    )
  where
    encoder =
      contramap fst (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap snd (Encoders.param (Encoders.nullable Encoders.text))

-- | Releases every delayed workflow whose time has come: a sweep, scoped
-- to the handle's own application plus the unclaimed rows. Clearing the
-- debounce key belongs here rather than in a second statement — once
-- released the workflow is committed to running, and a later debounce with
-- the same key must start a fresh workflow. Mirrors
-- @transition_delayed_workflows@.
transitionDelayedSession :: Maybe Text -> Session.Session Int64
transitionDelayedSession applicationName =
  sqlExecTypedSession [typedSql|
    update dbos.workflow_status
    set status = 'ENQUEUED',
      updated_at = (extract(epoch from now()) * 1000)::bigint,
      deduplication_id = case when is_debounced then null else deduplication_id end
    where status = 'DELAYED' and delay_until_epoch_ms <= (extract(epoch from now()) * 1000)::bigint
      and (${applicationName}::text is null
           or application_name = ${applicationName}
           or application_name is null)
  |]

-- | Cancels the ids that are still live, releasing what a cancelled
-- workflow should not hold. The terminal-status guard is what makes
-- cancellation safe to repeat. The queue is kept so a later resume finds
-- where it came from. Mirrors @cancel_batch@.
cancelBatchStatement :: Statement.Statement [Text] [Text]
cancelBatchStatement =
  Statement.preparable
    "update dbos.workflow_status \
    \set status = 'CANCELLED', \
    \  owner_xid = null, \
    \  deduplication_id = null, \
    \  started_at_epoch_ms = null, \
    \  updated_at = (extract(epoch from now()) * 1000)::bigint, \
    \  completed_at = (extract(epoch from now()) * 1000)::bigint \
    \where workflow_uuid = any($1) \
    \  and status not in ('SUCCESS', 'ERROR', 'CANCELLED') \
    \returning workflow_uuid"
    (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

cancelBatchSession :: [Text] -> Session.Session [Text]
cancelBatchSession workflowIds = Session.statement workflowIds cancelBatchStatement

-- | The direct children of any of these workflows, one level out.
directChildrenStatement :: Statement.Statement [Text] [Text]
directChildrenStatement =
  Statement.preparable
    "select workflow_uuid from dbos.workflow_status where parent_workflow_id = any($1)"
    (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | The parent a workflow names, for the ancestry walk a cascade refusal
-- names the tree with.
workflowParentStatement :: Statement.Statement Text (Maybe (Maybe Text))
workflowParentStatement =
  Statement.preparable
    "select parent_workflow_id from dbos.workflow_status where workflow_uuid = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe (Decoders.column (Decoders.nullable Decoders.text)))

-- | Cancels one workflow if the database's clock says its deadline has
-- passed. The timer that fired was measured on that same clock, so the two
-- normally agree; the test is what keeps a timer that fires a moment early,
-- inside a reading's millisecond, from cancelling a workflow early. Mirrors
-- @cancel_if_timed_out@ (the set and the test are the sweep's, so the two
-- can never disagree).
cancelIfTimedOutStatement :: Text -> Maybe Text -> Statement.Statement () Int64
cancelIfTimedOutStatement workflowId ownerXid =
  sqlExecTypedStatement [typedSql|
    update dbos.workflow_status
    set status = 'CANCELLED',
      owner_xid = null,
      deduplication_id = null,
      started_at_epoch_ms = null,
      updated_at = (extract(epoch from now()) * 1000)::bigint,
      completed_at = (extract(epoch from now()) * 1000)::bigint
    where workflow_uuid = ${workflowId}
      and owner_xid is not distinct from ${ownerXid}
      and status in ('PENDING', 'ENQUEUED', 'DELAYED')
      and workflow_deadline_epoch_ms is not null
      and workflow_deadline_epoch_ms <= (extract(epoch from now()) * 1000)::bigint
  |]

-- | The timeout sweep: cancels a batch of this application's unsettled
-- workflows whose deadline has passed, whoever owns them. One UPDATE over a
-- locked sub-select, oldest deadline first, so a backlog drains in deadline
-- order and concurrent sweeps skip each other's rows. The statuses are
-- spelled into the SQL, not bound: a generic plan cannot prove the partial
-- deadline index's predicate (migration 122) with a bound list, and the
-- sweep would scan the table. @Nothing@ matches every application plus the
-- unclaimed rows. Mirrors @cancel_timed_out_workflows@.
cancelTimedOutWorkflowsSession :: Maybe Text -> Int64 -> Session.Session [Text]
cancelTimedOutWorkflowsSession applicationName limit =
  map unwrapId
    <$> sqlQueryTypedSession [typedSql|
      update dbos.workflow_status
      set status = 'CANCELLED',
        owner_xid = null,
        deduplication_id = null,
        started_at_epoch_ms = null,
        updated_at = (extract(epoch from now()) * 1000)::bigint,
        completed_at = (extract(epoch from now()) * 1000)::bigint
      where workflow_uuid in (
        select workflow_uuid from dbos.workflow_status
        where status in ('PENDING', 'ENQUEUED', 'DELAYED')
          and workflow_deadline_epoch_ms is not null
          and workflow_deadline_epoch_ms <= (extract(epoch from now()) * 1000)::bigint
          and (${applicationName}::text is null
               or application_name = ${applicationName}
               or application_name is null)
        order by workflow_deadline_epoch_ms
        limit ${limit}
        for update skip locked)
      returning workflow_uuid
    |]

-- | Parks the named workflows that are past their recovery budget: only
-- PENDING rows at or above the attempt floor move, so a row that settled
-- (or was reset) meanwhile is left alone. Mirrors @dead_letter_workflows@.
deadLetterWorkflowsSession :: [Text] -> Int64 -> Session.Session [Text]
deadLetterWorkflowsSession workflowIds minRecoveryAttempts =
  map unwrapId
    <$> sqlQueryTypedSession [typedSql|
      update dbos.workflow_status
      set status = 'MAX_RECOVERY_ATTEMPTS_EXCEEDED',
        owner_xid = null,
        deduplication_id = null,
        started_at_epoch_ms = null,
        updated_at = (extract(epoch from now()) * 1000)::bigint,
        completed_at = (extract(epoch from now()) * 1000)::bigint
      where workflow_uuid = any(${workflowIds})
        and status = 'PENDING'
        and recovery_attempts >= ${minRecoveryAttempts}
      returning workflow_uuid
    |]

-- | Which of these ids exist, so a resume can report the rest as missing.
-- The statement form runs inside the same transaction as the resume, so a
-- row deleted between the two cannot be reported as resumed.
existingWorkflowsStatement :: Statement.Statement [Text] [Text]
existingWorkflowsStatement =
  Statement.preparable
    "select workflow_uuid from dbos.workflow_status where workflow_uuid = any($1)"
    (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

existingWorkflowsSession :: [Text] -> Session.Session [Text]
existingWorkflowsSession workflowIds = Session.statement workflowIds existingWorkflowsStatement

-- | Resumes the ids that have not finished: the status guard leaves a
-- success or an error alone rather than overwriting its result. Mirrors
-- @resume_workflows@.
resumeWorkflowsStatement :: Statement.Statement ([Text], Maybe Text, Maybe Text, Text) [Text]
resumeWorkflowsStatement =
  Statement.preparable
    "update dbos.workflow_status \
    \set status = 'ENQUEUED', \
    \  queue_name = coalesce($2, nullif(queue_name, ''), $4), \
    \  queue_partition_key = coalesce($3, nullif(queue_partition_key, '')), \
    \  recovery_attempts = 0, \
    \  workflow_deadline_epoch_ms = null, \
    \  owner_xid = null, \
    \  deduplication_id = null, \
    \  started_at_epoch_ms = null, \
    \  completed_at = null, \
    \  updated_at = (extract(epoch from now()) * 1000)::bigint \
    \where workflow_uuid = any($1) and status not in ('SUCCESS', 'ERROR') \
    \returning workflow_uuid"
    ( contramap (\(ids, _, _, _) -> ids) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, queue, _, _) -> queue) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, partition, _) -> partition) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, internal) -> internal) (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

resumeWorkflowsSession :: [Text] -> Maybe Text -> Maybe Text -> Text -> Session.Session [Text]
resumeWorkflowsSession workflowIds queue partition internal = Session.statement (workflowIds, queue, partition, internal) resumeWorkflowsStatement

-- | Deletes the ids, whatever their status. Mirrors @delete_workflows@.
deleteWorkflowsSession :: [Text] -> Session.Session Int64
deleteWorkflowsSession workflowIds =
  Session.statement workflowIds deleteWorkflowsStatement

-- | Removes workflows' payload rows and steps with their status rows, in one
-- statement: none of the three tables cascades from @workflow_status@ any
-- more — the payload tables never had a key to it, and migration 112 dropped
-- the steps' — so the status delete no longer takes them with it.
-- Notifications, events, their history and streams still declare
-- @ON DELETE CASCADE@, and go with the row. Mirrors the oracle's delete
-- transaction, which names the same four deletes.
deleteWorkflowsStatement :: Statement.Statement [Text] Int64
deleteWorkflowsStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "with del_input as (delete from dbos.workflow_input where workflow_uuid = any($1)), \
      \del_output as (delete from dbos.workflow_output where workflow_uuid = any($1)), \
      \del_steps as (delete from dbos.operation_outputs where workflow_uuid = any($1)) \
      \delete from dbos.workflow_status where workflow_uuid = any($1)"
    encoder = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))

-- | Everything @recv@'s taking transaction binds.
data RecvParams = RecvParams
  { recvWorkflowId  :: Text,
    recvStepId      :: Int,
    recvTopic       :: Text,
    recvStartedAt   :: Int64,
    recvCompletedAt :: Int64,
    recvAppName     :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Whether something is waiting for this workflow and topic: a yes/no
-- question, bounded so a producer outrunning its consumer does not ship a
-- row per waiting message once per interval. Mirrors the oracle's probe.
recvProbeSession :: Text -> Text -> Session.Session Bool
recvProbeSession workflowId topic =
  Session.statement (workflowId, topic) recvProbeStatement

recvProbeStatement :: Statement.Statement (Text, Text) Bool
recvProbeStatement =
  Statement.preparable sql encoder decoder
  where
    sql =
      "select 1 from dbos.notifications \
      \where destination_uuid = $1 and topic = $2 and consumed = false limit 1"
    encoder = contramap fst textParam <> contramap snd textParam
    textParam = Encoders.param (Encoders.nonNullable Encoders.text)
    decoder = fmap (maybe False (const True)) (Decoders.rowMaybe (Decoders.column (Decoders.nonNullable Decoders.int4)))

-- | One take: lock the row, adopt a recorded step, else consume. Takes
-- the oldest waiting message and records the step in one commit — and it
-- has to be one: a message taken but not recorded is gone, marked
-- consumed, so a replay would report a timeout for a message that reached
-- nobody. An empty take with time left records nothing (the caller rolls
-- this transaction back and waits on); only a take at or past the
-- deadline records the absence, through the same record the took path
-- writes. A rival's record is adopted; a conflict on the record rolls the
-- consumption back with it. Mirrors @recv@'s closing transaction.
recvTx :: Maybe Text -> Bool -> RecvParams -> Tx.Transaction RecvTxResult
recvTx executorId deadlinePassed params = do
  existing <- Tx.statement (params.recvWorkflowId, params.recvStepId) checkStepStatement
  case existing of
    Just row | row.stepCheckStepId /= Nothing -> pure (RecvAdopted row)
    _ -> do
      taken <- Tx.statement (params.recvWorkflowId, params.recvTopic, params.recvStepId) consumeStatement
      case taken of
        Just message -> record (RecvTook message) (recvStepRecord params (Just message))
        -- The absence is recorded in the same transaction as the empty
        -- take when the deadline has passed, so a rival's record cannot
        -- slip between them. Mirrors the oracle's take-inside-the-wait
        -- transaction.
        Nothing
          | deadlinePassed -> record RecvTimedOut (recvStepRecord params Nothing)
          -- Explicit, so the owner check's row lock goes now rather than
          -- whenever the connection is next used: nothing was written, so
          -- aborting changes nothing but the lock's release.
          | otherwise -> Tx.condemn >> pure RecvMissed
  where
    -- A stored completion that is ours is what proves this execution won
    -- the checkpoint; a different one is a rival's record, reported as
    -- nondeterminism. Mirrors the oracle's @RETURNING completed_at@
    -- comparison.
    record answer recordParams = do
      stored <- Tx.statement () (recordStepStatement recordParams)
      if stored == Just params.recvCompletedAt
        then do
          claimExecutorTx executorId params.recvWorkflowId
          pure answer
        else Tx.condemn >> pure RecvNondeterministic

-- | The step a @recv@ writes: the message's own payload under the sender's
-- own format, and a @NULL@ output when the wait timed out.
recvStepRecord :: RecvParams -> Maybe EncodedValueRaw -> RecordStepParams
recvStepRecord params taken =
  RecordStepParams
    { recordStepWorkflowId = params.recvWorkflowId,
      recordStepStepId = params.recvStepId,
      recordStepStepName = recvStepName,
      recordStepOutput = (.encodedRawValue) <$> taken,
      recordStepError = Nothing,
      recordStepSerialization = taken >>= (.encodedRawSerialization),
      recordStepStartedAt = Just params.recvStartedAt,
      recordStepCompletedAt = Just params.recvCompletedAt,
      recordStepAppName = params.recvAppName,
      recordStepChildWorkflowId = Nothing
    }

-- | Marks the oldest waiting message consumed and returns it. The outer
-- @consumed = FALSE@ is not a restatement of the subquery: at read
-- committed two receivers resolve the same message, and the loser
-- re-evaluates this predicate against the winner's committed row and
-- matches nothing. Mirrors the oracle's consume.
consumeStatement :: Statement.Statement (Text, Text, Int) (Maybe EncodedValueRaw)
consumeStatement =
  Statement.preparable sql encoder decoder
  where
    sql =
      "update dbos.notifications set consumed = true, consumed_by_function_id = $3 \
      \where message_uuid = ( \
      \    select message_uuid from dbos.notifications \
      \    where destination_uuid = $1 and topic = $2 and consumed = false \
      \    order by created_at_epoch_ms asc limit 1 \
      \) and consumed = false \
      \returning message, serialization"
    encoder = contramap (\(wid, _, _) -> wid) textParam <> contramap (\(_, topic, _) -> topic) textParam <> contramap (\(_, _, step) -> fromIntegral step) stepParam
    textParam = Encoders.param (Encoders.nonNullable Encoders.text)
    stepParam = Encoders.param (Encoders.nonNullable Encoders.int4)
    decoder =
      Decoders.rowMaybe
        ( EncodedValueRaw
            <$> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
        )

-- | Everything a send's transaction binds: one row per recipient (the
-- destination, its topic sentinel, the payload, the scoped message id), the
-- serialization, and — when a workflow is sending — the step that records
-- it.
data SendMessagesParams = SendMessagesParams
  { sendParamsDestinations  :: [Text],
    sendParamsTopics        :: [Text],
    sendParamsPayloads      :: [Text],
    sendParamsMessageIds    :: [Text],
    sendParamsSerialization :: Maybe Text,
    sendParamsStep          :: Maybe SendStep
  }
  deriving stock (Eq, Show)

-- | The step a send records, when a workflow is sending.
data SendStep = SendStep
  { sendStepWorkflowId  :: Text,
    sendStepStepId      :: Int,
    sendStepName        :: Text,
    sendStepStartedAt   :: Int64,
    sendStepCompletedAt :: Int64,
    sendStepAppName     :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Delivers one batch of messages, as one commit with its step record: a
-- step committed without its messages would make a replay skip a send that
-- never happened. A replay writes nothing, and a duplicate message id is
-- discarded (@DO NOTHING@), which is what makes a re-send idempotent.
-- Mirrors @deliver@ (the fork fan-out is deferred: @send_to_forks@ is
-- refused until @descendant_forks@ lands).
--
-- A named caller is verified first, through the shared 'checkCallerStep':
-- a step already recorded under the send's own name is the replay, while a
-- position holding another name (the workflow's code changed between runs)
-- is refused with 'UnexpectedStep' rather than delivered. 'CallerRefused'
-- condemns, rolling the transaction back — the caller may have written in
-- the same transaction, as the client's own send does.
sendMessagesTx :: Maybe Text -> SendMessagesParams -> Tx.Transaction (Either Error ())
sendMessagesTx executorId params = do
  verdict <- case params.sendParamsStep of
    Nothing -> pure CallerAbsent
    Just step -> checkCallerStepUnfenced step.sendStepName (Just (step.sendStepWorkflowId, step.sendStepStepId))
  case verdict of
    CallerRefused err -> Tx.condemn >> pure (Left err)
    CallerReplayed _ -> pure (Right ())
    _ -> do
      if null params.sendParamsDestinations
        then pure ()
        else void (Tx.statement (params.sendParamsDestinations, params.sendParamsTopics, params.sendParamsPayloads, params.sendParamsMessageIds, params.sendParamsSerialization) sendInsertStatement)
      case params.sendParamsStep of
        Nothing   -> pure ()
        Just step -> do
          void (Tx.statement () (recordStepStatement (sendStepRecord step)))
          claimExecutorTx executorId step.sendStepWorkflowId
      pure (Right ())

-- | The step a send records: a void success under the send's own name.
sendStepRecord :: SendStep -> RecordStepParams
sendStepRecord step =
  RecordStepParams
    { recordStepWorkflowId = step.sendStepWorkflowId,
      recordStepStepId = step.sendStepStepId,
      recordStepStepName = step.sendStepName,
      recordStepOutput = Nothing,
      recordStepError = Nothing,
      recordStepSerialization = Just portableJsonSerialization,
      recordStepStartedAt = Just step.sendStepStartedAt,
      recordStepCompletedAt = Just step.sendStepCompletedAt,
      recordStepAppName = step.sendStepAppName,
      recordStepChildWorkflowId = Nothing
    }

-- | The batched insert: one statement for the whole batch, so it is
-- all-or-nothing, and @ON CONFLICT (message_uuid) DO NOTHING@ so a resend
-- under the same idempotency key is a no-op. The foreign key on the
-- destination is what catches an address that does not exist. Mirrors the
-- oracle's @unnest@ insert.
sendInsertStatement :: Statement.Statement ([Text], [Text], [Text], [Text], Maybe Text) Int64
sendInsertStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.notifications (destination_uuid, topic, message, message_uuid, serialization) \
      \select * from unnest($1::text[], $2::text[], $3::text[], $4::text[]) as m(destination_uuid, topic, message, message_uuid), \
      \(select $5::text) as s(serialization) \
      \on conflict (message_uuid) do nothing"
    textArray = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    encoder =
      contramap (\(a, _, _, _, _) -> a) textArray
        <> contramap (\(_, b, _, _, _) -> b) textArray
        <> contramap (\(_, _, c, _, _) -> c) textArray
        <> contramap (\(_, _, _, d, _) -> d) textArray
        <> contramap (\(_, _, _, _, e) -> e) (Encoders.param (Encoders.nullable Encoders.text))

-- | Everything @set_event@ binds inside its transaction: the workflow, the
-- step it is recorded under, and the value.
data SetEventParams = SetEventParams
  { setEventWorkflowId    :: Text,
    setEventStepId        :: Int,
    setEventKey           :: Text,
    setEventValue         :: Text,
    setEventSerialization :: Maybe Text,
    setEventStartedAt     :: Int64,
    setEventCompletedAt   :: Int64,
    setEventAppName       :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Publishes an event, as one commit with its step record. The check is
-- the replay gate: a row already at this step means the event was published
-- before, and the transaction writes nothing. Returns the row the check
-- found, if any, so the caller can tell a replay from a cancellation or a
-- renamed step. Mirrors @set_event@'s transaction (the notifier's wakeup is
-- omitted: polling-only, ADR-0010).
setEventTx :: Maybe Text -> SetEventParams -> Tx.Transaction (Maybe StepCheckRaw)
setEventTx executorId params = do
  existing <- Tx.statement (params.setEventWorkflowId, params.setEventStepId) checkStepStatement
  case existing of
    -- A row exists whenever the workflow does (the join's outer table), so
    -- only a recorded step is a replay.
    Just row | row.stepCheckStepId /= Nothing -> pure (Just row)
    _ -> do
      Tx.statement () (eventUpsertStatement params.setEventWorkflowId params.setEventKey params.setEventValue params.setEventSerialization)
      Tx.statement () (eventHistoryUpsertStatement params.setEventWorkflowId params.setEventStepId params.setEventKey params.setEventValue params.setEventSerialization)
      Tx.statement () (recordStepStatement (setEventStepRecord params))
      claimExecutorTx executorId params.setEventWorkflowId
      pure Nothing

-- | The current value of a key, which is what a reader sees. Mirrors the
-- oracle's events upsert.
eventUpsertStatement :: Text -> Text -> Text -> Maybe Text -> Statement.Statement () Int64
eventUpsertStatement workflowId key value serialization =
  sqlExecTypedStatement [typedSql|
    insert into dbos.workflow_events (workflow_uuid, key, value, serialization)
    values (${workflowId}, ${key}, ${value}, ${serialization})
    on conflict (workflow_uuid, key) do update
    set value = excluded.value, serialization = excluded.serialization
  |]

-- | The per-step history, which is what a fork copies forward. Mirrors the
-- oracle's history upsert.
eventHistoryUpsertStatement :: Text -> Int -> Text -> Text -> Maybe Text -> Statement.Statement () Int64
eventHistoryUpsertStatement workflowId stepId key value serialization =
  sqlExecTypedStatement [typedSql|
    insert into dbos.workflow_events_history (workflow_uuid, function_id, key, value, serialization)
    values (${workflowId}, ${stepId}, ${key}, ${value}, ${serialization})
    on conflict (workflow_uuid, key, function_id) do update
    set value = excluded.value, serialization = excluded.serialization
  |]

-- | The step record a @set_event@ writes: a void success under the
-- @DBOS.set_event@ name, carrying the timing fixed outside the retry.
setEventStepRecord :: SetEventParams -> RecordStepParams
setEventStepRecord params =
  RecordStepParams
    { recordStepWorkflowId = params.setEventWorkflowId,
      recordStepStepId = params.setEventStepId,
      recordStepStepName = setEventStepName,
      recordStepOutput = Nothing,
      recordStepError = Nothing,
      recordStepSerialization = Just portableJsonSerialization,
      recordStepStartedAt = Just params.setEventStartedAt,
      recordStepCompletedAt = Just params.setEventCompletedAt,
      recordStepAppName = params.setEventAppName,
      recordStepChildWorkflowId = Nothing
    }

-- | An event's stored value and format, as a reader takes it.
data EventValueRaw = EventValueRaw
  { eventRawValue         :: Text,
    eventRawSerialization :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Reads a key's current value, or nothing if it has not been published.
-- The pass that finds a row is the one that answers the call, so a miss
-- carries nothing back. Mirrors the oracle's @get_event@ select.
eventValueSession :: Text -> Text -> Session.Session (Maybe EventValueRaw)
eventValueSession workflowId key =
  fmap (fmap toRaw . listToMaybe) (sqlQueryTypedSession [typedSql|
    select value, serialization
    from dbos.workflow_events
    where workflow_uuid = ${workflowId} and key = ${key}
  |])
  where
    toRaw row = EventValueRaw row.value row.serialization

-- | Everything @get_event@'s recording transaction binds: whose step records
-- the answer, what was found, and the timing fixed outside the retry.
data GetEventRecordParams = GetEventRecordParams
  { getEventRecordWorkflowId    :: Text,
    getEventRecordStepId        :: Int,
    getEventRecordOutput        :: Maybe Text,
    getEventRecordSerialization :: Maybe Text,
    getEventRecordStartedAt     :: Int64,
    getEventRecordCompletedAt   :: Int64,
    getEventRecordAppName       :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Records the answer a caller-less wait found, as one commit with the
-- check that makes it safe: the wait between the opening check and this one
-- is exactly when another execution would have recorded its own answer, so
-- a rival's record is adopted rather than overwritten. Returns the row the
-- check found, if any. Mirrors @get_event@'s closing transaction.
getEventRecordTx :: Maybe Text -> GetEventRecordParams -> Tx.Transaction (Maybe StepCheckRaw)
getEventRecordTx executorId params = do
  existing <- Tx.statement (params.getEventRecordWorkflowId, params.getEventRecordStepId) checkStepStatement
  case existing of
    Just row | row.stepCheckStepId /= Nothing -> pure (Just row)
    _ -> do
      Tx.statement () (recordStepStatement (getEventStepRecord params))
      claimExecutorTx executorId params.getEventRecordWorkflowId
      pure Nothing

-- | The step record a @get_event@ writes: the value it saw under the value's
-- own format, and a @NULL@ output when the wait timed out — which is how
-- every implementation spells "there was nothing".
getEventStepRecord :: GetEventRecordParams -> RecordStepParams
getEventStepRecord params =
  RecordStepParams
    { recordStepWorkflowId = params.getEventRecordWorkflowId,
      recordStepStepId = params.getEventRecordStepId,
      recordStepStepName = getEventStepName,
      recordStepOutput = params.getEventRecordOutput,
      recordStepError = Nothing,
      recordStepSerialization = params.getEventRecordSerialization,
      recordStepStartedAt = Just params.getEventRecordStartedAt,
      recordStepCompletedAt = Just params.getEventRecordCompletedAt,
      recordStepAppName = params.getEventRecordAppName,
      recordStepChildWorkflowId = Nothing
    }

-- | Moves a delayed workflow's release time. The @status = 'DELAYED'@ guard
-- is the point: a released workflow is running or queued, and pushing its
-- delay out would not recall it. A relative delay resolves in SQL against
-- the database clock the release sweep compares it with, as on
-- @init_workflow@; an absolute one is written as given. Exactly one of the
-- two is bound. Mirrors @set_workflow_delay@.
-- | Whether the caller still owns its own workflow row. A missing row or a
-- null owner is a conflict: the fence must not pass without proof.
callerOwnerSession :: Text -> Text -> Session.Session [Maybe Bool]
callerOwnerSession workflowId owner =
  sqlQueryTypedSession [typedSql|
    select owner_xid = ${owner} from dbos.workflow_status where workflow_uuid = ${workflowId}
  |]

setWorkflowDelaySession :: Text -> Maybe Int64 -> Maybe Int64 -> Session.Session Int64
setWorkflowDelaySession workflowId delayMs delayUntil =
  sqlExecTypedSession [typedSql|
    update dbos.workflow_status
    set delay_until_epoch_ms = case when ${delayMs}::bigint is null then ${delayUntil} else case when (extract(epoch from now()) * 1000)::bigint > 9223372036854775807 - (${delayMs}::bigint) then 9223372036854775807 else (extract(epoch from now()) * 1000)::bigint + (${delayMs}::bigint) end end,
      updated_at = (extract(epoch from now()) * 1000)::bigint
    where workflow_uuid = ${workflowId} and status = 'DELAYED'
  |]

-- | Returns a queued workflow to its queue: the @queue_name IS NOT NULL@
-- guard is what makes this a return rather than an enqueue, since a workflow
-- that never came from a queue has none to go back to. Mirrors
-- @clear_queue_assignment@.
clearQueueAssignmentSession :: Text -> Session.Session Int64
clearQueueAssignmentSession workflowId =
  sqlExecTypedSession [typedSql|
    update dbos.workflow_status
    set started_at_epoch_ms = null,
      status = 'ENQUEUED',
      updated_at = (extract(epoch from now()) * 1000)::bigint
    where workflow_uuid = ${workflowId} and queue_name is not null and status = 'PENDING'
  |]

-- | Replaces a workflow's attributes. Mirrors @update_workflow_attributes@.
updateWorkflowAttributesSession :: Text -> Maybe Text -> Session.Session Int64
updateWorkflowAttributesSession workflowId attributes =
  sqlExecTypedSession [typedSql|
    update dbos.workflow_status
    set attributes = ${attributes}::text::jsonb,
      updated_at = (extract(epoch from now()) * 1000)::bigint
    where workflow_uuid = ${workflowId}
  |]

-- | Merges keys into a workflow's attributes. Read and written in the one
-- statement, so a concurrent merge either lands first and is merged into,
-- or waits on the row lock and merges into this one. Anything that is not
-- an object counts as an empty one, as Python's merge does. Mirrors the
-- oracle's merge arm of @update_workflow_attributes@.
mergeWorkflowAttributesSession :: Text -> Text -> Session.Session Int64
mergeWorkflowAttributesSession workflowId attributes =
  sqlExecTypedSession [typedSql|
    update dbos.workflow_status
    set attributes = (case when jsonb_typeof(attributes) = 'object' then attributes else '{}'::jsonb end || ${attributes}::text::jsonb),
      updated_at = (extract(epoch from now()) * 1000)::bigint
    where workflow_uuid = ${workflowId}
  |]

-- | The recovery sweep: pending workflows owned by the given executors, at
-- the given version, are enqueued onto the recovery queue. @NULLIF@ covers
-- rows an older implementation wrote, where "not queued" is the empty
-- string; @started_at_epoch_ms@ is cleared because the row has not started.
-- @owner_xid@ is cleared with it: the dead run no longer owns the row, and
-- its next write must be refused by the owner check until the dequeue claim
-- writes its own token. The application scope is the handle's own plus the
-- unclaimed rows. Mirrors @reenqueue_for_recovery@.
reenqueueForRecoverySession :: Text -> [Text] -> Text -> Maybe Text -> Session.Session [Text]
reenqueueForRecoverySession recoveryQueue executorIds applicationVersion applicationName =
  map unwrapId
    <$> sqlQueryTypedSession [typedSql|
      update dbos.workflow_status
      set status = 'ENQUEUED',
        started_at_epoch_ms = null,
        owner_xid = null,
        updated_at = (extract(epoch from now()) * 1000)::bigint,
        queue_name = coalesce(nullif(queue_name, ''), ${recoveryQueue})
      where status = 'PENDING'
        and executor_id = any(${executorIds})
        and application_version = ${applicationVersion}
        and (${applicationName}::text is null
             or application_name = ${applicationName}
             or application_name is null)
      returning workflow_uuid
    |]

-- | Every workflow descended from the root at any depth, level by level.
-- One session (hence one connection) for the whole walk, retried as one
-- unit by the caller — mirroring @get_workflow_children@ holding a single
-- connection. Terminates because the seen set only grows, so a cycle stops
-- rather than loops; the root is excluded by comparison, which also states
-- the contract that a workflow is not its own descendant.
descendantsSession :: Text -> Session.Session [Text]
descendantsSession root = go [] Set.empty [root]
  where
    go acc _ [] = pure acc
    go acc seen frontier = do
      children <- directChildrenSession frontier
      let (seen', freshRev) = foldl' absorb (seen, []) children
          fresh = reverse freshRev
      go (acc <> fresh) seen' fresh
    absorb (seen, fresh) child
      | child == root = (seen, fresh)
      | Set.member child seen = (seen, fresh)
      | otherwise = (Set.insert child seen, child : fresh)

-- | One breadth-first level: the ids whose parent is one of the given ids.
-- An array parameter (@parent_workflow_id = ANY($1)@), which is why this is
-- a plain statement rather than typedSql. Mirrors @direct_children@.
directChildrenSession :: [Text] -> Session.Session [Text]
directChildrenSession parents =
  Session.statement parents (Statement.preparable sql encoder decoder)
  where
    sql = "select workflow_uuid from dbos.workflow_status where parent_workflow_id = any($1)"
    encoder = Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text)))
    decoder = Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text))

-- Queues: the registry rows (postgres.rs queue methods)

-- | A queue row as the registry stores it. Periods are fractional seconds, so
-- the fallible mapping to 'DBOS.Internal.SystemDB.Types.Duration' lives with the
-- mapper in @DBOS.SystemDB.Postgres@, not here.
data QueueRowRaw = QueueRowRaw
  { queueRowName                        :: Text,
    queueRowConcurrency                 :: Maybe Int,
    queueRowWorkerConcurrency           :: Maybe Int,
    queueRowRateLimitMax                :: Maybe Int32,
    queueRowRateLimitPeriodSec          :: Maybe Double,
    queueRowPriorityEnabled             :: Bool,
    queueRowPartitionQueue              :: Bool,
    queueRowPartitionConcurrency        :: Maybe Int,
    queueRowPartitionWorkerConcurrency  :: Maybe Int,
    queueRowPartitionRateLimitMax       :: Maybe Int32,
    queueRowPartitionRateLimitPeriodSec :: Maybe Double,
    queueRowPollingIntervalSec          :: Maybe Double,
    queueRowAppName                     :: Maybe Text
  }

-- | The queue columns every queue read selects, in the oracle's order.
queueColumns :: Text
queueColumns =
  "name, concurrency, worker_concurrency, rate_limit_max, rate_limit_period_sec, \
  \priority_enabled, partition_queue, partition_concurrency, partition_worker_concurrency, \
  \partition_rate_limit_max, partition_rate_limit_period_sec, polling_interval_sec, application_name"

queueRowDecoder :: Decoders.Row QueueRowRaw
queueRowDecoder =
  QueueRowRaw
    <$> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> (fmap fromIntegral <$> Decoders.column (Decoders.nullable Decoders.int4))
    <*> (fmap fromIntegral <$> Decoders.column (Decoders.nullable Decoders.int4))
    <*> Decoders.column (Decoders.nullable Decoders.int4)
    <*> Decoders.column (Decoders.nullable Decoders.float8)
    <*> Decoders.column (Decoders.nonNullable Decoders.bool)
    <*> Decoders.column (Decoders.nonNullable Decoders.bool)
    <*> (fmap fromIntegral <$> Decoders.column (Decoders.nullable Decoders.int4))
    <*> (fmap fromIntegral <$> Decoders.column (Decoders.nullable Decoders.int4))
    <*> Decoders.column (Decoders.nullable Decoders.int4)
    <*> Decoders.column (Decoders.nullable Decoders.float8)
    <*> Decoders.column (Decoders.nullable Decoders.float8)
    <*> Decoders.column (Decoders.nullable Decoders.text)

-- | One queue by name, unscoped: a peer's queue is still returned. Mirrors
-- @get_queue@.
queueByNameStatement :: Statement.Statement Text (Maybe QueueRowRaw)
queueByNameStatement =
  Statement.preparable
    ("select " <> queueColumns <> " from dbos.queues where name = $1")
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe queueRowDecoder)

-- | Every queue this handle may see, ordered by name. A null scope narrows
-- nothing, which is what @AnyApplication@ and an empty @Named@ list both mean. Mirrors
-- @list_queues@.
queueListStatement :: Statement.Statement (Maybe [Text]) [QueueRowRaw]
queueListStatement =
  Statement.preparable
    ( "select " <> queueColumns <> " from dbos.queues \
      \where ($1::text[] is null or application_name = any($1) or application_name is null) \
      \order by name" )
    (Encoders.param (Encoders.nullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
    (Decoders.rowList queueRowDecoder)

-- | The owner of a queue row, if the row exists at all: the existence probe
-- and the owner resolve @upsert_queue@ runs before its write.
queueOwnerStatement :: Statement.Statement Text (Maybe (Maybe Text))
queueOwnerStatement =
  Statement.preparable
    "select application_name from dbos.queues where name = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe (Decoders.column (Decoders.nullable Decoders.text)))

-- | The fourteen values @upsert_queue@ writes.
data QueueInsertParams = QueueInsertParams
  { queueInsertName                        :: Text,
    queueInsertConcurrency                 :: Maybe Int,
    queueInsertWorkerConcurrency           :: Maybe Int,
    queueInsertRateLimitMax                :: Maybe Int32,
    queueInsertRateLimitPeriodSec          :: Maybe Double,
    queueInsertPriorityEnabled             :: Bool,
    queueInsertPartitionQueue              :: Bool,
    queueInsertPartitionConcurrency        :: Maybe Int,
    queueInsertPartitionWorkerConcurrency  :: Maybe Int,
    queueInsertPartitionRateLimitMax       :: Maybe Int32,
    queueInsertPartitionRateLimitPeriodSec :: Maybe Double,
    queueInsertPollingIntervalSec          :: Double,
    queueInsertAppName                     :: Maybe Text
  }

-- | Registers a queue, updating the stored limits or leaving them alone. The
-- update clause never steals the owner: @COALESCE@ keeps whatever the row
-- already carries. Mirrors @upsert_queue@'s insert.
queueInsertStatement :: OnExistingQueue -> Statement.Statement QueueInsertParams ()
queueInsertStatement onExisting =
  Statement.preparable
    ( "insert into dbos.queues (name, concurrency, worker_concurrency, rate_limit_max, \
      \rate_limit_period_sec, priority_enabled, partition_queue, partition_concurrency, \
      \partition_worker_concurrency, partition_rate_limit_max, partition_rate_limit_period_sec, \
      \polling_interval_sec, updated_at, application_name) \
      \values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, (extract(epoch from now()) * 1000)::bigint, $13) "
        <> onConflict
    )
    encoder
    Decoders.noResult
  where
    onConflict = case onExisting of
      UpdateExisting ->
        "on conflict (name) do update set concurrency = excluded.concurrency, \
        \worker_concurrency = excluded.worker_concurrency, rate_limit_max = excluded.rate_limit_max, \
        \rate_limit_period_sec = excluded.rate_limit_period_sec, priority_enabled = excluded.priority_enabled, \
        \partition_queue = excluded.partition_queue, partition_concurrency = excluded.partition_concurrency, \
        \partition_worker_concurrency = excluded.partition_worker_concurrency, \
        \partition_rate_limit_max = excluded.partition_rate_limit_max, \
        \partition_rate_limit_period_sec = excluded.partition_rate_limit_period_sec, \
        \polling_interval_sec = excluded.polling_interval_sec, updated_at = excluded.updated_at, \
        \application_name = coalesce(dbos.queues.application_name, excluded.application_name)"
      LeaveExisting -> "on conflict (name) do nothing"
    encoder =
      contramap (.queueInsertName) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.queueInsertConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueInsertWorkerConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueInsertRateLimitMax) (Encoders.param (Encoders.nullable Encoders.int4))
        <> contramap (.queueInsertRateLimitPeriodSec) (Encoders.param (Encoders.nullable Encoders.float8))
        <> contramap (.queueInsertPriorityEnabled) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.queueInsertPartitionQueue) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.queueInsertPartitionConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueInsertPartitionWorkerConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueInsertPartitionRateLimitMax) (Encoders.param (Encoders.nullable Encoders.int4))
        <> contramap (.queueInsertPartitionRateLimitPeriodSec) (Encoders.param (Encoders.nullable Encoders.float8))
        <> contramap (.queueInsertPollingIntervalSec) (Encoders.param (Encoders.nonNullable Encoders.float8))
        <> contramap (.queueInsertAppName) (Encoders.param (Encoders.nullable Encoders.text))

-- | The insert half of the oracle's @upsert_queue@: @DO NOTHING@ so a
-- conflict reports no row, and @RETURNING@ the row so a first registration
-- can tell it created the queue. Mirrors the oracle's insert-first order;
-- a read beforehand cannot decide creation, because @FOR UPDATE@ locks
-- nothing while the row is absent.
queueInsertOnlyStatement :: Statement.Statement QueueInsertParams (Maybe QueueRowRaw)
queueInsertOnlyStatement =
  Statement.preparable
    ( "insert into dbos.queues (name, concurrency, worker_concurrency, rate_limit_max, \
      \rate_limit_period_sec, priority_enabled, partition_queue, partition_concurrency, \
      \partition_worker_concurrency, partition_rate_limit_max, partition_rate_limit_period_sec, \
      \polling_interval_sec, updated_at, application_name) \
      \values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, (extract(epoch from now()) * 1000)::bigint, $13) \
      \on conflict (name) do nothing \
      \returning "
        <> queueColumns
    )
    queueInsertEncoder
    (Decoders.rowMaybe queueRowDecoder)

-- | The row a conflict found, locked for the owner re-resolve and update
-- that follow. Mirrors the oracle's @SELECT ... FOR UPDATE@.
queueSelectForUpdateStatement :: Statement.Statement Text (Maybe QueueRowRaw)
queueSelectForUpdateStatement =
  Statement.preparable
    ("select " <> queueColumns <> " from dbos.queues where name = $1 for update")
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe queueRowDecoder)

-- | Replaces the stored limits and returns the row the update wrote. The
-- owner is claimed, never taken, as in the insert. Mirrors the oracle's
-- update arm.
queueUpdateReturningStatement :: Statement.Statement QueueInsertParams (Maybe QueueRowRaw)
queueUpdateReturningStatement =
  Statement.preparable
    ( "update dbos.queues set \
      \concurrency = $2, worker_concurrency = $3, rate_limit_max = $4, \
      \rate_limit_period_sec = $5, priority_enabled = $6, \
      \partition_queue = $7, partition_concurrency = $8, \
      \partition_worker_concurrency = $9, partition_rate_limit_max = $10, \
      \partition_rate_limit_period_sec = $11, polling_interval_sec = $12, \
      \updated_at = (extract(epoch from now()) * 1000)::bigint, \
      \application_name = coalesce(application_name, $13) \
      \where name = $1 \
      \returning "
        <> queueColumns
    )
    queueInsertEncoder
    (Decoders.rowMaybe queueRowDecoder)

-- | The shared thirteen-parameter encoder for the insert and update arms.
queueInsertEncoder :: Encoders.Params QueueInsertParams
queueInsertEncoder =
  contramap (.queueInsertName) (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap (.queueInsertConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
    <> contramap (.queueInsertWorkerConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
    <> contramap (.queueInsertRateLimitMax) (Encoders.param (Encoders.nullable Encoders.int4))
    <> contramap (.queueInsertRateLimitPeriodSec) (Encoders.param (Encoders.nullable Encoders.float8))
    <> contramap (.queueInsertPriorityEnabled) (Encoders.param (Encoders.nonNullable Encoders.bool))
    <> contramap (.queueInsertPartitionQueue) (Encoders.param (Encoders.nonNullable Encoders.bool))
    <> contramap (.queueInsertPartitionConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
    <> contramap (.queueInsertPartitionWorkerConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
    <> contramap (.queueInsertPartitionRateLimitMax) (Encoders.param (Encoders.nullable Encoders.int4))
    <> contramap (.queueInsertPartitionRateLimitPeriodSec) (Encoders.param (Encoders.nullable Encoders.float8))
    <> contramap (.queueInsertPollingIntervalSec) (Encoders.param (Encoders.nonNullable Encoders.float8))
    <> contramap (.queueInsertAppName) (Encoders.param (Encoders.nullable Encoders.text))

-- | Deletes a queue. Deleting nothing is success, as in the oracle.
queueDeleteStatement :: Statement.Statement Text ()
queueDeleteStatement =
  Statement.preparable
    "delete from dbos.queues where name = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    Decoders.noResult

-- | The partition keys with eligible work, ascending, one row per key. The
-- recursive loose index scan is the oracle's; null keys are never emitted.
-- Mirrors @get_queue_partitions@.
queuePartitionsStatement :: Statement.Statement (Text, Maybe Text) [Text]
queuePartitionsStatement =
  Statement.preparable
    ( "with recursive partitions as ( \
      \(select min(queue_partition_key) as pk from dbos.workflow_status \
      \where queue_name = $1 and status = 'ENQUEUED' \
      \and ($2::text is null or application_name = $2 or application_name is null) \
      \and queue_partition_key is not null) \
      \union all \
      \(select (select min(queue_partition_key) from dbos.workflow_status \
      \where queue_name = $1 and status = 'ENQUEUED' \
      \and ($2::text is null or application_name = $2 or application_name is null) \
      \and queue_partition_key > partitions.pk) \
      \from partitions where partitions.pk is not null) ) \
      \select pk from partitions where pk is not null" )
    ( contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nullable Encoders.text))
    )
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | The workflow holding a deduplication key, if any. No status filter: a
-- terminal transition clears the key. Mirrors @get_deduplication_key_holder@.
deduplicationHolderStatement :: Statement.Statement (Text, Text) (Maybe Text)
deduplicationHolderStatement =
  Statement.preparable
    "select workflow_uuid from dbos.workflow_status where queue_name = $1 and deduplication_id = $2"
    ( contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    (Decoders.rowMaybe (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | One queue by name, locked for the length of an update transaction.
-- Mirrors the @FOR UPDATE@ read @update_queue@ opens with.
queueByNameForUpdateStatement :: Statement.Statement Text (Maybe QueueRowRaw)
queueByNameForUpdateStatement =
  Statement.preparable
    ("select " <> queueColumns <> " from dbos.queues where name = $1 for update")
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe queueRowDecoder)

-- | The thirteen values an update writes: every updatable column set to the
-- merged row's value (a field the update left alone carries its stored
-- value, which is what writing it back means) plus the new timestamp.
data QueueUpdateParams = QueueUpdateParams
  { queueUpdateName                        :: Text,
    queueUpdateConcurrency                 :: Maybe Int,
    queueUpdateWorkerConcurrency           :: Maybe Int,
    queueUpdateRateLimitMax                :: Maybe Int32,
    queueUpdateRateLimitPeriodSec          :: Maybe Double,
    queueUpdatePriorityEnabled             :: Bool,
    queueUpdatePartitionQueue              :: Bool,
    queueUpdatePartitionConcurrency        :: Maybe Int,
    queueUpdatePartitionWorkerConcurrency  :: Maybe Int,
    queueUpdatePartitionRateLimitMax       :: Maybe Int32,
    queueUpdatePartitionRateLimitPeriodSec :: Maybe Double,
    queueUpdatePollingIntervalSec          :: Double
  }

-- | Writes the merged row back and returns it. Static SQL rather than the
-- oracle's built-up statement list: writing every column to its merged value
-- reaches the same row without dynamic SQL.
queueUpdateStatement :: Statement.Statement QueueUpdateParams (Maybe QueueRowRaw)
queueUpdateStatement =
  Statement.preparable
    ( "update dbos.queues set concurrency = $2, worker_concurrency = $3, \
      \rate_limit_max = $4, rate_limit_period_sec = $5, priority_enabled = $6, \
      \partition_queue = $7, partition_concurrency = $8, partition_worker_concurrency = $9, \
      \partition_rate_limit_max = $10, partition_rate_limit_period_sec = $11, \
      \polling_interval_sec = $12, updated_at = (extract(epoch from now()) * 1000)::bigint \
      \where name = $1 returning "
        <> queueColumns
    )
    encoder
    (Decoders.rowMaybe queueRowDecoder)
  where
    encoder =
      contramap (.queueUpdateName) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.queueUpdateConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueUpdateWorkerConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueUpdateRateLimitMax) (Encoders.param (Encoders.nullable Encoders.int4))
        <> contramap (.queueUpdateRateLimitPeriodSec) (Encoders.param (Encoders.nullable Encoders.float8))
        <> contramap (.queueUpdatePriorityEnabled) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.queueUpdatePartitionQueue) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.queueUpdatePartitionConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueUpdatePartitionWorkerConcurrency) (Encoders.param (Encoders.nullable (contramap fromIntegral Encoders.int4)))
        <> contramap (.queueUpdatePartitionRateLimitMax) (Encoders.param (Encoders.nullable Encoders.int4))
        <> contramap (.queueUpdatePartitionRateLimitPeriodSec) (Encoders.param (Encoders.nullable Encoders.float8))
        <> contramap (.queueUpdatePollingIntervalSec) (Encoders.param (Encoders.nonNullable Encoders.float8))

-- Dequeue: the claim sweeps (postgres.rs start_queued_workflows and
-- start_queued_partitioned_workflows)

-- | The queue-wide rate-limit count: starts in the window that were rate
-- limited. @$3@ is the window in milliseconds.
dequeueRateLimitCountStatement :: Statement.Statement (Maybe Text, Text, Int64) Int64
dequeueRateLimitCountStatement =
  Statement.preparable
    ( "select count(*) from dbos.workflow_status where queue_name = $2 \
      \and rate_limited = true and status not in ('ENQUEUED', 'DELAYED') \
      \and started_at_epoch_ms > (extract(epoch from now()) * 1000)::bigint - $3 \
      \and ($1::text is null or application_name = $1 or application_name is null)" )
    ( contramap (\(app, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, queue, _) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, period) -> period) (Encoders.param (Encoders.nonNullable Encoders.int8))
    )
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.int8)))

-- | The per-partition rate-limit count, for one partition key.
dequeuePartitionRateLimitCountStatement :: Statement.Statement (Maybe Text, Text, Text, Int64) Int64
dequeuePartitionRateLimitCountStatement =
  Statement.preparable
    ( "select count(*) from dbos.workflow_status where queue_name = $3 \
      \and rate_limited = true and status not in ('ENQUEUED', 'DELAYED') \
      \and started_at_epoch_ms > (extract(epoch from now()) * 1000)::bigint - $4 \
      \and queue_partition_key = $2 \
      \and ($1::text is null or application_name = $1 or application_name is null)" )
    ( contramap (\(app, _, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, key, _, _) -> key) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, queue, _) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, period) -> period) (Encoders.param (Encoders.nonNullable Encoders.int8))
    )
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.int8)))

-- | The queue-wide concurrency count: everything currently pending.
dequeueConcurrencyCountStatement :: Statement.Statement (Maybe Text, Text) Int64
dequeueConcurrencyCountStatement =
  Statement.preparable
    ( "select count(*) from dbos.workflow_status where queue_name = $2 and status = 'PENDING' \
      \and ($1::text is null or application_name = $1 or application_name is null)" )
    ( contramap fst (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.int8)))

-- | The per-partition concurrency count, for one partition key.
dequeuePartitionConcurrencyCountStatement :: Statement.Statement (Maybe Text, Text, Text) Int64
dequeuePartitionConcurrencyCountStatement =
  Statement.preparable
    ( "select count(*) from dbos.workflow_status where queue_name = $3 and status = 'PENDING' \
      \and queue_partition_key = $2 \
      \and ($1::text is null or application_name = $1 or application_name is null)" )
    ( contramap (\(app, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, key, _) -> key) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, queue) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.int8)))

-- | The server's reading of the idle-transaction timeout on this
-- session: what @connect@'s @initSession@ set, the URL's own options, or
-- the server's setting. The connect twins read it back rather than
-- trusting the request, so backend formatting differences cannot hide a
-- missed @SET@.
showIdleTimeoutStatement :: Statement.Statement () Text
showIdleTimeoutStatement =
  Statement.preparable
    "show idle_in_transaction_session_timeout"
    Encoders.noParams
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | Whether the idle twin's advisory lock is free: a session-level lock
-- stands in for a row lock, and the server releases it with the session,
-- so a second session can take it at once only if the first is gone. The
-- key is a parameter so concurrent suites never share one.
tryAdvisoryLockStatement :: Statement.Statement Int64 Bool
tryAdvisoryLockStatement =
  Statement.preparable
    "select pg_try_advisory_lock($1)"
    (contramap id (Encoders.param (Encoders.nonNullable Encoders.int8)))
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.bool)))

-- | Whether a shared-budget claim may proceed: a transaction-scoped
-- advisory lock on the budget's scope, taken before counting anything.
-- A held lock means a peer is counting the same budget; the claim reports
-- it and dispatches nothing. Mirrors the oracle's
-- @pg_try_advisory_xact_lock@ on the claim scope.
tryClaimLockStatement :: Statement.Statement Int64 Bool
tryClaimLockStatement =
  Statement.preparable
    "select pg_try_advisory_xact_lock($1)"
    (contramap id (Encoders.param (Encoders.nonNullable Encoders.int8)))
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.bool)))

-- | The candidates for one claim: the queue's eligible head, priority first,
-- locked so a rival process cannot take them. @$5@ says the caller's version
-- is the latest, which admits unversioned rows; @$6@ is the task budget
-- (null means no limit). The two lock modes are separate statements because
-- the mode is not a parameter: a shared-budget claim waits for no lock
-- (@nowait@), and a claim with no shared budget skips locked rows.
dequeueCandidatesNowaitStatement :: Statement.Statement (Maybe Text, Maybe Text, Text, Text, Bool, Maybe Int64) [Text]
dequeueCandidatesNowaitStatement = dequeueCandidatesStatement "for update nowait"

dequeueCandidatesSkipLockedStatement :: Statement.Statement (Maybe Text, Maybe Text, Text, Text, Bool, Maybe Int64) [Text]
dequeueCandidatesSkipLockedStatement = dequeueCandidatesStatement "for update skip locked"

dequeueCandidatesStatement :: Text -> Statement.Statement (Maybe Text, Maybe Text, Text, Text, Bool, Maybe Int64) [Text]
dequeueCandidatesStatement lock =
  Statement.preparable
    ( "select workflow_uuid from dbos.workflow_status where queue_name = $4 \
      \and status = 'ENQUEUED' \
      \and (application_version = $3 or ($5::bool and application_version is null)) \
      \and ($1::text is null or application_name = $1 or application_name is null) \
      \and ($2::text is null or queue_partition_key = $2) \
      \order by priority asc, created_at asc limit $6 "
        <> lock
    )
    encoder
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))
  where
    encoder =
      contramap (\(app, _, _, _, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, key, _, _, _, _) -> key) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, version, _, _, _) -> version) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, queue, _, _) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, _, isLatest, _) -> isLatest) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (\(_, _, _, _, _, limit) -> limit) (Encoders.param (Encoders.nullable Encoders.int8))

-- | @now() + operand@ in epoch milliseconds, saturated to the Int64 range.
-- Plain @+@ raises @bigint out of range@ at the ends, which rolls the claim
-- back and leaves the row enqueued forever. Mirrors @now_ms_plus_sql@.
nowMsPlusSql :: Text -> Text
nowMsPlusSql operand =
  "least(greatest((extract(epoch from now()) * 1000)::numeric + ("
    <> operand
    <> ")::numeric, (-9223372036854775808)::numeric), 9223372036854775807::numeric)::bigint"

-- | Flips the claimed candidates to pending and stamps them. Only rows that
-- are still enqueued and still this handle's to take come back.
dequeueClaimStatement :: Statement.Statement (Maybe Text, Text, Text, Bool, [Text], Text) [Text]
dequeueClaimStatement =
  Statement.preparable
    ( "update dbos.workflow_status set status = 'PENDING', executor_id = $2, \
      \owner_xid = $6, \
      \application_version = $3, started_at_epoch_ms = (extract(epoch from now()) * 1000)::bigint, \
      \rate_limited = $4, updated_at = (extract(epoch from now()) * 1000)::bigint, \
      \application_name = coalesce(application_name, $1), \
      \recovery_attempts = recovery_attempts + 1, \
      \workflow_deadline_epoch_ms = case when workflow_timeout_ms is not null \
      \and workflow_deadline_epoch_ms is null \
      \then " <> nowMsPlusSql "workflow_timeout_ms" <> " \
      \else workflow_deadline_epoch_ms end \
      \where workflow_uuid = any($5::text[]) and status = 'ENQUEUED' \
      \and ($1::text is null or application_name = $1 or application_name is null) \
      \returning workflow_uuid" )
    ( contramap (\(app, _, _, _, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, executor, _, _, _, _) -> executor) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, version, _, _, _) -> version) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, rateLimited, _, _) -> rateLimited) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (\(_, _, _, _, candidates, _) -> candidates) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, _, _, _, _, owner) -> owner) (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | Idle partitions with an eligible head, for the sweep's walk: the same
-- loose index scan @get_queue_partitions@ uses, then each partition's head.
-- @$4@ bounds the walk, @$5@ is the @is_latest@ flag. The walk takes no lock
-- and claims nothing; each batch below picks their heads again under its
-- locks. The two orderings are separate statements: a bounded sweep takes a
-- random sample of partitions, an unbounded one walks the keys in order.
-- Mirrors the oracle's partition walk.
partitionSweepPartitionsStatement :: Statement.Statement (Text, Maybe Text, Text, Int64, Bool) [Text]
partitionSweepPartitionsStatement = partitionSweepPartitions "partitions.pk asc"

partitionSweepRandomPartitionsStatement :: Statement.Statement (Text, Maybe Text, Text, Int64, Bool) [Text]
partitionSweepRandomPartitionsStatement = partitionSweepPartitions "random()"

partitionSweepPartitions :: Text -> Statement.Statement (Text, Maybe Text, Text, Int64, Bool) [Text]
partitionSweepPartitions sweepOrder =
  Statement.preparable
    ( "with recursive partitions as ( \
      \(select min(queue_partition_key) as pk from dbos.workflow_status \
      \where queue_name = $1 and status = 'ENQUEUED' \
      \and ($2::text is null or application_name = $2 or application_name is null) \
      \and queue_partition_key is not null) \
      \union all \
      \(select (select min(queue_partition_key) from dbos.workflow_status \
      \where queue_name = $1 and status = 'ENQUEUED' \
      \and ($2::text is null or application_name = $2 or application_name is null) \
      \and queue_partition_key > partitions.pk) \
      \from partitions where partitions.pk is not null) ), \
      \chosen as ( select partitions.pk from partitions \
      \where partitions.pk is not null and not exists ( \
      \select 1 from dbos.workflow_status where queue_name = $1 and status = 'PENDING' \
      \and queue_partition_key is not null and queue_partition_key = partitions.pk ) \
      \order by "
        <> sweepOrder
        <> " limit $4 ) \
      \select chosen.pk from chosen join lateral ( \
      \select workflow_uuid from dbos.workflow_status \
      \where queue_name = $1 and status = 'ENQUEUED' \
      \and ($2::text is null or application_name = $2 or application_name is null) \
      \and queue_partition_key = chosen.pk \
      \and (application_version = $3 or ($5::bool and application_version is null)) \
      \order by priority asc, created_at asc, workflow_uuid asc limit 1 ) head on true \
      \order by chosen.pk asc" )
    ( contramap (\(queue, _, _, _, _) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, app, _, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, version, _, _) -> version) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, sweepLimit, _) -> sweepLimit) (Encoders.param (Encoders.nonNullable Encoders.int8))
        <> contramap (\(_, _, _, _, isLatest) -> isLatest) (Encoders.param (Encoders.nonNullable Encoders.bool))
    )
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | The heads of one batch's held partitions, picked again under the batch's
-- locks: what the locks' previous holders committed, and any head that
-- arrived since the walk, is what this sees. @$4@ is the held partitions.
-- Mirrors the oracle's per-batch head lookup.
partitionSweepHeadsStatement :: Statement.Statement (Text, Maybe Text, Text, [Text], Bool) [(Text, Text)]
partitionSweepHeadsStatement =
  Statement.preparable
    ( "select head.workflow_uuid, batch.pk from unnest($4::text[]) as batch(pk) \
      \join lateral ( \
      \select workflow_uuid from dbos.workflow_status \
      \where queue_name = $1 and status = 'ENQUEUED' \
      \and ($2::text is null or application_name = $2 or application_name is null) \
      \and queue_partition_key = batch.pk \
      \and (application_version = $3 or ($5::bool and application_version is null)) \
      \order by priority asc, created_at asc, workflow_uuid asc limit 1 ) head on true \
      \where not exists ( \
      \select 1 from dbos.workflow_status \
      \where queue_name = $1 and status = 'PENDING' \
      \and queue_partition_key is not null and queue_partition_key = batch.pk ) \
      \order by batch.pk asc" )
    ( contramap (\(queue, _, _, _, _) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, app, _, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, version, _, _) -> version) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, held, _) -> held) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, _, _, _, isLatest) -> isLatest) (Encoders.param (Encoders.nonNullable Encoders.bool))
    )
    (Decoders.rowList ((,) <$> Decoders.column (Decoders.nonNullable Decoders.text) <*> Decoders.column (Decoders.nonNullable Decoders.text)))

-- | Which of a batch's partitions no peer is claiming: one advisory-lock
-- pair per partition, passed by when a peer holds it. The queue id and the
-- partition ids come from @partitionClaimQueueId@ and
-- @partitionClaimLockId@, part of the on-database protocol every language
-- shares. Mirrors the oracle's per-batch @PARTITION_LOCKS@ point.
partitionSweepHeldStatement :: Statement.Statement ([Text], [Int32], Int32) [Text]
partitionSweepHeldStatement =
  Statement.preparable
    "select p.pk from unnest($1::text[], $2::int4[]) as p(pk, lock_id) where pg_try_advisory_xact_lock($3, p.lock_id)"
    ( contramap (\(pks, _, _) -> pks) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, lockIds, _) -> lockIds) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.int4))))
        <> contramap (\(_, _, queueId) -> queueId) (Encoders.param (Encoders.nonNullable Encoders.int4))
    )
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | Locks the sweep's candidates so a rival cannot take them.
partitionSweepLockStatement :: Statement.Statement ([Text], [Text], Text, Text, Maybe Text, Bool) [Text]
partitionSweepLockStatement =
  Statement.preparable
    ( "select workflow_uuid from dbos.workflow_status \
      \where (workflow_uuid, queue_partition_key) in (select * from unnest($1::text[], $2::text[])) and status = 'ENQUEUED' \
      \and queue_name = $3 \
      \and (application_version = $4 or ($6::bool and application_version is null)) \
      \and ($5::text is null or application_name = $5 or application_name is null) \
      \for update skip locked" )
    ( contramap (\(candidates, _, _, _, _, _) -> candidates) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, keys, _, _, _, _) -> keys) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, _, queue, _, _, _) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, version, _, _) -> version) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, _, app, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, _, isLatest) -> isLatest) (Encoders.param (Encoders.nonNullable Encoders.bool))
    )
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | Flips a partition sweep's locked candidates to pending. A sweep is never
-- rate limited, so the flag is written false.
partitionSweepFlipStatement :: Statement.Statement ([Text], [Text], Text, Text, Maybe Text, Text, Bool, Text) [Text]
partitionSweepFlipStatement =
  Statement.preparable
    ( "update dbos.workflow_status set status = 'PENDING', executor_id = $6, \
      \owner_xid = $8, \
      \application_version = $4, started_at_epoch_ms = (extract(epoch from now()) * 1000)::bigint, \
      \rate_limited = false, updated_at = (extract(epoch from now()) * 1000)::bigint, \
      \application_name = coalesce(application_name, $5), \
      \recovery_attempts = recovery_attempts + 1, \
      \workflow_deadline_epoch_ms = case when workflow_timeout_ms is not null \
      \and workflow_deadline_epoch_ms is null \
      \then " <> nowMsPlusSql "workflow_timeout_ms" <> " \
      \else workflow_deadline_epoch_ms end \
      \where (workflow_uuid, queue_partition_key) in (select * from unnest($1::text[], $2::text[])) and status = 'ENQUEUED' \
      \and queue_name = $3 \
      \and (application_version = $4 or ($7::bool and application_version is null)) \
      \and ($5::text is null or application_name = $5 or application_name is null) \
      \returning workflow_uuid" )
    ( contramap (\(candidates, _, _, _, _, _, _, _) -> candidates) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, keys, _, _, _, _, _, _) -> keys) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (\(_, _, queue, _, _, _, _, _) -> queue) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, version, _, _, _, _) -> version) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, _, app, _, _, _) -> app) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (\(_, _, _, _, _, executor, _, _) -> executor) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, _, _, _, isLatest, _) -> isLatest) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (\(_, _, _, _, _, _, _, owner) -> owner) (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    (Decoders.rowList (Decoders.column (Decoders.nonNullable Decoders.text)))

-- Debounce: the delayed-workflow bounce (postgres.rs debounce_delayed_workflow)

-- | The bounce: extends a delayed row's release by the period from the
-- database clock, without ever pushing it past its debounce deadline,
-- replaces its inputs, and returns the workflow it bounced, if any. The
-- class and instance match null-agnostically, as rows written elsewhere
-- spell absence as the empty string. The saturating add shares one shape
-- with the init's release and deadline: a clamp change lands in all three
-- identically. Mirrors the oracle's bounce update.
data DebounceBounceParams = DebounceBounceParams
  { debounceBounceWorkflowName    :: Text,
    debounceBounceQueueName       :: Text,
    debounceBounceDeduplicationId :: Text,
    debounceBouncePeriodMs        :: Int64,
    debounceBounceSerialization   :: Maybe Text,
    debounceBounceAppName         :: Maybe Text,
    debounceBounceClassName       :: Maybe Text,
    debounceBounceConfigName      :: Maybe Text
  }

debounceBounceStatement :: Statement.Statement DebounceBounceParams (Maybe Text)
debounceBounceStatement =
  Statement.preparable
    ( "update dbos.workflow_status set \
      \delay_until_epoch_ms = case when debounce_deadline_epoch_ms is not null \
      \and debounce_deadline_epoch_ms < case when (extract(epoch from now()) * 1000)::bigint > 9223372036854775807 - ($4::bigint) then 9223372036854775807 else (extract(epoch from now()) * 1000)::bigint + ($4::bigint) end then debounce_deadline_epoch_ms else case when (extract(epoch from now()) * 1000)::bigint > 9223372036854775807 - ($4::bigint) then 9223372036854775807 else (extract(epoch from now()) * 1000)::bigint + ($4::bigint) end end, \
      \serialization = $5, \
      \updated_at = (extract(epoch from now()) * 1000)::bigint, \
      \application_name = coalesce(application_name, $6) \
      \where name = $1 and queue_name = $2 and deduplication_id = $3 \
      \and nullif(class_name, '') is not distinct from nullif($7, '') and nullif(config_name, '') is not distinct from nullif($8, '') \
      \and status = 'DELAYED' and is_debounced = true \
      \and ($6::text is null or application_name = $6 or application_name is null) \
      \returning workflow_uuid" )
    ( contramap (.debounceBounceWorkflowName) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.debounceBounceQueueName) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.debounceBounceDeduplicationId) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.debounceBouncePeriodMs) (Encoders.param (Encoders.nonNullable Encoders.int8))
        <> contramap (.debounceBounceSerialization) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (.debounceBounceAppName) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (.debounceBounceClassName) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (.debounceBounceConfigName) (Encoders.param (Encoders.nullable Encoders.text))
    )
    (Decoders.rowMaybe (Decoders.column (Decoders.nonNullable Decoders.text)))

-- | Records a bounce's replacement inputs where readers look first. An
-- upsert, because a workflow enqueued before migration 109 has no row.
-- Mirrors the oracle's @workflow_input@ write on a bounce.
debounceInputStatement :: Statement.Statement (Text, Maybe Text) Int64
debounceInputStatement =
  Statement.preparable sql encoder (Decoders.rowsAffected)
  where
    sql =
      "insert into dbos.workflow_input (workflow_uuid, inputs) values ($1, $2) \
      \on conflict (workflow_uuid) do update set inputs = excluded.inputs"
    encoder =
      contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nullable Encoders.text))

-- | The workflow holding a deduplication key in a queue, deliberately
-- unscoped by application: the bounce is a global address.
data DebounceHolderRaw = DebounceHolderRaw
  { debounceHolderWorkflowId      :: Text,
    debounceHolderIsDebounced     :: Bool,
    debounceHolderWorkflowName    :: Maybe Text,
    debounceHolderClassName       :: Maybe Text,
    debounceHolderConfigName      :: Maybe Text,
    debounceHolderAppName         :: Maybe Text
  }

debounceHolderStatement :: Statement.Statement (Text, Text) (Maybe DebounceHolderRaw)
debounceHolderStatement =
  Statement.preparable
    ( "select workflow_uuid, is_debounced, name, class_name::text, config_name::text, application_name \
      \from dbos.workflow_status where queue_name = $1 and deduplication_id = $2" )
    ( contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    ( Decoders.rowMaybe
        ( DebounceHolderRaw
            <$> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nonNullable Decoders.bool)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
        )
    )

-- Schedules: the cron registry (postgres.rs schedule methods)

-- | A schedule row as the registry stores it: every column is text except
-- @automatic_backfill@, and @last_fired_at@ holds an ISO-8601 instant rather
-- than epoch milliseconds. The fallible mapping to the domain record — the
-- status spelling and the instant — lives with the mapper in
-- @DBOS.SystemDB.Postgres@, not here.
data ScheduleRowRaw = ScheduleRowRaw
  { scheduleRowId                :: Text,
    scheduleRowName              :: Text,
    scheduleRowWorkflowName      :: Text,
    scheduleRowWorkflowClassName :: Maybe Text,
    scheduleRowExpression        :: Text,
    scheduleRowStatus            :: Text,
    scheduleRowContext           :: Text,
    scheduleRowLastFiredAt       :: Maybe Text,
    scheduleRowAutomaticBackfill :: Bool,
    scheduleRowCronTimezone      :: Maybe Text,
    scheduleRowQueueName         :: Maybe Text,
    scheduleRowAppName           :: Maybe Text
  }

-- | The schedule columns every schedule read selects, in the oracle's order.
scheduleColumns :: Text
scheduleColumns =
  "schedule_id, schedule_name, workflow_name, workflow_class_name, schedule, status, \
  \context, last_fired_at, automatic_backfill, cron_timezone, queue_name, application_name"

scheduleRowDecoder :: Decoders.Row ScheduleRowRaw
scheduleRowDecoder =
  ScheduleRowRaw
    <$> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nonNullable Decoders.bool)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)
    <*> Decoders.column (Decoders.nullable Decoders.text)

-- | The owner of a schedule row, if the row exists at all: the existence
-- probe and the owner resolve @create_schedule@ and @upsert_schedule_on@
-- run before their writes. A peer's row is still returned.
scheduleOwnerStatement :: Statement.Statement Text (Maybe (Maybe Text))
scheduleOwnerStatement =
  Statement.preparable
    "select application_name from dbos.workflow_schedules where schedule_name = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe (Decoders.column (Decoders.nullable Decoders.text)))

-- | The twelve values a schedule insert or upsert writes. The id and the
-- owner are resolved by the caller: the id's fallback generates a UUID once
-- outside the retry (a fresh one per attempt would insert a second row), and
-- the owner is the resolve's answer.
data ScheduleInsertParams = ScheduleInsertParams
  { scheduleInsertId                :: Text,
    scheduleInsertName              :: Text,
    scheduleInsertWorkflowName      :: Text,
    scheduleInsertWorkflowClassName :: Maybe Text,
    scheduleInsertExpression        :: Text,
    scheduleInsertStatus            :: Text,
    scheduleInsertContext           :: Text,
    scheduleInsertLastFiredAt       :: Maybe Text,
    scheduleInsertAutomaticBackfill :: Bool,
    scheduleInsertCronTimezone      :: Maybe Text,
    scheduleInsertQueueName         :: Maybe Text,
    scheduleInsertAppName           :: Maybe Text
  }
  deriving stock (Eq, Show)

scheduleInsertEncoder :: Encoders.Params ScheduleInsertParams
scheduleInsertEncoder =
  contramap (.scheduleInsertId) (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap (.scheduleInsertName) (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap (.scheduleInsertWorkflowName) (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap (.scheduleInsertWorkflowClassName) (Encoders.param (Encoders.nullable Encoders.text))
    <> contramap (.scheduleInsertExpression) (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap (.scheduleInsertStatus) (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap (.scheduleInsertContext) (Encoders.param (Encoders.nonNullable Encoders.text))
    <> contramap (.scheduleInsertLastFiredAt) (Encoders.param (Encoders.nullable Encoders.text))
    <> contramap (.scheduleInsertAutomaticBackfill) (Encoders.param (Encoders.nonNullable Encoders.bool))
    <> contramap (.scheduleInsertCronTimezone) (Encoders.param (Encoders.nullable Encoders.text))
    <> contramap (.scheduleInsertQueueName) (Encoders.param (Encoders.nullable Encoders.text))
    <> contramap (.scheduleInsertAppName) (Encoders.param (Encoders.nullable Encoders.text))

-- | Registers a schedule: a plain insert, so the unique index refuses a
-- name already taken. Mirrors @create_schedule@'s insert.
scheduleInsertStatement :: Statement.Statement ScheduleInsertParams ()
scheduleInsertStatement =
  Statement.preparable
    ( "insert into dbos.workflow_schedules \
      \(schedule_id, schedule_name, workflow_name, workflow_class_name, schedule, status, \
      \context, last_fired_at, automatic_backfill, cron_timezone, queue_name, application_name) \
      \values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)" )
    scheduleInsertEncoder
    Decoders.noResult

-- | Registers or re-registers a schedule. The conflict clause takes the
-- definition columns from the new row and leaves @schedule_id@, @status@ and
-- @last_fired_at@ stored, so a redeployment cannot restart a schedule or
-- forget where it had got to; ownership is claimed, never taken
-- (@COALESCE@). Mirrors @upsert_schedule_on@'s insert.
scheduleUpsertStatement :: Statement.Statement ScheduleInsertParams ()
scheduleUpsertStatement =
  Statement.preparable
    ( "insert into dbos.workflow_schedules \
      \(schedule_id, schedule_name, workflow_name, workflow_class_name, schedule, status, \
      \context, last_fired_at, automatic_backfill, cron_timezone, queue_name, application_name) \
      \values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
      \on conflict (schedule_name) do update set \
      \workflow_name = excluded.workflow_name, \
      \workflow_class_name = excluded.workflow_class_name, \
      \schedule = excluded.schedule, \
      \context = excluded.context, \
      \automatic_backfill = excluded.automatic_backfill, \
      \cron_timezone = excluded.cron_timezone, \
      \queue_name = excluded.queue_name, \
      \application_name = coalesce(dbos.workflow_schedules.application_name, \
      \                            excluded.application_name)" )
    scheduleInsertEncoder
    Decoders.noResult

-- | One schedule by name, unscoped: a peer's schedule is still returned.
-- Mirrors @get_schedule@'s select.
scheduleByNameStatement :: Statement.Statement Text (Maybe ScheduleRowRaw)
scheduleByNameStatement =
  Statement.preparable
    ("select " <> scheduleColumns <> " from dbos.workflow_schedules where schedule_name = $1")
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe scheduleRowDecoder)

-- | Everything @list_schedules@ binds: the three narrowings, and the
-- application scope already resolved to the list it means (@Nothing@ narrows
-- nothing). Static SQL with empty-array guards rather than the oracle's
-- built-up query; the prefix patterns arrive already escaped, each ending in
-- @%@.
data ScheduleListParams = ScheduleListParams
  { listScheduleStatuses      :: [Text],
    listScheduleWorkflowNames :: [Text],
    listScheduleNamePrefixes  :: [Text],
    listScheduleAppScope      :: Maybe [Text]
  }
  deriving stock (Eq, Show)

-- | Lists schedules, every narrowing an ANDed guard, ordered by name. The
-- application scope includes the unclaimed rows, because a listing is a
-- search rather than an addressed read. Mirrors @list_schedules@.
scheduleListStatement :: Statement.Statement ScheduleListParams [ScheduleRowRaw]
scheduleListStatement =
  Statement.preparable
    ( "select " <> scheduleColumns <> " from dbos.workflow_schedules \
      \where (cardinality($1::text[]) = 0 or status = any($1::text[])) \
      \and (cardinality($2::text[]) = 0 or workflow_name = any($2::text[])) \
      \and (cardinality($3::text[]) = 0 or schedule_name like any($3::text[])) \
      \and ($4::text[] is null or application_name = any($4) or application_name is null) \
      \order by schedule_name" )
    encoder
    (Decoders.rowList scheduleRowDecoder)
  where
    encoder =
      contramap (.listScheduleStatuses) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (.listScheduleWorkflowNames) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (.listScheduleNamePrefixes) (Encoders.param (Encoders.nonNullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))
        <> contramap (.listScheduleAppScope) (Encoders.param (Encoders.nullable (Encoders.foldableArray (Encoders.nonNullable Encoders.text))))

-- | Whether a schedule exists, for the empty update that still has to say
-- whether the name is real. The explicit @::int4@ is the oracle's, chosen
-- so the decode is one type on every backend.
scheduleExistsStatement :: Statement.Statement Text (Maybe Int32)
scheduleExistsStatement =
  Statement.preparable
    "select 1::int4 from dbos.workflow_schedules where schedule_name = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    (Decoders.rowMaybe (Decoders.column (Decoders.nonNullable Decoders.int4)))

-- | Everything @update_schedule@ writes: the name, and each definition
-- column paired with whether the update names it. Static SQL with
-- @CASE WHEN@ guards rather than the oracle's built-up statement list: a
-- @Leave@ keeps the stored value, and a @Set Nothing@ clears a nullable
-- column, which writing back the merged value could not express.
data ScheduleUpdateParams = ScheduleUpdateParams
  { updateScheduleName                 :: Text,
    updateScheduleSetExpression        :: Bool,
    updateScheduleExpression           :: Text,
    updateScheduleSetContext           :: Bool,
    updateScheduleContext              :: Text,
    updateScheduleSetAutomaticBackfill :: Bool,
    updateScheduleAutomaticBackfill    :: Bool,
    updateScheduleSetCronTimezone      :: Bool,
    updateScheduleCronTimezone         :: Maybe Text,
    updateScheduleSetQueueName         :: Bool,
    updateScheduleQueueName            :: Maybe Text
  }
  deriving stock (Eq, Show)

scheduleUpdateStatement :: Statement.Statement ScheduleUpdateParams Int64
scheduleUpdateStatement =
  Statement.preparable
    ( "update dbos.workflow_schedules set \
      \schedule = case when $2 then $3 else schedule end, \
      \context = case when $4 then $5 else context end, \
      \automatic_backfill = case when $6 then $7 else automatic_backfill end, \
      \cron_timezone = case when $8 then $9 else cron_timezone end, \
      \queue_name = case when $10 then $11 else queue_name end \
      \where schedule_name = $1" )
    encoder
    (Decoders.rowsAffected)
  where
    encoder =
      contramap (.updateScheduleName) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.updateScheduleSetExpression) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.updateScheduleExpression) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.updateScheduleSetContext) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.updateScheduleContext) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (.updateScheduleSetAutomaticBackfill) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.updateScheduleAutomaticBackfill) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.updateScheduleSetCronTimezone) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.updateScheduleCronTimezone) (Encoders.param (Encoders.nullable Encoders.text))
        <> contramap (.updateScheduleSetQueueName) (Encoders.param (Encoders.nonNullable Encoders.bool))
        <> contramap (.updateScheduleQueueName) (Encoders.param (Encoders.nullable Encoders.text))

-- | Pauses or resumes a schedule. Mirrors @set_schedule_status@.
setScheduleStatusStatement :: Statement.Statement (Text, Text) Int64
setScheduleStatusStatement =
  Statement.preparable
    "update dbos.workflow_schedules set status = $2 where schedule_name = $1"
    ( contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    (Decoders.rowsAffected)

-- | Records a firing. The no-rows outcome is deliberately not reported: this
-- races a concurrent delete, and the scheduler loop has nothing to absorb.
-- Mirrors @update_schedule_last_fired_at@.
updateScheduleLastFiredAtStatement :: Statement.Statement (Text, Text) ()
updateScheduleLastFiredAtStatement =
  Statement.preparable
    "update dbos.workflow_schedules set last_fired_at = $2 where schedule_name = $1"
    ( contramap fst (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap snd (Encoders.param (Encoders.nonNullable Encoders.text))
    )
    Decoders.noResult

-- | Deletes a schedule. Deleting nothing is success, as in the oracle.
deleteScheduleStatement :: Statement.Statement Text ()
deleteScheduleStatement =
  Statement.preparable
    "delete from dbos.workflow_schedules where schedule_name = $1"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    Decoders.noResult

-- Reads: everything sent and everything published (postgres.rs
-- get_all_notifications and get_all_events)

-- | A message a workflow was sent, read or not. @consumed@ rather than a
-- delete on receive, so the read reports everything and not merely what is
-- still waiting.
data NotificationRecordRaw = NotificationRecordRaw
  { notificationRawMessageUuid   :: Text,
    notificationRawTopic         :: Maybe Text,
    notificationRawMessage       :: Text,
    notificationRawSerialization :: Maybe Text,
    notificationRawCreatedAt     :: Int64,
    notificationRawConsumed      :: Bool
  }

-- | Every message a workflow was sent, in arrival order.
allNotificationsStatement :: Statement.Statement Text [NotificationRecordRaw]
allNotificationsStatement =
  Statement.preparable
    "select message_uuid, topic::text, message, serialization, created_at_epoch_ms, consumed \
      \from dbos.notifications where destination_uuid = $1 order by created_at_epoch_ms"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    ( Decoders.rowList
        ( NotificationRecordRaw
            <$> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nonNullable Decoders.int8)
            <*> Decoders.column (Decoders.nonNullable Decoders.bool)
        )
    )

-- | An event a workflow published.
data EventRecordRaw = EventRecordRaw
  { eventRawKey           :: Text,
    eventRawValue         :: Text,
    eventRawSerialization :: Maybe Text
  }

-- | Every event a workflow published, ordered by key (the table's primary
-- key orders by workflow first, so the order is stated, not inherited).
allEventsStatement :: Statement.Statement Text [EventRecordRaw]
allEventsStatement =
  Statement.preparable
    "select key, value, serialization from dbos.workflow_events where workflow_uuid = $1 order by key"
    (Encoders.param (Encoders.nonNullable Encoders.text))
    ( Decoders.rowList
        ( EventRecordRaw
            <$> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
        )
    )

-- | One stored stream entry, with its offset and writer step. Mirrors the
-- rows selected by @get_all_stream_entries@.
data StreamEntryRaw = StreamEntryRaw
  { streamEntryRawKey           :: Text,
    streamEntryRawOffset        :: Int32,
    streamEntryRawValue         :: Text,
    streamEntryRawSerialization :: Maybe Text,
    streamEntryRawStepId        :: Int32
  }
  deriving stock (Eq, Show)

data StreamPageRaw = StreamPageRaw
  { streamPageRawStatus        :: Text,
    streamPageRawOffset         :: Maybe Int32,
    streamPageRawValue          :: Maybe Text,
    streamPageRawSerialization  :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Append at max(offset)+1. A concurrent writer may win that offset; the
-- caller retries when this statement affects no row.
streamWriteStatement :: Statement.Statement (Text, Int32, Text, Text, Maybe Text) Int64
streamWriteStatement =
  Statement.preparable
    ( "insert into dbos.streams (workflow_uuid, function_id, key, value, serialization, \"offset\") \
      \select $1, $2, $3, $4, $5, coalesce((select max(\"offset\") from dbos.streams where workflow_uuid = $1 and key = $3), -1) + 1 \
      \on conflict do nothing"
    )
    ( contramap (\(wid, _, _, _, _) -> wid) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, stepId, _, _, _) -> stepId) (Encoders.param (Encoders.nonNullable Encoders.int4))
        <> contramap (\(_, _, key, _, _) -> key) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, value, _) -> value) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, _, _, serialization) -> serialization) (Encoders.param (Encoders.nullable Encoders.text))
    )
    Decoders.rowsAffected

-- | Reads a bounded run from one snapshot. The workflow row anchors the
-- LEFT JOIN so an empty range still reports producer status.
streamPageStatement :: Statement.Statement (Text, Text, Int32, Int64) [StreamPageRaw]
streamPageStatement =
  Statement.preparable
    ( "select w.status, s.\"offset\" as stream_offset, s.value, s.serialization from dbos.workflow_status w \
      \left join dbos.streams s on s.workflow_uuid = w.workflow_uuid and s.key = $2 \
      \and s.\"offset\" >= $3 and s.\"offset\" < $4 \
      \where w.workflow_uuid = $1 order by s.\"offset\""
    )
    ( contramap (\(wid, _, _, _) -> wid) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, key, _, _) -> key) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, offset, _) -> offset) (Encoders.param (Encoders.nonNullable Encoders.int4))
        <> contramap (\(_, _, _, end) -> end) (Encoders.param (Encoders.nonNullable Encoders.int8))
    )
    ( Decoders.rowList
        ( StreamPageRaw
            <$> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.int4)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
        )
    )

-- | Lists a workflow's entries in key and offset order.
allStreamEntriesStatement :: Statement.Statement Text [StreamEntryRaw]
allStreamEntriesStatement =
  Statement.preparable
    "select key, \"offset\", value, serialization, function_id from dbos.streams where workflow_uuid = $1 order by key, \"offset\""
    (Encoders.param (Encoders.nonNullable Encoders.text))
    ( Decoders.rowList
        ( StreamEntryRaw
            <$> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nonNullable Decoders.int4)
            <*> Decoders.column (Decoders.nonNullable Decoders.text)
            <*> Decoders.column (Decoders.nullable Decoders.text)
            <*> Decoders.column (Decoders.nonNullable Decoders.int4)
        )
    )

-- Child workflows: the parent's launch step (postgres.rs
-- record_child_workflow_on)

-- | The launch of one child: whose step it occupies, under what name, and
-- the half pair of timestamps (a start without a completion measures
-- nothing, so the completion is stamped only when a start is offered).
data RecordChildWorkflowParams = RecordChildWorkflowParams
  { recordChildParentId        :: Text,
    recordChildChildId         :: Text,
    recordChildStepId          :: Int,
    recordChildStepName        :: Text,
    recordChildStartedAt       :: Maybe Int64,
    recordChildCompletedAt     :: Maybe Int64,
    recordChildAppName         :: Maybe Text
  }

-- | Whether any step of the parent but this one still records the child:
-- a rewind deletes a parent's step records from its rewind point on and
-- keeps the children they named, so a replayed parent re-reaching the start
-- adopts the child rather than refusing the id as in use. A record at the
-- caller's own step is this start's own, written by an adoption whose commit
-- acknowledgement was lost, so it does not count. Mirrors the oracle's
-- @is_rewound_child@ lookup (@EXISTS@ reads as a boolean on every backend).
rewoundChildStatement :: Statement.Statement (Text, Text, Int32) Bool
rewoundChildStatement =
  Statement.preparable
    "select exists (select 1 from dbos.operation_outputs where workflow_uuid = $1 and child_workflow_id = $2 and function_id <> $3)"
    ( contramap (\(parent, _, _) -> parent) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, child, _) -> child) (Encoders.param (Encoders.nonNullable Encoders.text))
        <> contramap (\(_, _, step) -> step) (Encoders.param (Encoders.nonNullable Encoders.int4))
    )
    (Decoders.singleRow (Decoders.column (Decoders.nonNullable Decoders.bool)))

-- | Records the launch, and reports back the stored child id: the same child
-- is an idempotent retry, a different one is nondeterminism. The self-update
-- reads the row back rather than writing it, so a retry stamps a new clock
-- reading without failing the comparison.
recordChildWorkflowStatement :: RecordChildWorkflowParams -> Statement.Statement () (Maybe Text)
recordChildWorkflowStatement params =
  sqlQueryTypedStatement [typedSql|
    insert into dbos.operation_outputs
      (workflow_uuid, function_id, function_name, child_workflow_id,
       started_at_epoch_ms, completed_at_epoch_ms, application_name)
    values
      (${recordChildParentId}, ${recordChildStepId}, ${recordChildStepName}, ${recordChildChildId},
       ${recordChildStartedAt}, ${recordChildCompletedAt}, ${recordChildAppName})
    on conflict (workflow_uuid, function_id) do update
    set child_workflow_id = dbos.operation_outputs.child_workflow_id
    returning child_workflow_id
  |]
  where
    RecordChildWorkflowParams {..} = params
