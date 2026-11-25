{-# LANGUAGE DataKinds           #-}
{-# LANGUAGE LambdaCase          #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings   #-}
{-# LANGUAGE QuasiQuotes         #-}
{-# LANGUAGE TypeFamilies        #-}
{-# OPTIONS_GHC -Wno-orphans #-}

-- | Postgres system database: @[typedSql| ... |]@ sessions over an explicit
-- pool, in one module. The session half pins each statement's SQL
-- (explicit column lists; star selects are rejected at compile time) and
-- decodes rows into domain types at the boundary; the pool half runs those
-- sessions with polling loops for blocking reads.
module DBOS.Internal.SystemDB.Postgres.Backend
  ( Pool.Pool,
    WorkflowStartDecision (..),
    DbosMigration (..),
    acquirePool,
    dequeueWorkflows,
    dequeueWorkflowsSession,
    fetchMigrationVersion,
    fetchNotification,
    fetchNotificationSession,
    fetchQueueWorkerConcurrency,
    fetchQueueWorkerConcurrencySession,
    fetchRecvStepSession,
    fetchWorkflowStatuses,
    fetchWorkflowStatusesSession,
    legacyGetEvent,
    getEventBlocking,
    getEventSession,
    listWorkflowIdsByName,
    listWorkflowIdsByNameSession,
    migrationVersionSession,
    probeNotificationSession,
    recordOperationError,
    recordOperationErrorSession,
    recordOperationOutput,
    recordOperationOutputSession,
    recordRecvSession,
    recordSleepSession,
    recvMessage,
    legacyReenqueueForRecovery,
    reenqueueForRecoverySession,
    registerQueue,
    registerQueueSession,
    releasePool,
    releaseWorkflowClaim,
    releaseWorkflowClaimSession,
    runDb,
    runDbOrFail,
    legacySendMessage,
    legacySendMessages,
    sendMessagesSession,
    sendBatchInTx,
    sendMessageInTx,
    enqueueInTx,
    initWorkflowAs,
    legacySetEvent,
    setEventSession,
    takeNotificationSession,
    updateQueueWorkerConcurrency,
    updateQueueWorkerConcurrencySession,
    -- * Backend handle (postgres.rs rewrite, Phase 7)
    Settings (..),
    Config (..),
    defaultSettings,
    configNew,
    configFromEnv,
    PostgresSystemDB (..),
    fromPool,
    acquirePostgresSystemDB,
    activatePostgresSystemDB,
    releasePostgresSystemDB,
    withPostgresSystemDB,
    verifySystemDatabase,
    migrationCeiling,
    runSession,
    runTransaction,
    isTransportFailure,
    PollingConcurrency (PollingDefault, PollingUnlimited),
    pollingAtMost,
    pollingPermits,
    classifyUsageError,
    isUniqueViolation,
    isForeignKeyViolation,
    Dialect (..),
    parseDialect,
    queueClaimLockKey,
    partitionClaimQueueId,
    partitionClaimLockId,
  )
where

import DBOS.Internal.Prelude

import Data.Aeson (eitherDecodeStrict)
import Data.Aeson qualified as Aeson
import Data.ByteString.Lazy qualified as LBS
import Data.Int (Int32, Int64)
import Data.List qualified as List
import Data.Map.Strict qualified as Map
import Data.Set qualified as Set
import Data.Text qualified as Text
import Data.Digest.Pure.SHA (bytestringDigest, sha256)
import Data.Text.Encoding (decodeUtf8, encodeUtf8)
import Data.UUID qualified as UUID
import Data.UUID.V4 qualified as UUID.V4
import DBOS.Internal.SystemDB.Class (SystemDB (..))
import DBOS.Internal.SystemDB.Error (BackendError (..), BackendErrorKind (..), Error (..), encodePortableError, invalidInput, shouldRecord)
import DBOS.Internal.SystemDB.Notify (Registry, Subscription, eventKey, eventsChannel, messageKey, newRegistry, notified, streamKey, streamsChannel, subscribe, unsubscribe, wake)
import DBOS.Internal.SystemDB.Postgres.Notifier (Notifier, enable, notifierNew, run, signal, stop)
import DBOS.Internal.SystemDB.Postgres.Statements qualified as Statements
import DBOS.Internal.SystemDB.Retry (RetryPolicy (..), SysdbEvent (..), defaultRetryPolicy, uuidEntropy, withRetry, withoutConflictReplay)
import DBOS.Internal.SystemDB.Types (ApplicationRowCounts (..), ApplicationVersion (..), AppScope (..), AttributeUpdate (..), AwaitedOutcome (..), Debounce (..), DebounceHolder (..), DebounceRequest (..), Dequeued (..), DequeueStop (..), Duration, EncodedValue (..), EventRecord (..), ExecutorId (..), Fork (..), ForkOptions (..), ForkPoint (..), GetEventCaller (..), IdleTransactionTimeout (..), MessageUUID (..), NewQueue (..), NewSchedule (..), NewWorkflow (..), NotificationRecord (..), NotificationRow (..), OnExistingQueue (..), Outcome (..), OutcomeWrite (..), PollingConcurrency (PollingDefault, PollingUnlimited), QueueName (..), InitWorkflowCaller (..), WorkflowIdReusePolicy (..), QueueRecord (..), UpsertedQueue (..), UpdatedQueue (..), RateLimit (..), RenameBatching (..), RenameFrom, ScheduleFilter (..), ScheduleRecord (..), ScheduleStatus (..), ScheduleUpdate (..), EncodedSendMessage (..), Serialization (..), SerializedWorkflowValue (..), StepRecord (..), StepTiming (..), StreamRead (..), StreamRecord (..), SysRewindOptions (..), Timestamp (..), Topic (..), VersionInfo (..), WorkflowDelay (..), WorkflowFilter (..), WorkflowId (..), WorkflowInitResult (..), WakeTime (..), QualifiedWorkflowName, qualifiedName, qualifiedClassName, qualifiedConfigName, WorkflowOwner (..), DeleteCaller (..), StepCaller (..), WorkflowRecord (..), WorkflowStatus (..), WrittenBy (..), pollingAtMost, pollingPermits, addTimeout, applyQueueUpdate, changeIsLeave, changeSet, closeStreamStepName, createScheduleStepName, debounceStepName, debounceValidate, deleteScheduleStepName, deleteStepName, dequeueSweepCap, partitionSweepBatchSize, durationAsMillis, durationSeconds, DatabaseTime (..), durationFromMs, durationFromSecs, durationSince, durationToMs, forkOptionsValidate, forkProblems, forkValidate, getEventStepName, getScheduleStepName, idleTimeoutMillis, idleTimeoutParameter, idleTimeoutValidate, initialStatus, internalQueueName, isQueueUpdateEmpty, isScheduleUpdateEmpty, isStreamClosed, listSchedulesStepName, messageUUIDForSend, nullTopicSentinel, outcomeColumns, outcomeStatus, parseScheduleStatus, parseWorkflowStatus, pauseScheduleStepName, portableJsonSerialization, forkStepName, cancelStepName, recvStepName, renameFromApplication, resumeStepName, renderApplicationName, resumeScheduleStepName, rewindStepName, scheduleStatusText, secondsDuration, sendBulkStepName, sendStepName, setEventStepName, sleepStepName, streamClosedSentinel, sysRewindValidate, timestampFromEpochMs, timestampFromIso8601, timestampNow, timestampToEpochMs, timestampToIso8601, updateScheduleStepName, upsertScheduleStepName, urlSetsIdleTimeout, databaseTimeNow, validateAttributeUpdate, validateAttributes, validateNewWorkflow, refuseSelfTarget, validateSendKeys, workflowStatusText, writeStreamStepName, databaseTimeRead, saturateTimeout, wakeArrives, wakeRemaining)
import DBOS.Internal.SystemDB.Types qualified as Types
import DBOS.Internal.Transact.Logger (SomeTracer, runTracer)
import DBOS.Internal.Transact.Serialization (codecErrorText, decodeWorkflowValue, encodeWorkflowValue)
import Hasql.Connection.Settings qualified as Connection
import Hasql.Decoders qualified as Decoders
import Hasql.Errors qualified as Errors
import Hasql.Pool qualified as Pool
import Hasql.Pool.Config qualified as PoolConfig
import Hasql.Session (Session)
import Hasql.Session qualified as Session
import Hasql.Transaction qualified as Tx
import Hasql.Transaction.Sessions qualified as TxSessions
import IHP.TypedSql.Hasql (sqlExecTypedSession, sqlQueryTypedSession, typedSql)

import IHP.TypedSql.Id (Id' (..))
import IHP.TypedSql.Row (TypedSqlRow (..))
import IHP.TypedSql.RowType (SqlRow)
import Pqi.Ffi qualified as Pqi
import System.Environment (lookupEnv)
import System.Timeout qualified as Timeout

type NotificationRaw =
  SqlRow
    '[ '("destination_uuid", Id' "workflow_status"),
       '("topic", Maybe Text),
       '("message", Text),
       '("message_uuid", Id' "notifications"),
       '("serialization", Maybe Text),
       '("consumed", Bool)
     ]

fetchNotificationSession ::
  MessageUUID ->
  Session (Maybe NotificationRow)
fetchNotificationSession (MessageUUID messageUUID) =
  fmap decodeNotificationRow
    <$> sqlQueryTypedSession [typedSql|
    select
      destination_uuid,
      topic,
      message,
      message_uuid,
      serialization,
      consumed
    from dbos.notifications
    where message_uuid = ${messageUUID}
    limit 1
  |]

-- | Highest applied migration version. The ceiling this port tracks is 125
-- (ranges 1–47 + 100–125); a higher value means a newer SDK (Python/TS
-- 124–125) has migrated the shared database, which launch tolerates. The
-- pinned queries are verified against 125. Decoded by the instance below.
newtype DbosMigration = DbosMigration Int64
  deriving stock (Eq, Show)

instance TypedSqlRow DbosMigration where
  typedSqlRowDecoder = DbosMigration <$> Decoders.column (Decoders.nonNullable Decoders.int8)

migrationVersionSession :: Session (Maybe DbosMigration)
migrationVersionSession =  sqlQueryTypedSession [typedSql|
    select version
    from dbos.dbos_migrations
    order by version desc
    limit 1
  |]

-- | The database's clock, as @init_workflow@ returns it: what a wait for a
-- deadline the database set is measured from. Mirrors the oracle's
-- @SELECT (EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint@.
databaseTimeSession :: Session Int64
databaseTimeSession = sqlQueryTypedSession [typedSql|
    select coalesce((extract(epoch from clock_timestamp()) * 1000)::bigint, 0) as db_now
  |]

recordOperationOutputSession ::
  WorkflowId ->
  Int ->
  Text ->
  SerializedWorkflowValue ->
  Session ()
recordOperationOutputSession
  (WorkflowId workflowId)
  operationId
  operationName
  output =
    let functionId = fromIntegral operationId :: Int
        outputText = output.serializedText
        serialization = serializedWorkflowSerialization (Just output)
     in void $ sqlExecTypedSession [typedSql|
            insert into dbos.operation_outputs
              (
                workflow_uuid,
                function_id,
                function_name,
                output,
                error,
                child_workflow_id,
                started_at_epoch_ms,
                completed_at_epoch_ms,
                serialization
              )
            values
              (
                ${workflowId},
                ${functionId},
                ${operationName},
                ${outputText},
                null,
                null,
                (extract(epoch from clock_timestamp()) * 1000)::bigint,
                (extract(epoch from clock_timestamp()) * 1000)::bigint,
                ${serialization}::text
              )
            on conflict (workflow_uuid, function_id) do nothing
          |]

recordOperationErrorSession ::
  WorkflowId ->
  Int ->
  Text ->
  SerializedWorkflowValue ->
  Session ()
recordOperationErrorSession
  (WorkflowId workflowId)
  operationId
  operationName
  errorValue =
    let functionId = fromIntegral operationId :: Int
        errorText = errorValue.serializedText
        serialization = serializedWorkflowSerialization (Just errorValue)
     in void $ sqlExecTypedSession [typedSql|
            insert into dbos.operation_outputs
              (
                workflow_uuid,
                function_id,
                function_name,
                output,
                error,
                child_workflow_id,
                started_at_epoch_ms,
                completed_at_epoch_ms,
                serialization
              )
            values
              (
                ${workflowId},
                ${functionId},
                ${operationName},
                null,
                ${errorText},
                null,
                (extract(epoch from clock_timestamp()) * 1000)::bigint,
                (extract(epoch from clock_timestamp()) * 1000)::bigint,
                ${serialization}::text
              )
            on conflict (workflow_uuid, function_id) do nothing
          |]

-- | Record a durable sleep: the wake time is the output and 'completed_at'
-- is stamped at the wake time (in the future), so a replay waits only the
-- remainder instead of the whole duration.
recordSleepSession ::
  WorkflowId ->
  Int ->
  Text ->
  SerializedWorkflowValue ->
  Timestamp ->
  Timestamp ->
  Session ()
recordSleepSession
  (WorkflowId workflowId)
  operationId
  operationName
  output
  (Timestamp startedMs)
  (Timestamp completedMs) =
    let functionId = fromIntegral operationId :: Int
        outputText = output.serializedText
        serialization = serializedWorkflowSerialization (Just output)
     in void $ sqlExecTypedSession [typedSql|
            insert into dbos.operation_outputs
              (
                workflow_uuid,
                function_id,
                function_name,
                output,
                error,
                child_workflow_id,
                started_at_epoch_ms,
                completed_at_epoch_ms,
                serialization
              )
            values
              (
                ${workflowId},
                ${functionId},
                ${operationName},
                ${outputText},
                null,
                null,
                ${startedMs},
                ${completedMs},
                ${serialization}::text
              )
            on conflict (workflow_uuid, function_id) do nothing
          |]

-- | Publish a workflow event, replacing any value already under the key.
setEventSession ::
  WorkflowId ->
  Text ->
  SerializedWorkflowValue ->
  Session ()
setEventSession (WorkflowId workflowId) key value =
  let valueText = value.serializedText
      serialization = serializedWorkflowSerialization (Just value)
   in void $ sqlExecTypedSession [typedSql|
          insert into dbos.workflow_events
            (
              workflow_uuid,
              key,
              value,
              serialization
            )
          values
            (
              ${workflowId},
              ${key},
              ${valueText},
              ${serialization}::text
            )
          on conflict (workflow_uuid, key) do update
          set value = excluded.value,
              serialization = excluded.serialization
        |]

-- | Read a published event by name, or nothing when no value is there yet.
-- A missing key is a value ('Nothing'), never an error.
getEventSession ::
  WorkflowId ->
  Text ->
  Session (Maybe SerializedWorkflowValue)
getEventSession (WorkflowId workflowId) key =
  fmap decodeEventValue
    <$> sqlQueryTypedSession [typedSql|
    select value, serialization
    from dbos.workflow_events
    where workflow_uuid = ${workflowId}
      and key = ${key}
    limit 1
  |]
  where
    decodeEventValue row =
      SerializedWorkflowValue
        { serializedText = row.value,
          serializedSerialization = Serialization <$> row.serialization
        }

-- | Insert one row per message, keyed so a resend under the same idempotency
-- key is a no-op. Mirrors @deliver@: the message id is @key::destination@ for
-- a keyed send and @fallback::destination@ otherwise, always scoped per
-- recipient. The batch is one statement, so it is all-or-nothing.
sendMessagesSession ::
  [MessageUUID] ->
  [EncodedSendMessage] ->
  Session ()
sendMessagesSession fallbackIds messages =
  void $ sqlExecTypedSession [typedSql|
    insert into dbos.notifications
      (
        destination_uuid,
        topic,
        message,
        message_uuid,
        serialization
      )
    select
      m.destination_uuid,
      m.topic,
      m.message,
      m.message_uuid,
      s.serialization
    from unnest(
      ${destinationIds}::text[],
      ${topics}::text[],
      ${payloads}::text[],
      ${messageIds}::text[]
    ) as m(destination_uuid, topic, message, message_uuid),
    (select ${serialization}::text) as s(serialization)
    on conflict (message_uuid) do nothing
  |]
  where
    destinationIds =
      [ let WorkflowId destination = m.sendDestinationId
         in destination
        | m <- messages
      ]
    topics =
      [ maybe nullTopicSentinel (\(Topic name) -> name) m.sendTopic
        | m <- messages
      ]
    payloads = [m.sendMessageBody.serializedText | m <- messages]
    messageIds = zipWith messageUUIDForSend fallbackIds messages
    -- One serialization for the batch, as in the oracle.
    serialization =
      case messages of
        []      -> "json"
        (m : _) -> maybe "json" (\(Serialization tag) -> tag) m.sendMessageBody.serializedSerialization

-- | Whether an unconsumed message is waiting on the topic. A yes/no question,
-- bounded to one row: the poll a waiting @recv@ runs once per interval.
probeNotificationSession ::
  WorkflowId ->
  Maybe Topic ->
  Session Bool
probeNotificationSession (WorkflowId workflowId) topic = do
  found <-
    sqlQueryTypedSession [typedSql|
      select 1
      from dbos.notifications
      where destination_uuid = ${workflowId}
        and topic = ${storedTopic}
        and consumed = false
      limit 1
    |]
  pure (maybe False (const True) found)
  where
    storedTopic = maybe nullTopicSentinel (\(Topic name) -> name) topic

-- | Take the oldest unconsumed message and record it as the @DBOS.recv@ step
-- in one statement, so a taken message is never one nobody recorded. Returns
-- the message when one was taken. A second take of the same step (a duplicate
-- execution racing the winner) takes another message but the step row already
-- exists, so the insert is a no-op and the caller falls back to the winner's
-- record instead of dying on the conflict.
takeNotificationSession ::
  WorkflowId ->
  Int ->
  Maybe Topic ->
  Timestamp ->
  Timestamp ->
  Session (Maybe SerializedWorkflowValue)
takeNotificationSession
  (WorkflowId workflowId)
  operationId
  topic
  (Timestamp startedMs)
  (Timestamp completedMs) = do
    rows <-
      sqlQueryTypedSession [typedSql|
        with taken as (
          update dbos.notifications
          set consumed = true
          where message_uuid = (
            select message_uuid
            from dbos.notifications
            where destination_uuid = ${workflowId}
              and topic = ${storedTopic}
              and consumed = false
            order by created_at_epoch_ms asc
            limit 1
          )
          and consumed = false
          returning message, serialization
        )
        insert into dbos.operation_outputs
          (
            workflow_uuid,
            function_id,
            function_name,
            output,
            error,
            child_workflow_id,
            started_at_epoch_ms,
            completed_at_epoch_ms,
            serialization
          )
        select
          ${workflowId},
          ${functionId},
          ${recvStepName},
          taken.message,
          null,
          null,
          ${startedMs},
          ${completedMs},
          taken.serialization
        from taken
        on conflict (workflow_uuid, function_id) do nothing
        returning output, serialization
      |]
    pure (listToMaybe rows >>= decodeTaken)
  where
    storedTopic = maybe nullTopicSentinel (\(Topic name) -> name) topic
    functionId = fromIntegral operationId :: Int
    decodeTaken row = serializedWorkflowValue row.output row.serialization

-- | The @DBOS.recv@ step as recorded, distinguishing three cases: no step
-- (@Nothing@), a recorded absence such as a timeout (@Just Nothing@), and a
-- taken message (@Just (Just value)@). SQL NULL output is the recorded
-- absence, matching the oracle's @Outcome::Output(None)@.
fetchRecvStepSession ::
  WorkflowId ->
  Int ->
  Session (Maybe (Maybe SerializedWorkflowValue))
fetchRecvStepSession (WorkflowId workflowId) operationId =
  fmap decodeRecvStep
    <$> sqlQueryTypedSession [typedSql|
    select output, serialization
    from dbos.operation_outputs
    where workflow_uuid = ${workflowId}
      and function_id = ${functionId}
      and function_name = ${recvStepName}
    limit 1
  |]
  where
    functionId = fromIntegral operationId :: Int
    decodeRecvStep row = serializedWorkflowValue row.output row.serialization

-- | Record a @DBOS.recv@ step that took nothing (a timeout). The absence is
-- SQL NULL output, which a replay reads back as @Just Nothing@.
recordRecvSession ::
  WorkflowId ->
  Int ->
  Maybe SerializedWorkflowValue ->
  Timestamp ->
  Timestamp ->
  Session ()
recordRecvSession
  (WorkflowId workflowId)
  operationId
  taken
  (Timestamp startedMs)
  (Timestamp completedMs) =
    void $ sqlExecTypedSession [typedSql|
      insert into dbos.operation_outputs
        (
          workflow_uuid,
          function_id,
          function_name,
          output,
          error,
          child_workflow_id,
          started_at_epoch_ms,
          completed_at_epoch_ms,
          serialization
        )
      values
        (
          ${workflowId},
          ${functionId},
          ${recvStepName},
          ${outputText}::text,
          null,
          null,
          ${startedMs},
          ${completedMs},
          ${serialization}::text
        )
      on conflict (workflow_uuid, function_id) do nothing
    |]
  where
    functionId = fromIntegral operationId :: Int
    outputText = (.serializedText) <$> taken
    serialization = serializedWorkflowSerialization taken

-- | Workflow ids with the given name, newest first. The approval list asks
-- the database rather than remembering what this process started.
listWorkflowIdsByNameSession ::
  Text ->
  Int64 ->
  Session [WorkflowId]
listWorkflowIdsByNameSession workflowName limitCount = do
  rows <-
    sqlQueryTypedSession [typedSql|
      select workflow_uuid
      from dbos.workflow_status
      where name = ${workflowName}
      order by created_at desc, workflow_uuid desc
      limit ${limitCount}
    |]
  pure [WorkflowId key | Id key <- rows]

-- | Register a queue, seeding its worker concurrency. 'LeaveExisting' leaves
-- an existing row alone; 'UpdateExisting' overwrites it.
registerQueueSession ::
  QueueName ->
  Maybe Int ->
  OnExistingQueue ->
  Session ()
registerQueueSession (QueueName queueName) workerConcurrency onExisting =
  case onExisting of
    LeaveExisting ->
      void $ sqlExecTypedSession [typedSql|
        insert into dbos.queues
          (name, worker_concurrency, created_at, updated_at)
        values
          (
            ${queueName},
            ${workerConcurrency},
            (extract(epoch from clock_timestamp()) * 1000)::bigint,
            (extract(epoch from clock_timestamp()) * 1000)::bigint
          )
        on conflict (name) do nothing
      |]
    UpdateExisting ->
      overwrite
  where
    overwrite =
      void $ sqlExecTypedSession [typedSql|
        insert into dbos.queues
          (name, worker_concurrency, created_at, updated_at)
        values
          (
            ${queueName},
            ${workerConcurrency},
            (extract(epoch from clock_timestamp()) * 1000)::bigint,
            (extract(epoch from clock_timestamp()) * 1000)::bigint
          )
        on conflict (name) do update
        set worker_concurrency = excluded.worker_concurrency,
            updated_at = excluded.updated_at
      |]

-- | The limit stored in the queue's row, which is what a dequeue honours.
fetchQueueWorkerConcurrencySession ::
  QueueName ->
  Session (Maybe Int)
fetchQueueWorkerConcurrencySession (QueueName queueName) = do
  stored <-
    sqlQueryTypedSession [typedSql|
      select worker_concurrency
      from dbos.queues
      where name = ${queueName}
      limit 1
    |]
  pure (join stored)

-- | The Apply button: change the stored limit without a restart. Every worker
-- re-reads the row, so the whole fleet picks it up.
updateQueueWorkerConcurrencySession ::
  QueueName ->
  Int ->
  Session ()
updateQueueWorkerConcurrencySession (QueueName queueName) workerConcurrency =
  void $ sqlExecTypedSession [typedSql|
    update dbos.queues
    set worker_concurrency = ${workerConcurrency},
        updated_at = (extract(epoch from clock_timestamp()) * 1000)::bigint
    where name = ${queueName}
  |]

-- | Claim up to the stored worker-concurrency limit, counting this executor's
-- own running workflows against it, oldest first. A missing queue row or a
-- NULL limit means unbounded, matching the oracle (the internal queue carries
-- no row). The candidates are locked @SKIP LOCKED@ so peers step over rows
-- another executor is claiming, and the outer update re-checks @ENQUEUED@ so
-- a lost race claims nothing.
dequeueWorkflowsSession ::
  QueueName ->
  ExecutorId ->
  ApplicationVersion ->
  Session [WorkflowId]
dequeueWorkflowsSession (QueueName queueName) (ExecutorId executorId) (ApplicationVersion applicationVersion) = do
  claimed <-
    sqlQueryTypedSession [typedSql|
      with candidates as (
        select w.workflow_uuid
        from dbos.workflow_status w
        where w.queue_name = ${queueName}
          and w.status = 'ENQUEUED'
        order by w.priority asc, w.created_at asc
        limit (
          select case
            when count(*) filter (where q.worker_concurrency is not null) = 0 then null
            else greatest(
              max(q.worker_concurrency) - (
                select count(*)
                from dbos.workflow_status r
                where r.queue_name = ${queueName}
                  and r.status = 'PENDING'
                  and r.executor_id = ${executorId}
              ),
              0
            )
          end
          from dbos.queues q
          where q.name = ${queueName}
        )
        for update skip locked
      )
      update dbos.workflow_status
      set status = 'PENDING',
          executor_id = ${executorId},
          application_version = ${applicationVersion},
          started_at_epoch_ms = (extract(epoch from clock_timestamp()) * 1000)::bigint,
          updated_at = (extract(epoch from clock_timestamp()) * 1000)::bigint,
          recovery_attempts = coalesce(recovery_attempts, 0) + 1
      where workflow_uuid in (select workflow_uuid from candidates)
        and status = 'ENQUEUED'
      returning workflow_uuid
    |]
  pure [WorkflowId key | Id key <- claimed]

-- | Statuses for a batch of workflows, for the queue tab's counts.
fetchWorkflowStatusesSession ::
  [WorkflowId] ->
  Session [(WorkflowId, WorkflowStatus)]
fetchWorkflowStatusesSession workflowIds = do
  rows <-
    sqlQueryTypedSession [typedSql|
      select workflow_uuid, status
      from dbos.workflow_status
      where workflow_uuid = any(${ids}::text[])
    |]
  -- One undecodable row (a status this port does not know yet) skips instead
  -- of failing the whole batch; the queue tab counts what it can read.
  pure (mapMaybe decodeStatus rows)
  where
    ids = [workflowId | WorkflowId workflowId <- workflowIds]
    decodeStatus row = case row.workflow_uuid of
      Id key -> (,) (WorkflowId key) <$> either (const Nothing) Just (parseWorkflowStatus (fromMaybe "" row.status))

-- | Return a dead executor's abandoned workflows to their queues. One
-- statement: @PENDING@ rows it owns go back to @ENQUEUED@ with no start
-- time, so the queue wait does not read as execution. A repeat costs
-- nothing — a row a live executor has since claimed no longer matches.
reenqueueForRecoverySession ::
  ExecutorId ->
  ApplicationVersion ->
  QueueName ->
  Session [WorkflowId]
reenqueueForRecoverySession (ExecutorId executorId) (ApplicationVersion applicationVersion) (QueueName recoveryQueue) = do
  recovered <-
    sqlQueryTypedSession [typedSql|
      update dbos.workflow_status
      set status = 'ENQUEUED',
          started_at_epoch_ms = null,
          updated_at = (extract(epoch from clock_timestamp()) * 1000)::bigint,
          queue_name = coalesce(nullif(queue_name, ''), ${recoveryQueue})
      where status = 'PENDING'
        and executor_id = ${executorId}
        and application_version = ${applicationVersion}
      returning workflow_uuid
    |]
  pure [WorkflowId key | Id key <- recovered]

-- | Release this executor's own claim on a workflow it will not run back to
-- @ENQUEUED@, so a later pass — here or after a restart — can pick it up.
-- The @PENDING@-and-owner guard means a row another executor has since
-- claimed (or finished) is never touched; a repeat costs nothing.
releaseWorkflowClaimSession ::
  ExecutorId ->
  WorkflowId ->
  Session ()
releaseWorkflowClaimSession (ExecutorId executorId) (WorkflowId workflowId) =
  void $ sqlExecTypedSession [typedSql|
    update dbos.workflow_status
    set status = 'ENQUEUED',
        executor_id = null,
        started_at_epoch_ms = null,
        updated_at = (extract(epoch from clock_timestamp()) * 1000)::bigint
    where workflow_uuid = ${workflowId}
      and status = 'PENDING'
      and executor_id = ${executorId}
  |]

decodeNotificationRow :: NotificationRaw -> NotificationRow
decodeNotificationRow row =
  NotificationRow
    { notificationDestinationId = case row.destination_uuid of Id key -> WorkflowId key,
      -- @topic@ is nullable in the schema; Python writes the
      -- @__null__topic__@ sentinel instead, so a null here fails downstream
      -- rather than crashing the row decode.
      notificationTopic = fromMaybe "" row.topic,
      notificationMessage =
        SerializedWorkflowValue
          { serializedText = row.message,
            serializedSerialization = Serialization <$> row.serialization
          },
      notificationMessageUUID = case row.message_uuid of Id key -> MessageUUID key,
      notificationConsumed = row.consumed
    }

serializedWorkflowValue ::
  Maybe Text ->
  Maybe Text ->
  Maybe SerializedWorkflowValue
serializedWorkflowValue value serialization =
  SerializedWorkflowValue <$> value <*> pure (Serialization <$> serialization)

serializedWorkflowSerialization :: Maybe SerializedWorkflowValue -> Maybe Text
serializedWorkflowSerialization value =
  case value >>= (.serializedSerialization) of
    Just (Serialization serialization) -> Just serialization
    Nothing                            -> Nothing

data WorkflowStartDecision
  = StartWorkflow
  | AwaitWorkflow
  deriving stock (Eq, Show)

-- | Whether a database error's message is really a transport failure wearing
-- a SQLSTATE. Only consulted for the internal-error class, where the code
-- says nothing beyond "something went wrong". The needles are Go's @net@
-- package errors, which is what CockroachDB embeds when the connection to a
-- client dies under it. Deliberately narrow: a false match here classifies a
-- permanent failure as a connection one, and 'withRetry' retries those
-- forever. Mirrors Rust @is_transport_failure@, including ASCII-only
-- case-folding.
isTransportFailure :: Text -> Bool
isTransportFailure message = any (`Text.isInfixOf` folded) needles
  where
    folded = Text.map asciiLower message
    asciiLower c
      | 'A' <= c && c <= 'Z' = toEnum (fromEnum c + 32)
      | otherwise = c
    needles =
      [ "i/o timeout",
        "broken pipe",
        "connection reset by peer",
        "connection refused",
        "use of closed network connection"
      ]

-- | A database call that never answered: pool exhaustion, a lost connection,
-- a session error. Thrown as the shared 'Error' channel's 'Backend' case
-- (never recorded) so a transient outage cannot become a permanent @ERROR@
-- workflow outcome; the row stays @PENDING@ for a later launch to recover.
-- Classification mirrors the oracle's: contention and connection trouble
-- may pass, a rejected statement will not.
classifyUsageError :: Pool.UsageError -> Error
classifyUsageError usage =
  Backend
    BackendError
      { backendMessage = message,
        backendSqlState = sqlState,
        backendKind = kind
      }
  where
    (message, sqlState, kind) = case usage of
      Pool.ConnectionUsageError connectionError ->
        (Errors.toDetailedText connectionError, Nothing, connectionKind connectionError)
      Pool.AcquisitionTimeoutUsageError ->
        ("connection acquisition timed out", Nothing, Connection)
      Pool.SessionUsageError sessionError ->
        (Errors.toDetailedText sessionError, sessionSqlState sessionError, sessionKind sessionError)

-- | The retry verdict for a hasql session failure. Mirrors Rust @classify@:
-- @40001@ and @40P01@ are transient; every other class-40 code is
-- permanent, because @40002@ is an integrity refusal and @40003@ may have
-- committed already. @08@, @53@ and @57@ are connection failures
-- (@53@ grouped with connections following Python, since running out of
-- connections is a failure to obtain one), except the exact codes
-- 'serverKind' carves out (@08P01@, @57014@, @57P04@); @XX@ reads the
-- message for a transport failure wearing an internal-error code;
-- everything else the server reports is permanent. A failure with no
-- SQLSTATE never reached the database: a lost connection may pass, while
-- driver and type failures will not. A script's server error carries the
-- same SQLSTATE a statement's does (hasql 2 reports BEGIN/COMMIT/ROLLBACK
-- failures separately), so both take one verdict.
sessionKind :: Errors.SessionError -> BackendErrorKind
sessionKind sessionError = case sessionError of
  Errors.ConnectionSessionError _ -> Connection
  Errors.StatementSessionError _ _ _ _ _ (Errors.ServerStatementError serverError) -> serverKind serverError
  Errors.ScriptSessionError _ serverError -> serverKind serverError
  _ -> Permanent

-- | The retry verdict for one server-reported error, by SQLSTATE code and
-- class. Class @40@ is not retried as a class: only @40001@ and @40P01@ are
-- conflicts, while @40002@ is an integrity refusal and @40003@ may already
-- have committed. @25P03@ is a lost connection by code, not by class: the server ended a
-- session left idle inside a transaction, so asking again on a new
-- connection is what a lost connection asks for. Three codes are carved
-- out of the connection classes, because asking again cannot help (Rust
-- #153): @57P04@ names a dropped database; @57014@ is a cancelled
-- statement, unless its message is CockroachDB ending the session under
-- it (see 'cockroachSessionCanceled'); @08P01@ is a malformed request.
-- The oracle splits @08P01@ by severity — FATAL from a pooler closing
-- the connection stays a connection failure — but hasql's @ServerError@
-- carries no severity, so the port refuses every @08P01@. Decided
-- 2026-11-09 under the oracle rule: Postgres raises @08P01@ only at
-- ERROR, and no pooler stands in this deployment; if one does, the arm
-- needs a severity the driver does not report. @08007@ stays in its
-- class: nothing Postgres raises carries it.
serverKind :: Errors.ServerError -> BackendErrorKind
serverKind (Errors.ServerError code message _ _ _)
  | code == "25P03" = Connection
  | code == "57P04" = Permanent
  | code == "57014" = if Text.strip message == cockroachSessionCanceled then Connection else Permanent
  | code == "08P01" = Permanent
  | code == "40001" || code == "40P01" = Transient
  | otherwise = case Text.take 2 code of
  "08"                              -> Connection
  "53"                              -> Connection
  "57"                              -> Connection
  "XX" | isTransportFailure message -> Connection
  _                                 -> Permanent

-- | The message CockroachDB attaches to @57014@ when it cuts off a
-- statement by draining the node or cancelling the session, rather than
-- by a statement timeout. The bare message — exactly, modulo whitespace
-- — is a connection failure; statement timeouts on both backends carry a
-- different message and stay permanent.
cockroachSessionCanceled :: Text
cockroachSessionCanceled = "query execution canceled"

-- | The SQLSTATE a session failure carries, if the server reported one.
sessionSqlState :: Errors.SessionError -> Maybe Text
sessionSqlState (Errors.StatementSessionError _ _ _ _ _ (Errors.ServerStatementError (Errors.ServerError code _ _ _ _))) = Just code
sessionSqlState (Errors.ScriptSessionError _ (Errors.ServerError code _ _ _ _)) = Just code
sessionSqlState _ = Nothing

-- | Connection-establishment failures: networking trouble and uncategorized
-- libpq errors may pass; authentication and compatibility failures will not.
connectionKind :: Errors.ConnectionError -> BackendErrorKind
connectionKind (Errors.NetworkingConnectionError _) = Connection
connectionKind (Errors.OtherConnectionError _)      = Connection
connectionKind _                                    = Permanent

-- Backend handle (postgres.rs rewrite, Phase 7). New code lands here behind
-- the @Postgres.*@ names the facade no longer re-exports; the old
-- pool-function block below stays untouched until P7.6 deletes it. Bodies
-- start as @undefined@ and are implemented one TDD cycle at a time.

-- | How a handle behaves against a database it is already connected to.
-- Split from 'Config' because the two constructors need different halves:
-- 'acquirePostgresSystemDB' must be told how to reach the database, while
-- 'fromPool' is handed a live pool and only needs this. Mirrors Rust
-- @Settings@ with owned 'Text' (lifetimes need no translation); @schema@
-- must be @"dbos"@ (ADR-0010), and @notificationCoalesce@ is the notifier's
-- coalescing window ('Nothing' takes the default).
data Settings = Settings
  { settingsSchema               :: Text,
    settingsRetry                :: RetryPolicy,
    settingsExecutorId           :: Maybe Text,
    settingsAppName              :: Maybe Text,
    settingsPollingConcurrency   :: PollingConcurrency,
    settingsNotificationCoalesce :: Maybe Duration
  }
  deriving stock (Eq, Show)

-- | The defaults every implementation shares. Mirrors Rust
-- @Settings::default@.
defaultSettings :: Settings
defaultSettings =
  Settings
    { settingsSchema = "dbos",
      settingsRetry = defaultRetryPolicy,
      settingsExecutorId = Nothing,
      settingsAppName = Nothing,
      settingsPollingConcurrency = PollingDefault,
      settingsNotificationCoalesce = Nothing
    }

-- | How to reach the system database. Mirrors Rust @Config@ minus the two
-- fields Haskell never uses: @use_listen_notify@ (a migration input, and
-- Haskell does not migrate) and @migrate@ (ADR-0004: the Rust runner owns
-- migrations; 'acquirePostgresSystemDB' verifies instead). @maxConnections@
-- defaults to 10, as in @Config::new@. @configIdleTransactionTimeout@ is
-- set on every connection 'acquirePostgresSystemDB' opens, unless the
-- URL's own options already set it; 'fromPool' leaves a handed pool
-- alone. Mirrors Rust @Config::idle_transaction_timeout@.
data Config = Config
  { configUrl                      :: Text,
    configMaxConnections           :: Word32,
    configIdleTransactionTimeout   :: IdleTransactionTimeout,
    configSettings                 :: Settings
  }
  deriving stock (Eq, Show)

-- | A configuration with the defaults every implementation shares. Mirrors
-- Rust @Config::new@.
configNew :: Text -> Config
configNew url =
  Config
    { configUrl = url,
      configMaxConnections = 10,
      configIdleTransactionTimeout = Default,
      configSettings = defaultSettings
    }

-- | A configuration from the environment: @DBOS_SYSTEM_DATABASE_URL@, falling back
-- to the @PG*@ variables (the standard libpq variables — no credentials are
-- invented when they are unset). What the tests and the starter app build on.
configFromEnv :: IO Config
configFromEnv = do
  databaseURL <- lookupEnv "DBOS_SYSTEM_DATABASE_URL"
  case databaseURL of
    Just url -> pure (configNew (Text.pack url))
    Nothing -> do
      host <- lookupEnv "PGHOST"
      port <- lookupEnv "PGPORT"
      dbname <- lookupEnv "PGDATABASE"
      user <- lookupEnv "PGUSER"
      password <- lookupEnv "PGPASSWORD"
      -- Userinfo carries a password only when PGPASSWORD set one; otherwise
      -- libpq's own pgpass/PGPASSWORD resolution applies, as it would for any
      -- other client. No credential is invented here.
      let userinfo = maybe "postgres" Text.pack user <> maybe "" ((":" <>) . Text.pack) password
      pure
        ( configNew
            ( "postgresql://"
                <> userinfo
                <> "@"
                <> maybe "127.0.0.1" Text.pack host
                <> ":"
                <> maybe "5432" Text.pack port
                <> "/"
                <> maybe "dbos" Text.pack dbname
            )
        )

-- | A system database backed by PostgreSQL. Mirrors Rust
-- @PostgresSystemDatabase@ minus the listener (the receive side of
-- LISTEN\/NOTIFY lands with its own port) and minus what polling-only drops:
-- no @Tables@ (typedSql pins @dbos.@ identifiers). @psdbPollingPermits@ is
-- the polling-concurrency semaphore as an STM counter ('pollingPermits' sets
-- its initial count); @psdbNotify@ is the waiter registry every wait
-- subscribes to and 'signal' wakes; @psdbNotifier@ is the outbound half
-- whose flush loop the engine spawns in P7.6; @psdbLog@ is the explicit
-- logger the retry loop warns through (Rule 5).
data PostgresSystemDB = PostgresSystemDB
  { psdbPool            :: Pool.Pool,
    psdbRetry           :: RetryPolicy,
    psdbExecutorId      :: Maybe Text,
    psdbAppName         :: Maybe Text,
    psdbPollingPermits  :: StrictTVar IO Int,
    psdbNotify          :: Registry,
    psdbNotifier        :: Notifier,
    -- | The notifier's flush loop, once 'activatePostgresSystemDB' has
    -- spawned it. Mirrors the oracle's @notifier_task@: 'close' takes it,
    -- waits out the final flush, and only then releases the pool.
    psdbNotifierTask    :: StrictMVar IO (Maybe (Async IO ())),
    -- | Set once 'releasePostgresSystemDB' has begun. Every later session
    -- fails permanently instead of polling a released pool; the oracle
    -- gets the same answer from sqlx's @PoolClosed@. A 'fromPool' handle
    -- over a shared pool owns its own flag, so closing one handle does not
    -- close a peer's.
    psdbClosed          :: StrictTVar IO Bool,
    psdbLog             :: SomeTracer IO,
    -- | The server's dialect, asked once and kept: claims and sweeps take
    -- advisory locks on Postgres and run at SERIALIZABLE on CockroachDB,
    -- which grants every advisory lock. Mirrors the oracle handle's cached
    -- @dialect@. 'Nothing' until the first claim asks.
    psdbDialect         :: StrictMVar IO (Maybe Dialect)
  }

-- | Builds a handle around a live pool. Mirrors Rust @from_pool@: the pool
-- size travels separately because a hasql pool does not report it, and the
-- schema is checked (only @"dbos"@ is served) rather than rendered.
fromPool :: Pool.Pool -> Word32 -> Settings -> SomeTracer IO -> IO PostgresSystemDB
fromPool pool poolSize settings tracer = do
  when (settings.settingsSchema /= "dbos") $
    throwIO (invalidInput "schema" ("only the dbos schema is served, not " <> settings.settingsSchema))
  permits <- newTVarIO (pollingPermits settings.settingsPollingConcurrency poolSize)
  registry <- newRegistry
  notifier <- notifierNew pool registry settings.settingsNotificationCoalesce tracer
  taskVar <- newMVar Nothing
  closed <- newTVarIO False
  dialect <- newMVar Nothing
  pure
    PostgresSystemDB
      { psdbPool = pool,
        psdbRetry = settings.settingsRetry,
        psdbExecutorId = settings.settingsExecutorId,
        psdbAppName = settings.settingsAppName,
        psdbPollingPermits = permits,
        psdbNotify = registry,
        psdbNotifier = notifier,
        psdbNotifierTask = taskVar,
        psdbClosed = closed,
        psdbLog = tracer,
        psdbDialect = dialect
      }

-- | Connects and verifies the schema is at the migration ceiling (125).
-- Verify-only: Haskell never migrates (ADR-0004) and never creates the
-- database; a missing or drifted schema is a 'Backend' 'Permanent' error,
-- not a build step.
acquirePostgresSystemDB :: Config -> SomeTracer IO -> IO PostgresSystemDB
acquirePostgresSystemDB config tracer = do
  -- Before anything touches the server, so a bad setting creates no
  -- database. Mirrors Rust @connect@'s validation.
  case idleTimeoutValidate config.configIdleTransactionTimeout of
    Left err -> throwIO err
    Right () -> do
      initTimeout <- case idleTimeoutMillis config.configIdleTransactionTimeout of
        Nothing -> pure Nothing
        Just millis -> do
          alreadySet <- optionsSetIdleTimeout config.configUrl
          pure (if alreadySet then Nothing else Just millis)
      pool <-
        Pool.acquire
          Pqi.adapter
          ( PoolConfig.settings
              ( [ PoolConfig.size (fromIntegral config.configMaxConnections),
                  PoolConfig.acquisitionTimeout 10,
                  PoolConfig.agingTimeout 1800,
                  PoolConfig.idlenessTimeout 1800,
                  PoolConfig.staticConnectionSettings (Connection.connectionString config.configUrl)
                ]
                  <> case initTimeout of
                    Nothing -> []
                    Just millis -> [PoolConfig.initSession (Session.script ("SET " <> idleTimeoutParameter <> " = " <> Text.pack (show millis)))]
              )
          )
      env <- fromPool pool config.configMaxConnections config.configSettings tracer
      verifySystemDatabase env >>= \case
        Left err -> Pool.release pool >> throwIO err
        Right () -> pure env

-- | Whether the URL's own options or @PGOPTIONS@ already set the
-- idle-transaction parameter, in which case a pool 'acquirePostgresSystemDB'
-- opens leaves them alone. Mirrors Rust
-- @options_set_idle_transaction_timeout@.
optionsSetIdleTimeout :: Text -> IO Bool
optionsSetIdleTimeout url = do
  pgOptions <- lookupEnv "PGOPTIONS"
  pure (urlSetsIdleTimeout url (Text.pack <$> pgOptions))

-- | Bracketed handle: acquires, runs, and releases the pool. Mirrors Rust
-- @close@ being what a shutdown waits on — here there are no tasks, so
-- closing is releasing the idle connections.
-- | Enables the notifier and spawns its flush loop. Separate from
-- construction because the two have different owners, exactly as in the
-- oracle: 'acquirePostgresSystemDB' connects, this activates, and 'close'
-- stops. Call once per handle.
activatePostgresSystemDB :: PostgresSystemDB -> IO ()
activatePostgresSystemDB env = do
  enable env.psdbNotifier
  current <- readMVar env.psdbNotifierTask
  running <- case current of
    Nothing -> pure False
    Just task -> isNothing <$> poll task
  -- Idempotent: a second activation leaves the live flush loop alone
  -- instead of forking a second one and orphaning the first.
  unless running $ do
    task <- async (run env.psdbNotifier)
    _ <- swapMVar env.psdbNotifierTask (Just task)
    pure ()

-- | Stops the notifier's flush loop and releases the pool. The final flush
-- is a database write, so the loop is stopped *before* the pool closes, not
-- after — the opposite order would turn every queued payload into a logged
-- failure. A handle that was never activated skips the wait.
releasePostgresSystemDB :: PostgresSystemDB -> IO ()
releasePostgresSystemDB env = mask_ $ do
  -- Claim the teardown once: a second close (the suite releases the same
  -- handle, a launch failure releases what it acquired) must not stop or
  -- release twice. The flag lands before the notifier stops, so a session
  -- arriving during the flush fails permanently rather than racing the
  -- pool release.
  first <- atomically $ do
    closed <- readTVar env.psdbClosed
    writeTVar env.psdbClosed True
    pure (not closed)
  when first $ do
    stop env.psdbNotifier
    stopped <- takeMVar env.psdbNotifierTask
    putMVar env.psdbNotifierTask Nothing
    case stopped of
      Nothing   -> pure ()
      Just task -> wait task
    Pool.release env.psdbPool

-- | The permanent failure every session returns once the handle is closed.
-- Mirrors Rust's @sqlx::Error::PoolClosed => Permanent@.
systemDBClosed :: Error
systemDBClosed =
  Backend (BackendError "the system database is closed" Nothing Permanent)

withPostgresSystemDB :: Config -> SomeTracer IO -> (PostgresSystemDB -> IO a) -> IO a
withPostgresSystemDB config tracer =
  bracket (acquirePostgresSystemDB config tracer) releasePostgresSystemDB

-- | Reads back the highest applied migration and requires at least the
-- ceiling this port tracks (125). A higher value means a newer SDK has
-- migrated the shared database; the oracle's runner tolerates that too, so
-- launch does. A lower value is a schema the port cannot read and is
-- refused. The pinned queries are verified against 125; a database ahead
-- still has to pass the live suites.
verifySystemDatabase :: PostgresSystemDB -> IO (Either Error ())
verifySystemDatabase env = do
  result <- runSession env "verify" migrationVersionSession
  pure $ case result of
    Left err -> Left err
    Right Nothing ->
      Left (Backend (BackendError "the system database has no migrations applied" Nothing Permanent))
    Right (Just (DbosMigration version))
      | version >= migrationCeiling -> Right ()
      | otherwise ->
          Left
            ( Backend
                ( BackendError
                    ("the system database is at migration " <> Text.pack (show version) <> ", expected at least " <> Text.pack (show migrationCeiling))
                    Nothing
                    Permanent
                )
            )

-- | The migration ceiling this port tracks (ranges 1–47 + 100–125). A
-- higher value is a newer SDK's shared-database migration; 'verifySystemDatabase'
-- accepts it, but the pinned queries are verified against this ceiling.
migrationCeiling :: Int64
migrationCeiling = 125

-- | Runs one session through the pool, classifying failures into the shared
-- 'Error' channel and retrying through 'withRetry' under the operation's
-- name — the Haskell shape of Rust's per-method @with_retry@ wrapper.
runSession :: PostgresSystemDB -> Text -> Session a -> IO (Either Error a)
runSession env operation session = do
  closed <- readTVarIO env.psdbClosed
  if closed
    then pure (Left systemDBClosed)
    else withRetry env.psdbRetry operation env.psdbLog uuidEntropy $ do
      result <- Pool.use env.psdbPool session
      pure $ case result of
        Left usage  -> Left (classifyUsageError usage)
        Right value -> Right value

-- | Which database server this handle talks to. Asked once with @SELECT
-- version()@ and kept: the claim and sweep lock protocols differ by
-- dialect. Mirrors the oracle's @Dialect@.
data Dialect
  = PostgresDialect
  | CockroachDialect
  deriving stock (Eq, Show)

-- | Read the server off its version string, as the oracle's
-- @detect_dialect@ does: anything reporting CockroachDB is CockroachDB.
parseDialect :: Text -> Dialect
parseDialect version
  | "cockroachdb" `Text.isInfixOf` Text.toLower version = CockroachDialect
  | otherwise = PostgresDialect

-- | The server's @version()@, spelled as a typed session like the other
-- single-value reads.
detectDialectSession :: Session (Maybe Text)
detectDialectSession = sqlQueryTypedSession [typedSql|
    select version()
  |]

-- | The handle's dialect, asking the server once and keeping the answer: a
-- handle built by 'fromPool' does no I/O, so its first claim asks. A claim
-- retries a failed ask like any statement, through 'runSession'. Mirrors
-- the oracle's cached @dialect@.
detectDialect :: PostgresSystemDB -> IO (Either Error Dialect)
detectDialect env = do
  cached <- readMVar env.psdbDialect
  case cached of
    Just dialect -> pure (Right dialect)
    Nothing -> do
      result <- runSession env "detect_dialect" detectDialectSession
      case result of
        Left err -> pure (Left err)
        Right version -> do
          let dialect = parseDialect (fromMaybe "" version)
          _ <- swapMVar env.psdbDialect (Just dialect)
          pure (Right dialect)

-- | Whether claims take advisory locks: everywhere but CockroachDB, which
-- grants every advisory lock, so there a claim takes none and runs at
-- SERIALIZABLE instead. Mirrors @claims_take_locks@.
claimsTakeLocks :: PostgresSystemDB -> IO (Either Error Bool)
claimsTakeLocks env = fmap (== PostgresDialect) <$> detectDialect env

-- | Whether a failure is a primary-key or unique-index collision.
-- @23505 unique_violation@: for streams another writer claimed the offset
-- this one computed — contention, not an error. Mirrors Rust
-- @is_unique_violation@, checked by code.
isUniqueViolation :: Errors.SessionError -> Bool
isUniqueViolation sessionError = sessionSqlState sessionError == Just "23505"

-- | Whether a failure is the destination foreign key rejecting an address
-- that does not exist. @23503 foreign_key_violation@, checked by code
-- rather than message text. Mirrors Rust @is_foreign_key_violation@.
isForeignKeyViolation :: Errors.SessionError -> Bool
isForeignKeyViolation sessionError = sessionSqlState sessionError == Just "23503"

-- | Maps a decoded row to the domain record. Mirrors Rust
-- @workflow_from_row@: the status spelling and the roles JSON are the two
-- fallible spots ('Malformed'); a timeout that cannot be stored reads as
-- absent, exactly as @and_then(duration_from_ms)@; every other @Option@
-- column unwraps to its zero value.
workflowRecordFromRow :: Statements.WorkflowRowRaw -> Either Error WorkflowRecord
workflowRecordFromRow row = do
  status <- case parseWorkflowStatus row.status of
    Left _       -> Left (Malformed ("unknown workflow status \"" <> row.status <> "\""))
    Right parsed -> Right parsed
  roles <- decodeRoles row.authenticated_roles
  pure
    WorkflowRecord
      { workflowRecordId = Types.WorkflowId row.workflow_uuid,
        workflowRecordStatus = status,
        workflowRecordName = row.name,
        workflowRecordClassName = row.class_name,
        workflowRecordConfigName = row.config_name,
        workflowRecordInput = row.inputs,
        workflowRecordOutput = row.output,
        workflowRecordError = row.error,
        workflowRecordSerialization = row.serialization,
        workflowRecordExecutorId = row.executor_id,
        workflowRecordAppVersion = row.application_version,
        workflowRecordRecoveryAttempts = fromMaybe 0 row.recovery_attempts,
        workflowRecordQueueName = row.queue_name,
        workflowRecordCreatedAt = timestampFromEpochMs row.created_at,
        workflowRecordUpdatedAt = timestampFromEpochMs row.updated_at,
        workflowRecordStartedAt = timestampFromEpochMs <$> row.started_at_epoch_ms,
        workflowRecordCompletedAt = timestampFromEpochMs <$> row.completed_at,
        workflowRecordForkedFrom = Types.WorkflowId <$> row.forked_from,
        workflowRecordParentWorkflowId = Types.WorkflowId <$> row.parent_workflow_id,
        workflowRecordWasForkedFrom = fromMaybe False row.was_forked_from,
        workflowRecordOwnerXid = row.owner_xid,
        workflowRecordCreatorXid = row.creator_xid,
        workflowRecordAppId = row.application_id,
        workflowRecordAuthenticatedUser = row.authenticated_user,
        workflowRecordAuthenticatedRoles = roles,
        workflowRecordAssumedRole = row.assumed_role,
        workflowRecordRequest = row.request,
        workflowRecordAppName = row.application_name,
        workflowRecordDeduplicationId = row.deduplication_id,
        workflowRecordPriority = fromMaybe 0 row.priority,
        workflowRecordQueuePartitionKey = row.queue_partition_key,
        workflowRecordRateLimited = fromMaybe False row.rate_limited,
        workflowRecordScheduleName = row.schedule_name,
        workflowRecordTimeout = durationFromMs =<< row.workflow_timeout_ms,
        workflowRecordDeadline = timestampFromEpochMs <$> row.workflow_deadline_epoch_ms,
        workflowRecordDelayUntil = timestampFromEpochMs <$> row.delay_until_epoch_ms,
        workflowRecordDebounceDeadline = timestampFromEpochMs <$> row.debounce_deadline_epoch_ms,
        workflowRecordIsDebounced = fromMaybe False row.is_debounced,
        workflowRecordAttributes = row.attributes
      }

-- | Decodes the roles column, treating @NULL@ as no roles. A value that is
-- not a JSON array of strings is 'Malformed': another implementation wrote
-- something this one does not understand. Mirrors Rust @decode_roles@.
decodeRoles :: Maybe Text -> Either Error [Text]
decodeRoles Nothing = Right []
decodeRoles (Just json) =
  case eitherDecodeStrict (encodeUtf8 json) :: Either String [Text] of
    Left err    -> Left (Malformed ("authenticated_roles is not a JSON array of strings: " <> Text.pack err))
    Right roles -> Right roles

-- | Resolves a filter into the guards the listing binds. Mirrors
-- @list_workflows@'s decisions: statuses become their stored spellings,
-- prefixes get their wildcards escaped (so a caller's @%@ or @_@ is
-- literal) with @%@ appended, and application scoping is decided here
-- because it depends on the handle too — @Unset@ with no explicit ids means
-- the handle's own application plus the unclaimed rows, while @AnyApplication@ and an
-- id-keyed read see everything. NOTE: @caller@ is not yet recorded as the
-- @DBOS.list_workflows@ step; that checkpoint lands with 'recordStep'.
listParams :: PostgresSystemDB -> WorkflowFilter -> Statements.WorkflowListParams
listParams env workflowFilter =
  Statements.WorkflowListParams
    { listLoadInput = workflowFilter.workflowFilterLoadInput,
      listLoadOutput = workflowFilter.workflowFilterLoadOutput,
      listWorkflowIds = workflowFilter.workflowFilterWorkflowIds,
      listWorkflowIdPrefixes = escapeLike <$> workflowFilter.workflowFilterWorkflowIdPrefixes,
      listNamedAppScope = namedAppScope,
      listUnsetApplication = unsetApplication,
      listNames = workflowFilter.workflowFilterNames,
      listClassNames = workflowFilter.workflowFilterClassNames,
      listConfigNames = workflowFilter.workflowFilterConfigNames,
      listStatuses = liveStatuses workflowFilter.workflowFilterQueuesOnly (workflowStatusText <$> workflowFilter.workflowFilterStatus),
      listApplicationVersions = workflowFilter.workflowFilterAppVersions,
      listExecutorIds = workflowFilter.workflowFilterExecutorIds,
      listAuthenticatedUsers = workflowFilter.workflowFilterAuthenticatedUsers,
      listQueueNames = workflowFilter.workflowFilterQueueNames,
      listScheduleNames = workflowFilter.workflowFilterScheduleNames,
      listDeduplicationIds = workflowFilter.workflowFilterDeduplicationIds,
      listParentWorkflowIds = workflowFilter.workflowFilterParentWorkflowIds,
      listForkedFrom = workflowFilter.workflowFilterForkedFrom,
      listQueuesOnly = workflowFilter.workflowFilterQueuesOnly,
      listIsFork = workflowFilter.workflowFilterIsFork,
      listHasParent = workflowFilter.workflowFilterHasParent,
      listWasForkedFrom = workflowFilter.workflowFilterWasForkedFrom,
      listIsDebounced = workflowFilter.workflowFilterIsDebounced,
      listCreatedAfter = timestampToEpochMs <$> workflowFilter.workflowFilterCreatedAfter,
      listCreatedBefore = timestampToEpochMs <$> workflowFilter.workflowFilterCreatedBefore,
      listCompletedAfter = timestampToEpochMs <$> workflowFilter.workflowFilterCompletedAfter,
      listCompletedBefore = timestampToEpochMs <$> workflowFilter.workflowFilterCompletedBefore,
      listStartedAfter = timestampToEpochMs <$> workflowFilter.workflowFilterStartedAfter,
      listStartedBefore = timestampToEpochMs <$> workflowFilter.workflowFilterStartedBefore,
      listAttributes = workflowFilter.workflowFilterAttributes,
      listSortDesc = workflowFilter.workflowFilterSortDesc,
      listLimit = workflowFilter.workflowFilterLimit,
      listOffset = workflowFilter.workflowFilterOffset
    }
  where
    -- A workflow id is a global address, so asking for one by id is an
    -- identity read and must not be scoped to the handle's application.
    idKeyed = not (null workflowFilter.workflowFilterWorkflowIds)
    (namedAppScope, unsetApplication) =
      case workflowFilter.workflowFilterAppScope of
        AnyApplication -> (Nothing, Nothing)
        Named names
          | null names -> (Nothing, Nothing)
          | otherwise -> (Just names, Nothing)
        Unset
          | idKeyed -> (Nothing, Nothing)
          | otherwise -> (Nothing, env.psdbAppName)
    liveStatuses queuesOnly statuses
      | queuesOnly && null statuses =
          -- A queue listing with no status is the queue's live work, not every row that ever
          -- went through one: a finished or cancelled workflow keeps its queue name.
          [ workflowStatusText Types.Enqueued
          , workflowStatusText Types.Pending
          , workflowStatusText Types.Delayed
          ]
      | otherwise = statuses

-- | Appends @%@ and escapes the caller's wildcards, so a prefix is matched
-- literally. Mirrors the oracle's escaping: backslash first, then @%@ and
-- @_@.
escapeLike :: Text -> Text
escapeLike = (<> "%") . Text.concatMap escape
  where
    escape char = case char of
      '\\' -> "\\\\"
      '%'  -> "\\%"
      '_'  -> "\\_"
      _    -> Text.singleton char

-- | Resolves a 'NewWorkflow' and the caller's status decisions into the bind
-- list. The owner identity and the clock reading are parameters because the
-- oracle generates both *outside* the retry: an owner that changed between
-- attempts would fail to recognise its own write.
initParams :: Maybe Text -> NewWorkflow -> WorkflowStatus -> Bool -> Text -> Timestamp -> Either Error Statements.InitWorkflowParams
initParams applicationName new status queued creatorXid now = do
  delayMs <- traverse (durationToMs "delay") new.newWorkflowDelay
  timeoutMs <- traverse (durationToMs "timeout") new.newWorkflowTimeout
  debounceTimeoutMs <- traverse (durationToMs "debounce_timeout") new.newWorkflowDebounceTimeout
  pure
    ( Statements.InitWorkflowParams
        { initParamWorkflowId = new.newWorkflowId,
      initParamStatus = workflowStatusText status,
      initParamName = new.newWorkflowName,
      initParamClassName = new.newWorkflowClassName,
      initParamConfigName = new.newWorkflowConfigName,
      initParamQueueName = new.newWorkflowQueueName,
      initParamDeduplicationId = new.newWorkflowDeduplicationId,
      initParamPriority = fromIntegral new.newWorkflowPriority,
      initParamQueuePartitionKey = new.newWorkflowQueuePartitionKey,
      initParamDelayMs = delayMs,
      initParamAuthenticatedUser = emptyToNone new.newWorkflowAuthenticatedUser,
      initParamAssumedRole = emptyToNone new.newWorkflowAssumedRole,
      initParamAuthenticatedRoles = encodeRoles new.newWorkflowAuthenticatedRoles,
      initParamExecutorId = new.newWorkflowExecutorId,
      initParamAppVersion = new.newWorkflowAppVersion,
      initParamAppId = new.newWorkflowAppId,
      initParamInitialAttempts = if queued then 0 else 1,
      initParamTimeoutMs = timeoutMs,
      initParamDeadline = timestampToEpochMs <$> new.newWorkflowDeadline,
      initParamParentWorkflowId = Nothing,
      initParamCreatorXid = creatorXid,
      initParamSerialization = new.newWorkflowSerialization,
      initParamAttributes = new.newWorkflowAttributes,
      initParamScheduleName = new.newWorkflowScheduleName,
      initParamDebounceTimeoutMs = debounceTimeoutMs,
      initParamIsDebounced = new.newWorkflowIsDebounced,
      initParamAppName = new.newWorkflowAppName <|> applicationName
    })

-- | Whether the failure is the deduplication index, which is only reported
-- when the caller actually supplied a key on a queue — an unexpected
-- violation stays a backend error rather than being mislabelled.
queueDeduplicated :: NewWorkflow -> Error -> Bool
queueDeduplicated new (Backend backend) =
  backend.backendSqlState == Just "23505"
    && new.newWorkflowQueueName /= Nothing
    && new.newWorkflowDeduplicationId /= Nothing
queueDeduplicated _ _ = False

-- | The stored row's identity fields must be the ones this call offers; a
-- mismatch is nondeterminism and rolls the caller's transaction back. Shared
-- by the commit-time check in the caller branch and by 'finishInit'.
initConflict :: NewWorkflow -> Statements.WorkflowInitRaw -> Maybe Error
initConflict new row =
  case [entry | entry@(_, stored, offered) <- conflicts, stored /= offered] of
    (field, stored, offered) : _ ->
      Just
        ConflictingWorkflow
          { workflowId = new.newWorkflowId,
            detail = "existing " <> field <> " is " <> debugOption stored <> ", but " <> debugOption offered <> " was provided"
          }
    [] -> Nothing
  where
    conflicts =
      [ ("function name", storedOnly row.name, new.newWorkflowName),
        ("class name", storedOnly row.class_name, new.newWorkflowClassName),
        ("config name", storedOnly row.config_name, new.newWorkflowConfigName)
      ]
    -- A stored '' is absent, as NULL is: other SDKs write either for a free
    -- function or an unconfigured one, and this layer never stores '' itself.
    storedOnly value = case value of
      Just text | Text.null text -> Nothing
      other -> other

-- | What the upsert's row says about whether this call may run the workflow.
-- Mirrors the oracle's checks, in its order: an unreadable status is
-- malformed, a different function under the same id is a conflict, a
-- differing queue is only a warning (the stored queue wins), a debounced
-- creation that found a row it did not write is refused (the holder's own
-- key races back to the bounce, anything else is a conflict). Whether this
-- attempt created the row — its own insert, or a retry of it after a lost
-- acknowledgement — decides execution: anything else joins, whatever has
-- become of the row since. A row a timeout or a cancel left without an
-- owner is still not this caller's to run again.
finishInit :: PostgresSystemDB -> NewWorkflow -> Text -> Statements.WorkflowInitRaw -> IO (Either Error WorkflowInitResult)
finishInit env new creatorXid row =
  case row.status of
    Nothing -> pure (Left (Malformed ("workflow " <> new.newWorkflowId <> " has a null status")))
    Just raw -> case parseWorkflowStatus raw of
      Left _ -> pure (Left (Malformed ("unknown workflow status \"" <> raw <> "\"")))
      Right status -> do
        let shouldExecute = row.creator_xid == Just creatorXid
        case initConflict new row of
          Just err -> pure (Left err)
          Nothing -> do
            when (row.queue_name /= new.newWorkflowQueueName) $
              runTracer
                env.psdbLog
                (SysdbQueueMismatch new.newWorkflowId)
            case debouncedRefusal new row shouldExecute of
              Just err -> pure (Left err)
              Nothing -> do
                let recoveryAttempts = fromMaybe 0 row.recovery_attempts
                clock <- databaseTimeRead (fromMaybe 0 row.db_now)
                pure
                  ( Right
                      WorkflowInitResult
                        { initResultStatus = status,
                          initResultRecoveryAttempts = recoveryAttempts,
                          initResultDeadline = timestampFromEpochMs <$> row.workflow_deadline_epoch_ms,
                          initResultClock = clock,
                          initResultCreatorXid = creatorXid,
                          initResultSerialization = row.serialization,
                          initResultShouldExecute = shouldExecute
                        }
                  )

-- | A debounced creation must be a new workflow: its bounce found no
-- waiting holder, so an id that already names a row is a conflict — a
-- reused pinned id joins nothing and drops the call's input. Unless the
-- row holds the very key this debounce is after: a concurrent debounce
-- pinned to the same id inserted first, and the deduplication index never
-- saw the overlap; the race gets the lost-deduplication answer, so the
-- debounce bounces again and coalesces. A row keeps its deduplication id
-- only while it waits, so a matching one is a holder of the key. Mirrors
-- the oracle's debounced conflict arm.
debouncedRefusal :: NewWorkflow -> Statements.WorkflowInitRaw -> Bool -> Maybe Error
debouncedRefusal new row shouldExecute
  | new.newWorkflowIsDebounced && not shouldExecute =
      case (new.newWorkflowDeduplicationId, new.newWorkflowQueueName) of
        (Just deduplicationId, Just queueName)
          | row.deduplication_id == Just deduplicationId && row.queue_name == Just queueName ->
              Just QueueDeduplicated {workflowId = new.newWorkflowId, queueName = queueName, deduplicationId = deduplicationId}
        _ ->
          Just
            ConflictingWorkflow
              { workflowId = new.newWorkflowId,
                detail = "a debounce enqueues a new workflow, but a workflow with this id already exists"
              }
  | otherwise = Nothing

-- | Under 'WorkflowIdReject', a row another caller created is refused as
-- 'WorkflowIdInUse' inside the init transaction: before anything else
-- about the row is judged, so an id taken by a different function is in
-- use too, and before the input, so a refused start writes nothing. A
-- retry that finds its own row after a lost commit acknowledgement
-- carries the same creator token and is not refused; nor is a parent's
-- own child that a rewind left behind ('isRewoundChildTx'). An unreadable
-- stored status falls through to the existing handling, which reports it
-- as malformed. Mirrors the oracle's reuse arm in @init_workflow_as@.
reuseRefusalTx :: WorkflowIdReusePolicy -> Maybe InitWorkflowCaller -> Text -> NewWorkflow -> Statements.WorkflowInitRaw -> Tx.Transaction (Maybe Error)
reuseRefusalTx reusePolicy caller creatorXid new row
  | reusePolicy /= WorkflowIdReject = pure Nothing
  | row.creator_xid == Just creatorXid = pure Nothing
  | otherwise = case row.status >>= either (const Nothing) Just . parseWorkflowStatus of
      Nothing -> pure Nothing
      Just status -> do
        rewound <- case caller of
          Nothing -> pure False
          Just call -> isRewoundChildTx call new.newWorkflowId row
        pure $
          if rewound
            then Nothing
            else
              Just
                WorkflowIdInUse
                  { workflowId = new.newWorkflowId,
                    status = workflowStatusText status,
                    existingName = case row.name of
                      Just name | not (Text.null name) -> Just name
                      _ -> Nothing
                  }

-- | Whether the row 'initWorkflow' met is a child the caller started at a
-- step it no longer records: one a rewind left behind, which the replayed
-- parent adopts. A record at the caller's own step is this start's,
-- written by an adoption whose commit acknowledgement was lost, so it does
-- not count: the retry adopts again, idempotently. Mirrors the oracle's
-- @is_rewound_child@.
isRewoundChildTx :: InitWorkflowCaller -> Text -> Statements.WorkflowInitRaw -> Tx.Transaction Bool
isRewoundChildTx caller childId row = case row.parent_workflow_id of
  Just parent | parent == unwrapWorkflowId caller.initCallerParentWorkflowId -> do
    recorded <-
      Tx.statement
        (parent, childId, fromIntegral caller.initCallerStepId)
        Statements.rewoundChildStatement
    pure (not recorded)
  _ -> pure False

-- | The plain init body with the attempt's identity hoisted out, so a test
-- can stage a retry after a lost acknowledgement under the same token:
-- the second call finds its own row and must not rewrite an input a
-- bounce replaced meanwhile. Mirrors the oracle's @init_workflow_as@
-- seam, which exists for exactly that test.
initWorkflowAs :: PostgresSystemDB -> NewWorkflow -> Maybe InitWorkflowCaller -> WorkflowIdReusePolicy -> Text -> Timestamp -> IO (Either Error WorkflowInitResult)
initWorkflowAs env new caller reusePolicy creatorXid now = case validateNewWorkflow new of
  Left err -> pure (Left err)
  Right () -> do
    let status = initialStatus new
        queued = status == Enqueued || status == Delayed
    case initParams env.psdbAppName new status queued creatorXid now of
      Left err -> pure (Left err)
      Right params -> do
        -- The status row and the input commit together, so a crash can
        -- never leave one without the other; the input lands only when
        -- this statement created the row.
        result <- runTransaction env "init_workflow" $ do
          row <- Tx.statement () (Statements.initWorkflowStatement params)
          refused <- reuseRefusalTx reusePolicy caller creatorXid new row
          case refused of
            Just err -> pure (Left err)
            Nothing -> do
              when (row.creator_xid == Just creatorXid && fromMaybe False row.inserted) $
                void $
                  Tx.statement
                    (new.newWorkflowId, new.newWorkflowInput)
                    Statements.initWorkflowInputStatement
              pure (Right row)
        case result of
          Left err
            | queueDeduplicated new err ->
                pure
                  ( Left
                      QueueDeduplicated
                        { workflowId = new.newWorkflowId,
                          queueName = fromMaybe "" new.newWorkflowQueueName,
                          deduplicationId = fromMaybe "" new.newWorkflowDeduplicationId
                        }
                  )
            | otherwise -> pure (Left err)
          Right (Left refuse) -> pure (Left refuse)
          Right (Right row) -> finishInit env new creatorXid row

-- | Maps the row the step check returned: no status is malformed, a
-- cancelled workflow is reported, an absent step is 'Nothing', a renamed
-- step is unexpected, and anything else is the recorded step. Shared by
-- every check the step and event paths make.
stepCheckToRecord :: WorkflowId -> Int -> Text -> Statements.StepCheckRaw -> Either Error (Maybe StepRecord)
stepCheckToRecord wid stepId stepName row = case row.stepCheckStatus of
  Nothing -> Left (Malformed ("workflow " <> widText <> " has a null status"))
  Just statusText
    | statusText == "CANCELLED" -> Left (WorkflowCancelled {workflowId = widText})
    | otherwise -> case row.stepCheckStepId of
        Nothing -> Right Nothing
        Just recordedStepId -> case row.stepCheckStepName of
          Just recordedName
            | recordedName /= stepName ->
                Left
                  UnexpectedStep
                    { workflowId = widText,
                      stepId = fromIntegral recordedStepId,
                      expected = stepName,
                      recorded = recordedName
                    }
          _ ->
            Right
              ( Just
                  StepRecord
                    { stepRecordWorkflowId = wid,
                      stepRecordStepId = recordedStepId,
                      stepRecordStepName = fromMaybe "" row.stepCheckStepName,
                      stepRecordOutput = row.stepCheckOutput,
                      stepRecordError = row.stepCheckError,
                      stepRecordChildWorkflowId = Types.WorkflowId <$> row.stepCheckChildWorkflowId,
                      stepRecordSerialization = row.stepCheckSerialization,
                      stepRecordStartedAt = timestampFromEpochMs <$> row.stepCheckStartedAt,
                      stepRecordCompletedAt = timestampFromEpochMs <$> row.stepCheckCompletedAt
                    }
              )
  where
    widText = case wid of Types.WorkflowId text -> text

-- | The encoded value a recorded step holds, for a replay that adopts it.
-- A step with no output is a recorded absence — a timeout — and stays
-- 'Nothing' rather than becoming an empty value.
stepEncodedValue :: StepRecord -> Maybe EncodedValue
stepEncodedValue step =
  (\value -> EncodedValue value step.stepRecordSerialization) <$> step.stepRecordOutput

-- | Which of the two things a checkpointed sleep is. A durable sleep is
-- stamped complete at its wake time, so its duration is the sleep; a
-- deadline is stamped now, because the caller registering it usually
-- returns long before it. Mirrors Rust @SleepKind@.
data SleepKind = DurableSleep | DeadlineSleep

-- | The one checkpointed sleep, against whichever kind the caller needs,
-- in one owner-locked transaction: the database clock, the step check, the
-- wake/refusal decision, and the record all commit under the row lock the
-- owner check takes. Mirrors @checkpoint_sleep@.
--
-- The wake time is set on the database's clock read by the owner check, not
-- on this host's: a recovery can replay the step on another executor, and
-- the database's clock is the one both share. A replay wakes at the
-- original instant — or is refused as it was — because the refusal is
-- looked for before it is decided; the stored completion is compared with
-- the one this attempt wrote, so a rival's record is adopted rather than
-- overwritten with a different wake.
checkpointSleep :: PostgresSystemDB -> SleepKind -> WorkflowId -> Int -> Duration -> Text -> IO (Either Error WakeTime)
checkpointSleep env kind wid stepId duration token = do
  let widText = case wid of Types.WorkflowId text -> text
  result <-
    runTransaction env "checkpoint_sleep" $ do
      owned <- Statements.checkOwnerClockTx widText token
      case owned of
        Left conflict -> Tx.condemn >> pure (Left conflict)
        Right epochMs -> do
          let startedAt = timestampFromEpochMs epochMs
          existing <- Tx.statement (widText, stepId) Statements.checkStepStatement
          case existing of
            Nothing -> Tx.condemn >> pure (Left (Malformed "the owner check returned no workflow row"))
            Just raw -> case stepCheckToRecord wid stepId sleepStepName raw of
              Left err -> Tx.condemn >> pure (Left err)
              -- A replay wakes at the original instant — or is refused as
              -- it was. The refusal is held until the record has been
              -- looked for: whether the sum fits depends on the clock, so
              -- a replay must not decide it again.
              Right (Just step) ->
                pure (fmap (\wakeAt -> (epochMs, wakeAt)) (replaySleep wid stepId kind step))
              Right Nothing -> case decidedWake kind startedAt duration of
                -- Only a first run decides the refusal, and it is recorded
                -- in the sleep's place so a replay reads it back rather
                -- than deciding again against a later clock.
                Left refusal -> do
                  let encoded = encodeWorkflowValue refusal
                      params =
                        Statements.RecordStepParams
                          { recordStepWorkflowId = widText,
                            recordStepStepId = stepId,
                            recordStepStepName = sleepStepName,
                            recordStepOutput = Nothing,
                            recordStepError = Just encoded.serializedText,
                            recordStepSerialization = Just portableJsonSerialization,
                            recordStepStartedAt = Just epochMs,
                            recordStepCompletedAt = Just epochMs,
                            recordStepAppName = env.psdbAppName,
                            recordStepChildWorkflowId = Nothing
                          }
                  stored <- Tx.statement () (Statements.recordStepStatement params)
                  if stored == Just epochMs
                    then do
                      Statements.claimExecutorTx env.psdbExecutorId widText
                      pure (Left refusal)
                    else adopt epochMs
                Right wakeAt -> do
                  let completedAt = case kind of
                        DurableSleep  -> wakeAt
                        DeadlineSleep -> startedAt
                      expected = timestampToEpochMs completedAt
                      params =
                        Statements.RecordStepParams
                          { recordStepWorkflowId = widText,
                            recordStepStepId = stepId,
                            recordStepStepName = sleepStepName,
                            recordStepOutput = Just (Text.pack (show (timestampToEpochMs wakeAt))),
                            recordStepError = Nothing,
                            recordStepSerialization = Just portableJsonSerialization,
                            recordStepStartedAt = Just epochMs,
                            recordStepCompletedAt = Just expected,
                            recordStepAppName = env.psdbAppName,
                            recordStepChildWorkflowId = Nothing
                          }
                  stored <- Tx.statement () (Statements.recordStepStatement params)
                  if stored == Just expected
                    then do
                      Statements.claimExecutorTx env.psdbExecutorId widText
                      pure (Right (epochMs, wakeAt))
                    else adopt epochMs
  -- The monotonic reading is taken after the transaction's clock reading
  -- has come back, matching the oracle's 'DatabaseTime::read'. Pairing it
  -- with the epoch read under the row lock is what makes 'wakeArrives'
  -- name the same instant. The reading cannot be taken inside the SQL
  -- transaction (its monad has no IO), so it is taken at the commit
  -- boundary; the residual lateness is the post-clock part of the
  -- transaction, which is the safe direction.
  readAt <- getMonotonicTimeNSec
  pure $ case join result of
    Left err -> Left err
    Right (epochMs, wakeAt) -> Right (WakeTime wakeAt (DatabaseTime epochMs readAt))
  where
    -- The stored completion that is ours is what proves this attempt won;
    -- a different one is a rival's record, whose answer every replay must
    -- agree on, so it is read back and adopted.
    adopt epochMs = do
      let widText = case wid of Types.WorkflowId text -> text
      raw' <- Tx.statement (widText, stepId) Statements.checkStepStatement
      case raw' of
        Just raw -> case stepCheckToRecord wid stepId sleepStepName raw of
          Right (Just step) ->
            Tx.condemn >> pure (fmap (\wakeAt -> (epochMs, wakeAt)) (replaySleep wid stepId kind step))
          _ -> Tx.condemn >> pure (Left (Malformed "sleep reported as recorded but cannot be read back"))
        Nothing -> Tx.condemn >> pure (Left (Malformed "sleep reported as recorded but cannot be read back"))
    -- A durable sleep whose wake time cannot be stored is refused; a
    -- deadline too far out never elapses, so it saturates at the largest
    -- instant there is. Mirrors the oracle's wake computation.
    decidedWake DurableSleep started wait = case addTimeout started wait of
      Nothing -> Left (invalidInput "duration" "must not end past the latest instant 64-bit epoch milliseconds can hold")
      Just wakeAt -> Right wakeAt
    decidedWake DeadlineSleep started wait = Right (saturateTimeout started wait)

-- | The wait's re-read cadence with nothing pushing: one second, the short
-- interval every implementation uses without a listener (ADR-0010).
getEventPollInterval :: Duration
getEventPollInterval = secondsDuration 1

-- | Looks for an event until it is published or the deadline passes. The
-- loop is what delivers; a wakeup only ever shortens the interval, which is
-- why the subscription is taken before the first look. Absence at the
-- deadline is 'Nothing', never an error, and a deadline already past answers
-- at once. Waited for on the monotonic clock from the deadline's reading:
-- a recorded deadline is an instant on the database's clock, and this
-- host's wall clock need not agree with it. Mirrors the oracle's
-- subscribe-then-look-wait-look loop.
pollEvent :: PostgresSystemDB -> Text -> Text -> WakeTime -> IO (Either Error (Maybe EncodedValue))
pollEvent env workflowId key deadline =
  bracket
    (subscribe env.psdbNotify (eventKey workflowId key))
    unsubscribe
    go
  where
    go subscription = do
      found <- runPolling env "get_event" (Statements.eventValueSession workflowId key)
      case found of
        Left err -> pure (Left err)
        Right (Just raw) -> pure (Right (Just (EncodedValue raw.eventRawValue raw.eventRawSerialization)))
        Right Nothing -> do
          -- Past the deadline and exactly on it are the same answer — no
          -- time left — and leaving the zero case to the wait below would
          -- spin, since a zero-length wait returns at once and the next
          -- look is another query.
          remaining <- wakeRemaining deadline
          if remaining <= secondsDuration 0
            then pure (Right Nothing)
            else do
              waitForWakeup subscription (min remaining getEventPollInterval)
              go subscription

-- | Runs a transaction through the pool: no retry of its own (the outer
-- 'withRetry' owns the policy), read-committed, and classified like every
-- other database failure. Mirrors where the oracle's transactions sit
-- relative to its retry wrapper.
runTransaction :: PostgresSystemDB -> Text -> Tx.Transaction a -> IO (Either Error a)
runTransaction env = runTransactionWith env env.psdbRetry

-- | A transaction under a chosen retry policy. The queue sweeps use this
-- with 'withoutConflictReplay': a lost claim race is the dequeue's answer
-- to act on, not something to sleep off underneath it.
runTransactionWith :: PostgresSystemDB -> RetryPolicy -> Text -> Tx.Transaction a -> IO (Either Error a)
runTransactionWith env policy = runTransactionAtWith env policy TxSessions.ReadCommitted

-- | A transaction at an explicit isolation level: the claim sweeps need
-- repeatable read (or serializable when a queue-wide budget meets a
-- partition key), the rest read committed. Mirrors where the oracle sets
-- @SET TRANSACTION ISOLATION LEVEL@.
runTransactionAt :: PostgresSystemDB -> TxSessions.IsolationLevel -> Text -> Tx.Transaction a -> IO (Either Error a)
runTransactionAt env = runTransactionAtWith env env.psdbRetry

runTransactionAtWith :: PostgresSystemDB -> RetryPolicy -> TxSessions.IsolationLevel -> Text -> Tx.Transaction a -> IO (Either Error a)
runTransactionAtWith env policy isolation operation transaction = do
  closed <- readTVarIO env.psdbClosed
  if closed
    then pure (Left systemDBClosed)
    else withRetry policy operation env.psdbLog uuidEntropy $ do
      result <- Pool.use env.psdbPool (TxSessions.transactionNoRetry isolation TxSessions.Write transaction)
      pure $ case result of
        Left usage  -> Left (classifyUsageError usage)
        Right value -> Right value





-- | The values @upsert_queue@ writes: the queue's limits, the coalescing
-- column set, and the owner the caller or the handle resolved to.
queueInsertParams :: NewQueue -> Maybe Text -> Statements.QueueInsertParams
queueInsertParams queue owner =
  Statements.QueueInsertParams
    { queueInsertName = queue.newQueueName,
      queueInsertConcurrency = queue.newQueueConcurrency,
      queueInsertWorkerConcurrency = queue.newQueueWorkerConcurrency,
      queueInsertRateLimitMax = (.rateLimitLimit) <$> queue.newQueueRateLimit,
      queueInsertRateLimitPeriodSec = (durationSeconds . (.rateLimitPeriod)) <$> queue.newQueueRateLimit,
      queueInsertPriorityEnabled = queue.newQueuePriorityEnabled,
      queueInsertPartitionQueue = queue.newQueuePartitionQueue,
      queueInsertPartitionConcurrency = queue.newQueuePartitionConcurrency,
      queueInsertPartitionWorkerConcurrency = queue.newQueuePartitionWorkerConcurrency,
      queueInsertPartitionRateLimitMax = (.rateLimitLimit) <$> queue.newQueuePartitionRateLimit,
      queueInsertPartitionRateLimitPeriodSec = (durationSeconds . (.rateLimitPeriod)) <$> queue.newQueuePartitionRateLimit,
      queueInsertPollingIntervalSec = durationSeconds queue.newQueuePollingInterval,
      queueInsertAppName = owner
    }

-- | A sweep needs partition concurrency 1 and nothing else; the partition
-- worker bound is deliberately not checked. Mirrors the oracle's validation.
validateSweepLimits :: QueueRecord -> Either Error ()
validateSweepLimits queue
  | queue.queueRecordPartitionConcurrency /= Just 1
      || isJust queue.queueRecordConcurrency
      || isJust queue.queueRecordRateLimit
      || isJust queue.queueRecordPartitionRateLimit =
      Left (invalidInput "queue" "a partitioned sweep needs partition concurrency 1 and no other limit")
  | otherwise = Right ()

-- | The values a bounce writes. Total on validated requests: validation
-- holds the period to a storable one, so the conversion cannot fail
-- after it — the 'Either' is defense in depth, as the oracle's
-- @Bounce::request@ cannot fail for the same reason.
debounceBounceParams :: DebounceRequest -> Maybe Text -> Either Error Statements.DebounceBounceParams
debounceBounceParams request app = do
  periodMs <- durationToMs "period" request.debounceRequestPeriod
  let workflowName = qualifiedName request.debounceRequestWorkflow
      className = qualifiedClassName request.debounceRequestWorkflow
      configName = qualifiedConfigName request.debounceRequestWorkflow
  pure
    Statements.DebounceBounceParams
      { debounceBounceWorkflowName = workflowName,
        debounceBounceQueueName = request.debounceRequestQueueName,
        debounceBounceDeduplicationId = request.debounceRequestDeduplicationId,
        debounceBouncePeriodMs = periodMs,
        debounceBounceSerialization = request.debounceRequestSerialization,
        debounceBounceAppName = app,
        debounceBounceClassName = className,
        debounceBounceConfigName = configName
      }

-- | The holder row as the domain value.
debounceHeld :: Statements.DebounceHolderRaw -> Debounce
debounceHeld raw =
  DebounceHeld
    DebounceHolder
      { debounceHolderWorkflowId = raw.debounceHolderWorkflowId,
        debounceHolderIsDebounced = raw.debounceHolderIsDebounced,
        debounceHolderWorkflowName = raw.debounceHolderWorkflowName,
        debounceHolderClassName = raw.debounceHolderClassName,
        debounceHolderConfigName = raw.debounceHolderConfigName,
        debounceHolderAppName = raw.debounceHolderAppName
      }

-- | The stored output of a debounce step as the value it records. A missing
-- output, or one this build cannot read, is malformed — a step that ran has
-- an answer. Mirrors the oracle's @replayed_output@.
replayedDebounce :: WorkflowId -> Int -> Statements.StepCheckRaw -> Either Error Debounce
replayedDebounce (Types.WorkflowId widText) stepId raw = case raw.stepCheckOutput of
  Nothing ->
    Left
      ( Malformed
          ( "workflow " <> widText <> " step " <> Text.pack (show stepId)
              <> " ("
              <> debounceStepName
              <> ") has no recorded output"
          )
      )
  Just output -> case eitherDecodeStrict (encodeUtf8 output) of
    Left err ->
      Left
        ( Malformed
            ( "workflow " <> widText <> " step " <> Text.pack (show stepId)
                <> " ("
                <> debounceStepName
                <> ") has an output this build cannot read: "
                <> Text.pack err
            )
        )
    Right value -> Right value

-- | A duration as the milliseconds a rate-limit window binds, saturating
-- where the oracle saturates. Mirrors @i64::try_from(period.as_millis())@.
periodMillis :: Duration -> Int64
periodMillis duration = fromInteger (min (toInteger (maxBound :: Int64)) (durationAsMillis duration))

-- | The values an update writes: the merged row's every updatable column.
queueUpdateParams :: Text -> QueueRecord -> Statements.QueueUpdateParams
queueUpdateParams name record =
  Statements.QueueUpdateParams
    { queueUpdateName = name,
      queueUpdateConcurrency = record.queueRecordConcurrency,
      queueUpdateWorkerConcurrency = record.queueRecordWorkerConcurrency,
      queueUpdateRateLimitMax = (.rateLimitLimit) <$> record.queueRecordRateLimit,
      queueUpdateRateLimitPeriodSec = (durationSeconds . (.rateLimitPeriod)) <$> record.queueRecordRateLimit,
      queueUpdatePriorityEnabled = record.queueRecordPriorityEnabled,
      queueUpdatePartitionQueue = record.queueRecordPartitionQueue,
      queueUpdatePartitionConcurrency = record.queueRecordPartitionConcurrency,
      queueUpdatePartitionWorkerConcurrency = record.queueRecordPartitionWorkerConcurrency,
      queueUpdatePartitionRateLimitMax = (.rateLimitLimit) <$> record.queueRecordPartitionRateLimit,
      queueUpdatePartitionRateLimitPeriodSec = (durationSeconds . (.rateLimitPeriod)) <$> record.queueRecordPartitionRateLimit,
      queueUpdatePollingIntervalSec = durationSeconds record.queueRecordPollingInterval
    }

-- | A stored notification row as the domain record. Total, like the
-- oracle's map: the row carries every field the record needs.
notificationRecordFromRaw :: Statements.NotificationRecordRaw -> NotificationRecord
notificationRecordFromRaw raw =
  NotificationRecord
    { notificationRecordMessageUuid = raw.notificationRawMessageUuid,
      notificationRecordTopic = raw.notificationRawTopic >>= (\topic -> if topic == Types.nullTopicSentinel then Nothing else Just topic),
      notificationRecordMessage = raw.notificationRawMessage,
      notificationRecordSerialization = raw.notificationRawSerialization,
      notificationRecordCreatedAt = timestampFromEpochMs raw.notificationRawCreatedAt,
      notificationRecordConsumed = raw.notificationRawConsumed
    }

-- | A stored event row as the domain record. Total.
eventRecordFromRaw :: Statements.EventRecordRaw -> EventRecord
eventRecordFromRaw raw =
  EventRecord
    { eventKey = raw.eventRawKey,
      eventValue = raw.eventRawValue,
      eventSerialization = raw.eventRawSerialization
    }

-- | A stored queue row as the domain record. An unpaired rate-limit column
-- reads as no limit, deliberately, not an error; a null or non-duration
-- polling interval is 'Malformed'. Mirrors the oracle's @queue_from_row@.
queueRecordFromRow :: Statements.QueueRowRaw -> Either Error QueueRecord
queueRecordFromRow row = do
  rateLimit <- pairedRateLimit row.queueRowRateLimitMax row.queueRowRateLimitPeriodSec "rate_limit_period_sec"
  partitionRateLimit <- pairedRateLimit row.queueRowPartitionRateLimitMax row.queueRowPartitionRateLimitPeriodSec "partition_rate_limit_period_sec"
  pollingInterval <- case row.queueRowPollingIntervalSec of
    Nothing -> Left (Malformed "polling_interval_sec is null")
    Just secs ->
      maybe
        (Left (Malformed ("polling_interval_sec is not a duration: " <> Text.pack (show secs))))
        Right
        (durationFromSecs secs)
  pure
    QueueRecord
      { queueRecordName = row.queueRowName,
        queueRecordConcurrency = row.queueRowConcurrency,
        queueRecordWorkerConcurrency = row.queueRowWorkerConcurrency,
        queueRecordRateLimit = rateLimit,
        queueRecordPriorityEnabled = row.queueRowPriorityEnabled,
        queueRecordPartitionQueue = row.queueRowPartitionQueue,
        queueRecordPartitionConcurrency = row.queueRowPartitionConcurrency,
        queueRecordPartitionWorkerConcurrency = row.queueRowPartitionWorkerConcurrency,
        queueRecordPartitionRateLimit = partitionRateLimit,
        queueRecordPollingInterval = pollingInterval,
        queueRecordAppName = row.queueRowAppName
      }

-- | A rate limit read from its two columns: a pair is a limit only when both
-- are present, and a present-but-invalid period is malformed.
pairedRateLimit :: Maybe Int32 -> Maybe Double -> Text -> Either Error (Maybe RateLimit)
pairedRateLimit (Just limit) (Just secs) column =
  case durationFromSecs secs of
    Nothing     -> Left (Malformed (column <> " is not a duration: " <> Text.pack (show secs)))
    Just period -> Right (Just (RateLimit {rateLimitLimit = limit, rateLimitPeriod = period}))
pairedRateLimit _ _ _ = Right Nothing

-- | A duration as the fractional seconds the schema stores.
-- | The caller's bounce as one commit: a recorded step is the answer and
-- the work never re-runs; otherwise the bounce runs and its output is
-- recorded. Mirrors the oracle's @run_transactional_step@ for the debounce
-- lane. A failure before anything is written commits nothing, so the replay
-- runs the work again.
debounceCallerTx :: Text -> Maybe Text -> WorkflowId -> Text -> Int -> Timestamp -> Int64 -> DebounceRequest -> Tx.Transaction (Either Error Debounce)
debounceCallerTx callerToken app callerWid callerText callerStep startedAt completedAt request = do
  -- The owner check locks the caller's row before the step read, so a
  -- hand-off or a cancelled caller refuses the bounce before its work, as
  -- the oracle's @check_owner_on@ does in @run_transactional_step@.
  owned <- Statements.checkOwnerTx callerText callerToken
  case owned of
    Left conflict -> Tx.condemn >> pure (Left conflict)
    Right () -> bounce
  where
    bounce = do
      checked <- Tx.statement (callerText, callerStep) Statements.checkStepStatement
      case fmap (.stepCheckStepId) checked of
        Just (Just _) -> case checked of
          Just raw -> case stepCheckToRecord callerWid callerStep debounceStepName raw of
            Left err -> pure (Left err)
            Right _  -> pure (replayedDebounce callerWid callerStep raw)
          Nothing -> pure (Left (Malformed "unreachable: recorded step vanished"))
        _ -> do
          case debounceBounceParams request app of
            Left err -> pure (Left err)
            Right params -> do
              bounced <- Tx.statement params Statements.debounceBounceStatement
              value <- case bounced of
                Just workflowId -> do
                  -- The bounce replaces the held workflow's inputs, which readers
                  -- find in @workflow_input@ before the legacy column.
                  void $ Tx.statement (workflowId, request.debounceRequestInputs) Statements.debounceInputStatement
                  pure (Right (Debounced {debounceWorkflowId = workflowId}))
                Nothing -> do
                  holder <- Tx.statement (request.debounceRequestQueueName, request.debounceRequestDeduplicationId) Statements.debounceHolderStatement
                  pure (Right (maybe DebounceUnheld debounceHeld holder))
              case value of
                Left err -> pure (Left err)
                Right debounce -> do
                  _ <-
                    Tx.statement
                      ()
                      ( Statements.recordStepStatement
                          Statements.RecordStepParams
                          { recordStepWorkflowId = callerText,
                            recordStepStepId = callerStep,
                            recordStepStepName = debounceStepName,
                            recordStepOutput = Just (decodeUtf8 (LBS.toStrict (Aeson.encode debounce))),
                            recordStepError = Nothing,
                            recordStepSerialization = Just portableJsonSerialization,
                            recordStepStartedAt = Just (timestampToEpochMs startedAt),
                            recordStepCompletedAt = Just completedAt,
                            recordStepAppName = app,
                            recordStepChildWorkflowId = Nothing
                          }
                      )
                  pure (Right debounce)

-- | A workflow id as the text the statements bind. A top-level helper
-- rather than a local one so the transaction bodies below can use it without
-- a pattern binding in layout-sensitive positions.
unwrapWorkflowId :: WorkflowId -> Text
unwrapWorkflowId (Types.WorkflowId widText) = widText

-- | The stored status spelling is uppercase; the step output uses serde's
-- variant names, as the debounce output does.
instance Aeson.ToJSON ScheduleStatus where
  toJSON Active = Aeson.String "Active"
  toJSON Paused = Aeson.String "Paused"

instance Aeson.FromJSON ScheduleStatus where
  parseJSON (Aeson.String "Active") = pure Active
  parseJSON (Aeson.String "Paused") = pure Paused
  parseJSON _                       = fail "ScheduleStatus must be Active or Paused"

-- | A schedule row as step-output JSON. Field names follow the record, so a
-- replay in any SDK reads what this one wrote.
instance Aeson.ToJSON ScheduleRecord where
  toJSON record =
    Aeson.object
      [ "schedule_id" Aeson..= record.scheduleRecordId,
        "schedule_name" Aeson..= record.scheduleRecordName,
        "workflow_name" Aeson..= record.scheduleRecordWorkflowName,
        "workflow_class_name" Aeson..= record.scheduleRecordWorkflowClassName,
        "expression" Aeson..= record.scheduleRecordExpression,
        "status" Aeson..= record.scheduleRecordStatus,
        -- A schedule's context is a 'Value': 'toJSON' has already collapsed
        -- a non-finite float to null/+inf/-inf, so it is stored that way
        -- rather than refused (ADR-0039).
        "context" Aeson..= record.scheduleRecordContext,
        "last_fired_at" Aeson..= record.scheduleRecordLastFiredAt,
        "automatic_backfill" Aeson..= record.scheduleRecordAutomaticBackfill,
        "cron_timezone" Aeson..= record.scheduleRecordCronTimezone,
        "queue_name" Aeson..= record.scheduleRecordQueueName,
        "application_name" Aeson..= record.scheduleRecordAppName
      ]

instance Aeson.FromJSON ScheduleRecord where
  parseJSON = Aeson.withObject "ScheduleRecord" $ \o ->
    ScheduleRecord
      <$> o Aeson..: "schedule_id"
      <*> o Aeson..: "schedule_name"
      <*> o Aeson..: "workflow_name"
      <*> o Aeson..: "workflow_class_name"
      <*> o Aeson..: "expression"
      <*> o Aeson..: "status"
      <*> o Aeson..: "context"
      <*> o Aeson..: "last_fired_at"
      <*> o Aeson..: "automatic_backfill"
      <*> o Aeson..: "cron_timezone"
      <*> o Aeson..: "queue_name"
      <*> o Aeson..: "application_name"

-- | Any recorded step output as the value it holds. A missing output, or one
-- this build cannot read, is malformed — a step that ran has an answer.
-- Mirrors the oracle's @replayed_output@; 'replayedDebounce' is the same
-- function at the debounce lane's type.
replayStepOutput :: Aeson.FromJSON a
                 => WorkflowId -> Int -> Text -> Statements.StepCheckRaw -> Either Error a
replayStepOutput wid stepId stepName raw = case raw.stepCheckOutput of
  Nothing ->
    Left
      ( Malformed
          ( "workflow " <> unwrapWorkflowId wid <> " step " <> Text.pack (show stepId)
              <> " ("
              <> stepName
              <> ") has no recorded output"
          )
      )
  Just output -> case eitherDecodeStrict (encodeUtf8 output) of
    Left err ->
      Left
        ( Malformed
            ( "workflow " <> unwrapWorkflowId wid <> " step " <> Text.pack (show stepId)
                <> " ("
                <> stepName
                <> ") has an output this build cannot read: "
                <> Text.pack err
            )
        )
    Right value -> Right value

-- | One caller's step around any transaction body: a recorded step is the
-- answer and the work never re-runs; otherwise the work runs and its JSON
-- output is recorded. Mirrors the oracle's @run_transactional_step@. A
-- failure before anything is written commits nothing, so the replay runs
-- the work again.
runCallerStep :: (Aeson.ToJSON a, Aeson.FromJSON a)
              => PostgresSystemDB -> Text -> StepCaller -> Timestamp -> Tx.Transaction (Either Error a) -> IO (Either Error a)
runCallerStep env stepName caller =
  runCallerStepWith (Just caller.stepCallerOwner.ownerToken) env stepName caller.stepCallerOwner.ownerWorkflowId caller.stepCallerStep

-- | The unfenced form, for callers that carry no owner token yet (the
-- schedule surface). The step is still checked and recorded; only the
-- owner lock is skipped, which is the schedule residual.
runCallerStepUnfenced :: (Aeson.ToJSON a, Aeson.FromJSON a)
                      => PostgresSystemDB -> Text -> WorkflowId -> Int -> Timestamp -> Tx.Transaction (Either Error a) -> IO (Either Error a)
runCallerStepUnfenced env stepName callerWid callerStep =
  runCallerStepWith Nothing env stepName callerWid callerStep

runCallerStepWith :: (Aeson.ToJSON a, Aeson.FromJSON a)
                  => Maybe Text -> PostgresSystemDB -> Text -> WorkflowId -> Int -> Timestamp -> Tx.Transaction (Either Error a) -> IO (Either Error a)
runCallerStepWith maybeToken env stepName callerWid callerStep startedAt work = do
  completedAt <- timestampToEpochMs <$> timestampNow
  result <- runTransaction env stepName $ do
    -- The owner check locks the caller's row before the step read, so a
    -- hand-off or a cancelled caller refuses the call before its work.
    -- Mirrors @run_transactional_step@'s @check_owner_on@.
    owned <- checkOwner
    case owned of
      Left conflict -> Tx.condemn >> pure (Left conflict)
      Right () -> do
        -- Map the row before deciding: a missing caller row, a cancelled
        -- caller, and a step recorded under another name are all refusals,
        -- and they must be seen even when no step is recorded. The oracle's
        -- @check_owner_on@ + @check_step_on@ pair is the same read.
        checked <- Tx.statement (callerText, callerStep) Statements.checkStepStatement
        case checked of
          Nothing -> Tx.condemn >> pure (Left (NonExistentWorkflow {workflowIds = [callerText]}))
          Just raw -> case stepCheckToRecord callerWid callerStep stepName raw of
            Left err -> Tx.condemn >> pure (Left err)
            Right (Just _) -> pure (replayStepOutput callerWid callerStep stepName raw)
            Right Nothing -> do
              outcome <- work
              case outcome of
                Left err -> Tx.condemn >> pure (Left err)
                Right value -> do
                  _ <-
                    Tx.statement
                      ()
                      ( Statements.recordStepStatement
                          Statements.RecordStepParams
                            { recordStepWorkflowId = callerText,
                              recordStepStepId = callerStep,
                              recordStepStepName = stepName,
                              recordStepOutput = Just (decodeUtf8 (LBS.toStrict (Aeson.encode value))),
                              recordStepError = Nothing,
                              recordStepSerialization = Just portableJsonSerialization,
                              recordStepStartedAt = Just (timestampToEpochMs startedAt),
                              recordStepCompletedAt = Just completedAt,
                              recordStepAppName = env.psdbAppName,
                              recordStepChildWorkflowId = Nothing
                            }
                      )
                  pure (Right value)
  case result of
    Left err -> pure (Left err)
    Right (Left err)
      | shouldRecord err -> recordFailure err
    Right outcome -> pure outcome
  where
    callerText = unwrapWorkflowId callerWid
    checkOwner = case maybeToken of
      Nothing -> pure (Right ())
      Just callerToken -> Statements.checkOwnerTx callerText callerToken
    -- A recordable refusal is checkpointed in a transaction of its own, as
    -- the oracle's @record_step_failure@ runs after the work transaction
    -- rolls back: the replay then returns the refusal instead of running
    -- the work again. A failure to record is what the caller sees.
    recordFailure err = do
      failedAt <- timestampToEpochMs <$> timestampNow
      let callerText = unwrapWorkflowId callerWid
          params =
            Statements.RecordStepParams
              { recordStepWorkflowId = callerText,
                recordStepStepId = callerStep,
                recordStepStepName = stepName,
                recordStepOutput = Nothing,
                recordStepError = Just (encodePortableError err),
                recordStepSerialization = Just portableJsonSerialization,
                recordStepStartedAt = Just (timestampToEpochMs startedAt),
                recordStepCompletedAt = Just failedAt,
                recordStepAppName = env.psdbAppName,
                recordStepChildWorkflowId = Nothing
              }
      recorded <-
        runTransaction env stepName $ do
          owned <- checkOwner
          case owned of
            Left conflict -> Tx.condemn >> pure (Left conflict)
            Right () -> void (Tx.statement () (Statements.recordStepStatement params)) >> pure (Right ())
      pure $ case join recorded of
        Left recordErr -> Left recordErr
        Right () -> Left err

-- | The application a row keyed by name should end up owned by, having read
-- which holds it now: a nameless writer leaves an existing owner intact,
-- one whose name already matches proceeds, and a different name is
-- 'RegisteredByAnother'. Mirrors Rust @resolve_owning_application@.
resolveOwner :: Text -> Text -> Maybe Text -> Maybe (Maybe Text) -> Either Error (Maybe Text)
resolveOwner kind name claimant holder =
  case holder of
    Nothing -> Right claimant
    Just Nothing -> Right claimant
    Just (Just owner) -> case claimant of
      Nothing -> Right (Just owner)
      Just claimantName
        | claimantName == owner -> Right (Just owner)
        | otherwise ->
            Left
              RegisteredByAnother
                { kind = kind,
                  name = name,
                  holder = owner,
                  claimant = Just claimantName
                }

-- Schedules: the cron registry (postgres.rs schedule methods)

-- | A stored schedule row as the domain record. The status spelling and the
-- ISO-8601 last firing are the two fallible spots; a value this build does
-- not know is 'Malformed' rather than guessed. Mirrors the oracle's
-- @schedule_from_row@.
scheduleRecordFromRow :: Statements.ScheduleRowRaw -> Either Error ScheduleRecord
scheduleRecordFromRow row = do
  status <- case parseScheduleStatus row.scheduleRowStatus of
    Nothing ->
      Left
        ( Malformed
            ("schedule status " <> Text.pack (show row.scheduleRowStatus) <> " is not one this build knows")
        )
    Just parsed -> Right parsed
  lastFiredAt <- traverse parseFiredAt row.scheduleRowLastFiredAt
  pure
    ScheduleRecord
      { scheduleRecordId = row.scheduleRowId,
        scheduleRecordName = row.scheduleRowName,
        scheduleRecordWorkflowName = row.scheduleRowWorkflowName,
        scheduleRecordWorkflowClassName = row.scheduleRowWorkflowClassName,
        scheduleRecordExpression = row.scheduleRowExpression,
        scheduleRecordStatus = status,
        scheduleRecordContext = row.scheduleRowContext,
        scheduleRecordLastFiredAt = lastFiredAt,
        scheduleRecordAutomaticBackfill = row.scheduleRowAutomaticBackfill,
        scheduleRecordCronTimezone = row.scheduleRowCronTimezone,
        scheduleRecordQueueName = row.scheduleRowQueueName,
        scheduleRecordAppName = row.scheduleRowAppName
      }
  where
    parseFiredAt stored = case timestampFromIso8601 stored of
      Nothing ->
        Left
          ( Malformed
              ("last_fired_at " <> Text.pack (show stored) <> " is not an ISO-8601 instant")
          )
      Just instant -> Right instant

-- | The values a schedule insert or upsert writes. The id is generated once
-- by the caller (outside any retry, so an attempt cannot insert a second
-- row); the owner is the resolve's answer.
scheduleInsertParams :: NewSchedule -> Text -> Maybe Text -> Statements.ScheduleInsertParams
scheduleInsertParams new scheduleId owner =
  Statements.ScheduleInsertParams
    { scheduleInsertId = scheduleId,
      scheduleInsertName = new.newScheduleName,
      scheduleInsertWorkflowName = new.newScheduleWorkflowName,
      scheduleInsertWorkflowClassName = new.newScheduleWorkflowClassName,
      scheduleInsertExpression = new.newScheduleExpression,
      scheduleInsertStatus = scheduleStatusText new.newScheduleStatus,
      scheduleInsertContext = new.newScheduleContext,
      scheduleInsertLastFiredAt = timestampToIso8601 <$> new.newScheduleLastFiredAt,
      scheduleInsertAutomaticBackfill = new.newScheduleAutomaticBackfill,
      scheduleInsertCronTimezone = new.newScheduleCronTimezone,
      scheduleInsertQueueName = new.newScheduleQueueName,
      scheduleInsertAppName = owner
    }

-- | The values a partial update writes: each column with whether the update
-- names it. A @Leave@ keeps the stored value; the placeholder value is
-- ignored by the statement's @CASE WHEN@ guard.
scheduleUpdateParams :: Text -> ScheduleUpdate -> Statements.ScheduleUpdateParams
scheduleUpdateParams name update =
  Statements.ScheduleUpdateParams
    { updateScheduleName = name,
      updateScheduleSetExpression = named update.scheduleUpdateExpression,
      updateScheduleExpression = fromMaybe "" (changeSet update.scheduleUpdateExpression),
      updateScheduleSetContext = named update.scheduleUpdateContext,
      updateScheduleContext = fromMaybe "" (changeSet update.scheduleUpdateContext),
      updateScheduleSetAutomaticBackfill = named update.scheduleUpdateAutomaticBackfill,
      updateScheduleAutomaticBackfill = fromMaybe False (changeSet update.scheduleUpdateAutomaticBackfill),
      updateScheduleSetCronTimezone = named update.scheduleUpdateCronTimezone,
      updateScheduleCronTimezone = join (changeSet update.scheduleUpdateCronTimezone),
      updateScheduleSetQueueName = named update.scheduleUpdateQueueName,
      updateScheduleQueueName = join (changeSet update.scheduleUpdateQueueName)
    }
  where
    named = not . changeIsLeave

-- | The listing's narrowings with the application scope already resolved:
-- @Unset@ means the handle's own application plus the unclaimed, @AnyApplication@ and
-- an empty @Named@ narrow nothing, and a @Named@ list keeps the unclaimed.
-- A prefix arrives escaped with @%@ appended, so a caller's wildcard matches
-- itself. Mirrors @list_schedules@.
scheduleListParams :: PostgresSystemDB -> ScheduleFilter -> Statements.ScheduleListParams
scheduleListParams env scheduleFilter =
  Statements.ScheduleListParams
    { listScheduleStatuses = scheduleStatusText <$> scheduleFilter.scheduleFilterStatuses,
      listScheduleWorkflowNames = scheduleFilter.scheduleFilterWorkflowNames,
      listScheduleNamePrefixes = escapeLike <$> scheduleFilter.scheduleFilterNamePrefixes,
      listScheduleAppScope = case scheduleFilter.scheduleFilterAppScope of
        AnyApplication -> Nothing
        Named []       -> Nothing
        Named names    -> Just names
        Unset          -> (: []) <$> env.psdbAppName
    }

-- | Whether a create's failure is a unique-index collision, and which index
-- it was: the primary key names the id, any other index the name. Mirrors
-- the oracle's constraint check, read from the server message.
scheduleCollision :: Text -> Text -> Error -> Error
scheduleCollision scheduleId scheduleName err@(Backend backend)
  | backend.backendSqlState == Just "23505" =
      if "_pkey" `Text.isInfixOf` backend.backendMessage
        then AlreadyRegistered {kind = "Schedule id", name = scheduleId}
        else AlreadyRegistered {kind = "Schedule", name = scheduleName}
  | otherwise = err
scheduleCollision _ _ err = err

-- | A write addressed to a schedule name nothing holds. Mirrors the
-- oracle's @Error::NotRegistered { kind: "Schedule" }@.
missingSchedule :: Text -> Either Error a
missingSchedule name = Left (NotRegistered {kind = "Schedule", name = name})

-- | The upsert of one schedule: resolve the owner, write, and read the
-- owner back — the conflict clause's @COALESCE@ declines to claim without
-- saying why. Shared with 'applySchedules', which runs many under one
-- commit. Mirrors @upsert_schedule_on@.
upsertScheduleOn :: PostgresSystemDB -> NewSchedule -> Text -> Tx.Transaction (Either Error ())
upsertScheduleOn env new scheduleId = do
  let claimant = new.newScheduleAppName <|> env.psdbAppName
  holder <- Tx.statement new.newScheduleName Statements.scheduleOwnerStatement
  case resolveOwner "Schedule" new.newScheduleName claimant holder of
    Left err -> pure (Left err)
    Right owner -> do
      Tx.statement (scheduleInsertParams new scheduleId owner) Statements.scheduleUpsertStatement
      after <- Tx.statement new.newScheduleName Statements.scheduleOwnerStatement
      pure (() <$ resolveOwner "Schedule" new.newScheduleName claimant after)

-- | Applies a whole declaration as one commit: each schedule upserts, and a
-- collision condemns the transaction so nothing written earlier commits.
-- Mirrors @apply_schedules@.
applySchedulesTx :: PostgresSystemDB -> [(NewSchedule, Text)] -> Tx.Transaction (Either Error ())
applySchedulesTx env = go
  where
    go [] = pure (Right ())
    go ((new, scheduleId) : rest) = do
      outcome <- upsertScheduleOn env new scheduleId
      case outcome of
        Left err -> do
          Tx.condemn
          pure (Left err)
        Right () -> go rest

-- | A version row as the domain record.
versionInfoFromRow :: Statements.VersionRowRaw -> VersionInfo
versionInfoFromRow row =
  VersionInfo
    { versionInfoAppName = row.versionRowAppName,
      versionInfoId = row.versionRowId,
      versionInfoName = row.versionRowName,
      versionInfoTimestamp = timestampFromEpochMs row.versionRowTimestamp,
      versionInfoCreatedAt = timestampFromEpochMs row.versionRowCreatedAt
    }

-- | Renames a table's remaining rows, in batches when asked: the in-flight
-- rows are already renamed by the transaction, so the loop walks what is
-- left. Mirrors @rename_application_in_batches@.
renameInBatches :: PostgresSystemDB -> Text -> RenameFrom -> Text -> RenameBatching -> IO (Either Error Int64)
renameInBatches env table source newName batching =
  case batching of
    Batched size -> loop Nothing 0
      where
        loop watermark total = do
          bound <-
            runSession
              env
              "rename_row_batch"
              (Session.statement (renamedFrom, watermark) (Statements.renameBatchBoundStatement table source size))
          case bound of
            Left err -> pure (Left err)
            -- Fewer rows remain than one batch: the rest move in one
            -- statement, as the oracle's @update_rest@ does.
            Right Nothing -> do
              rest <-
                runSession
                  env
                  "rename_row_batch"
                  (Session.statement (newName, renamedFrom) (Statements.renameRowsStatement table source ""))
              pure ((total +) <$> rest)
            Right (Just upper) -> do
              moved <-
                runSession
                  env
                  "rename_row_batch"
                  (Session.statement (newName, watermark, upper) (Statements.renameBatchRangeStatement table source))
              case moved of
                Left err   -> pure (Left err)
                Right rows -> loop (Just upper) (total + rows)
    _ -> runSession env "rename_rows" (Session.statement (newName, renamedFrom) (Statements.renameRowsStatement table source ""))
  where
    renamedFrom = renameFromApplication source

-- | Creates the fork rows and copies the source's history forward, as one
-- transaction body. The timeout must fit in milliseconds as a 64-bit
-- integer, which is a caller error rather than a truncation.
runForkTx :: PostgresSystemDB -> [Text] -> [Text] -> [Int32] -> ForkOptions -> Tx.Transaction (Either Error [WorkflowId])
runForkTx env sources forkedIds steps options =
  case forkTimeoutMs options.forkOptionsTimeout of
    Left err -> pure (Left err)
    Right timeoutMs -> do
      let QueueName internal = internalQueueName
          params =
            Statements.ForkParams
              { forkSources = sources,
                forkIds = forkedIds,
                forkSteps = steps,
                forkAppVersion = options.forkOptionsAppVersion,
                forkQueue = options.forkOptionsQueueName,
                forkPartitionKey = options.forkOptionsQueuePartitionKey,
                forkTimeoutMs = timeoutMs,
                forkAppName = env.psdbAppName,
                forkInternalQueue = internal,
                forkReplaceFrom = map fst options.forkOptionsReplacementChildren,
                forkReplaceTo = map snd options.forkOptionsReplacementChildren,
                forkCopiesAnything = any (> 0) steps
              }
      missing <- Statements.forkTx params
      case missing of
        Just sourcesMissing -> Tx.condemn >> pure (Left (NonExistentWorkflow {workflowIds = sourcesMissing}))
        Nothing             -> pure (Right (map Types.WorkflowId forkedIds))
  where
    forkTimeoutMs Nothing = Right Nothing
    forkTimeoutMs (Just duration) = Just <$> durationToMs "timeout" duration

-- | Runs the fork transaction alone, or under the caller's checkpoint when
-- a workflow is calling: the caller check, the fork rows, and the caller's
-- step commit together, so a crash cannot leave forks without their
-- record. Fork ids are generated before this call, outside the retried
-- region, so a retry reuses them. Mirrors @run_transactional_step@.
runForkCall :: PostgresSystemDB -> Maybe StepCaller -> Tx.Transaction (Either Error [WorkflowId]) -> IO (Either Error [WorkflowId])
runForkCall env caller work = case caller of
  Just c -> do
    startedAt <- timestampNow
    runCallerStep env forkStepName c startedAt work
  Nothing -> join <$> runTransaction env "fork_workflows" work

-- | Sends one message or a batch: the oracle's @deliver@, whose only
-- difference between the two is the step name. A client send with no caller
-- returns before opening a transaction when the batch is empty. A workflow's
-- send still records its step, because a step id that nothing occupies is a
-- hole a replay has to guess about.
sendInternal :: PostgresSystemDB -> Text -> [EncodedSendMessage] -> Maybe Text -> Maybe (WorkflowId, Int) -> Maybe WorkflowOwner -> Bool -> IO (Either Error ())
sendInternal _ _ messages _ Nothing _ _ | null messages = pure (Right ())
sendInternal env stepName messages serialization caller owner sendToForks =
  deliverTo env stepName messages serialization caller owner sendToForks

-- | Delivers a batch with the recipient set settled inside the same
-- transaction as the insert: the walk, the write, and the step record are
-- one commit, so a fork created concurrently with the send is either
-- walked with it or created after it — never walked past and missed.
-- Mirrors the oracle's @deliver@, which resolves @descendant_forks@
-- inside its transaction.
deliverTo :: PostgresSystemDB -> Text -> [EncodedSendMessage] -> Maybe Text -> Maybe (WorkflowId, Int) -> Maybe WorkflowOwner -> Bool -> IO (Either Error ())
deliverTo env stepName messages serialization caller owner sendToForks = do
  fallbacks <- traverse (const (UUID.toText <$> UUID.V4.nextRandom)) messages
  timing <- StepTiming <$> timestampNow <*> timestampNow
  let roots = [destination | message <- messages, let Types.WorkflowId destination = message.sendDestinationId]
      sendStep = do
        (Types.WorkflowId widText, stepId) <- caller
        pure
          Statements.SendStep
            { sendStepWorkflowId = widText,
              sendStepStepId = stepId,
              sendStepName = stepName,
              sendStepStartedAt = timestampToEpochMs timing.stepTimingStartedAt,
              sendStepCompletedAt = timestampToEpochMs timing.stepTimingCompletedAt,
              sendStepAppName = env.psdbAppName
            }
  -- An execution's send opens with its ownership check; a client send has no
  -- execution and skips it. A refused send delivers nothing.
  result <-
    runTransaction env "send_messages" $ do
      owned <- case owner of
        Nothing -> pure (Right ())
        Just o ->
          let WorkflowId ownerText = o.ownerWorkflowId
           in Statements.checkOwnerTx ownerText o.ownerToken
      case owned of
        Left conflict -> Tx.condemn >> pure (Left conflict)
        Right () -> deliverBatch env.psdbExecutorId messages fallbacks serialization sendStep sendToForks
  case join result of
    Left err
      | foreignKeyError err ->
          pure (Left (NonExistentWorkflow {workflowIds = List.sort (List.nub roots)}))
      | otherwise -> pure (Left err)
    -- A local waiter hears about the write without waiting out its poll
    -- interval. The migration trigger covers other processes; this is the
    -- same-process half, and the 1 s poll remains the backstop.
    Right wakes -> do
      forM_ wakes $ \(destination, topic) ->
        wake env.psdbNotify (messageKey destination (Just topic))
      pure (Right ())

-- | Deliver a batch inside the caller's transaction: the checked pairing, the
-- fork walk, the insert, and the optional step record are one commit, so a
-- fork created concurrently with a send is either walked with it or created
-- after it. It can never be walked past and missed. The duplicate-key refusal
-- lives here, once, over the caller's list before fan-out. Returns the
-- (destination, topic) pairs the same-process wake hull needs.
--
-- The executor id rides along for the step record's claim fence. A client send
-- has no execution and passes 'Nothing'.
deliverBatch :: Maybe Text -> [EncodedSendMessage] -> [Text] -> Maybe Text -> Maybe Statements.SendStep -> Bool -> Tx.Transaction (Either Error [(Text, Text)])
deliverBatch executorId messages fallbacks serialization sendStep sendToForks =
  case pairMessages messages fallbacks of
    Left err -> Tx.condemn >> pure (Left err)
    Right paired -> do
      expanded <- expandPaired sendToForks paired
      written <- Statements.sendMessagesTx executorId (sendParamsOf serialization sendStep expanded)
      pure (fmap (const (zip (sendDestinations expanded) (sendTopics expanded))) written)

-- | Check the caller's list and pair each message with its fallback id. The
-- duplicate-key rule applies before fan-out (one key fanning out to many
-- recipients is legal), and fallbacks stay one per message.
pairMessages :: [EncodedSendMessage] -> [Text] -> Either Error [(EncodedSendMessage, Text)]
pairMessages messages fallbacks = do
  validateSendKeys messages
  if length fallbacks /= length messages
    then Left (invalidInput "fallbacks" "one fallback id per message")
    else Right (zip messages fallbacks)

-- | The recipient set, settled inside the transaction so it cannot go stale
-- before the insert. Statement failures propagate unchecked.
expandPaired :: Bool -> [(EncodedSendMessage, Text)] -> Tx.Transaction [(EncodedSendMessage, Text)]
expandPaired sendToForks paired
  | not sendToForks = pure paired
  | otherwise = do
      byRoot <- descendantForksTx [destination | (message, _) <- paired, let Types.WorkflowId destination = message.sendDestinationId]
      pure
        [ (message {sendDestinationId = Types.WorkflowId recipient}, fallback)
        | (message, fallback) <- paired,
          let Types.WorkflowId destination = message.sendDestinationId,
          recipient <- destination : Map.findWithDefault [] destination byRoot
        ]

-- | The insert parameters for one expanded batch: the four projections plus
-- the serialization and the optional step record, derived the same way for
-- every send path.
sendParamsOf :: Maybe Text -> Maybe Statements.SendStep -> [(EncodedSendMessage, Text)] -> Statements.SendMessagesParams
sendParamsOf serialization sendStep expanded =
  Statements.SendMessagesParams
    { sendParamsDestinations = sendDestinations expanded,
      sendParamsTopics = sendTopics expanded,
      sendParamsPayloads = [(.serializedText) message.sendMessageBody | (message, _) <- expanded],
      sendParamsMessageIds =
        [ let MessageUUID scoped = messageUUIDForSend (MessageUUID fallback) message in scoped
          | (message, fallback) <- expanded
        ],
      sendParamsSerialization = serialization,
      sendParamsStep = sendStep
    }

-- | Every expanded row's destination, in insert order.
sendDestinations :: [(EncodedSendMessage, Text)] -> [Text]
sendDestinations expanded =
  [destination | (message, _) <- expanded, let Types.WorkflowId destination = message.sendDestinationId]

-- | Every expanded row's topic, in insert order, with the oracle's sentinel
-- for a message that names none.
sendTopics :: [(EncodedSendMessage, Text)] -> [Text]
sendTopics expanded =
  [maybe nullTopicSentinel (\(Topic stored) -> stored) message.sendTopic | (message, _) <- expanded]

-- | Every descendant of every root inside the caller's transaction, level by
-- level: the recipient set cannot go stale before the insert. Statement
-- failures propagate and abort the caller's transaction, as every
-- 'Tx'-composed piece behaves.
descendantForksTx :: [Text] -> Tx.Transaction (Map.Map Text [Text])
descendantForksTx roots = go Map.empty Set.empty roots
  where
    go children seen frontier = do
      pairs <- Tx.statement () (Statements.directForksTxStatement frontier)
      let fresh = [forkedId | (forkedId, _) <- pairs, Set.notMember forkedId seen]
          children' = foldr (\(forkedId, source) acc -> Map.insertWith (++) source [forkedId] acc) children pairs
          seen' = foldr Set.insert seen fresh
      if null fresh
        then pure (Map.map (List.sort . List.nub) children')
        else go children' seen' fresh

-- | Send one message inside the caller's transaction: no step is recorded,
-- like every client send. A validation refusal rolls the caller's transaction
-- back (as Python raises before touching the connection); a foreign-key
-- failure aborts the caller's transaction through the statement.
sendMessageInTx :: EncodedSendMessage -> Maybe Text -> Text -> Bool -> Tx.Transaction (Either Error ())
sendMessageInTx message serialization fallback sendToForks =
  sendBatchInTx [message] serialization [fallback] sendToForks

-- | Send a batch inside the caller's transaction: all rows land with the
-- caller's own writes or none do. Fallbacks are one per message, fixed by the
-- caller before composing (as 'deliverTo' fixes them before its transaction);
-- a length mismatch is refused rather than zipped silently. Checked failures
-- (validation) return 'Left' and condemn the caller's transaction, so composed
-- caller writes roll back with the refusal; statement failures propagate
-- unchecked through the session channel and abort the same way. Backend-
-- internal: applications compose through 'withClientTransaction' and the
-- 'clientSendMessagesInTx' wrappers, which pre-validate so nothing runs on a
-- refusal.
sendBatchInTx :: [EncodedSendMessage] -> Maybe Text -> [Text] -> Bool -> Tx.Transaction (Either Error ())
sendBatchInTx messages serialization fallbacks sendToForks = do
  result <- deliverBatch Nothing messages fallbacks serialization Nothing sendToForks
  pure (void result)

-- | Enqueue a workflow inside the caller's transaction: the status row and
-- the input commit with the caller's writes or not at all. 'Client'
-- applications compose through 'withClientTransaction' and
-- 'clientEnqueueWorkflowInTx', which validate up front and refuse
-- @ReturnExisting@ there (attaching would retry the insert, which a
-- caller-owned transaction cannot do — Python's rule). A stored rival row
-- condemns the whole transaction with the conflict, or with 'WorkflowIdInUse'
-- under 'WorkflowIdReject'; an identical row is a no-op join and commits. A deduplication-index violation escapes like any
-- statement failure and aborts the caller's commit. The queue-mismatch
-- warning stays outside (it announces through a channel a caller
-- transaction cannot host); a fresh row never needs it. Deliberately no
-- debounced-conflict arm: no debounced caller exists (the debouncer
-- enqueues through the plain path), so a debounced shape meeting a rival
-- here answers with the name conflict, and a later sweep unifying the
-- arms must preserve this path's condemn-on-conflict contract.
enqueueInTx :: NewWorkflow -> Maybe Text -> WorkflowIdReusePolicy -> Text -> Timestamp -> Tx.Transaction (Either Error ())
enqueueInTx new applicationName reusePolicy creatorXid now = do
  let status = initialStatus new
      queued = status == Enqueued || status == Delayed
  case initParams applicationName new status queued creatorXid now of
    Left err -> pure (Left err)
    Right params -> do
      row <- Tx.statement () (Statements.initWorkflowStatement params)
      refused <- reuseRefusalTx reusePolicy Nothing creatorXid new row
      when (row.creator_xid == Just creatorXid && fromMaybe False row.inserted) $
        void $
          Tx.statement
            (new.newWorkflowId, new.newWorkflowInput)
            Statements.initWorkflowInputStatement
      case (refused, initConflict new row) of
        (Just err, _) -> Tx.condemn >> pure (Left err)
        (Nothing, Just err) -> Tx.condemn >> pure (Left err)
        -- An identical row is a no-op join: the input stays as recorded and
        -- the caller's writes commit, as Python's identical re-init raises
        -- nothing and hands back the existing id.
        (Nothing, Nothing) -> pure (Right ())

-- | The foreign key on the destination is what catches an address that does
-- not exist, so a message can never be left pointing at nothing.
foreignKeyError :: Error -> Bool
foreignKeyError (Backend backend) = backend.backendSqlState == Just "23503"
foreignKeyError _                 = False

-- | Waits until a message is waiting or the deadline passes, woken by the
-- subscription the caller holds. Absence at the deadline is not an error:
-- the caller's transaction records the timeout. Mirrors the oracle's
-- look-wait-look loop.
pollForMessage :: PostgresSystemDB -> Subscription -> Text -> Text -> WakeTime -> IO (Either Error ())
pollForMessage env subscription workflowId topic wake = do
  probe <- runPolling env "recv" (Statements.recvProbeSession workflowId topic)
  case probe of
    Left err -> pure (Left err)
    Right True -> pure (Right ())
    Right False -> do
      -- Measured from the deadline's reading on this process's monotonic
      -- clock, never against its wall clock. Past the deadline and exactly
      -- on it are the same answer — no time left — and leaving the zero
      -- case to the wait below would spin, since a zero-length wait
      -- returns at once and the next look is another query.
      remaining <- wakeRemaining wake
      if remaining <= secondsDuration 0
        then pure (Right ())
        else do
          waitForWakeup subscription (min remaining getEventPollInterval)
          pollForMessage env subscription workflowId topic wake

-- | The wake time a recorded sleep holds, which every execution must agree
-- on. A sleep with no recorded output, or one that is not epoch
-- milliseconds, is 'Malformed'. Mirrors Rust @decode_wake_time@.
decodeWakeTime :: WorkflowId -> Int -> Maybe Text -> Either Error Timestamp
decodeWakeTime wid stepId output = case output of
  Nothing ->
    Left (Malformed ("workflow " <> widText <> " step " <> Text.pack (show stepId) <> " is a sleep with no recorded wake time"))
  Just recorded -> case readMaybe (Text.unpack (Text.strip recorded)) :: Maybe Int64 of
    Nothing ->
      Left (Malformed ("workflow " <> widText <> " step " <> Text.pack (show stepId) <> " wake time " <> Text.pack (show recorded) <> " is not epoch milliseconds"))
    Just epochMs -> Right (timestampFromEpochMs epochMs)
  where
    widText = case wid of Types.WorkflowId text -> text

-- | Reads back a recorded sleep: a recorded refusal comes back as the
-- refusal, a wake time as the instant. Only a durable sleep records
-- refusals — a deadline never does — so any other combination reads the
-- output. Mirrors @replayed_sleep@.
replaySleep :: WorkflowId -> Int -> SleepKind -> StepRecord -> Either Error Timestamp
replaySleep wid stepId kind step = case (kind, step.stepRecordError) of
  (DurableSleep, Just encoded) ->
    case decodeWorkflowValue "a sleep refusal" (Just (SerializedWorkflowValue encoded (Serialization <$> step.stepRecordSerialization))) of
      Left codecErr -> Left (Malformed ("workflow " <> widText <> " step " <> Text.pack (show stepId) <> " sleep refusal cannot be read back: " <> codecErrorText codecErr))
      Right err -> Left err
  _ -> decodeWakeTime wid stepId step.stepRecordOutput
  where
    widText = case wid of Types.WorkflowId text -> text

-- | Treats an empty string as an absent value, for the fields where another
-- SDK legitimately writes @""@. Mirrors Rust @empty_to_none@.
emptyToNone :: Maybe Text -> Maybe Text
emptyToNone value = value >>= \text -> if Text.null text then Nothing else Just text

-- | The roles column, which is @NULL@ when there are none: the column is
-- always a JSON array of strings, and empty maps to @NULL@ so "no roles" has
-- one representation. Mirrors Rust @encode_roles@.
encodeRoles :: [Text] -> Maybe Text
encodeRoles roles =
  if null roles
    then Nothing
    else Just (decodeUtf8 (LBS.toStrict (Aeson.encode roles)))

-- | Rust's @Debug@ spelling of an optional string, for the conflict detail.
debugOption :: Maybe Text -> Text
debugOption Nothing      = "None"
debugOption (Just value) = "Some(\"" <> value <> "\")"

-- | What a polled row says about settling. Mirrors @await_workflow_result@'s
-- match: terminal statuses report their outcome, the three live statuses say
-- nothing yet, and a failed workflow with no recorded error is 'Malformed'
-- rather than an empty message a caller would try to deserialize.
settledOutcome :: Text -> Statements.WorkflowStatusRaw -> Either Error (Maybe AwaitedOutcome)
settledOutcome wid row = do
  status <- case row.status of
    Nothing -> Left (Malformed ("workflow " <> wid <> " has a null status"))
    Just raw -> case parseWorkflowStatus raw of
      Left _       -> Left (Malformed ("unknown workflow status \"" <> raw <> "\""))
      Right parsed -> Right parsed
  case status of
    Success -> Right (Just (AwaitedSucceeded row.output row.serialization))
    Error -> case row.error of
      Nothing      -> Left (Malformed ("workflow " <> wid <> " failed with no error recorded"))
      Just message -> Right (Just (AwaitedFailed message row.serialization))
    Cancelled -> Right (Just AwaitedCancelled)
    MaxRecoveryAttemptsExceeded -> Right (Just (AwaitedParked (fromMaybe 0 row.recovery_attempts)))
    Pending -> Right Nothing
    Enqueued -> Right Nothing
    Delayed -> Right Nothing

-- | A poll interval in microseconds, for 'threadDelay'.
durationMicros :: Duration -> Int
durationMicros = fromInteger . (* 1000) . durationAsMillis

-- | Sleeps until the key is woken or the interval passes, whichever comes
-- first. A wakeup only ever shortens the interval: the caller re-reads the
-- database either way, so both outcomes mean "look again".
waitForWakeup :: Subscription -> Duration -> IO ()
waitForWakeup subscription interval =
  void (Timeout.timeout (durationMicros interval) (notified subscription))

-- | Runs one polling read: the retry loop wraps the permit so a poll that is
-- backing off is not holding one, and the permit is released before the
-- caller sleeps, so the cap bounds concurrent queries rather than waiters.
-- Mirrors where the oracle takes its semaphore permit.
runPolling :: PostgresSystemDB -> Text -> Session a -> IO (Either Error a)
runPolling env operation session = do
  closed <- readTVarIO env.psdbClosed
  if closed
    then pure (Left systemDBClosed)
    else withRetry env.psdbRetry operation env.psdbLog uuidEntropy $
      withPollingPermit env $ do
        result <- Pool.use env.psdbPool session
        pure $ case result of
          Left usage  -> Left (classifyUsageError usage)
          Right value -> Right value

-- | One polling-concurrency permit, held for the length of a query.
withPollingPermit :: PostgresSystemDB -> IO a -> IO a
withPollingPermit env = bracket_ acquire release
  where
    acquire = atomically $ do
      permits <- readTVar env.psdbPollingPermits
      check (permits > 0)
      writeTVar env.psdbPollingPermits (permits - 1)
    release = atomically $ modifyTVar env.psdbPollingPermits (+ 1)

-- | The Postgres backend. Methods are implemented one TDD cycle at a time;
-- unwritten ones are 'undefined' so the suite stays green while the port
-- grows. Every method takes the environment explicitly and applies
-- 'runSession' to it.
-- | The resume transaction body: existence read, then the guarded update
-- that clears the parked state. Mirrors the oracle's @resume_workflows@.
resumeWorkflowsTx :: [Text] -> Types.ResumeOptions -> Maybe Text -> Tx.Transaction (Either Error [Text])
resumeWorkflowsTx ids options fromWorkflow = do
  -- The self-target refusal sits inside the transaction body so a
  -- recordable refusal is checkpointed under the caller, as the oracle's
  -- @run_transactional_step@ records a failed work. A workflow cannot
  -- resume itself.
  case fromWorkflow >>= (\callerId -> refuseSelfTarget callerId ids "resume") of
    Just err -> Tx.condemn >> pure (Left err)
    Nothing -> do
      resumeBody
  where
    resumeBody = do
      present <- Tx.statement ids Statements.existingWorkflowsStatement
      let missing = [widText | widText <- ids, widText `notElem` present]
      if not (null missing)
        then Tx.condemn >> pure (Left (NonExistentWorkflow {workflowIds = missing}))
        else case Types.resumeOptionProblems options of
          Just (field, detail) -> Tx.condemn >> pure (Left (invalidInput field detail))
          Nothing -> do
            -- A nameless resume keeps the row's own queue, falling back to the
            -- internal queue only when the row names none, as the oracle's
            -- COALESCE($2, NULLIF(queue_name, ''), $4) does. The partition key
            -- keeps the row's own when unset.
            resumed <- Tx.statement (ids, options.resumeQueueName, options.resumeQueuePartitionKey, unwrapQueueName internalQueueName) Statements.resumeWorkflowsStatement
            pure (Right resumed)
      where
        unwrapQueueName (QueueName name) = name

-- | The cancel transaction body: the self-target refusal, the roots, and
-- (when asked) every level below them, all in one transaction. A cascade
-- that reaches the caller refuses with the tree it is inside named; the
-- roots and levels cancelled so far roll back with it. Mirrors the
-- oracle's @cancel_workflows@.
cancelWorkflowsTx :: [Text] -> Bool -> Maybe Text -> Tx.Transaction (Either Error [Text])
cancelWorkflowsTx roots cancelChildren fromWorkflow = do
  case fromWorkflow >>= (\callerId -> refuseSelfTarget callerId roots "cancel") of
    Just err -> Tx.condemn >> pure (Left err)
    Nothing -> do
      cancelled <- Tx.statement roots Statements.cancelBatchStatement
      if not cancelChildren
        then pure (Right cancelled)
        else do
          children <- Tx.statement roots Statements.directChildrenStatement
          levels (Set.fromList roots) (List.nub children) cancelled
  where
    levels seen frontier acc
      | null frontier = pure (Right acc)
      | Just callerId <- fromWorkflow, callerId `elem` frontier = do
          root <- rootContaining callerId roots
          Tx.condemn >> pure (Left (invalidInput "workflow_ids" ("workflow " <> callerId <> " cannot cancel the tree of " <> root <> ", which contains it")))
      | otherwise = do
          batch <- Tx.statement frontier Statements.cancelBatchStatement
          children <- Tx.statement frontier Statements.directChildrenStatement
          let fresh = [child | child <- children, Set.notMember child seen]
              seen' = foldr Set.insert seen fresh
          levels seen' fresh (acc <> batch)
    -- The nearest named ancestor of the caller: what the tree the cascade
    -- reached it through is called. Falls back to naming every target, as
    -- the oracle joins them, when the ancestry gives out.
    rootContaining callerId named = go [callerId] callerId
      where
        go visited current = do
          parent <- Tx.statement current Statements.workflowParentStatement
          case parent of
            Just (Just p)
              | p `elem` named -> pure p
              | p `notElem` visited -> go (p : visited) p
            _ -> pure (Text.intercalate ", " named)

-- | A JSON string literal as @serde_json@ writes it, which the lock-name
-- formula needs byte for byte: @\"@ and @\\@ escape, the C0 controls take
-- the short forms @\b \f \n \r \t@ and @\u00xx@ (lowercase) for the rest,
-- and 0x7f, U+2028 and everything else ride through as UTF-8. Aeson spells
-- @\b@ and @\f@ long, so it cannot stand in here. Mirrors the escaping
-- half of the oracle's @lock_name@.
jsonStringLiteral :: Text -> Text
jsonStringLiteral = Text.concatMap escape
  where
    escape '"'  = "\\\""
    escape '\\' = "\\\\"
    escape '\b' = "\\b"
    escape '\f' = "\\f"
    escape '\n' = "\\n"
    escape '\r' = "\\r"
    escape '\t' = "\\t"
    escape c
      | c < '\x20' =
          let n = fromEnum c
              -- n < 32 here, so both nybbles index the table.
              hex = "0123456789abcdef" :: String
           in "\\u00" <> Text.pack [hex !! (n `div` 16), hex !! (n `mod` 16)]
      | otherwise = Text.singleton c

-- | The compact JSON name of a lock's scope: the parts as string literals
-- or @null@, comma-joined in brackets. Every SDK hashes the same bytes,
-- so lockers in every language exclude each other. Mirrors the oracle's
-- @lock_name@.
lockName :: [Maybe Text] -> Text
lockName parts =
  "[" <> Text.intercalate "," (map part parts) <> "]"
  where
    part = maybe "null" (\text -> "\"" <> jsonStringLiteral text <> "\"")

-- | The compact JSON name of a claim lock's scope.
claimLockName :: Text -> Text -> Maybe Text -> Text
claimLockName schema queue partition =
  lockName [Just "dbos.queue_claim", Just schema, Just queue, partition]

-- | The advisory-lock key for a claim spending a shared budget: the first
-- eight bytes of the SHA-256 of the lock name's UTF-8 bytes, read
-- big-endian signed. Pins the oracle's golden values, so a claimer in any
-- language takes the same lock. Mirrors @queue_claim_lock_key@.
queueClaimLockKey :: Text -> Text -> Maybe Text -> Int64
queueClaimLockKey schema queue partition =
  fromInteger (LBS.foldl' (\acc w -> acc * 256 + toInteger w) 0 (LBS.take 8 (bytestringDigest (sha256 (LBS.fromStrict (encodeUtf8 (claimLockName schema queue partition)))))))

-- | The queue half of a sweep batch's advisory-lock pair: bytes 4 through 7
-- of the SHA-256 of the partition-claim name, read big-endian signed.
-- Mirrors @partition_claim_queue_id@.
partitionClaimQueueId :: Text -> Text -> Int32
partitionClaimQueueId schema queue =
  fromInteger (LBS.foldl' (\acc w -> acc * 256 + toInteger w) 0 (LBS.take 4 (LBS.drop 4 (bytestringDigest (sha256 (LBS.fromStrict (encodeUtf8 (lockName [Just "dbos.partition_claim", Just schema, Just queue]))))))))

-- | The partition half of a sweep batch's advisory-lock pair: the first four
-- bytes of the SHA-256 of the partition key's UTF-8 bytes, read big-endian
-- signed. Mirrors @partition_claim_lock_id@.
partitionClaimLockId :: Text -> Int32
partitionClaimLockId partition =
  fromInteger (LBS.foldl' (\acc w -> acc * 256 + toInteger w) 0 (LBS.take 4 (bytestringDigest (sha256 (LBS.fromStrict (encodeUtf8 partition))))))

-- | One short transaction per batch of the sweep's partitions, each batch
-- holding at most a batch's advisory locks, and only while it claims that
-- batch: a peer's sweep waits for none of them, it passes them by. A batch
-- takes its partitions' pair locks, passes by any a peer holds, picks the
-- heads of the rest again under the locks, and claims them. A batch that
-- fails after earlier batches committed ends the sweep, which returns the
-- committed claims so they are dispatched; a failure before anything
-- committed is returned as before. Later batches do not retry connection
-- failures: those claims reach dispatch only when the sweep returns, so the
-- sweep stops and returns them instead. Mirrors the oracle's batched sweep.
sweepPartitionBatches
  :: PostgresSystemDB
  -> Text
  -> Maybe Text
  -> Text
  -> Text
  -> Text
  -> Bool
  -> Bool
  -> Int32
  -> [[Text]]
  -> [Text]
  -> IO (Either Error [Text])
sweepPartitionBatches env queueName app applicationVersion executorId ownerToken isLatest takeLocks queueId batches acc =
  case batches of
    [] -> pure (Right acc)
    batch : rest -> do
      let lockIds = map partitionClaimLockId batch
          baseRetry = withoutConflictReplay env.psdbRetry
          retry
            | null acc = baseRetry
            | otherwise = baseRetry {retryPolicyRetryConnectionErrors = False}
          -- Pinned, never the server's default: under the locks, read
          -- committed is what lets the heads picked again see what the
          -- locks' previous holders committed. Without locks
          -- (CockroachDB, which grants every advisory lock), serializable
          -- is the whole of the protection. Mirrors the oracle's batch
          -- isolation pin.
          batchIsolation
            | takeLocks = TxSessions.ReadCommitted
            | otherwise = TxSessions.Serializable
      batchResult <- runTransactionAtWith env retry batchIsolation "start_queued_partitioned_workflows" $ do
        held <-
          if takeLocks
            then Tx.statement (batch, lockIds, queueId) Statements.partitionSweepHeldStatement
            else pure batch
        if null held
          then pure []
          else do
            candidates <- Tx.statement (queueName, app, applicationVersion, held, isLatest) Statements.partitionSweepHeadsStatement
            if null candidates
              then pure []
              else do
                let (candidateIds, candidateKeys) = unzip candidates
                locked <- Tx.statement (candidateIds, candidateKeys, queueName, applicationVersion, app, isLatest) Statements.partitionSweepLockStatement
                let claiming = filter (`elem` locked) candidateIds
                    claimingKeys = [key | (cid, key) <- candidates, cid `elem` locked]
                if null claiming
                  then pure []
                  else do
                    flipped <- Tx.statement (claiming, claimingKeys, queueName, applicationVersion, app, executorId, isLatest, ownerToken) Statements.partitionSweepFlipStatement
                    pure (filter (`elem` flipped) claiming)
      case batchResult of
        Left err
          | null acc -> pure (Left err)
          | otherwise -> pure (Right acc)
        Right ids -> sweepPartitionBatches env queueName app applicationVersion executorId ownerToken isLatest takeLocks queueId rest (acc ++ ids)

-- | Split a list into chunks of at most the given size, preserving order.
-- A non-positive size claims nothing rather than looping.
chunksOf :: Int -> [a] -> [[a]]
chunksOf _ [] = []
chunksOf n xs
  | n <= 0 = []
  | otherwise = take n xs : chunksOf n (drop n xs)

instance SystemDB PostgresSystemDB IO where
  databaseTime env =
    runSession env "database_time" databaseTimeSession >>= traverse databaseTimeRead
  initWorkflow env new caller reusePolicy =
    case caller of
      -- The atomic child start: the row (with its back-pointer) and the
      -- parent record commit together, so a crash can never leave one
      -- without the other. A stored rival child is nondeterminism, reported
      -- after the commit like the other post-write guards.
      Just caller -> case validateNewWorkflow new of
        Left err -> pure (Left err)
        Right () -> do
          creatorXid <- UUID.toText <$> UUID.V4.nextRandom
          now <- timestampNow
          let status = initialStatus new
              queued = status == Enqueued || status == Delayed
              parentText = unwrapWorkflowId caller.initCallerParentWorkflowId
          case initParams env.psdbAppName new status queued creatorXid now of
            Left err -> pure (Left err)
            Right base -> do
              let params =
                    base
                      { Statements.initParamParentWorkflowId = Just parentText
                      }
              result <- runTransaction env "init_workflow" $ do
                -- A stale parent starts nothing: the ownership check opens the
                -- transaction, so the child row and the parent record never
                -- commit behind a hand-off.
                owned <- Statements.checkOwnerTx parentText caller.initCallerToken
                case owned of
                  Left conflict -> Tx.condemn >> pure (Left conflict)
                  Right () -> do
                    row <- Tx.statement () (Statements.initWorkflowStatement params)
                    stored <-
                      Tx.statement
                        ()
                        ( Statements.recordChildWorkflowStatement
                            Statements.RecordChildWorkflowParams
                              { recordChildParentId = parentText,
                                recordChildChildId = new.newWorkflowId,
                                recordChildStepId = caller.initCallerStepId,
                                recordChildStepName = caller.initCallerStepName,
                                recordChildStartedAt = Just (timestampToEpochMs caller.initCallerStartedAt),
                                recordChildCompletedAt = Just (timestampToEpochMs now),
                                recordChildAppName = env.psdbAppName
                              }
                        )
                    -- The input lands where readers look, in the same commit, and
                    -- only when this attempt created the row: a start that found an
                    -- existing row must not touch the input the workflow was
                    -- recorded with. The reuse refusal is computed first, so a
                    -- refused child start writes nothing; the input write below
                    -- cannot fire on a refusal anyway, since a refused row is
                    -- always another caller's.
                    refused <- reuseRefusalTx reusePolicy (Just caller) creatorXid new row
                    when (row.creator_xid == Just creatorXid && fromMaybe False row.inserted) $
                      void $
                        Tx.statement
                          (new.newWorkflowId, new.newWorkflowInput)
                          Statements.initWorkflowInputStatement
                    case (refused, initConflict new row, stored) of
                      (Just err, _, _) -> do
                        -- The id is taken by another caller, and this start
                        -- asked for a new one: nothing this call wrote commits.
                        Tx.condemn
                        pure (Left err)
                      (Nothing, Just err, _) -> do
                        -- The stored row is another workflow's: nothing this call
                        -- wrote commits. Mirrors Rust's commit-time conflict check.
                        Tx.condemn
                        pure (Left err)
                      (Nothing, Nothing, Just childId)
                        | childId == new.newWorkflowId -> pure (Right (row, stored))
                      (Nothing, Nothing, _) -> do
                        -- A rival execution owns this parent step: roll the child row
                        -- and the step back rather than leave them pointing at each
                        -- other. Mirrors record_child_workflow_on's conflict.
                        Tx.condemn
                        pure (Left (StepNondeterminism {workflowId = parentText, stepId = caller.initCallerStepId}))
              case result of
                Left err
                  | queueDeduplicated new err ->
                      pure
                        ( Left
                            QueueDeduplicated
                              { workflowId = new.newWorkflowId,
                                queueName = fromMaybe "" new.newWorkflowQueueName,
                                deduplicationId = fromMaybe "" new.newWorkflowDeduplicationId
                              }
                        )
                  | otherwise -> pure (Left err)
                Right (Left conflict) -> pure (Left conflict)
                Right (Right (row, _stored)) -> finishInit env new creatorXid row
      Nothing -> case validateNewWorkflow new of
        Left err -> pure (Left err)
        Right () -> do
          creatorXid <- UUID.toText <$> UUID.V4.nextRandom
          now <- timestampNow
          initWorkflowAs env new Nothing reusePolicy creatorXid now
  getWorkflow env wid = do
    result <- runSession env "get_workflow" (Statements.getWorkflowSession widText)
    pure (result >>= traverse workflowRecordFromRow)
    where
      Types.WorkflowId widText = wid
  listWorkflows env workflowFilter _caller = do
    result <- runSession env "list_workflows" (Statements.listWorkflowsSession (listParams env workflowFilter))
    pure (result >>= traverse workflowRecordFromRow)
  getWorkflowChildren env wid = do
    result <- runSession env "get_workflow_children" (Statements.descendantsSession widText)
    pure (map Types.WorkflowId <$> result)
    where
      Types.WorkflowId widText = wid
  recordWorkflowOutcome env wid outcome token = do
    let (output, errorText) = outcomeColumns outcome
        Types.WorkflowId widText = wid
        statusText = workflowStatusText (outcomeStatus outcome)
    -- The status change and the payload commit together, and the payload
    -- lands only behind a change that matched: a refused outcome leaves no
    -- orphan row behind. The ownership check opens the transaction, so an
    -- execution the row no longer belongs to records nothing and adopts
    -- what the owner wrote instead.
    result <-
      runTransaction env "record_workflow_outcome" $ do
        owned <- Statements.checkOwnerTx widText token
        case owned of
          Left _ -> pure 0
          Right () -> do
            updated <- Tx.statement () (Statements.recordWorkflowOutcomeStatement widText statusText output errorText token)
            when (updated > 0) $
              void $
                Tx.statement () (Statements.recordWorkflowOutputStatement widText output errorText)
            pure updated
    pure $ case result of
      Left err -> Left err
      Right updated
        | updated > 0 -> Right Recorded
        | otherwise -> Right AlreadyFinished
  awaitWorkflowResult env wid pollInterval failIfMissing = loop env (unwrap wid)
    where
      loop env widText = do
        result <- runPolling env "await_workflow_result" (Statements.workflowStatusSession widText)
        case result of
          Left err -> pure (Left err)
          Right Nothing
            | failIfMissing -> pure (Left (NonExistentWorkflow {workflowIds = [widText]}))
            | otherwise -> sleepThen env widText
          Right (Just row) -> case settledOutcome widText row of
            Left err             -> pure (Left err)
            Right (Just outcome) -> pure (Right outcome)
            Right Nothing        -> sleepThen env widText
      sleepThen env widText = do
        threadDelay (durationMicros pollInterval)
        loop env widText
      unwrap (Types.WorkflowId widText) = widText
  awaitFirstWorkflowId env workflowIds pollInterval
    | null workflowIds = pure (Left (invalidInput "workflow_ids" "must name at least one workflow to wait for"))
    | otherwise = loop env (map unwrap workflowIds)
    where
      loop env ids = do
        result <- runPolling env "await_first_workflow_id" (Statements.firstSettledSession ids)
        case result of
          Left err -> pure (Left err)
          Right (Just winner) -> pure (Right (Types.WorkflowId winner))
          Right Nothing -> do
            threadDelay (durationMicros pollInterval)
            loop env ids
      unwrap (Types.WorkflowId widText) = widText
  awaitWorkflowIds env workflowIds pollInterval
    | null workflowIds = pure (Right ())
    | otherwise = loop env (Set.fromList (map unwrap workflowIds))
    where
      loop env outstanding = do
        result <- runPolling env "await_workflow_ids" (Statements.settledIdsSession (Set.toList outstanding))
        case result of
          Left err -> pure (Left err)
          Right settled -> do
            let remaining = foldr Set.delete outstanding settled
            if Set.null remaining
              then pure (Right ())
              else do
                threadDelay (durationMicros pollInterval)
                loop env remaining
      unwrap (Types.WorkflowId widText) = widText
  setWorkflowDelay env wid delay caller =
    case delay of
      DelayFor duration -> case durationToMs "delay" duration of
        Left err -> pure (Left err)
        Right ms -> runUpdate (Just ms) Nothing
      DelayUntil instant -> runUpdate Nothing (Just (timestampToEpochMs instant))
    where
      unwrap (Types.WorkflowId widText) = widText
      callerIds = case caller of
        Just c -> Just (unwrap c.stepCallerOwner.ownerWorkflowId, c.stepCallerOwner.ownerToken)
        Nothing -> Nothing
      checkCaller = case callerIds of
        Just (callerWid, token) -> do
          result <- runSession env "check_caller_owner" (Statements.callerOwnerSession callerWid token)
          pure $ case result of
            Left err -> Left err
            Right [Just True] -> Right ()
            Right _ -> Left (WorkflowConflict {workflowId = callerWid})
        Nothing -> pure (Right ())
      runUpdate relMs absMs = do
        allowed <- checkCaller
        case allowed of
          Left err -> pure (Left err)
          Right () -> do
            result <- runSession env "set_workflow_delay" (Statements.setWorkflowDelaySession (unwrap wid) relMs absMs)
            pure (() <$ result)
  clearQueueAssignment env wid = do
    result <- runSession env "clear_queue_assignment" (Statements.clearQueueAssignmentSession (unwrap wid))
    pure (fmap (> 0) result)
    where
      unwrap (Types.WorkflowId widText) = widText
  updateWorkflowAttributes env wid update caller =
    case validateAttributeUpdate update of
      Left err -> pure (Left err)
      Right () -> do
        let callerIds = case caller of
              Just c -> Just (unwrap c.stepCallerOwner.ownerWorkflowId, c.stepCallerOwner.ownerToken)
              Nothing -> Nothing
            checkCaller = case callerIds of
              Just (callerWid, token) -> do
                checked <- runSession env "check_caller_owner" (Statements.callerOwnerSession callerWid token)
                pure $ case checked of
                  Left err -> Left err
                  Right [Just True] -> Right ()
                  Right _ -> Left (WorkflowConflict {workflowId = callerWid})
              Nothing -> pure (Right ())
        allowed <- checkCaller
        case allowed of
          Left err -> pure (Left err)
          Right () -> do
            result <- case update of
              Replace attributes ->
                runSession env "update_workflow_attributes" (Statements.updateWorkflowAttributesSession (unwrap wid) attributes)
              Merge attributes ->
                runSession env "merge_workflow_attributes" (Statements.mergeWorkflowAttributesSession (unwrap wid) attributes)
            -- Counted as matched, not as changed: a workflow whose attributes
            -- were absent, or already what is written, still counts. None
            -- means no workflow has the id, refused as Go refuses it rather
            -- than reported as done. Mirrors the oracle.
            case result of
              Left err -> pure (Left err)
              Right 0 -> pure (Left (NonExistentWorkflow {workflowIds = [unwrap wid]}))
              Right _ -> pure (Right ())
    where
      unwrap (Types.WorkflowId widText) = widText
  reenqueueForRecovery env executorIds applicationVersion recoveryQueue
    | null executorIds = pure (Right [])
    | otherwise = do
        result <-
          runSession
            env
            "reenqueue_for_recovery"
            (Statements.reenqueueForRecoverySession recoveryQueue executorIds applicationVersion env.psdbAppName)
        pure (map Types.WorkflowId <$> result)
  transitionDelayedWorkflows env = do
    result <- runSession env "transition_delayed_workflows" (Statements.transitionDelayedSession env.psdbAppName)
    pure (fromIntegral <$> result)
  cancelIfTimedOut env (Types.WorkflowId workflowId) owner = do
    -- The ownership check locks the row first, so a hand-off cannot land
    -- between the verdict and the write; a refused execution reports
    -- @False@ on the @Bool@ channel, exactly as a missed guard did.
    outcome <-
      runTransaction env "cancel_if_timed_out" $ do
        owned <- Statements.checkOwnerTx workflowId owner
        case owned of
          Left _ -> pure 0
          Right () -> Tx.statement () (Statements.cancelIfTimedOutStatement workflowId (Just owner))
    pure ((> 0) <$> outcome)
  cancelTimedOutWorkflows env limit =
    fmap (map Types.WorkflowId)
      <$> runSession env "cancel_timed_out_workflows" (Statements.cancelTimedOutWorkflowsSession env.psdbAppName limit)
  deadLetterWorkflows env workflowIds minRecoveryAttempts =
    fmap (map Types.WorkflowId)
      <$> runSession env "dead_letter_workflows" (Statements.deadLetterWorkflowsSession (map (\(Types.WorkflowId widText) -> widText) workflowIds) minRecoveryAttempts)
  cancelWorkflows env workflowIds cancelChildren caller fromWorkflow
    | null workflowIds && isNothing caller = pure (Right [])
    | otherwise = do
        startedAt <- timestampNow
        case caller of
          -- The caller check, the refusal, and the cascade share one
          -- transaction, so a crash cannot cancel a tree without its
          -- checkpoint, and a refusal records under the caller.
          Just c -> do
            result <- runCallerStep env cancelStepName c startedAt (cancelWorkflowsTx ids cancelChildren fromWorkflow)
            pure (map Types.WorkflowId <$> result)
          Nothing -> do
            outcome <- runTransaction env "cancel_workflows" (cancelWorkflowsTx ids cancelChildren fromWorkflow)
            pure $ case outcome of
              Left err -> Left err
              Right (Left err) -> Left err
              Right (Right cancelled) -> Right (map Types.WorkflowId cancelled)
    where
      ids = map unwrap workflowIds
      unwrap (Types.WorkflowId widText) = widText
  resumeWorkflows env workflowIds options caller fromWorkflow
    | null workflowIds && isNothing caller = pure (Right [])
    | otherwise = do
        startedAt <- timestampNow
        case caller of
          -- The caller check, the self-target refusal, the existence read,
          -- and the resume write share one transaction, so a crash cannot
          -- resume without its checkpoint. A recordable refusal is recorded
          -- by 'runCallerStep'. Mirrors the oracle's @run_transactional_step@.
          Just c -> do
            result <- runCallerStep env resumeStepName c startedAt (resumeWorkflowsTx ids options fromWorkflow)
            pure (fmap (map Types.WorkflowId) result)
          Nothing -> do
            outcome <- runTransaction env "resume_workflows" (resumeWorkflowsTx ids options fromWorkflow)
            pure $ case outcome of
              Left err -> Left err
              Right (Left err) -> Left err
              Right (Right resumed) -> Right (map Types.WorkflowId resumed)
    where
      ids = map unwrap workflowIds
      unwrap (Types.WorkflowId widText) = widText
  deleteWorkflows env workflowIds deleteChildren caller
    | null workflowIds && isNothing caller = pure (Right 0)
    | otherwise = do
        children <- if deleteChildren
          then do
            descendants <- traverse (\wid -> getWorkflowChildren env wid) workflowIds
            pure (concatMap (map unwrap) <$> sequence descendants)
          else pure (Right [])
        case children of
          Left err -> pure (Left err)
          Right descendants -> do
            let targets = List.nub (List.sort (map unwrap workflowIds <> descendants))
                callerOwner = (.deleteCallerOwner) <$> caller
                callerStep = caller >>= (.deleteCallerStep)
            -- A workflow cannot delete itself, and cannot delete an
            -- ancestor whose tree it is inside. Refused here, before
            -- anything runs: the step checkpoint for the delete lands in
            -- @operation_outputs@ in the same transaction, so it would land
            -- as an orphan of the status row the delete just removed, and
            -- the workflow would go on running with no row to record its
            -- outcome on. Only the caller's own id is checked,
            -- not its ancestry — an ancestor is a target only when it was
            -- named with children, and then the walk above has already put
            -- the caller in the targets. The id refused here and the row
            -- the fence locks are one value, so they cannot disagree.
            case callerOwner >>= selfDelete targets of
              Just err -> pure (Left err)
              Nothing -> do
                -- A step running the delete opens with its ownership check;
                -- client and engine deletes skip it. A refused deleter rolls
                -- the whole removal back. The owner check and the removal
                -- share the caller's transaction when one is recorded.
                let work = do
                      owned <-
                        maybe
                          (pure (Right ()))
                          (\o -> Statements.checkOwnerTx (unwrap o.ownerWorkflowId) o.ownerToken)
                          callerOwner
                      case owned of
                        Left conflict -> Tx.condemn >> pure (Left conflict)
                        Right () -> Right . fromIntegral <$> Tx.statement targets Statements.deleteWorkflowsStatement
                case (callerOwner, callerStep) of
                  (Just owner, Just step) -> do
                    startedAt <- timestampNow
                    runCallerStep env deleteStepName (StepCaller owner step) startedAt work
                  _ -> do
                    result <- runTransaction env "delete_workflows" work
                    pure (join result)
    where
      unwrap (Types.WorkflowId widText) = widText
      selfDelete targets o
        | let Types.WorkflowId callerId = o.ownerWorkflowId, callerId `elem` targets =
            Just
              ( invalidInput
                  "workflow_ids"
                  ( "workflow " <> callerId <> " cannot delete itself: the step checkpoint for the delete "
                      <> "is written in the same transaction and would outlive the row it references"
                  )
              )
        | otherwise = Nothing

  forkWorkflows env forks options caller
    -- Empty and uncheckpointed is nothing to run and nothing to record;
    -- an empty batch under a caller still records its step. Mirrors the
    -- oracle's early return.
    | null forks && isNothing caller = pure (Right [])
    | otherwise =
        -- No batch rules here: the oracle's @fork_workflows@ runs only
        -- the option and per-fork checks, leaving whole-batch collisions
        -- to the engine above and to the write itself.
        case (forkOptionsValidate options, traverse forkValidate forks) of
          (Left err, _) -> pure (Left err)
          (_, Left err) -> pure (Left err)
          (Right (), Right _) -> do
            -- Generated before the retried transaction: a fresh id on a
            -- retry would not recognise the first attempt's write.
            forkedIds <- traverse (maybe (UUID.toText <$> UUID.V4.nextRandom) pure . (.forkForkedId)) forks
            runForkCall env caller
              (runForkTx env (map (.forkSourceId) forks) forkedIds (map (.forkStartStep) forks) options)
  forkFrom env workflowIds point options caller
    | null workflowIds && isNothing caller = pure (Right [])
    | otherwise =
        case forkOptionsValidate options of
          Left err -> pure (Left err)
          Right () -> case [problem | Just problem <- map (forkProblems . synthesized) sources] of
            (field, detail) : _ -> pure (Left (invalidInput field detail))
            [] -> do
              -- Generated before the retried transaction, as above.
              forkedIds <- traverse (const (UUID.toText <$> UUID.V4.nextRandom)) sources
              runForkCall env caller $ do
                points <- case point of
                  ForkStep step      -> pure (Right (replicate (length sources) step))
                  ForkStepNamed name -> resolvePointsTx sources "MAX(function_id)" (Just name)
                  ForkLastStep       -> resolvePointsTx sources "MAX(function_id)" Nothing
                  ForkLastFailure    -> resolvePointsTx sources "COALESCE(MAX(function_id) FILTER (WHERE error IS NOT NULL), MAX(function_id))" Nothing
                case points of
                  Left err -> Tx.condemn >> pure (Left err)
                  Right steps -> runForkTx env sources forkedIds steps options
    where
      unwrap (Types.WorkflowId widText) = widText
      sources = map unwrap workflowIds
      givenStep = case point of
        ForkStep step -> step
        _             -> 0
      synthesized source = Fork source Nothing givenStep
      -- The three searched points resolve inside the same transaction as
      -- the fork, so the history cannot change between the lookup and the
      -- copy. Mirrors the oracle's @fork_batch@.
      resolvePointsTx sources aggregate named = do
        rows <- Tx.statement (sources, named) (Statements.forkPointsStatement aggregate)
        let resolved = Map.fromList rows
            missing = [source | source <- sources, not (Map.member source resolved)]
        if not (null missing)
          then pure (Left (NoForkPoint {workflowIds = missing, stepName = named}))
          else pure (Right [fromMaybe 0 (Map.lookup source resolved) | source <- sources])
  sendMessage env message serialization caller owner sendToForks =
    sendInternal env sendStepName [message] serialization caller owner sendToForks
  sendMessages env messages serialization caller owner sendToForks =
    sendInternal env sendBulkStepName messages serialization caller owner sendToForks
  rewindWorkflow env (Types.WorkflowId widText) cut sysOpts caller =
    case sysRewindValidate cut sysOpts of
      Left err -> pure (Left err)
      Right () -> do
        timing <- StepTiming <$> timestampNow <*> timestampNow
        let QueueName internal = internalQueueName
            params =
              Statements.RewindParams
                { rewindWorkflowId = widText,
                  rewindStartStep = cut,
                  rewindQueueName = sysOpts.sysRewindQueueName,
                  rewindPartitionKey = sysOpts.sysRewindQueuePartitionKey,
                  rewindAppVersion = sysOpts.sysRewindAppVersion,
                  rewindInternalQueue = internal,
                  rewindCaller = caller,
                  rewindStartedAt = timestampToEpochMs timing.stepTimingStartedAt,
                  rewindCompletedAt = timestampToEpochMs timing.stepTimingCompletedAt,
                  rewindAppName = env.psdbAppName
                }
        runTransaction env "rewind_workflow" (Statements.rewindTx env.psdbExecutorId params) >>= \result ->
          case join result of
            Left err@(RewindInterrupted {}) -> case caller of
              Just caller | shouldRecord err -> do
                let callerWid = unwrapWorkflowId caller.stepCallerOwner.ownerWorkflowId
                    callerStep = caller.stepCallerStep
                -- The one refusal whose work transaction condemned after its
                -- deletes ran, so the failure cannot ride it and is recorded
                -- through a separate session instead, as @record_step_failure@
                -- records through its own connection. Every other refusal
                -- settles through the transaction's own record or condemn.
                -- Best effort — a recording failure still returns the
                -- original refusal.
                completedAt <- timestampNow
                let params =
                      Statements.RecordStepParams
                        { recordStepWorkflowId = callerWid,
                          recordStepStepId = callerStep,
                          recordStepStepName = rewindStepName,
                          recordStepOutput = Nothing,
                          recordStepError = Just (decodeUtf8 (LBS.toStrict (Aeson.encode err))),
                          recordStepSerialization = Just portableJsonSerialization,
                          recordStepStartedAt = Just (timestampToEpochMs timing.stepTimingStartedAt),
                          recordStepCompletedAt = Just (timestampToEpochMs completedAt),
                          recordStepAppName = env.psdbAppName,
                          recordStepChildWorkflowId = Nothing
                        }
                    callerToken = caller.stepCallerOwner.ownerToken
                _ <-
                  runTransaction env "rewind_workflow" $ do
                    -- The separate failure record is fenced like the work:
                    -- a caller handed off meanwhile records nothing.
                    owned <- Statements.checkOwnerTx callerWid callerToken
                    case owned of
                      Left conflict -> Tx.condemn >> pure (Left conflict)
                      Right () -> void (Tx.statement () (Statements.recordStepStatement params)) >> pure (Right ())
                pure (Left err)
              _ -> pure (Left err)
            other -> pure other
  recv env wid stepId timeoutStepId topic timeout token = do
    replay <- checkStep env wid stepId recvStepName
    case replay of
      Left err -> pure (Left err)
      -- A replay returns the message the first run took and does not take
      -- another, including the absence a timeout produced.
      Right (Just step) -> pure (Right (stepEncodedValue step))
      Right Nothing -> do
        let storedTopic = fromMaybe nullTopicSentinel topic
            Types.WorkflowId widText = wid
        subscription <- subscribe env.psdbNotify (messageKey widText (Just storedTopic))
        -- The deadline is an instant on the database's clock; the wait for
        -- it is measured from the reading that comes with it, never
        -- against this host's wall clock. Mirrors the oracle's recv.
        ( do
            deadline <- checkpointSleep env DeadlineSleep wid timeoutStepId timeout token
            case deadline of
              Left err -> pure (Left err)
              Right wake -> do
                startedAt <- databaseTimeNow wake.wakeClock
                loop subscription wake startedAt
          )
            `finally` unsubscribe subscription
    where
      -- One poll and one take per pass: an empty take with time left
      -- records nothing and waits on, so a message taken by a rival
      -- receive never becomes a recorded absence; only a take at or past
      -- the deadline records the empty step. Mirrors the oracle's
      -- take-inside-the-wait-loop.
      loop subscription wake startedAt = do
        let storedTopic = fromMaybe nullTopicSentinel topic
            Types.WorkflowId widText = wid
        waited <- pollForMessage env subscription widText storedTopic wake
        case waited of
          Left err -> pure (Left err)
          Right () -> do
            completedAt <- databaseTimeNow wake.wakeClock
            -- The deadline decision and the take share one transaction, so
            -- nothing can slip between an empty take and the recorded
            -- absence. Mirrors the oracle's take-inside-the-wait.
            remaining <- wakeRemaining wake
            let deadlinePassed = remaining <= secondsDuration 0
                recvParams =
                  Statements.RecvParams
                    { recvWorkflowId = widText,
                      recvStepId = stepId,
                      recvTopic = storedTopic,
                      recvStartedAt = timestampToEpochMs startedAt,
                      recvCompletedAt = timestampToEpochMs completedAt,
                      recvAppName = env.psdbAppName
                    }
            taken <-
              runTransaction
                env
                "recv"
                ( do
                    -- The take opens with the ownership check: the row
                    -- lock serializes takes, and a stale execution's
                    -- consume is refused with its record rolled back.
                    owned <- Statements.checkOwnerTx widText token
                    case owned of
                      Left conflict -> Tx.condemn >> pure (Left conflict)
                      Right _ ->
                        Right
                          <$> Statements.recvTx env.psdbExecutorId deadlinePassed recvParams
                )
            case join taken of
              Left err -> pure (Left err)
              Right (Statements.RecvAdopted row) ->
                pure (fmap (>>= stepEncodedValue) (stepCheckToRecord wid stepId recvStepName row))
              Right (Statements.RecvTook message) ->
                pure (Right (Just ((\raw -> EncodedValue raw.encodedRawValue raw.encodedRawSerialization) message)))
              Right Statements.RecvTimedOut -> pure (Right Nothing)
              -- A rival recorded the same step with a different completion:
              -- this execution's take did not win the checkpoint.
              Right Statements.RecvNondeterministic ->
                pure (Left (StepNondeterminism {workflowId = widText, stepId = stepId}))
              -- Nothing to take and time left: wait on and try again.
              Right Statements.RecvMissed -> loop subscription wake startedAt
  writeStream env wid stepId key value serialization writtenBy token = do
    startedAt <- timestampNow
    completedAt <- timestampNow
    let widText = unwrap wid
        stepName =
          if isStreamClosed value serialization
            then closeStreamStepName
            else writeStreamStepName
        recordParams =
          Statements.RecordStepParams
            { recordStepWorkflowId = widText,
              recordStepStepId = stepId,
              recordStepStepName = stepName,
              recordStepOutput = Nothing,
              recordStepError = Nothing,
              recordStepSerialization = Nothing,
              recordStepStartedAt = Just (timestampToEpochMs startedAt),
              recordStepCompletedAt = Just (timestampToEpochMs completedAt),
              recordStepAppName = env.psdbAppName,
              recordStepChildWorkflowId = Nothing
            }
        writeOnce = do
          result <- runTransaction env "write_stream" $ do
            -- The write opens with the ownership check: a stale execution's
            -- offset claim and step record roll back with the refusal.
            owned <- Statements.checkOwnerTx widText token
            case owned of
              Left conflict -> Tx.condemn >> pure (Left conflict)
              Right () -> do
                replay <- case writtenBy of
                  Step     -> pure Nothing
                  Workflow -> Tx.statement (widText, stepId) Statements.checkStepStatement
                case replay of
                  Just raw -> case stepCheckToRecord wid stepId stepName raw of
                    Left err       -> pure (Left err)
                    Right (Just _) -> pure (Right True)
                    Right Nothing  -> append
                  Nothing -> append
          -- The ownership check above refuses a missing row before this
          -- insert can fail on its foreign key; the mapping stays as the
          -- oracle keeps it, a defensive mapping rather than the
          -- missing-row path.
          pure $ case join result of
            Left (Backend backendError)
              | backendError.backendSqlState == Just "23503" -> Left (NonExistentWorkflow {workflowIds = [widText]})
            other -> other
        append = do
          inserted <- Tx.statement (widText, fromIntegral stepId, key, value, serialization) Statements.streamWriteStatement
          if inserted == 0
            then pure (Right False)
            else do
              when (writtenBy == Workflow) $ do
                void (Tx.statement () (Statements.recordStepStatement recordParams))
                Statements.claimExecutorTx env.psdbExecutorId widText
              pure (Right True)
        -- How many times a stream write retries onto a fresh offset before
        -- giving up. Mirrors Rust @STREAM_OFFSET_ATTEMPTS@: a collision means
        -- another writer took the offset this one computed, and the retry
        -- recomputes it — so each attempt is lost to a *different* rival, and
        -- the loop converges as long as writers are finite.
        go :: Int -> IO (Either Error ())
        go attempts
          | attempts >= 16 = pure (Left (Backend (BackendError {backendMessage = "stream offset was repeatedly claimed by concurrent writers", backendSqlState = Nothing, backendKind = Transient})))
          | otherwise = do
              written <- writeOnce
              case written of
                Right False -> go (attempts + 1)
                Right True -> do
                  signal env.psdbNotifier streamsChannel widText key
                  pure (Right ())
                Left err -> pure (Left err)
    go 0
    where
      unwrap (Types.WorkflowId widText) = widText
  closeStream env wid stepId key writtenBy token =
    writeStream env wid stepId key streamClosedSentinel (Just portableJsonSerialization) writtenBy token
  close env = releasePostgresSystemDB env
  checkStep env wid stepId stepName = do
    result <- runSession env "check_step" (Statements.checkStepSession (unwrap wid) stepId)
    pure $ case result of
      Left err         -> Left err
      Right Nothing    -> Left (NonExistentWorkflow {workflowIds = [unwrap wid]})
      Right (Just row) -> stepCheckToRecord wid stepId stepName row
    where
      unwrap (Types.WorkflowId widText) = widText
  -- | The earliest step recorded at or past a position, as its id and
  -- name, or 'Nothing' when the history ends before it. A gate like
  -- 'checkStep', with its first check: a cancelled workflow raises, and
  -- one that does not exist reports missing. It does not compare names,
  -- because a patch asks /which/ step is there rather than claiming one.
  -- Mirrors Rust @SystemDatabase::check_step_at_or_after@.
  checkStepAtOrAfter env wid stepId = do
    result <- runSession env "check_step_at_or_after" (Session.statement (unwrap wid, stepId) Statements.checkStepAtOrAfterStatement)
    pure $ case result of
      Left err -> Left err
      Right Nothing -> Left (NonExistentWorkflow {workflowIds = [unwrap wid]})
      Right (Just (status, stepFound, stepName)) -> case status of
        Just statusText | statusText == "CANCELLED" -> Left (WorkflowCancelled {workflowId = unwrap wid})
        _ -> case (stepFound, stepName) of
          -- function_id is NOT NULL in the table, so a NULL is the join
          -- finding nothing.
          (Just found, Just name) -> Right (Just (found, name))
          _ -> Right Nothing
    where
      unwrap (Types.WorkflowId widText) = widText
  recordStep env wid stepId stepName outcome serialization timing token
    | Text.null widText = pure (Left (invalidInput "workflow_id" "must not be empty"))
    | stepId < 0 = pure (Left (invalidInput "step_id" "must not be negative"))
    | otherwise = do
        let (output, errorText) = outcomeColumns outcome
            params =
              Statements.RecordStepParams
                { recordStepWorkflowId = widText,
                  recordStepStepId = stepId,
                  recordStepStepName = stepName,
                  recordStepOutput = output,
                  recordStepError = errorText,
                  recordStepSerialization = serialization,
                  recordStepStartedAt = timestampToEpochMs . (.stepTimingStartedAt) <$> timing,
                  recordStepCompletedAt = timestampToEpochMs . (.stepTimingCompletedAt) <$> timing,
                  recordStepAppName = env.psdbAppName,
                  recordStepChildWorkflowId = Nothing
                }
        -- The ownership check opens the transaction and locks the row, so a
        -- hand-off cannot land between the verdict and the insert. A refused
        -- execution condemns the write and reports the conflict; a rival
        -- record behind a token this call holds is nondeterminism, which the
        -- timestamp compare still tells apart from this caller's own retry.
        -- The step insert and the executor claim share one transaction: a
        -- committed step whose claim failed would be discarded by the
        -- engine while a replay reads its output, and the claim is only
        -- won by the execution that also won the step. Mirrors the
        -- oracle's @record_step_on@.
        result <-
          runTransaction env "record_step" $ do
            owned <- Statements.checkOwnerTx widText token
            case owned of
              Left conflict -> Tx.condemn >> pure (Left conflict)
              Right () -> do
                stored <- Tx.statement () (Statements.recordStepStatement params)
                case stored == (timestampToEpochMs . (.stepTimingCompletedAt) <$> timing) of
                  False -> Tx.condemn >> pure (Left (StepNondeterminism {workflowId = widText, stepId = stepId}))
                  True -> do
                    Statements.claimExecutorTx env.psdbExecutorId widText
                    pure (Right ())
        case result of
          Left err -> pure (Left err)
          Right (Left conflict) -> pure (Left conflict)
          Right (Right ()) -> pure (Right ())
    where
      widText = case wid of Types.WorkflowId text -> text
  listSteps env wid loadOutput limit offset _caller = do
    result <- runSession env "list_workflow_steps" (Statements.listStepsSession (unwrap wid) loadOutput limit offset)
    pure (fmap (map toRecord) result)
    where
      unwrap (Types.WorkflowId widText) = widText
      toRecord row =
        StepRecord
          { stepRecordWorkflowId = wid,
            stepRecordStepId = row.stepRowId,
            stepRecordStepName = row.stepRowName,
            stepRecordOutput = row.stepRowOutput,
            stepRecordError = row.stepRowError,
            stepRecordChildWorkflowId = Types.WorkflowId <$> row.stepRowChildWorkflowId,
            stepRecordSerialization = row.stepRowSerialization,
            stepRecordStartedAt = timestampFromEpochMs <$> row.stepRowStartedAt,
            stepRecordCompletedAt = timestampFromEpochMs <$> row.stepRowCompletedAt
          }
  recordSleep env wid stepId duration token = checkpointSleep env DurableSleep wid stepId duration token
  setEvent env wid stepId key value serialization token = do
    startedAt <- timestampNow
    completedAt <- timestampNow
    let params =
          Statements.SetEventParams
            { setEventWorkflowId = unwrap wid,
              setEventStepId = stepId,
              setEventKey = key,
              setEventValue = value,
              setEventSerialization = serialization,
              setEventStartedAt = timestampToEpochMs startedAt,
              setEventCompletedAt = timestampToEpochMs completedAt,
              setEventAppName = env.psdbAppName
            }
    -- The publish opens with the ownership check, as a take does: a stale
    -- execution's event and history rows roll back with the refusal.
    result <-
      runTransaction env "set_event" $ do
        owned <- Statements.checkOwnerTx (unwrap wid) token
        case owned of
          Left conflict -> Tx.condemn >> pure (Left conflict)
          Right () -> Right <$> Statements.setEventTx env.psdbExecutorId params
    case join result of
      Left err -> pure (Left err)
      Right row -> do
        -- Committed, so a reader woken by this finds the row. No trigger does
        -- this (migration 44 removes it), so the writer must — after the
        -- commit, not inside it.
        signal env.psdbNotifier eventsChannel (unwrap wid) key
        pure (() <$ traverse (stepCheckToRecord wid stepId setEventStepName) row)
    where
      unwrap (Types.WorkflowId widText) = widText
  getEvent env wid key timeout caller = do
    -- A replay returns what the first run saw and does not wait again —
    -- including the absence a timeout produced, which is a result too.
    replay <- case caller of
      Nothing -> pure (Right Nothing)
      Just c -> do
        found <- checkStep env c.getEventCallerWorkflowId c.getEventCallerStepId getEventStepName
        pure (fmap (fmap stepEncodedValue) found)
    case replay of
      Left err -> pure (Left err)
      -- A recorded step is the answer, value or recorded absence alike.
      Right (Just value) -> pure (Right value)
      Right Nothing -> do
        deadlineOrError <- case caller of
          Just c ->
            checkpointSleep env DeadlineSleep c.getEventCallerWorkflowId c.getEventCallerTimeoutStepId timeout c.getEventCallerToken
          -- Outside a workflow nothing is recorded, so the timeout is this
          -- process's alone: the reading pairs its clock with its
          -- monotonic now, as the oracle stands the local clock in where
          -- nothing is recorded. A timeout too large to represent is one
          -- that never elapses.
          Nothing -> do
            startedAt <- timestampNow
            clock <- databaseTimeRead (timestampToEpochMs startedAt)
            pure (Right (WakeTime (fromMaybe (Timestamp maxBound) (addTimeout startedAt timeout)) clock))
        case deadlineOrError of
          Left err -> pure (Left err)
          Right deadline -> do
            -- When the step began, for the step it records at the end, on
            -- the database's clock as the deadline's reading carries it.
            startedAt <- databaseTimeNow deadline.wakeClock
            found <- pollEvent env (unwrap wid) key deadline
            case found of
              Left err -> pure (Left err)
              Right value -> case caller of
                Nothing -> pure (Right value)
                Just c -> do
                  completedAt <- databaseTimeNow deadline.wakeClock
                  let params =
                        Statements.GetEventRecordParams
                          { getEventRecordWorkflowId = unwrap c.getEventCallerWorkflowId,
                            getEventRecordStepId = c.getEventCallerStepId,
                            getEventRecordOutput = (.encodedValue) <$> value,
                            getEventRecordSerialization = value >>= (.encodedSerialization),
                            getEventRecordStartedAt = timestampToEpochMs startedAt,
                            getEventRecordCompletedAt = timestampToEpochMs completedAt,
                            getEventRecordAppName = env.psdbAppName
                          }
                  -- The record opens with the caller's ownership check: a
                  -- stale reader's take and record roll back together.
                  recorded <-
                    runTransaction env "get_event" $ do
                      owned <- Statements.checkOwnerTx (unwrap c.getEventCallerWorkflowId) c.getEventCallerToken
                      case owned of
                        Left conflict -> Tx.condemn >> pure (Left conflict)
                        Right _ -> Right <$> Statements.getEventRecordTx env.psdbExecutorId params
                  pure $ case join recorded of
                    Left err -> Left err
                    Right Nothing -> Right value
                    Right (Just row) ->
                      fmap (>>= stepEncodedValue)
                        (stepCheckToRecord c.getEventCallerWorkflowId c.getEventCallerStepId getEventStepName row)
    where
      unwrap (Types.WorkflowId widText) = widText
  getAllNotifications env wid = do
    result <- runSession env "get_all_notifications" (Session.statement (unwrap wid) Statements.allNotificationsStatement)
    pure (fmap (map notificationRecordFromRaw) result)
    where
      unwrap (Types.WorkflowId widText) = widText
  getAllEvents env wid = do
    result <- runSession env "get_all_events" (Session.statement (unwrap wid) Statements.allEventsStatement)
    pure (fmap (map eventRecordFromRaw) result)
    where
      unwrap (Types.WorkflowId widText) = widText
  readStreamValues env wid key offset limit
    | offset < 0 = pure (Left (invalidInput "offset" "must not be negative"))
    | offset > fromIntegral (maxBound :: Int32) = pure (Left (invalidInput "offset" "must fit in a 32-bit stream offset"))
    | limit < 1 = pure (Left (invalidInput "limit" "must be at least 1"))
    | otherwise = do
        let end = fromIntegral offset + fromIntegral limit
        result <-
          runPolling
            env
            "read_stream_values"
            (Session.statement (unwrap wid, key, fromIntegral offset, end) Statements.streamPageStatement)
        pure $ do
          rows <- result
          first <- maybe (Left (NonExistentWorkflow {workflowIds = [unwrap wid]})) Right (listToMaybe rows)
          status <- case parseWorkflowStatus first.streamPageRawStatus of
            Left _       -> Left (Malformed ("unknown workflow status \"" <> first.streamPageRawStatus <> "\""))
            Right parsed -> Right parsed
          let contiguous expected [] = []
              contiguous expected (row : rest) =
                case row.streamPageRawOffset of
                  Just actual | fromIntegral actual == expected ->
                    maybeToList (EncodedValue <$> row.streamPageRawValue <*> pure row.streamPageRawSerialization)
                      <> contiguous (expected + 1) rest
                  _ -> []
          pure StreamRead {streamStatus = status, streamValues = contiguous offset rows}
    where
      unwrap (Types.WorkflowId widText) = widText
  awaitStreamValues env wid key offset limit deadline pollInterval
    | offset < 0 = pure (Left (invalidInput "offset" "must not be negative"))
    | limit < 1 = pure (Left (invalidInput "limit" "must be at least 1"))
    | durationAsMillis pollInterval < 1 = pure (Left (invalidInput "polling_interval" "must be at least 1 millisecond"))
    | otherwise = do
        subscription <- subscribe env.psdbNotify (streamKey (unwrap wid) key)
        loop subscription False `finally` unsubscribe subscription
    where
      unwrap (Types.WorkflowId widText) = widText
      loop subscription finalLook = do
        found <- readStreamValues env wid key offset limit
        case found of
          Left err -> pure (Left err)
          Right page
            | not (null page.streamValues) -> pure (Right (Types.Values page.streamValues))
            | finalLook -> pure (Right Types.Ended)
            | page.streamStatus `notElem` [Pending, Enqueued, Delayed] -> loop subscription True
            | otherwise -> do
                now <- timestampNow
                case deadline of
                  Just endAt -> case durationSince endAt now of
                    Nothing -> pure (Right Types.TimedOut)
                    Just remaining
                      | durationAsMillis remaining <= 0 -> pure (Right Types.TimedOut)
                      | otherwise -> do
                          waitForWakeup subscription (shorter pollInterval remaining)
                          loop subscription False
                  Nothing -> do
                    waitForWakeup subscription pollInterval
                    loop subscription False
      shorter first second
        | durationAsMillis first <= durationAsMillis second = first
        | otherwise = second
  getAllStreamEntries env wid = do
    result <- runSession env "get_all_stream_entries" (Session.statement (unwrap wid) Statements.allStreamEntriesStatement)
    pure $ fmap (map toRecord) result
    where
      unwrap (Types.WorkflowId widText) = widText
      toRecord row =
        StreamRecord
          { streamKey = row.streamEntryRawKey,
            streamOffset = row.streamEntryRawOffset,
            streamValue = row.streamEntryRawValue,
            streamSerialization = row.streamEntryRawSerialization,
            streamStepId = row.streamEntryRawStepId
          }
  createApplicationVersion env versionName applicationName = do
    let claimant = applicationName <|> env.psdbAppName
    versionId <- UUID.toText <$> UUID.V4.nextRandom
    -- Claim, insert, and the post-write ownership read share one
    -- transaction: a concurrent registrar's insert is absorbed by
    -- @on conflict do nothing@, and only the read-back can tell which
    -- application the row ended up with. Mirrors the oracle's
    -- @create_application_version@ transaction.
    outcome <-
      runTransaction env "create_application_version" $ do
        claimed <- Tx.statement (versionName, claimant) Statements.versionClaimStatement
        when (claimed == 0) $ do
          _ <- Tx.statement (versionId, versionName, claimant) Statements.versionInsertStatement
          pure ()
        after <- Tx.statement versionName Statements.versionHolderStatement
        case resolveOwner "Application version" versionName claimant after of
          Left err -> Tx.condemn >> pure (Left err)
          Right _  -> pure (Right ())
    pure $ case outcome of
      Left err -> Left err
      Right (Left err) -> Left err
      Right (Right ()) -> Right ()
  listApplicationVersions env = do
    result <- runSession env "list_application_versions" (Statements.listApplicationVersionsSession env.psdbAppName)
    pure (map versionInfoFromRow <$> result)
  getLatestApplicationVersion env applicationName = do
    result <- runSession env "get_latest_application_version" (Statements.latestApplicationVersionSession (applicationName <|> env.psdbAppName))
    pure (fmap versionInfoFromRow <$> result)
  promoteApplicationVersion env versionName applicationName = do
    let claimant = applicationName <|> env.psdbAppName
    -- The owner read and the stamp share one transaction, so a concurrent
    -- claim cannot slip between them. A name that matches nothing is not
    -- an error: the write moves no row and reports success, so the row
    -- count is discarded, as every implementation does. Mirrors the
    -- oracle's @promote_application_version@ transaction.
    outcome <-
      runTransaction env "promote_application_version" $ do
        holder <- Tx.statement versionName Statements.versionHolderStatement
        case resolveOwner "Application version" versionName claimant holder of
          Left err -> Tx.condemn >> pure (Left err)
          Right owner -> do
            _ <- Tx.statement (versionName, owner, claimant) (Statements.promoteVersionTimestampStatement claimant)
            pure (Right ())
    pure $ case outcome of
      Left err -> Left err
      Right (Left err) -> Left err
      Right (Right ()) -> Right ()
  upsertQueue env queue onExisting = do
    outcome <- runTransaction env "upsert_queue" (insertOrFind)
    case outcome of
      Left err          -> pure (Left err)
      Right (Left err)  -> pure (Left err)
      Right (Right row) -> pure (Right row)
    where
      name = queue.newQueueName
      owner = queue.newQueueAppName <|> env.psdbAppName
      params = queueInsertParams queue owner
      -- Insert first: only the insert can tell a row this call created
      -- from one it found. A read beforehand cannot decide it, because
      -- @FOR UPDATE@ locks nothing while the row is absent. A conflict
      -- whose row is then deleted before the lock is retried, so the
      -- owner resolve and update act on the row they name. Mirrors the
      -- oracle's @upsert_queue@ transaction.
      insertOrFind = do
        before <- Tx.statement name Statements.queueOwnerStatement
        case resolveOwner "Queue" name owner before of
          Left err -> Tx.condemn >> pure (Left err)
          Right _  -> insertLoop
      insertLoop = do
        inserted <- Tx.statement params Statements.queueInsertOnlyStatement
        case inserted of
          Just raw -> case queueRecordFromRow raw of
            Left err      -> Tx.condemn >> pure (Left err)
            Right record  -> pure (Right (UpsertedQueue {upsertedBefore = Nothing, upsertedAfter = record}))
          Nothing -> do
            found <- Tx.statement name Statements.queueSelectForUpdateStatement
            case found of
              Nothing -> insertLoop
              Just raw -> case queueRecordFromRow raw of
                Left err     -> Tx.condemn >> pure (Left err)
                Right record -> case resolveOwner "Queue" name owner (Just raw.queueRowAppName) of
                  Left err -> Tx.condemn >> pure (Left err)
                  Right _  -> case onExisting of
                    LeaveExisting -> pure (Right (UpsertedQueue {upsertedBefore = Just record, upsertedAfter = record}))
                    UpdateExisting -> do
                      updated <- Tx.statement params Statements.queueUpdateReturningStatement
                      case updated of
                        Nothing -> pure (Left (Malformed "the queue update returned no row"))
                        Just raw' -> pure (fmap (\record' -> UpsertedQueue {upsertedBefore = Just record, upsertedAfter = record'}) (queueRecordFromRow raw'))
  startQueuedWorkflows env queue executorId applicationVersion partitionKey localRunning partitionLocalRunning ownerToken =
    case partitionKey of
      Just "" -> pure (Left (invalidInput "partition_key" "must be absent rather than empty"))
      _ -> do
        let queueName = queue.queueRecordName
            app = env.psdbAppName
            hasSharedBudget =
              isJust queue.queueRecordConcurrency
                || isJust queue.queueRecordPartitionConcurrency
                || isJust queue.queueRecordRateLimit
                || isJust queue.queueRecordPartitionRateLimit
            rateLimited = isJust queue.queueRecordRateLimit || isJust queue.queueRecordPartitionRateLimit
            narrow current available = Just (maybe available (min available) current)
            -- Worker concurrency first, because it costs no query. Each
            -- limit below is checked against zero as soon as it narrows
            -- the budget, so the claim names the first limit in this
            -- order that closed it: worker, partition worker, rate,
            -- partition rate, concurrency, partition concurrency.
            stopped stop = pure (Dequeued [] (Just stop))
            workerBudgetNow = case queue.queueRecordWorkerConcurrency of
              Nothing  -> Nothing
              Just cap -> Just (max 0 (fromIntegral cap - localRunning))
            partitionWorkerBudgetNow =
              foldr
                (\available current -> narrow current available)
                workerBudgetNow
                [max 0 (fromIntegral cap - partitionLocalRunning) | Just cap <- [queue.queueRecordPartitionWorkerConcurrency], isJust partitionKey]
        -- Worker limits cost no query and hold no lock, so a full worker
        -- never opens a transaction a peer could use. Mirrors the oracle's
        -- pre-transaction worker checks.
        case workerBudgetNow of
          Just 0 -> pure (Right (Dequeued [] (Just DequeueStopWorkerConcurrency)))
          _ -> case partitionWorkerBudgetNow of
            Just 0 -> pure (Right (Dequeued [] (Just DequeueStopPartitionWorkerConcurrency)))
            _ -> do
              takeLocks <- if hasSharedBudget then claimsTakeLocks env else pure (Right True)
              case takeLocks of
                Left err -> pure (Left err)
                Right takeLocks -> do
                  -- The lock scope is the partition, or the whole queue when the
                  -- queue also carries a queue-wide concurrency or rate limit: two
                  -- claimers whose candidates differ pick different heads and lock
                  -- different rows, so nothing makes their claims collide. The
                  -- schema is fixed (ADR-0010), never rendered. CockroachDB
                  -- takes no locks and runs at SERIALIZABLE instead, since it
                  -- grants every advisory lock. Mirrors the oracle's claim
                  -- scope and @queue_claim_lock_key@.
                  let claimLock
                        | not hasSharedBudget = Nothing
                        | not takeLocks = Nothing
                        | otherwise = case partitionKey of
                            Just key
                              | isNothing queue.queueRecordConcurrency && isNothing queue.queueRecordRateLimit ->
                                  Just (queueClaimLockKey "dbos" queueName (Just key), DequeueStopPartitionClaimLock)
                            _ -> Just (queueClaimLockKey "dbos" queueName Nothing, DequeueStopClaimLock)
                      claimIsolation
                        | isJust claimLock = TxSessions.ReadCommitted
                        | hasSharedBudget = TxSessions.Serializable
                        | otherwise = TxSessions.ReadCommitted
                  result <- runTransactionAtWith env (withoutConflictReplay env.psdbRetry) claimIsolation "start_queued_workflows" $ do
                    held <- case claimLock of
                      Just (key, _) -> Tx.statement key Statements.tryClaimLockStatement
                      Nothing -> pure True
                    case (held, claimLock) of
                      (False, Just (_, stop)) -> stopped stop
                      _ -> do
                        afterRate <- case queue.queueRecordRateLimit of
                          Nothing -> pure partitionWorkerBudgetNow
                          Just rateLimit -> do
                            recent <- Tx.statement (app, queueName, periodMillis rateLimit.rateLimitPeriod) Statements.dequeueRateLimitCountStatement
                            pure (narrow partitionWorkerBudgetNow (max 0 (fromIntegral rateLimit.rateLimitLimit - recent)))
                        case afterRate of
                          Just 0 -> stopped DequeueStopRateLimit
                          _ -> do
                            afterPartitionRate <- case (queue.queueRecordPartitionRateLimit, partitionKey) of
                              (Just rateLimit, Just key) -> do
                                recent <- Tx.statement (app, key, queueName, periodMillis rateLimit.rateLimitPeriod) Statements.dequeuePartitionRateLimitCountStatement
                                pure (narrow afterRate (max 0 (fromIntegral rateLimit.rateLimitLimit - recent)))
                              _ -> pure afterRate
                            case afterPartitionRate of
                              Just 0 -> stopped DequeueStopPartitionRateLimit
                              _ -> do
                                afterConcurrency <- case queue.queueRecordConcurrency of
                                  Nothing -> pure afterPartitionRate
                                  Just cap -> do
                                    running <- Tx.statement (app, queueName) Statements.dequeueConcurrencyCountStatement
                                    pure (narrow afterPartitionRate (max 0 (fromIntegral cap - running)))
                                case afterConcurrency of
                                  Just 0 -> stopped DequeueStopConcurrency
                                  _ -> do
                                    afterPartitionConcurrency <- case (queue.queueRecordPartitionConcurrency, partitionKey) of
                                      (Just cap, Just key) -> do
                                        running <- Tx.statement (app, key, queueName) Statements.dequeuePartitionConcurrencyCountStatement
                                        pure (narrow afterConcurrency (max 0 (fromIntegral cap - running)))
                                      _ -> pure afterConcurrency
                                    case afterPartitionConcurrency of
                                      Just 0 -> stopped DequeueStopPartitionConcurrency
                                      _ -> do
                                        latest <- Statements.latestVersionNameTx app
                                        let isLatest = maybe True (== applicationVersion) latest
                                            candidatesStatement =
                                              if hasSharedBudget
                                                then Statements.dequeueCandidatesNowaitStatement
                                                else Statements.dequeueCandidatesSkipLockedStatement
                                        candidates <-
                                          Tx.statement
                                            (app, partitionKey, applicationVersion, queueName, isLatest, afterPartitionConcurrency)
                                            candidatesStatement
                                        if null candidates
                                          then pure (Dequeued [] Nothing)
                                          else do
                                            flipped <- Tx.statement (app, executorId, applicationVersion, rateLimited, candidates, ownerToken) Statements.dequeueClaimStatement
                                            pure (Dequeued (map WorkflowId (filter (`elem` flipped) candidates)) Nothing)
                  pure result
  -- | The queue's room under its global concurrency is the same count
  -- each claim runs: its PENDING rows this application could dequeue, or
  -- unclaimed ones. One statement serves both, so the room a partition
  -- walk budgets for is the room each claim will find.
  countPendingQueueWorkflows env queueName =
    runSession
      env
      "count_pending_queue_workflows"
      (Session.statement (env.psdbAppName, queueName) Statements.dequeueConcurrencyCountStatement)
  getQueuePartitions env queueName =
    runSession
      env
      "get_queue_partitions"
      (Session.statement (queueName, env.psdbAppName) Statements.queuePartitionsStatement)
  startQueuedPartitionedWorkflows env queue executorId applicationVersion maxTasks ownerToken = do
    let queueName = queue.queueRecordName
        app = env.psdbAppName
    case validateSweepLimits queue of
      Left err -> pure (Left err)
      Right () -> case maxTasks of
        Just 0 -> pure (Right [])
        _ -> do
          -- The walk takes no lock and claims nothing: it finds the idle
          -- partitions with an eligible head, and each batch below picks
          -- their heads again under its locks.
          walkResult <- runTransactionWith env (withoutConflictReplay env.psdbRetry) "start_queued_partitioned_workflows" $ do
            latest <- Statements.latestVersionNameTx app
            let isLatest = maybe True (== applicationVersion) latest
                cap = fromIntegral dequeueSweepCap
                sweepLimit = maybe cap (min cap) maxTasks
                partitionsStatement =
                  if sweepLimit < cap
                    then Statements.partitionSweepRandomPartitionsStatement
                    else Statements.partitionSweepPartitionsStatement
            partitions <-
              Tx.statement
                (queueName, app, applicationVersion, sweepLimit, isLatest)
                partitionsStatement
            pure (isLatest, partitions)
          case walkResult of
            Left err -> pure (Left err)
            Right (_, []) -> pure (Right [])
            Right (isLatest, partitions) -> do
              takeLocks <- claimsTakeLocks env
              case takeLocks of
                Left err -> pure (Left err)
                Right takeLocks -> do
                  let queueId = partitionClaimQueueId "dbos" queueName
                      batches = chunksOf (fromIntegral partitionSweepBatchSize) partitions
                  claimed <- sweepPartitionBatches env queueName app applicationVersion executorId ownerToken isLatest takeLocks queueId batches []
                  pure (fmap (map WorkflowId) claimed)
  getQueue env name = do
    result <- runSession env "get_queue" (Session.statement name Statements.queueByNameStatement)
    pure (result >>= traverse queueRecordFromRow)
  listQueues env applications = do
    let scope = case applications of
          AnyApplication -> Nothing
          Named []       -> Nothing
          Named names    -> Just names
          Unset          -> (: []) <$> env.psdbAppName
    result <- runSession env "list_queues" (Session.statement scope Statements.queueListStatement)
    pure (result >>= traverse queueRecordFromRow)
  updateQueue env name update validate = do
    result <- runTransaction env "update_queue" $ do
      stored <- Tx.statement name Statements.queueByNameForUpdateStatement
      case stored of
        Nothing -> pure (Left (NotRegistered {kind = "Queue", name = name}))
        Just raw -> case queueRecordFromRow raw of
          Left err -> pure (Left err)
          Right record
            | isQueueUpdateEmpty update -> pure (Right (Right (UpdatedQueue {updatedBefore = record, updatedAfter = record})))
            | otherwise -> case validate record (applyQueueUpdate update record) of
                Left err -> pure (Left err)
                Right () -> do
                  written <- Tx.statement (queueUpdateParams name (applyQueueUpdate update record)) Statements.queueUpdateStatement
                  case written of
                    Nothing  -> pure (Right (Left (Malformed "the update wrote no queue row")))
                    Just row -> pure (Right (fmap (UpdatedQueue record) (queueRecordFromRow row)))
    case result of
      Left err              -> pure (Left err)
      Right (Left err)      -> pure (Left err)
      Right (Right outcome) -> pure outcome
  debounceDelayedWorkflow env request caller =
    case caller of
      Just c -> case debounceValidate request of
        Left err -> pure (Left err)
        Right () -> do
          startedAt <- timestampNow
          completedAt <- timestampToEpochMs <$> timestampNow
          let app = request.debounceRequestAppName <|> env.psdbAppName
              callerWid = c.stepCallerOwner.ownerWorkflowId
              callerText = unwrapWorkflowId callerWid
              callerStep = c.stepCallerStep
              callerToken = c.stepCallerOwner.ownerToken
          outcome <- runTransaction env "debounce_delayed_workflow" (debounceCallerTx callerToken app callerWid callerText callerStep startedAt completedAt request)
          pure (join outcome)
      Nothing -> case debounceValidate request of
        Left err -> pure (Left err)
        Right () -> do
          let app = request.debounceRequestAppName <|> env.psdbAppName
          case debounceBounceParams request app of
            Left err -> pure (Left err)
            Right params -> do
              result <- runTransaction env "debounce_delayed_workflow" $ do
                bounced <- Tx.statement params Statements.debounceBounceStatement
                case bounced of
                  Just workflowId -> do
                    void $ Tx.statement (workflowId, request.debounceRequestInputs) Statements.debounceInputStatement
                    pure (Debounced {debounceWorkflowId = workflowId})
                  Nothing -> do
                    holder <- Tx.statement (request.debounceRequestQueueName, request.debounceRequestDeduplicationId) Statements.debounceHolderStatement
                    pure (maybe DebounceUnheld debounceHeld holder)
              pure result

-- | The caller's bounce as one commit: a recorded step is the answer and
-- the work never re-runs; otherwise the bounce runs and its output is
-- recorded. Mirrors the oracle's @run_transactional_step@ for the debounce
-- lane. A failure before anything is written commits nothing, so the replay
-- runs the work again.
  getDeduplicationKeyHolder env queueName deduplicationId = do
    result <-
      runSession
        env
        "get_deduplication_key_holder"
        (Session.statement (queueName, deduplicationId) Statements.deduplicationHolderStatement)
    pure (fmap (fmap WorkflowId) result)
  deleteQueue env name = do
    result <- runSession env "delete_queue" (Session.statement name Statements.queueDeleteStatement)
    pure (() <$ result)
  createSchedule env new caller = do
    -- Generated once, outside the retry: a retry after a lost commit
    -- acknowledgement must find its own row rather than insert a second
    -- one under a fresh id.
    scheduleId <- maybe (UUID.toText <$> UUID.V4.nextRandom) pure new.newScheduleId
    let owner = new.newScheduleAppName <|> env.psdbAppName
        work = do
          holder <- Tx.statement new.newScheduleName Statements.scheduleOwnerStatement
          case resolveOwner "Schedule" new.newScheduleName owner holder of
            Left err -> pure (Left err)
            Right resolvedOwner -> do
              Tx.statement (scheduleInsertParams new scheduleId resolvedOwner) Statements.scheduleInsertStatement
              pure (Right ())
        collide result = case result of
          Left err      -> Left (scheduleCollision scheduleId new.newScheduleName err)
          Right outcome -> outcome
    case caller of
      Just (callerWid, callerStep) -> do
        startedAt <- timestampNow
        result <- runCallerStepUnfenced env createScheduleStepName callerWid callerStep startedAt work
        pure (case result of
          Left err -> Left (scheduleCollision scheduleId new.newScheduleName err)
          Right () -> Right ())
      Nothing -> do
        result <- runTransaction env "create_schedule" work
        pure (collide result)
  upsertSchedule env new caller = do
    scheduleId <- maybe (UUID.toText <$> UUID.V4.nextRandom) pure new.newScheduleId
    case caller of
      Just (callerWid, callerStep) -> do
        startedAt <- timestampNow
        runCallerStepUnfenced env upsertScheduleStepName callerWid callerStep startedAt
          (upsertScheduleOn env new scheduleId)
      Nothing -> do
        result <- runTransaction env "upsert_schedule" (upsertScheduleOn env new scheduleId)
        pure (join result)
  applySchedules env schedules = do
    ids <- traverse (maybe (UUID.toText <$> UUID.V4.nextRandom) pure . (.newScheduleId)) schedules
    result <- runTransaction env "apply_schedules" (applySchedulesTx env (zip schedules ids))
    pure (join result)
  getSchedule env name caller =
    case caller of
      Just (callerWid, callerStep) -> do
        startedAt <- timestampNow
        runCallerStepUnfenced env getScheduleStepName callerWid callerStep startedAt $ do
          row <- Tx.statement name Statements.scheduleByNameStatement
          pure (traverse scheduleRecordFromRow row)
      Nothing -> do
        result <- runSession env "get_schedule" (Session.statement name Statements.scheduleByNameStatement)
        pure (result >>= traverse scheduleRecordFromRow)
  listSchedules env scheduleFilter caller =
    case caller of
      Just (callerWid, callerStep) -> do
        startedAt <- timestampNow
        runCallerStepUnfenced env listSchedulesStepName callerWid callerStep startedAt $ do
          rows <- Tx.statement (scheduleListParams env scheduleFilter) Statements.scheduleListStatement
          pure (traverse scheduleRecordFromRow rows)
      Nothing -> do
        result <-
          runSession
            env
            "list_schedules"
            (Session.statement (scheduleListParams env scheduleFilter) Statements.scheduleListStatement)
        pure (result >>= traverse scheduleRecordFromRow)
  updateSchedule env name update caller =
    case caller of
      Just (callerWid, callerStep) -> do
        startedAt <- timestampNow
        runCallerStepUnfenced env updateScheduleStepName callerWid callerStep startedAt $ do
          -- An empty update still has to say whether the schedule exists, so
          -- it becomes a read rather than an early return: silence would
          -- report a typo as success.
          if isScheduleUpdateEmpty update
            then do
              exists <- Tx.statement name Statements.scheduleExistsStatement
              pure (maybe (missingSchedule name) (const (Right ())) exists)
            else do
              changed <- Tx.statement (scheduleUpdateParams name update) Statements.scheduleUpdateStatement
              pure (if changed > 0 then Right () else missingSchedule name)
      Nothing -> do
        result <- runTransaction env "update_schedule" $ do
          if isScheduleUpdateEmpty update
            then do
              exists <- Tx.statement name Statements.scheduleExistsStatement
              pure (maybe (missingSchedule name) (const (Right ())) exists)
            else do
              changed <- Tx.statement (scheduleUpdateParams name update) Statements.scheduleUpdateStatement
              pure (if changed > 0 then Right () else missingSchedule name)
        pure (join result)
  setScheduleStatus env name status caller =
    case caller of
      Just (callerWid, callerStep) -> do
        startedAt <- timestampNow
        let stepName = case status of
              Paused -> pauseScheduleStepName
              Active -> resumeScheduleStepName
        runCallerStepUnfenced env stepName callerWid callerStep startedAt $ do
          updated <- Tx.statement (name, scheduleStatusText status) Statements.setScheduleStatusStatement
          pure (if updated > 0 then Right () else missingSchedule name)
      Nothing -> do
        result <- runTransaction env "set_schedule_status" $ do
          updated <- Tx.statement (name, scheduleStatusText status) Statements.setScheduleStatusStatement
          pure (if updated > 0 then Right () else missingSchedule name)
        pure (join result)
  updateScheduleLastFiredAt env name lastFiredAt = do
    result <-
      runSession
        env
        "update_schedule_last_fired_at"
        (Session.statement (name, timestampToIso8601 lastFiredAt) Statements.updateScheduleLastFiredAtStatement)
    pure (() <$ result)
  deleteSchedule env name caller =
    case caller of
      Just (callerWid, callerStep) -> do
        startedAt <- timestampNow
        runCallerStepUnfenced env deleteScheduleStepName callerWid callerStep startedAt $ do
          Tx.statement name Statements.deleteScheduleStatement
          pure (Right ())
      Nothing -> do
        result <- runSession env "delete_schedule" (Session.statement name Statements.deleteScheduleStatement)
        pure (() <$ result)
  renameApplication env source newName batching
    | renameFromApplication source == Just (renderApplicationName newName) =
        pure (Left (invalidInput "new_name" ("\"" <> renderApplicationName newName <> "\" already holds that name")))
    | batching == Batched 0 =
        pure (Left (invalidInput "batching" "a batch must hold at least one workflow"))
    | otherwise = do
        let renamedFrom = renameFromApplication source
            targetName = renderApplicationName newName
        inFlight <-
          runTransaction
            env
            "rename_application"
            ( do
                queues <- Tx.statement (targetName, renamedFrom) (Statements.renameRowsStatement "dbos.queues" source "")
                schedules <- Tx.statement (targetName, renamedFrom) (Statements.renameRowsStatement "dbos.workflow_schedules" source "")
                versions <- Tx.statement (targetName, renamedFrom) (Statements.renameRowsStatement "dbos.application_versions" source "")
                workflows <-
                  Tx.statement
                    (targetName, renamedFrom)
                    (Statements.renameRowsStatement "dbos.workflow_status" source " and status in ('PENDING', 'ENQUEUED', 'DELAYED')")
                pure (queues, schedules, versions, workflows)
            )
        case inFlight of
          Left err -> pure (Left err)
          Right (queues, schedules, versions, workflows) -> do
            terminal <- renameInBatches env "dbos.workflow_status" source targetName batching
            steps <- renameInBatches env "dbos.operation_outputs" source targetName batching
            pure $ case (terminal, steps) of
              (Left err, _) -> Left err
              (_, Left err) -> Left err
              (Right terminalRows, Right stepRows) ->
                Right
                  ApplicationRowCounts
                    { rowCountQueues = fromIntegral queues,
                      rowCountSchedules = fromIntegral schedules,
                      rowCountVersions = fromIntegral versions,
                      rowCountWorkflows = fromIntegral (workflows + terminalRows),
                      rowCountSteps = fromIntegral stepRows
                    }
  recordChildWorkflow env parent child stepId stepName startedAt token =
    case child of
      Types.WorkflowId childText | Text.null childText -> pure (Left (invalidInput "child_workflow_id" "must not be empty"))
      Types.WorkflowId childText -> do
        now <- timestampToEpochMs <$> timestampNow
        let params =
              Statements.RecordChildWorkflowParams
                { recordChildParentId = unwrap parent,
                  recordChildChildId = childText,
                  recordChildStepId = stepId,
                  recordChildStepName = stepName,
                  recordChildStartedAt = timestampToEpochMs <$> startedAt,
                  recordChildCompletedAt = now <$ startedAt,
                  recordChildAppName = env.psdbAppName
                }
        -- The ownership check opens the transaction, as for a step write: a
        -- refused parent records nothing and reports the conflict.
        result <-
          runTransaction env "record_child_workflow" $ do
            owned <- Statements.checkOwnerTx (unwrap parent) token
            case owned of
              Left conflict -> Tx.condemn >> pure (Left conflict)
              Right () -> do
                stored <- Tx.statement () (Statements.recordChildWorkflowStatement params)
                -- The same child is an idempotent retry; a different one (or
                -- none, where the row already held a non-child step) is
                -- nondeterminism.
                pure $ case stored of
                  Just kept | kept == childText -> Right ()
                  _ -> Left (StepNondeterminism {workflowId = unwrap parent, stepId = stepId})
        pure $ case result of
          Left err -> Left err
          Right inner -> inner
    where
      unwrap (Types.WorkflowId widText) = widText
  recordChildResult env parent stepId child outcome serialization timing token
    | Text.null parentText = pure (Left (invalidInput "workflow_id" "must not be empty"))
    | stepId < 0 = pure (Left (invalidInput "step_id" "must not be negative"))
    | otherwise = do
        let (output, errorText) = outcomeColumns outcome
            params =
              Statements.RecordStepParams
                { recordStepWorkflowId = parentText,
                  recordStepStepId = stepId,
                  recordStepStepName = Types.getResultStepName,
                  recordStepOutput = output,
                  recordStepError = errorText,
                  recordStepSerialization = serialization,
                  recordStepStartedAt = timestampToEpochMs . (.stepTimingStartedAt) <$> timing,
                  recordStepCompletedAt = timestampToEpochMs . (.stepTimingCompletedAt) <$> timing,
                  recordStepAppName = env.psdbAppName,
                  recordStepChildWorkflowId = Just childText
                }
        -- The ownership check opens the transaction, as for a step write.
        result <-
          runTransaction env "record_child_result" $ do
            owned <- Statements.checkOwnerTx parentText token
            case owned of
              Left conflict -> Tx.condemn >> pure (Left conflict)
              Right () -> do
                stored <- Tx.statement () (Statements.recordStepStatement params)
                pure $ case stored == (timestampToEpochMs . (.stepTimingCompletedAt) <$> timing) of
                  False -> Left (StepNondeterminism {workflowId = parentText, stepId = stepId})
                  True -> Right ()
        case result of
          Left err -> pure (Left err)
          Right (Left conflict) -> pure (Left conflict)
          Right (Right ()) -> case env.psdbExecutorId of
            Nothing -> pure (Right ())
            Just executorId -> do
              claimed <- runSession env "record_child_result" (Statements.claimExecutorSession parentText executorId)
              pure (() <$ claimed)
    where
      Types.WorkflowId parentText = parent
      Types.WorkflowId childText = child

acquirePool :: IO Pool.Pool
acquirePool = do
  settings <- getConnectionSettings
  Pool.acquire
    Pqi.adapter
    ( PoolConfig.settings
        [ PoolConfig.size 8,
          PoolConfig.acquisitionTimeout 10,
          PoolConfig.agingTimeout 1800,
          PoolConfig.idlenessTimeout 1800,
          PoolConfig.staticConnectionSettings settings
        ]
    )

releasePool :: Pool.Pool -> IO ()
releasePool =
  Pool.release

runDb :: Pool.Pool -> Session a -> IO (Either Pool.UsageError a)
runDb =
  Pool.use

runDbOrFail :: Pool.Pool -> Session a -> IO a
runDbOrFail pool session = do
  result <- runDb pool session
  case result of
    Left err    -> throwIO (classifyUsageError err)
    Right value -> pure value

fetchNotification ::
  Pool.Pool ->
  MessageUUID ->
  IO (Maybe NotificationRow)
fetchNotification pool messageUUID =
  runDbOrFail pool (fetchNotificationSession messageUUID)

fetchMigrationVersion ::
  Pool.Pool ->
  IO (Maybe Int64)
fetchMigrationVersion pool =
  fmap (\(DbosMigration version) -> version)
    <$> runDbOrFail pool migrationVersionSession

recordOperationOutput ::
  Pool.Pool ->
  WorkflowId ->
  Int ->
  Text ->
  SerializedWorkflowValue ->
  IO ()
recordOperationOutput pool workflowId operationId operationName output =
  runDbOrFail pool (recordOperationOutputSession workflowId operationId operationName output)

recordOperationError ::
  Pool.Pool ->
  WorkflowId ->
  Int ->
  Text ->
  SerializedWorkflowValue ->
  IO ()
recordOperationError pool workflowId operationId operationName errorValue =
  runDbOrFail pool (recordOperationErrorSession workflowId operationId operationName errorValue)

legacySetEvent ::
  Pool.Pool ->
  WorkflowId ->
  Text ->
  SerializedWorkflowValue ->
  IO ()
legacySetEvent pool workflowId key value =
  runDbOrFail pool (setEventSession workflowId key value)

legacyGetEvent ::
  Pool.Pool ->
  WorkflowId ->
  Text ->
  IO (Maybe SerializedWorkflowValue)
legacyGetEvent pool workflowId key =
  runDbOrFail pool (getEventSession workflowId key)

-- | Block until the key is published or the deadline passes. Absence at the
-- deadline is 'Nothing', never an error. A zero timeout degrades to one poll.
-- Polling, not LISTEN/NOTIFY: semantically identical, no connection held.
getEventBlocking ::
  Pool.Pool ->
  WorkflowId ->
  Text ->
  Duration ->
  IO (Maybe SerializedWorkflowValue)
getEventBlocking pool workflowId key duration = do
  start <- timestampNow
  let deadline = fromMaybe start (addTimeout start duration)
  poll deadline
  where
    poll deadline = do
      found <- legacyGetEvent pool workflowId key
      case found of
        Just value -> pure (Just value)
        Nothing -> do
          now <- timestampNow
          if now >= deadline
            then pure Nothing
            else do
              threadDelay blockingPollIntervalMicros
              poll deadline

blockingPollIntervalMicros :: Int
blockingPollIntervalMicros = 50000

-- | Deliver one message. A resend under the same idempotency key is a no-op.
legacySendMessage ::
  Pool.Pool ->
  EncodedSendMessage ->
  IO ()
legacySendMessage pool message =
  legacySendMessages pool [message]

-- | Deliver a batch in one statement, so it is all-or-nothing. Fallback ids
-- are generated once, so a retry after a lost acknowledgement does not
-- deliver everything a second time.
legacySendMessages ::
  Pool.Pool ->
  [EncodedSendMessage] ->
  IO ()
legacySendMessages pool messages = do
  fallbacks <- traverse (const (fmap (MessageUUID . UUID.toText) UUID.V4.nextRandom)) messages
  runDbOrFail pool (sendMessagesSession fallbacks messages)

-- | Block until a message is waiting on the topic, then take the oldest one
-- and record it as the @DBOS.recv@ step in one statement. A replay returns
-- the message the first run took and takes no other; absence at the deadline
-- is recorded, so a replay of a timeout stays a timeout.
recvMessage ::
  Pool.Pool ->
  WorkflowId ->
  Int ->
  Duration ->
  Maybe Topic ->
  IO (Maybe SerializedWorkflowValue)
recvMessage pool workflowId recvId duration topic = do
  recorded <- runDbOrFail pool (fetchRecvStepSession workflowId recvId)
  case recorded of
    Just taken -> pure taken
    Nothing -> do
      startedAt <- timestampNow
      let deadline = fromMaybe startedAt (addTimeout startedAt duration)
      waitForMessage startedAt deadline
  where
    waitForMessage startedAt deadline = do
      hasMessage <- runDbOrFail pool (probeNotificationSession workflowId topic)
      if hasMessage
        then takeMessage startedAt deadline
        else do
          now <- timestampNow
          let remaining = timestampToEpochMs deadline - timestampToEpochMs now
          if remaining <= 0
            then recordTimeout startedAt
            else do
              threadDelay (millisToMicros (min remaining recvPollIntervalMs))
              waitForMessage startedAt deadline
    takeMessage startedAt deadline = do
      completedAt <- timestampNow
      taken <-
        runDbOrFail pool (takeNotificationSession workflowId recvId topic startedAt completedAt)
      case taken of
        Just value -> pure (Just value)
        -- Nothing taken: either no message is waiting, or a duplicate
        -- execution won the step row first. A recorded step (a message or a
        -- timeout) is the answer either way; only a missing row keeps waiting.
        Nothing -> do
          recorded <- runDbOrFail pool (fetchRecvStepSession workflowId recvId)
          case recorded of
            Just replayed -> pure replayed
            Nothing       -> waitForMessage startedAt deadline
    recordTimeout startedAt = do
      completedAt <- timestampNow
      runDbOrFail pool (recordRecvSession workflowId recvId Nothing startedAt completedAt)
      pure Nothing

-- | How long a waiting @recv@ sleeps between probes.
recvPollIntervalMs :: Int64
recvPollIntervalMs = 50

-- | Workflow ids with the given name, newest first.
listWorkflowIdsByName ::
  Pool.Pool ->
  Text ->
  Int64 ->
  IO [WorkflowId]
listWorkflowIdsByName pool workflowName limitCount =
  runDbOrFail pool (listWorkflowIdsByNameSession workflowName limitCount)

millisToMicros :: Int64 -> Int
millisToMicros ms = fromIntegral (ms * 1000)

-- | Register a queue, seeding its worker concurrency.
registerQueue ::
  Pool.Pool ->
  QueueName ->
  Int ->
  OnExistingQueue ->
  IO ()
registerQueue pool queueName workerConcurrency onExisting =
  runDbOrFail pool (registerQueueSession queueName (Just workerConcurrency) onExisting)

-- | The limit stored in the queue's row.
fetchQueueWorkerConcurrency ::
  Pool.Pool ->
  QueueName ->
  IO (Maybe Int)
fetchQueueWorkerConcurrency pool queueName =
  runDbOrFail pool (fetchQueueWorkerConcurrencySession queueName)

-- | Change the stored limit without a restart.
updateQueueWorkerConcurrency ::
  Pool.Pool ->
  QueueName ->
  Int ->
  IO ()
updateQueueWorkerConcurrency pool queueName workerConcurrency =
  runDbOrFail pool (updateQueueWorkerConcurrencySession queueName workerConcurrency)

-- | Claim up to the stored limit, counting this executor's running workflows.
dequeueWorkflows ::
  Pool.Pool ->
  QueueName ->
  ExecutorId ->
  ApplicationVersion ->
  IO [WorkflowId]
dequeueWorkflows pool queueName executorId applicationVersion =
  runDbOrFail pool (dequeueWorkflowsSession queueName executorId applicationVersion)

-- | Statuses for a batch of workflows.
fetchWorkflowStatuses ::
  Pool.Pool ->
  [WorkflowId] ->
  IO [(WorkflowId, WorkflowStatus)]
fetchWorkflowStatuses pool workflowIds =
  runDbOrFail pool (fetchWorkflowStatusesSession workflowIds)

-- | Return a dead executor's abandoned workflows to their queues, reporting
-- what moved. Synchronous in @launch@, before it returns, so it never tears
-- a workflow off a runner that started the instant it did.
legacyReenqueueForRecovery ::
  Pool.Pool ->
  ExecutorId ->
  ApplicationVersion ->
  QueueName ->
  IO [WorkflowId]
legacyReenqueueForRecovery pool executorId applicationVersion recoveryQueue =
  runDbOrFail pool (reenqueueForRecoverySession executorId applicationVersion recoveryQueue)

-- | Release this executor's own claim on a workflow it will not run, so a
-- later pass can pick it up.
releaseWorkflowClaim ::
  Pool.Pool ->
  ExecutorId ->
  WorkflowId ->
  IO ()
releaseWorkflowClaim pool executorId workflowId =
  runDbOrFail pool (releaseWorkflowClaimSession executorId workflowId)

getConnectionSettings :: IO Connection.Settings
getConnectionSettings = do
  databaseURL <- lookupEnv "DBOS_SYSTEM_DATABASE_URL"
  case databaseURL of
    Just url -> pure (Connection.connectionString (toText url))
    Nothing  -> getConnectionSettingsFromPGEnv

getConnectionSettingsFromPGEnv :: IO Connection.Settings
getConnectionSettingsFromPGEnv = do
  host <- lookupEnv "PGHOST"
  port <- lookupEnv "PGPORT"
  dbname <- lookupEnv "PGDATABASE"
  user <- lookupEnv "PGUSER"
  -- Only pass a password when PGPASSWORD names one; otherwise the connection
  -- uses libpq's own pgpass/service resolution. No credential is invented.
  password <- lookupEnv "PGPASSWORD"
  pure $
    mconcat
      [ Connection.hostAndPort
          (maybe "127.0.0.1" toText host)
          (maybe 5432 parsePort port),
        Connection.dbname (maybe "dbos" toText dbname),
        Connection.user (maybe "postgres" toText user),
        maybe mempty (Connection.password . toText) password
      ]

parsePort :: String -> Word16
parsePort raw =
  maybe 5432 fromIntegral (readMaybe raw :: Maybe Int)

toText :: String -> Text
toText =
  Text.pack
