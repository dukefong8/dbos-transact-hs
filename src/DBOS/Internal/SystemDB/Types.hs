{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings   #-}

module DBOS.Internal.SystemDB.Types
  ( IdempotencyKey (..),
    MessageUUID (..),
    NotificationRow (..),
    QueueName (..),
    EncodedSendMessage (..),
    Topic (..),
    Timestamp (..),
    Duration,
    WorkflowId (..),
    WorkflowName (..),
    ExecutorId (..),
    ApplicationVersion (..),
    Serialization (..),
    SerializedWorkflowValue (..),
    WorkflowStatus (..),
    WorkflowStatusDecodeError (..),
    parseWorkflowStatus,
    workflowStatusText,
    isTerminal,
    isActiveStatus,
    internalQueueName,
    message,
    messageTo,
    messageUUIDForSend,
    validateSendKeys,
    refuseSelfTarget,
    notificationRowForMessage,
    nullTopicSentinel,
    timestampFromEpochMs,
    timestampToEpochMs,
    timestampNow,
    DatabaseTime (..),
    databaseTimeRead,
    databaseTimeReaches,
    databaseTimeNow,
    WakeTime (..),
    wakeArrives,
    wakeRemaining,
    timestampToSystemTime,
    timestampFromSystemTime,
    durationFromMs,
    durationFromSecs,
    durationAsMillis,
    durationSeconds,
    durationMicros,
    scaleDuration,
    durationToMs,
    saturateTimeout,
    addTimeout,
    durationSince,
    timestampToIso8601,
    timestampFromIso8601,
    QualifiedWorkflowName,
    newQualifiedWorkflowName,
    methodQualifiedWorkflowName,
    instanceQualifiedWorkflowName,
    qualifiedWorkflowNameFromRow,
    qualifiedName,
    qualifiedClassName,
    qualifiedConfigName,
    renderQualifiedWorkflowName,
    workflowRecordQualifiedName,
    NewWorkflow (..),
    WorkflowRecord (..),
    Change (..),
    OutcomeWrite (..),
    WorkflowDelay (..),
    WorkflowIdReusePolicy (..),
    StepTiming (..),
    RateLimit (..),
    RenameFrom (..),
    RenameBatching (..),
    ApplicationRowCounts (..),
    OnExistingQueue (..),
    QueueRecord (..),
    UpsertedQueue (..),
    UpdatedQueue (..),
    QueueUpdate (..),
    Dequeued (..),
    DequeueStop (..),
    spansPartitions,
    NewQueue (..),
    PollingConcurrency (PollingDefault, PollingUnlimited),
    pollingAtMost,
    pollingPermits,
    ScheduleStatus (..),
    ScheduleRecord (..),
    NewSchedule (..),
    ScheduleUpdate (..),
    ScheduleFilter (..),
    AppScope (..),
    WorkflowFilter (..),
    StepRecord (..),
    Outcome (..),
    AwaitedOutcome (..),
    EncodedValue (..),
    EventRecord (..),
    StreamRead (..),
    AwaitedStream (..),
    StreamRecord (..),
    NotificationRecord (..),
    VersionInfo (..),
    DebounceRequest (..),
    Debounce (..),
    DebounceHolder (..),
    Fork (..),
    ForkCallRefusal (..),
    ForkPoint (..),
    ForkOptions (..),
    GetEventCaller (..),
    InitWorkflowCaller (..),
    WorkflowOwner (..),
    DeleteCaller (..),
    StepCaller (..),
    WorkflowInitResult (..),
    WrittenBy (..),
    newWorkflow,
    validateNewWorkflow,
    validateAttributes,
    AttributeUpdate (..),
    validateAttributeUpdate,
    initialStatus,
    sleepStepName,
    recvStepName,
    patchMarkerPrefix,
    patchMarkerName,
    defaultChange,
    changeSet,
    changeIsLeave,
    isValidApplicationName,
    ApplicationName,
    parseApplicationName,
    renderApplicationName,
    renameFromApplication,
    defaultRenameBatchSize,
    defaultRenameBatching,
    zeroRowCounts,
    sendStepName,
    sendBulkStepName,
    writeStreamStepName,
    closeStreamStepName,
    readStreamStepName,
    setEventStepName,
    getEventStepName,
    getResultStepName,
    selectStepName,
    selectStepStepName,
    debounceStepName,
    cancelStepName,
    resumeStepName,
    deleteStepName,
    forkStepName,
    rewindStepName,
    setWorkflowDelayStepName,
    updateWorkflowAttributesStepName,
    listWorkflowsStepName,
    listStepsStepName,
    createScheduleStepName,
    upsertScheduleStepName,
    getScheduleStepName,
    listSchedulesStepName,
    updateScheduleStepName,
    pauseScheduleStepName,
    resumeScheduleStepName,
    deleteScheduleStepName,
    portableJsonSerialization,
    streamClosedSentinel,
    isStreamClosed,
    dequeueSweepCap,
    partitionSweepBatchSize,
    secondsDuration,
    millisDuration,
    durationIsZero,
    IdleTransactionTimeout (..),
    idleTimeoutDefault,
    idleTimeoutMax,
    idleTimeoutMillis,
    idleTimeoutValidate,
    idleTimeoutParameter,
    idleTimeoutOptionNames,
    urlSetsIdleTimeout,
    newQueue,
    queueHasPartitionLimits,
    queueIsLegacyPartitioned,
    upsertedCreated,
    defaultQueueUpdate,
    isQueueUpdateEmpty,
    applyQueueUpdate,
    scheduleStatusText,
    parseScheduleStatus,
    newSchedule,
    defaultScheduleUpdate,
    isScheduleUpdateEmpty,
    defaultScheduleFilter,
    defaultWorkflowFilter,
    forkNew,
    forkProblems,
    forkValidate,
    refuseInvalidForks,
    forkOptionProblems,
    forkOptionsValidate,
    defaultForkOptions,
    RewindOptions (..),
    defaultRewindOptions,
    ResumeOptions (..),
    defaultResumeOptions,
    resumeOptionProblems,
    resumeOptionsValidate,
    SysRewindOptions (..),
    sysRewindOptions,
    rewindOptionProblems,
    sysRewindValidate,
    debounceValidate,
    outcomeStatus,
    outcomeColumns,
  )
where

import DBOS.Internal.Prelude
import Data.Int (Int32, Int64)
import Data.Text qualified as Text
import Data.Aeson (FromJSON (..), Object, ToJSON (..), Value (..), eitherDecodeStrict, object, withObject, withScientific, withText, (.:), (.:?), (.!=), (.=))
import Data.Aeson.Key qualified as Key
import Data.Aeson.Types (Parser)
import Data.Set qualified as Set
import DBOS.Internal.SystemDB.Error (Error (InvalidInput), invalidInput)
import Data.Time.Clock (nominalDiffTimeToSeconds)
import Data.Time.Clock.POSIX (posixSecondsToUTCTime, utcTimeToPOSIXSeconds)
import Data.Time.Clock.System (SystemTime (..))
import Data.Time.Format.ISO8601 (iso8601ParseM, iso8601Show)
import Data.Time.LocalTime (zonedTimeToUTC)

newtype Topic = Topic Text
  deriving stock (Eq, Show)

newtype IdempotencyKey = IdempotencyKey Text
  deriving stock (Eq, Show)

newtype MessageUUID = MessageUUID Text
  deriving stock (Eq, Show)

newtype QueueName = QueueName Text
  deriving stock (Eq, Show)

data EncodedSendMessage = EncodedSendMessage
  { sendDestinationId  :: WorkflowId,
    sendMessageBody    :: SerializedWorkflowValue,
    sendTopic          :: Maybe Topic,
    sendIdempotencyKey :: Maybe IdempotencyKey
  }
  deriving stock (Eq, Show)

data NotificationRow = NotificationRow
  { notificationDestinationId :: WorkflowId,
    notificationTopic         :: Text,
    notificationMessage       :: SerializedWorkflowValue,
    notificationMessageUUID   :: MessageUUID,
    notificationConsumed      :: Bool
  }
  deriving stock (Eq, Show)

nullTopicSentinel :: Text
nullTopicSentinel = "__null__topic__"

-- | The queue abandoned work returns to. Mirrors @INTERNAL_QUEUE@: recovery
-- is a re-enqueue, and whichever executor next polls the queue runs it.
internalQueueName :: QueueName
internalQueueName = QueueName "_dbos_internal_queue"

-- | A message to a workflow on the default topic, mirroring @Message::new@.
message :: WorkflowId -> SerializedWorkflowValue -> EncodedSendMessage
message destination body =
  EncodedSendMessage
    { sendDestinationId = destination,
      sendMessageBody = body,
      sendTopic = Nothing,
      sendIdempotencyKey = Nothing
    }

-- | A message to a workflow on a named topic, mirroring
-- @Message { topic: Some(..), ..Message::new(..) }@.
messageTo :: WorkflowId -> Topic -> SerializedWorkflowValue -> EncodedSendMessage
messageTo destination topic body =
  (message destination body) {sendTopic = Just topic}

notificationRowForMessage :: MessageUUID -> EncodedSendMessage -> NotificationRow
notificationRowForMessage generatedUUID send =
  NotificationRow
    { notificationDestinationId = send.sendDestinationId,
      notificationTopic = maybe nullTopicSentinel (\(Topic topic) -> topic) send.sendTopic,
      notificationMessage = send.sendMessageBody,
      notificationMessageUUID = messageUUIDForSend generatedUUID send,
      notificationConsumed = False
    }

-- | The stored id for a send: the idempotency key when one is given, the
-- generated fallback otherwise. Both branches are scoped per recipient: the
-- insert ends @ON CONFLICT (message_uuid) DO NOTHING@, so an unscoped
-- fallback shared across destinations would collide with itself and deliver
-- to one destination alone. Mirrors the oracle's @deliver@.
messageUUIDForSend :: MessageUUID -> EncodedSendMessage -> MessageUUID
messageUUIDForSend (MessageUUID fallback) send =
  let WorkflowId destination = send.sendDestinationId
   in case send.sendIdempotencyKey of
        Nothing                   -> MessageUUID (fallback <> "::" <> destination)
        Just (IdempotencyKey key) -> MessageUUID (key <> "::" <> destination)

-- | The keys a batch may carry, checked once for both backends: an empty key
-- is a caller error, and two messages under one key would give two rows the
-- same primary key, so the second would be silently discarded as a duplicate
-- of the first. Checked on the caller's list, before fork fan-out — one key
-- fanning out to many recipients is legal, each recipient scoping its own
-- row id. Mirrors the oracle's check.
validateSendKeys :: [EncodedSendMessage] -> Either Error ()
validateSendKeys messages = go Set.empty messages
  where
    go _ [] = Right ()
    go seen (message : rest) = case message.sendIdempotencyKey of
      Nothing -> go seen rest
      Just (IdempotencyKey key)
        | Text.null key -> Left (invalidInput "idempotency_key" "must be absent rather than empty")
        | Set.member key seen -> Left (invalidInput "idempotency_key" (key <> " is used by more than one message"))
        | otherwise -> go (Set.insert key seen) rest

-- | Refuses a cancel or a resume the caller makes of itself by name: the
-- @from_workflow@ check of @cancel_workflows@, before anything runs. A
-- pure validator shared by both backends so the refusal reads the same
-- everywhere. Mirrors Rust @refuse_self_target@.
refuseSelfTarget :: Text -> [Text] -> Text -> Maybe Error
refuseSelfTarget callerId targets action
  | callerId `elem` targets =
      Just (invalidInput "workflow_ids" ("workflow " <> callerId <> " cannot " <> action <> " itself"))
  | otherwise = Nothing


-- | A workflow being created, as opposed to one being read back. Mirrors
-- Rust @NewWorkflow@: a caller sets what creation means, and the database
-- stamps the rest (@status@ from queue and delay, @created_at@/@updated_at@
-- at insert). Lifetimes evaporate — every @&str@ is an owned 'Text'.
data NewWorkflow = NewWorkflow
  { newWorkflowId                 :: Text,
    newWorkflowName               :: Maybe Text,
    newWorkflowClassName          :: Maybe Text,
    newWorkflowConfigName         :: Maybe Text,
    newWorkflowInput              :: Maybe Text,
    newWorkflowSerialization      :: Maybe Text,
    newWorkflowQueueName          :: Maybe Text,
    newWorkflowDeduplicationId    :: Maybe Text,
    newWorkflowPriority           :: Int32,
    newWorkflowQueuePartitionKey  :: Maybe Text,
    newWorkflowDelay              :: Maybe Duration,
    newWorkflowIsDebounced        :: Bool,
    newWorkflowDebounceTimeout    :: Maybe Duration,
    newWorkflowTimeout            :: Maybe Duration,
    newWorkflowDeadline           :: Maybe Timestamp,
    newWorkflowExecutorId         :: Maybe Text,
    newWorkflowAppName            :: Maybe Text,
    newWorkflowAppVersion         :: Maybe Text,
    newWorkflowAppId              :: Maybe Text,
    newWorkflowAuthenticatedUser  :: Maybe Text,
    newWorkflowAuthenticatedRoles :: [Text],
    newWorkflowAssumedRole        :: Maybe Text,
    newWorkflowScheduleName       :: Maybe Text,
    newWorkflowAttributes         :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | A workflow with an id and nothing else set. Mirrors @NewWorkflow::new@.
newWorkflow :: Text -> NewWorkflow
newWorkflow workflowId =
  NewWorkflow
    { newWorkflowId = workflowId,
      newWorkflowName = Nothing,
      newWorkflowClassName = Nothing,
      newWorkflowConfigName = Nothing,
      newWorkflowInput = Nothing,
      newWorkflowSerialization = Nothing,
      newWorkflowQueueName = Nothing,
      newWorkflowDeduplicationId = Nothing,
      newWorkflowPriority = 0,
      newWorkflowQueuePartitionKey = Nothing,
      newWorkflowDelay = Nothing,
      newWorkflowIsDebounced = False,
      newWorkflowDebounceTimeout = Nothing,
      newWorkflowTimeout = Nothing,
      newWorkflowDeadline = Nothing,
      newWorkflowExecutorId = Nothing,
      newWorkflowAppName = Nothing,
      newWorkflowAppVersion = Nothing,
      newWorkflowAppId = Nothing,
      newWorkflowAuthenticatedUser = Nothing,
      newWorkflowAuthenticatedRoles = [],
      newWorkflowAssumedRole = Nothing,
      newWorkflowScheduleName = Nothing,
      newWorkflowAttributes = Nothing
    }

-- | Rejects values the system database will not store. Mirrors
-- @NewWorkflow::validate@: an empty string is not a missing value ('Nothing'
-- is), and a zero delay or timeout is a caller that meant 'Nothing'. A name
-- is required, so empty is refused as a bad value rather than as absence.
validateNewWorkflow :: NewWorkflow -> Either Error ()
validateNewWorkflow new
  | Text.null new.newWorkflowId = Left (invalidInput "workflow_id" "must not be empty")
  | Just "" <- new.newWorkflowName = Left (invalidInput "name" "must not be empty")
  | otherwise = case findEmpty optionalFields of
      Just field -> Left (invalidInput field "must be absent rather than empty")
      Nothing -> case findBadDuration [("delay", new.newWorkflowDelay), ("timeout", new.newWorkflowTimeout), ("debounce_timeout", new.newWorkflowDebounceTimeout)] of
        Just err -> Left err
        Nothing    -> validateAttributes new.newWorkflowAttributes
  where
    optionalFields =
      [ ("class_name", new.newWorkflowClassName),
        ("config_name", new.newWorkflowConfigName),
        ("queue_name", new.newWorkflowQueueName),
        ("deduplication_id", new.newWorkflowDeduplicationId),
        ("queue_partition_key", new.newWorkflowQueuePartitionKey),
        ("schedule_name", new.newWorkflowScheduleName),
        ("input", new.newWorkflowInput),
        ("serialization", new.newWorkflowSerialization),
        ("application_version", new.newWorkflowAppVersion)
      ]
    findEmpty fields = case find (maybe False Text.null . snd) fields of
      Just (field, _) -> Just field
      Nothing         -> Nothing
    -- One field at a time, in oracle order: a zero duration is refused
    -- before storability is asked, and delay reports before timeout
    -- before debounce_timeout, exactly as @validate_positive_duration@
    -- loops them. Mirrors Rust @NewWorkflow::validate@.
    findBadDuration [] = Nothing
    findBadDuration ((field, duration) : rest) = case duration of
      Nothing -> findBadDuration rest
      Just value
        | durationIsZero value -> Just (invalidInput field "must be a positive, non-zero duration")
        | otherwise -> case durationToMs field value of
            Left err -> Just err
            Right _ -> findBadDuration rest

-- | Rejects attributes that are not a JSON object. The contract is an
-- object, not arbitrary JSON: the @attributes @>@ containment query only
-- matches objects, so a stored array or scalar would silently never match.
-- Mirrors @validate_attributes@.
validateAttributes :: Maybe Text -> Either Error ()
validateAttributes Nothing = Right ()
validateAttributes (Just raw) =
  case eitherDecodeStrict (encodeUtf8 raw) :: Either String Value of
    Right (Object _) -> Right ()
    Right _          -> Left (invalidInput "attributes" "must be a JSON object")
    Left err         -> Left (invalidInput "attributes" ("must be a JSON object: " <> Text.pack err))

-- | What an attribute update does to a workflow's attributes. Each
-- carries encoded JSON, which the system database checks is an object
-- before writing. Mirrors @AttributeUpdate@: a bare JSON parameter
-- cannot say whether to replace or merge.
data AttributeUpdate
  = -- | Replace them with this object, or clear them with 'Nothing'.
    Replace (Maybe Text)
  | -- | Merge this object's top-level keys into them, in one statement,
    -- so two merges of different keys never lose each other's. A key
    -- already there takes the new value; a key set to @null@ is stored
    -- as @null@ rather than removed. Attributes that are absent, or are
    -- not an object, count as an empty one.
    Merge Text
  deriving stock (Eq, Show)

-- | Rejects an update whose attributes are not a JSON object, as
-- 'validateAttributes' does. A merge takes the map itself rather than an
-- option, so a merge of nothing cannot be written. Mirrors
-- @AttributeUpdate::validate@.
validateAttributeUpdate :: AttributeUpdate -> Either Error ()
validateAttributeUpdate = \case
  Replace attributes -> validateAttributes attributes
  Merge attributes -> validateAttributes (Just attributes)

-- | The status a workflow starts in, which follows from the queue and the
-- delay — never a caller's choice. Mirrors @NewWorkflow::initial_status@.
initialStatus :: NewWorkflow -> WorkflowStatus
initialStatus new = case (new.newWorkflowQueueName, new.newWorkflowDelay) of
  (Nothing, _)      -> Pending
  (Just _, Nothing) -> Enqueued
  (Just _, Just _)  -> Delayed

-- | What identifies a workflow, as the @workflow_status@ row stores it.
-- Three columns rather than one name, because that is what Conductor and
-- Console resolve against and what a configured instance needs. Mirrors
-- @QualifiedWorkflowName@ in Rust @sysdb/types.rs@ (formerly @WorkflowKey@,
-- renamed upstream in #136).
--
-- *One spelling of absence.* The columns spell an absent class or config both
-- as @NULL@ and as @''@, so every constructor stores an empty class or config
-- as 'Nothing'. Two names for the same workflow are therefore equal however
-- they were built, and the constructor is not exported so that holds.
--
-- A config with no class is a valid name, because a row can hold one, but
-- nothing registers under it: a configured instance belongs to a class. An
-- empty name likewise names nothing. Registration refuses both.
data QualifiedWorkflowName = QualifiedWorkflowName Text (Maybe Text) (Maybe Text)
  deriving stock (Eq, Ord)

-- | The derived shape, spelled by hand because the constructor is private.
instance Show QualifiedWorkflowName where
  show name =
    "QualifiedWorkflowName "
      <> show (qualifiedName name)
      <> " "
      <> show (qualifiedClassName name)
      <> " "
      <> show (qualifiedConfigName name)

-- | A free function's workflow name.
newQualifiedWorkflowName :: Text -> QualifiedWorkflowName
newQualifiedWorkflowName workflowName = QualifiedWorkflowName workflowName Nothing Nothing

-- | A class-bound workflow's name, with no configured instance. An empty class
-- is a free function's name.
methodQualifiedWorkflowName :: Text -> Text -> QualifiedWorkflowName
methodQualifiedWorkflowName workflowName className =
  QualifiedWorkflowName workflowName (present className) Nothing

-- | A configured instance's name. An empty config is a method's name.
instanceQualifiedWorkflowName :: Text -> Text -> Text -> QualifiedWorkflowName
instanceQualifiedWorkflowName workflowName className configName =
  QualifiedWorkflowName workflowName (present className) (present configName)

-- | Rebuild a name from a status row's columns, treating @NULL@ and @''@ alike.
qualifiedWorkflowNameFromRow :: Text -> Maybe Text -> Maybe Text -> QualifiedWorkflowName
qualifiedWorkflowNameFromRow workflowName className configName =
  QualifiedWorkflowName workflowName (className >>= present) (configName >>= present)

-- | @Some@ unless empty, the one spelling of absence a name holds.
present :: Text -> Maybe Text
present value = if Text.null value then Nothing else Just value

-- | The workflow's bare name, without its class or config.
qualifiedName :: QualifiedWorkflowName -> Text
qualifiedName (QualifiedWorkflowName workflowName _ _) = workflowName

-- | The class a method workflow belongs to; 'Nothing' for a free function.
qualifiedClassName :: QualifiedWorkflowName -> Maybe Text
qualifiedClassName (QualifiedWorkflowName _ className _) = className

-- | The configured instance this name is bound to; 'Nothing' unless
-- instance-bound.
qualifiedConfigName :: QualifiedWorkflowName -> Maybe Text
qualifiedConfigName (QualifiedWorkflowName _ _ configName) = configName

-- | The name's stable external spelling, for people to read: @name@,
-- @name/class@ or @name/class/config@. A config with no class keeps its place
-- as @name//config@, so it is never mistaken for a class.
renderQualifiedWorkflowName :: QualifiedWorkflowName -> Text
renderQualifiedWorkflowName name =
  case (qualifiedClassName name, qualifiedConfigName name) of
    (Just className, Just configName) ->
      qualifiedName name <> "/" <> className <> "/" <> configName
    (Just className, Nothing) -> qualifiedName name <> "/" <> className
    (Nothing, Just configName) -> qualifiedName name <> "//" <> configName
    (Nothing, Nothing) -> qualifiedName name

-- | Rust's derived serde shape (@name@/@class_name@/@config_name@), so a
-- recorded error carrying a name decodes back to the name on any SDK. A
-- missing or empty class or config reads as absent.
instance ToJSON QualifiedWorkflowName where
  toJSON name =
    object
      [ "name" .= qualifiedName name,
        "class_name" .= qualifiedClassName name,
        "config_name" .= qualifiedConfigName name
      ]

instance FromJSON QualifiedWorkflowName where
  parseJSON = withObject "QualifiedWorkflowName" $ \fields ->
    QualifiedWorkflowName
      <$> fields .: "name"
      <*> fmap (>>= present) (fields .:? "class_name" .!= Nothing)
      <*> fmap (>>= present) (fields .:? "config_name" .!= Nothing)

-- | A row of @workflow_status@. Mirrors Rust @WorkflowRecord@: shaped like
-- the row, not like the domain — fields mirror columns one for one,
-- including their nullability. Every payload field holds encoded text; the
-- @serialization@ column records which format it is in.
data WorkflowRecord = WorkflowRecord
  { workflowRecordId                 :: WorkflowId,
    workflowRecordStatus             :: WorkflowStatus,
    workflowRecordName               :: Maybe Text,
    workflowRecordClassName          :: Maybe Text,
    workflowRecordConfigName         :: Maybe Text,
    workflowRecordInput              :: Maybe Text,
    workflowRecordOutput             :: Maybe Text,
    workflowRecordError              :: Maybe Text,
    workflowRecordSerialization      :: Maybe Text,
    workflowRecordExecutorId         :: Maybe Text,
    workflowRecordAppVersion         :: Maybe Text,
    workflowRecordRecoveryAttempts   :: Int64,
    workflowRecordQueueName          :: Maybe Text,
    workflowRecordCreatedAt          :: Timestamp,
    workflowRecordUpdatedAt          :: Timestamp,
    workflowRecordStartedAt          :: Maybe Timestamp,
    workflowRecordCompletedAt        :: Maybe Timestamp,
    workflowRecordForkedFrom         :: Maybe WorkflowId,
    workflowRecordParentWorkflowId   :: Maybe WorkflowId,
    workflowRecordWasForkedFrom      :: Bool,
    workflowRecordOwnerXid           :: Maybe Text,
    workflowRecordCreatorXid         :: Maybe Text,
    workflowRecordAppId              :: Maybe Text,
    workflowRecordAuthenticatedUser  :: Maybe Text,
    workflowRecordAuthenticatedRoles :: [Text],
    workflowRecordAssumedRole        :: Maybe Text,
    workflowRecordRequest            :: Maybe Text,
    workflowRecordAppName            :: Maybe Text,
    workflowRecordDeduplicationId    :: Maybe Text,
    workflowRecordPriority           :: Int32,
    workflowRecordQueuePartitionKey  :: Maybe Text,
    workflowRecordRateLimited        :: Bool,
    workflowRecordScheduleName       :: Maybe Text,
    workflowRecordTimeout            :: Maybe Duration,
    workflowRecordDeadline           :: Maybe Timestamp,
    workflowRecordDelayUntil         :: Maybe Timestamp,
    workflowRecordDebounceDeadline   :: Maybe Timestamp,
    workflowRecordIsDebounced        :: Bool,
    workflowRecordAttributes         :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | The name the row's workflow runs under, if it names one: an absent or
-- empty name is no name, as empty spells absence on rows written elsewhere.
-- Mirrors Rust @WorkflowRecord::qualified_name@.
workflowRecordQualifiedName :: WorkflowRecord -> Maybe QualifiedWorkflowName
workflowRecordQualifiedName row = case row.workflowRecordName of
  Nothing -> Nothing
  Just "" -> Nothing
  Just name -> Just (qualifiedWorkflowNameFromRow name row.workflowRecordClassName row.workflowRecordConfigName)

-- | The step names the engine records for its own operations. Stored
-- contract: each lands in @operation_outputs.function_name@, where a replay
-- compares it. Mirrors Rust @step_names@.
sleepStepName :: Text
sleepStepName = "DBOS.sleep"

-- | The step name @recv@ records. A cross-SDK constant.
recvStepName :: Text
recvStepName = "DBOS.recv"

-- | What a patch marker's step name starts with: the marker for the patch
-- named @v2@ is recorded as @DBOS.patch-v2@. A marker records that an
-- execution took a patch's new path: a row with this name and nothing else
-- at the position the patch was reached at, which is what a replay looks
-- for there. Mirrors Rust @step_names::PATCH_PREFIX@.
patchMarkerPrefix :: Text
patchMarkerPrefix = "DBOS.patch-"

-- | The marker step name for a patch of this name.
patchMarkerName :: Text -> Text
patchMarkerName name = patchMarkerPrefix <> name

-- | Whether a partial update touches a field. The third state a plain
-- 'Maybe' cannot carry: for a nullable column, "leave it alone" and "set it
-- to NULL" are different requests. Mirrors Rust @Change@.
data Change a
  = Leave
  | Set a
  deriving stock (Eq, Show)

-- | Leaves the field alone, so a record update narrows rather than widens.
-- Hand-written because deriving would demand @a@ be empty, which says
-- nothing here. Mirrors @Change::default@.
defaultChange :: Change a
defaultChange = Leave

-- | The value to store, if this changes anything. Mirrors @Change::set@.
changeSet :: Change a -> Maybe a
changeSet change =
  case change of
    Set value -> Just value
    Leave     -> Nothing

-- | Whether this leaves the field alone. Mirrors @Change::is_leave@.
changeIsLeave :: Change a -> Bool
changeIsLeave change =
  case change of
    Leave -> True
    Set _ -> False

-- | @Submission@ was deleted with the creator-token rewrite, as in Rust:
-- the conflict arm writes nothing and every start is judged by its
-- creator token alone, so no submission kind claims anymore.

-- | The result of trying to record a workflow's final outcome. Mirrors Rust
-- @OutcomeWrite@: losing the race is not an error.
data OutcomeWrite
  = Recorded
  | AlreadyFinished
  deriving stock (Eq, Show)

-- | What a start or an enqueue does when its workflow id already names a
-- workflow. The id is an idempotency key, so the default joins: the caller
-- gets a handle to the workflow already there and its own input is
-- discarded. 'Reject' is for an id that must be new, such as one derived
-- from a payment that may only be processed once. Only another caller's
-- workflow counts: a start that retries after its first attempt's commit
-- was lost finds its own row, and is neither joined nor refused. Mirrors
-- Rust @WorkflowIdReusePolicy@ (no serde there, so none here either).
data WorkflowIdReusePolicy
  = -- | Hand back a handle to the workflow that already has the id.
    WorkflowIdReturnExisting
  | -- | Refuse the start with 'WorkflowIdInUse', whatever the existing
    -- workflow's status, writing nothing. Only for an id the caller chose:
    -- a start or an enqueue that names none is refused.
    --
    -- The constructors carry the documented collision deviation: the queue
    -- deduplication policy ('DuplicationPolicy') already owns 'Reject' and
    -- 'ReturnExisting', so these spell the domain out rather than
    -- colliding with it.
    WorkflowIdReject
  deriving stock (Eq, Show)

-- | When a delayed workflow should become eligible to run. A sum type
-- because the two forms are alternatives, not options. Mirrors Rust
-- @WorkflowDelay@.
data WorkflowDelay
  = DelayFor Duration
  | DelayUntil Timestamp
  deriving stock (Eq, Show)

-- | When a step ran, start and finish together. A pair because the database
-- records completed steps; a start with no finish yields no duration.
-- Mirrors Rust @StepTiming@.
data StepTiming = StepTiming
  { stepTimingStartedAt   :: Timestamp,
    stepTimingCompletedAt :: Timestamp
  }
  deriving stock (Eq, Show)

-- | How many workflows a queue may start per window. One value rather than
-- two 'Maybe's: a limit with no window is unenforceable. Mirrors Rust
-- @RateLimit@.
data RateLimit = RateLimit
  { rateLimitLimit  :: Int32,
    rateLimitPeriod :: Duration
  }
  deriving stock (Eq, Show)

-- | Whether a name is usable as an application name: 3 to 256 characters of
-- lowercase letters, digits, dashes and underscores. The length is in bytes,
-- which is characters here because nothing outside ASCII passes. Mirrors
-- @is_valid_application_name@.
isValidApplicationName :: Text -> Bool
isValidApplicationName name =
  Text.length name >= 3
    && Text.length name <= 256
    && Text.all validChar name
  where
    -- 'isDigit' alone would admit Unicode decimal digits; conjoining
    -- 'isAscii' keeps the oracle's ASCII-only rule.
    validChar c =
      isAsciiLower c
        || (isDigit c && isAscii c)
        || c == '-'
        || c == '_'

-- | An application name the oracle would accept: 3 to 256 characters of
-- lowercase letters, digits, dashes and underscores. Opaque — the constructor
-- is not exported, so only 'parseApplicationName' builds one and a name a
-- rename would refuse cannot reach the API at all. Rust applies the same
-- predicate at its one validating entry point (@rename_application@,
-- @sysdb/postgres.rs:7338@); its type there is a @String@, so for Rust it
-- stays a runtime refusal. See ADR-0037.
newtype ApplicationName = ApplicationName Text
  deriving stock (Eq, Show)

-- | The stored text of a name that could be built: a total inverse of
-- 'parseApplicationName' over the values that can exist.
renderApplicationName :: ApplicationName -> Text
renderApplicationName (ApplicationName name) = name

-- | Checks a candidate against 'isValidApplicationName' and, on success, is
-- the only way to build an 'ApplicationName'. Refuses on the oracle's
-- @new_name@ field with its message verbatim (which says 30 where the rule
-- allows 256).
parseApplicationName :: Text -> Either Error ApplicationName
parseApplicationName name
  | isValidApplicationName name = Right (ApplicationName name)
  | otherwise =
      Left
        ( invalidInput
            "new_name"
            "must be 3 to 30 characters of lowercase letters, digits, dashes and underscores"
        )

-- | Which rows a rename moves. A sum type rather than a name plus a flag:
-- naming no application while adopting nothing selects no rows at all.
-- Mirrors Rust @RenameFrom@.
data RenameFrom
  = RenameApplication Text
  | RenameApplicationAndUnclaimed Text
  | RenameUnclaimed
  deriving stock (Eq, Show)

-- | The application being renamed, if the source names one. Mirrors
-- @RenameFrom::application@. Spelled @renameFromApplication@ (not
-- @renameApplication@): the class below takes the single-word camelCase
-- name for the engine operation, so the accessor keeps the type name.
renameFromApplication :: RenameFrom -> Maybe Text
renameFromApplication source =
  case source of
    RenameApplication name             -> Just name
    RenameApplicationAndUnclaimed name -> Just name
    RenameUnclaimed                    -> Nothing

-- | The batch size every implementation defaults to.
defaultRenameBatchSize :: Word32
defaultRenameBatchSize = 10000

-- | How a rename moves the rows that do not move atomically. Mirrors Rust
-- @RenameBatching@: terminal workflows and their steps may lag the rest.
data RenameBatching
  = Unbatched
  | Batched Word32
  deriving stock (Eq, Show)

-- | Batched at the shared default. Mirrors @RenameBatching::default@.
defaultRenameBatching :: RenameBatching
defaultRenameBatching = Batched defaultRenameBatchSize

-- | What a rename moved, by table. Mirrors Rust @ApplicationRowCounts@.
data ApplicationRowCounts = ApplicationRowCounts
  { rowCountQueues    :: Word64,
    rowCountSchedules :: Word64,
    rowCountVersions  :: Word64,
    rowCountWorkflows :: Word64,
    rowCountSteps     :: Word64
  }
  deriving stock (Eq, Show)

-- | No rows moved. Mirrors @ApplicationRowCounts::default@.
zeroRowCounts :: ApplicationRowCounts
zeroRowCounts = ApplicationRowCounts 0 0 0 0 0

-- | What registering a queue that already exists should do to it. Never its
-- owner, which moves only by rename. Mirrors Rust @OnExistingQueue@.
data OnExistingQueue
  = UpdateExisting
  | LeaveExisting
  deriving stock (Eq, Show)

-- | Rust-specific persisted step names for sends, streams, events, children,
-- selections, management calls and schedules. They are replay names rather
-- than cross-SDK wire fields. Mirrors Rust @step_names@.
sendStepName :: Text
sendStepName = "DBOS.send"

sendBulkStepName :: Text
sendBulkStepName = "DBOS.sendBulk"

writeStreamStepName :: Text
writeStreamStepName = "DBOS.writeStream"

closeStreamStepName :: Text
closeStreamStepName = "DBOS.closeStream"

-- | The step name a workflow's stream read records, one step per value it
-- delivers. The oracle's single-value read (@DBOS.readStreamValue@) is
-- deliberately not ported; see ADR-0034.
readStreamStepName :: Text
readStreamStepName = "DBOS.readStream"

setEventStepName :: Text
setEventStepName = "DBOS.setEvent"

getEventStepName :: Text
getEventStepName = "DBOS.getEvent"

getResultStepName :: Text
getResultStepName = "DBOS.getResult"

selectStepName :: Text
selectStepName = "DBOS.selectWorkflow"

selectStepStepName :: Text
selectStepStepName = "DBOS.selectStep"

debounceStepName :: Text
debounceStepName = "DBOS.debounceDelayedWorkflow"

cancelStepName :: Text
cancelStepName = "DBOS.cancelWorkflow"

resumeStepName :: Text
resumeStepName = "DBOS.resumeWorkflow"

deleteStepName :: Text
deleteStepName = "DBOS.deleteWorkflow"

forkStepName :: Text
forkStepName = "DBOS.forkWorkflow"

rewindStepName :: Text
rewindStepName = "DBOS.rewindWorkflow"

setWorkflowDelayStepName :: Text
setWorkflowDelayStepName = "DBOS.setWorkflowDelay"

updateWorkflowAttributesStepName :: Text
updateWorkflowAttributesStepName = "DBOS.updateWorkflowAttributes"

listWorkflowsStepName :: Text
listWorkflowsStepName = "DBOS.listWorkflows"

listStepsStepName :: Text
listStepsStepName = "DBOS.listWorkflowSteps"

createScheduleStepName :: Text
createScheduleStepName = "DBOS.createSchedule"

upsertScheduleStepName :: Text
upsertScheduleStepName = "DBOS.upsertSchedule"

getScheduleStepName :: Text
getScheduleStepName = "DBOS.getSchedule"

listSchedulesStepName :: Text
listSchedulesStepName = "DBOS.listSchedules"

updateScheduleStepName :: Text
updateScheduleStepName = "DBOS.updateSchedule"

pauseScheduleStepName :: Text
pauseScheduleStepName = "DBOS.pauseSchedule"

resumeScheduleStepName :: Text
resumeScheduleStepName = "DBOS.resumeSchedule"

deleteScheduleStepName :: Text
deleteScheduleStepName = "DBOS.deleteSchedule"

-- | The closing sentinel of a stream, stored JSON-encoded like every value
-- so the column holds one format and other implementations read our closes.
-- Mirrors Rust @STREAM_CLOSED@, whose quotes are the JSON encoding of the
-- string (Python stores the same bytes through its portable serializer).
streamClosedSentinel :: Text
streamClosedSentinel = "\"__DBOS_STREAM_CLOSED__\""

-- | The one payload tag this port writes. Portable JSON is plain JSON: the
-- cross-SDK wire format shared with Python and TypeScript. Every payload
-- column (inputs, results, errors, events, messages, streams) is tagged with
-- it; legacy @rust_serde@ rows stay readable as native JSON.
portableJsonSerialization :: Text
portableJsonSerialization = "portable_json"

-- | Whether a stream row's @(value, serialization)@ pair is the close mark.
-- The one recognizer for the pair, so the two columns cannot be compared
-- apart. Mirrors Rust @is_stream_closed@ (@sysdb/mod.rs:49@).
isStreamClosed :: Text -> Maybe Text -> Bool
isStreamClosed value serialization =
  value == streamClosedSentinel && serialization == Just portableJsonSerialization

-- | How many polling reads may run at once against a system database's
-- pool. Every wait loops re-querying the database, and each pass takes a
-- connection: uncapped, enough waiters empty the pool and starve the
-- control plane. Mirrors Rust @PollingConcurrency@.
data PollingConcurrency
  = -- | Half the pool, and at least one: the half leaves the other half
    -- for the control plane, and the minimum matters at one connection,
    -- where half is zero — a cap of zero would not be a small budget but a
    -- permanent block.
    PollingDefault
  | -- | No cap.
    PollingUnlimited
  | -- | At most this many: above the pool size is the caller's business.
    -- Built only through 'pollingAtMost', so a zero cap cannot be written.
    PollingAtMost Word32
  deriving stock (Eq, Show)

-- | The bounded case, refusing zero the way @NonZeroU32@ does: a zero cap
-- cannot be written, so 'PollingUnlimited' is the only way to say no cap.
pollingAtMost :: Word32 -> Maybe PollingConcurrency
pollingAtMost 0 = Nothing
pollingAtMost cap = Just (PollingAtMost cap)

-- | The permits a cap of this size takes, for a pool of @poolSize@
-- connections. No cap is a permit count nothing will exhaust rather than
-- an absent semaphore, so a handle holds one unconditional counter with no
-- branch on the acquire path. Haskell's inexhaustible count is 'maxBound',
-- where Rust uses @Semaphore::MAX_PERMITS@.
pollingPermits :: PollingConcurrency -> Word32 -> Int
pollingPermits PollingDefault poolSize = max 1 (fromIntegral poolSize `div` 2)
pollingPermits PollingUnlimited _ = maxBound
pollingPermits (PollingAtMost cap) _ = fromIntegral cap

-- | Cap on the partitioned-dequeue sweep. Mirrors
-- @PARTITIONED_DEQUEUE_SWEEP_CAP@.
dequeueSweepCap :: Word32
dequeueSweepCap = 8192

-- | Partitions claimed per transaction of a partitioned sweep. One short
-- transaction per batch, so a sweep holds at most a batch's locks, and only
-- while it claims that batch. Mirrors @partition_batch_size@.
partitionSweepBatchSize :: Word32
partitionSweepBatchSize = 64


-- | A queue as the registry holds it. Periods are fractional seconds in the
-- schema, read through 'durationFromSecs'. Mirrors Rust @QueueRecord@.
data QueueRecord = QueueRecord
  { queueRecordName                       :: Text,
    queueRecordConcurrency                :: Maybe Int,
    queueRecordWorkerConcurrency          :: Maybe Int,
    queueRecordRateLimit                  :: Maybe RateLimit,
    queueRecordPriorityEnabled            :: Bool,
    queueRecordPartitionQueue             :: Bool,
    queueRecordPartitionConcurrency       :: Maybe Int,
    queueRecordPartitionWorkerConcurrency :: Maybe Int,
    queueRecordPartitionRateLimit         :: Maybe RateLimit,
    queueRecordPollingInterval            :: Duration,
    queueRecordAppName                    :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Whether any per-partition limit is set, which is what partitions a
-- queue. Mirrors @QueueRecord::has_partition_limits@.
queueHasPartitionLimits :: QueueRecord -> Bool
queueHasPartitionLimits record =
  case record of
    QueueRecord {queueRecordPartitionConcurrency = Just _, queueRecordPartitionWorkerConcurrency = _, queueRecordPartitionRateLimit = _} -> True
    QueueRecord {queueRecordPartitionConcurrency = _, queueRecordPartitionWorkerConcurrency = Just _, queueRecordPartitionRateLimit = _} -> True
    QueueRecord {queueRecordPartitionConcurrency = _, queueRecordPartitionWorkerConcurrency = _, queueRecordPartitionRateLimit = Just _} -> True
    _                                                                                                                                    -> False

-- | A row written with the deprecated flag and no per-partition limits.
-- Mirrors @QueueRecord::is_legacy_partitioned@.
queueIsLegacyPartitioned :: QueueRecord -> Bool
queueIsLegacyPartitioned record =
  record.queueRecordPartitionQueue && not (queueHasPartitionLimits record)

-- | What a queue registration found and left: the row there before, read
-- under the registration's own lock, and the row as the registration left
-- it — what was written, or, under @LeaveExisting@, what was stored.
-- Mirrors Rust @UpsertedQueue@.
data UpsertedQueue = UpsertedQueue
  { upsertedBefore :: Maybe QueueRecord,
    upsertedAfter  :: QueueRecord
  }
  deriving stock (Eq, Show)

-- | Whether a registration created its queue rather than finding one.
-- Mirrors Rust @UpsertedQueue::created@.
upsertedCreated :: UpsertedQueue -> Bool
upsertedCreated = isNothing . (.upsertedBefore)

-- | What a queue update replaced and wrote: the row the update read under
-- its own lock, and the row as written. Handed to the caller beside the
-- row it replaced so the caller can judge the transition. Mirrors Rust
-- @UpdatedQueue@.
data UpdatedQueue = UpdatedQueue
  { updatedBefore :: QueueRecord,
    updatedAfter  :: QueueRecord
  }
  deriving stock (Eq, Show)
-- | What one claim from a queue took, and why it took nothing if it did.
-- Mirrors Rust @Dequeued@.
data Dequeued = Dequeued
  { dequeuedWorkflowIds :: [WorkflowId],
    dequeuedStoppedBy   :: Maybe DequeueStop
  }
  deriving stock (Eq, Show)

-- | The limit that left a claim no room to start anything. The first
-- limit, in the order the claim checks them, whose remaining room came to
-- zero: worker concurrency, then the rate limits, then the concurrency
-- limits, the queue-wide one ahead of the per-partition one at each step.
-- A held advisory lock is not contention: the claim reports it and the
-- poller moves on at the usual interval with no backoff. Constructor
-- prefixes are the port's collision deviation (@RateLimit@ is taken).
-- Mirrors Rust @DequeueStop@.
data DequeueStop
  = DequeueStopWorkerConcurrency
  | DequeueStopPartitionWorkerConcurrency
  | DequeueStopRateLimit
  | DequeueStopPartitionRateLimit
  | DequeueStopConcurrency
  | DequeueStopPartitionConcurrency
  | DequeueStopClaimLock
  | DequeueStopPartitionClaimLock
  deriving stock (Eq, Show)

-- | Whether the limit is counted across the whole queue, whichever
-- partition was claimed from. Such a limit leaves every other partition
-- just as full, so a caller walking the partitions one at a time can end
-- the walk on it rather than paying a claim per partition to learn the
-- same thing. A per-partition limit says nothing about the next key.
-- Mirrors @DequeueStop::spans_partitions@.
spansPartitions :: DequeueStop -> Bool
spansPartitions stop = case stop of
  DequeueStopWorkerConcurrency -> True
  DequeueStopRateLimit -> True
  DequeueStopConcurrency -> True
  DequeueStopClaimLock -> True
  DequeueStopPartitionWorkerConcurrency -> False
  DequeueStopPartitionRateLimit -> False
  DequeueStopPartitionConcurrency -> False
  DequeueStopPartitionClaimLock -> False

-- | A queue to register, as the caller supplies it. Separate from
-- 'QueueRecord' because registering does not require an owner. Mirrors Rust
-- @NewQueue@.
data NewQueue = NewQueue
  { newQueueName                       :: Text,
    newQueueConcurrency                :: Maybe Int,
    newQueueWorkerConcurrency          :: Maybe Int,
    newQueueRateLimit                  :: Maybe RateLimit,
    newQueuePriorityEnabled            :: Bool,
    newQueuePartitionQueue             :: Bool,
    newQueuePartitionConcurrency       :: Maybe Int,
    newQueuePartitionWorkerConcurrency :: Maybe Int,
    newQueuePartitionRateLimit         :: Maybe RateLimit,
    newQueuePollingInterval            :: Duration,
    newQueueAppName                    :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | A queue with no limits, polling once a second. Mirrors @NewQueue::new@.
newQueue :: Text -> NewQueue
newQueue name =
  NewQueue
    { newQueueName = name,
      newQueueConcurrency = Nothing,
      newQueueWorkerConcurrency = Nothing,
      newQueueRateLimit = Nothing,
      newQueuePriorityEnabled = False,
      newQueuePartitionQueue = False,
      newQueuePartitionConcurrency = Nothing,
      newQueuePartitionWorkerConcurrency = Nothing,
      newQueuePartitionRateLimit = Nothing,
      newQueuePollingInterval = secondsDuration 1,
      newQueueAppName = Nothing
    }

-- | The fields of a registered queue that a partial update may change.
-- Ownership is not here: a queue changes hands only through a rename.
-- Mirrors Rust @QueueUpdate@.
data QueueUpdate = QueueUpdate
  { queueUpdateConcurrency                :: Change (Maybe Int),
    queueUpdateWorkerConcurrency          :: Change (Maybe Int),
    queueUpdateRateLimit                  :: Change (Maybe RateLimit),
    queueUpdatePriorityEnabled            :: Change Bool,
    queueUpdatePartitionQueue             :: Change Bool,
    queueUpdatePartitionConcurrency       :: Change (Maybe Int),
    queueUpdatePartitionWorkerConcurrency :: Change (Maybe Int),
    queueUpdatePartitionRateLimit         :: Change (Maybe RateLimit),
    queueUpdatePollingInterval            :: Change Duration
  }
  deriving stock (Eq, Show)

-- | An update that changes nothing. Mirrors @QueueUpdate::default@.
defaultQueueUpdate :: QueueUpdate
defaultQueueUpdate =
  QueueUpdate
    { queueUpdateConcurrency = Leave,
      queueUpdateWorkerConcurrency = Leave,
      queueUpdateRateLimit = Leave,
      queueUpdatePriorityEnabled = Leave,
      queueUpdatePartitionQueue = Leave,
      queueUpdatePartitionConcurrency = Leave,
      queueUpdatePartitionWorkerConcurrency = Leave,
      queueUpdatePartitionRateLimit = Leave,
      queueUpdatePollingInterval = Leave
    }

-- | Whether this would change nothing. Mirrors @QueueUpdate::is_empty@.
isQueueUpdateEmpty :: QueueUpdate -> Bool
isQueueUpdateEmpty update =
  changeIsLeave update.queueUpdateConcurrency
    && changeIsLeave update.queueUpdateWorkerConcurrency
    && changeIsLeave update.queueUpdateRateLimit
    && changeIsLeave update.queueUpdatePriorityEnabled
    && changeIsLeave update.queueUpdatePartitionQueue
    && changeIsLeave update.queueUpdatePartitionConcurrency
    && changeIsLeave update.queueUpdatePartitionWorkerConcurrency
    && changeIsLeave update.queueUpdatePartitionRateLimit
    && changeIsLeave update.queueUpdatePollingInterval

-- | This update applied to a record, giving the row as it would be after
-- the write. The flag follows the limits, so the merged row carries the
-- flag the write will store. Mirrors @QueueUpdate::apply_to@.
applyQueueUpdate :: QueueUpdate -> QueueRecord -> QueueRecord
applyQueueUpdate update record =
  record
    { queueRecordConcurrency = fromChange update.queueUpdateConcurrency record.queueRecordConcurrency,
      queueRecordWorkerConcurrency = fromChange update.queueUpdateWorkerConcurrency record.queueRecordWorkerConcurrency,
      queueRecordRateLimit = fromChange update.queueUpdateRateLimit record.queueRecordRateLimit,
      queueRecordPriorityEnabled = fromChange update.queueUpdatePriorityEnabled record.queueRecordPriorityEnabled,
      queueRecordPartitionQueue = mergedPartitionQueue,
      queueRecordPartitionConcurrency = mergedPartitionConcurrency,
      queueRecordPartitionWorkerConcurrency = mergedPartitionWorkerConcurrency,
      queueRecordPartitionRateLimit = mergedPartitionRateLimit,
      queueRecordPollingInterval = fromChange update.queueUpdatePollingInterval record.queueRecordPollingInterval
    }
  where
    fromChange change stored = fromMaybe stored (changeSet change)
    mergedPartitionConcurrency = fromChange update.queueUpdatePartitionConcurrency record.queueRecordPartitionConcurrency
    mergedPartitionWorkerConcurrency = fromChange update.queueUpdatePartitionWorkerConcurrency record.queueRecordPartitionWorkerConcurrency
    mergedPartitionRateLimit = fromChange update.queueUpdatePartitionRateLimit record.queueRecordPartitionRateLimit
    mergedPartitionQueue = case changeSet update.queueUpdatePartitionQueue of
      Just flag -> flag
      Nothing
        | changeIsLeave update.queueUpdatePartitionConcurrency
            && changeIsLeave update.queueUpdatePartitionWorkerConcurrency
            && changeIsLeave update.queueUpdatePartitionRateLimit ->
            record.queueRecordPartitionQueue
        | otherwise ->
            isJust mergedPartitionConcurrency
              || isJust mergedPartitionWorkerConcurrency
              || isJust mergedPartitionRateLimit

-- | Whether a schedule fires. Pausing keeps the row and the last firing, so
-- resuming picks up where it left off. Stored uppercase, like
-- 'WorkflowStatus'. Mirrors Rust @ScheduleStatus@.
data ScheduleStatus
  = Active
  | Paused
  deriving stock (Eq, Show)

-- | The stored spelling.
scheduleStatusText :: ScheduleStatus -> Text
scheduleStatusText status =
  case status of
    Active -> "ACTIVE"
    Paused -> "PAUSED"

-- | Parses a stored value, or 'Nothing' for anything unrecognised — a
-- status written by a newer implementation must report, not guess. Mirrors
-- @ScheduleStatus::parse@.
parseScheduleStatus :: Text -> Maybe ScheduleStatus
parseScheduleStatus raw =
  case raw of
    "ACTIVE" -> Just Active
    "PAUSED" -> Just Paused
    _        -> Nothing

-- | A registered schedule, as stored: a definition (expression, workflow,
-- context, queue) plus runtime state (status, last firing). Mirrors Rust
-- @ScheduleRecord@.
data ScheduleRecord = ScheduleRecord
  { scheduleRecordId                :: Text,
    scheduleRecordName              :: Text,
    scheduleRecordWorkflowName      :: Text,
    scheduleRecordWorkflowClassName :: Maybe Text,
    scheduleRecordExpression        :: Text,
    scheduleRecordStatus            :: ScheduleStatus,
    scheduleRecordContext           :: Text,
    scheduleRecordLastFiredAt       :: Maybe Timestamp,
    scheduleRecordAutomaticBackfill :: Bool,
    scheduleRecordCronTimezone      :: Maybe Text,
    scheduleRecordQueueName         :: Maybe Text,
    scheduleRecordAppName           :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | A schedule to register, as the caller supplies it. Mirrors Rust
-- @NewSchedule@.
data NewSchedule = NewSchedule
  { newScheduleId                :: Maybe Text,
    newScheduleName              :: Text,
    newScheduleWorkflowName      :: Text,
    newScheduleWorkflowClassName :: Maybe Text,
    newScheduleExpression        :: Text,
    newScheduleStatus            :: ScheduleStatus,
    newScheduleContext           :: Text,
    newScheduleLastFiredAt       :: Maybe Timestamp,
    newScheduleAutomaticBackfill :: Bool,
    newScheduleCronTimezone      :: Maybe Text,
    newScheduleQueueName         :: Maybe Text,
    newScheduleAppName           :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | An active schedule with no context. Mirrors @NewSchedule::new@.
newSchedule :: Text -> Text -> Text -> NewSchedule
newSchedule name workflow expression =
  NewSchedule
    { newScheduleId = Nothing,
      newScheduleName = name,
      newScheduleWorkflowName = workflow,
      newScheduleWorkflowClassName = Nothing,
      newScheduleExpression = expression,
      newScheduleStatus = Active,
      newScheduleContext = "null",
      newScheduleLastFiredAt = Nothing,
      newScheduleAutomaticBackfill = False,
      newScheduleCronTimezone = Nothing,
      newScheduleQueueName = Nothing,
      newScheduleAppName = Nothing
    }

-- | The fields of a registered schedule that a partial update may change:
-- definition only, never identity, status or last firing. Mirrors Rust
-- @ScheduleUpdate@.
data ScheduleUpdate = ScheduleUpdate
  { scheduleUpdateExpression        :: Change Text,
    scheduleUpdateContext           :: Change Text,
    scheduleUpdateAutomaticBackfill :: Change Bool,
    scheduleUpdateCronTimezone      :: Change (Maybe Text),
    scheduleUpdateQueueName         :: Change (Maybe Text)
  }
  deriving stock (Eq, Show)

-- | An update that changes nothing. Mirrors @ScheduleUpdate::default@.
defaultScheduleUpdate :: ScheduleUpdate
defaultScheduleUpdate =
  ScheduleUpdate
    { scheduleUpdateExpression = Leave,
      scheduleUpdateContext = Leave,
      scheduleUpdateAutomaticBackfill = Leave,
      scheduleUpdateCronTimezone = Leave,
      scheduleUpdateQueueName = Leave
    }

-- | Whether this would change nothing. Mirrors @ScheduleUpdate::is_empty@.
isScheduleUpdateEmpty :: ScheduleUpdate -> Bool
isScheduleUpdateEmpty update =
  changeIsLeave update.scheduleUpdateExpression
    && changeIsLeave update.scheduleUpdateContext
    && changeIsLeave update.scheduleUpdateAutomaticBackfill
    && changeIsLeave update.scheduleUpdateCronTimezone
    && changeIsLeave update.scheduleUpdateQueueName

-- | Which applications' rows a query covers. 'Unset' lets the query decide;
-- 'AnyApplication' is the operator's cross-application view; 'Named' names
-- applications plus the unclaimed rows. Mirrors Rust @AppScope@, whose
-- @Any@ case carries the prefix here (constructor-prefix deviation,
-- ADR-0024).
data AppScope
  = Unset
  | AnyApplication
  | Named [Text]
  deriving stock (Eq, Show)

-- | Which workflows to list, and how much of each to load. Every field is a
-- narrowing, and the default narrows nothing. Mirrors Rust @WorkflowFilter@.
data WorkflowFilter = WorkflowFilter
  { workflowFilterWorkflowIds         :: [Text],
    workflowFilterWorkflowIdPrefixes  :: [Text],
    workflowFilterAppScope            :: AppScope,
    workflowFilterNames               :: [Text],
    workflowFilterClassNames          :: [Text],
    workflowFilterConfigNames         :: [Text],
    workflowFilterStatus              :: [WorkflowStatus],
    workflowFilterAppVersions         :: [Text],
    workflowFilterExecutorIds         :: [Text],
    workflowFilterAuthenticatedUsers  :: [Text],
    workflowFilterQueueNames          :: [Text],
    workflowFilterQueuesOnly          :: Bool,
    workflowFilterScheduleNames       :: [Text],
    workflowFilterDeduplicationIds    :: [Text],
    workflowFilterIsDebounced         :: Maybe Bool,
    workflowFilterParentWorkflowIds   :: [Text],
    workflowFilterHasParent           :: Maybe Bool,
    workflowFilterForkedFrom          :: [Text],
    -- | Whether the workflow is itself a fork, i.e. whether it has a
    -- @forked_from@. Mirrors Rust @is_fork@.
    workflowFilterIsFork            :: Maybe Bool,
    workflowFilterWasForkedFrom       :: Maybe Bool,
    workflowFilterCreatedAfter        :: Maybe Timestamp,
    workflowFilterCreatedBefore       :: Maybe Timestamp,
    workflowFilterCompletedAfter      :: Maybe Timestamp,
    workflowFilterCompletedBefore     :: Maybe Timestamp,
    workflowFilterStartedAfter        :: Maybe Timestamp,
    workflowFilterStartedBefore       :: Maybe Timestamp,
    workflowFilterAttributes          :: Maybe Text,
    workflowFilterLimit               :: Maybe Int64,
    workflowFilterOffset              :: Maybe Int64,
    workflowFilterSortDesc            :: Bool,
    workflowFilterLoadInput           :: Bool,
    workflowFilterLoadOutput          :: Bool
  }
  deriving stock (Eq, Show)

-- | Narrows nothing, and loads everything. Mirrors
-- @WorkflowFilter::default@.
defaultWorkflowFilter :: WorkflowFilter
defaultWorkflowFilter =
  WorkflowFilter
    { workflowFilterWorkflowIds = [],
      workflowFilterWorkflowIdPrefixes = [],
      workflowFilterAppScope = Unset,
      workflowFilterNames = [],
      workflowFilterClassNames = [],
      workflowFilterConfigNames = [],
      workflowFilterStatus = [],
      workflowFilterAppVersions = [],
      workflowFilterExecutorIds = [],
      workflowFilterAuthenticatedUsers = [],
      workflowFilterQueueNames = [],
      workflowFilterQueuesOnly = False,
      workflowFilterScheduleNames = [],
      workflowFilterDeduplicationIds = [],
      workflowFilterIsDebounced = Nothing,
      workflowFilterParentWorkflowIds = [],
      workflowFilterHasParent = Nothing,
      workflowFilterForkedFrom = [],
      workflowFilterIsFork = Nothing,
      workflowFilterWasForkedFrom = Nothing,
      workflowFilterCreatedAfter = Nothing,
      workflowFilterCreatedBefore = Nothing,
      workflowFilterCompletedAfter = Nothing,
      workflowFilterCompletedBefore = Nothing,
      workflowFilterStartedAfter = Nothing,
      workflowFilterStartedBefore = Nothing,
      workflowFilterAttributes = Nothing,
      workflowFilterLimit = Nothing,
      workflowFilterOffset = Nothing,
      workflowFilterSortDesc = False,
      workflowFilterLoadInput = True,
      workflowFilterLoadOutput = True
    }

-- | Which schedules a listing returns. Every field narrows; an empty filter
-- returns the table. Mirrors Rust @ScheduleFilter@.
data ScheduleFilter = ScheduleFilter
  { scheduleFilterStatuses      :: [ScheduleStatus],
    scheduleFilterWorkflowNames :: [Text],
    scheduleFilterNamePrefixes  :: [Text],
    scheduleFilterAppScope      :: AppScope
  }
  deriving stock (Eq, Show)

-- | Narrows nothing. Mirrors @ScheduleFilter::default@.
defaultScheduleFilter :: ScheduleFilter
defaultScheduleFilter =
  ScheduleFilter
    { scheduleFilterStatuses = [],
      scheduleFilterWorkflowNames = [],
      scheduleFilterNamePrefixes = [],
      scheduleFilterAppScope = Unset
    }

-- | A step's recorded result, as @operation_outputs@ holds it. The field
-- names do not match the column names: @step_id@ and @step_name@ are stored
-- in @function_id@ and @function_name@. Mirrors Rust @StepRecord@.
data StepRecord = StepRecord
  { stepRecordWorkflowId      :: WorkflowId,
    stepRecordStepId          :: Int32,
    stepRecordStepName        :: Text,
    stepRecordOutput          :: Maybe Text,
    stepRecordError           :: Maybe Text,
    stepRecordChildWorkflowId :: Maybe WorkflowId,
    stepRecordSerialization   :: Maybe Text,
    stepRecordStartedAt       :: Maybe Timestamp,
    stepRecordCompletedAt     :: Maybe Timestamp
  }
  deriving stock (Eq, Show)

-- | How a step or a workflow ended: with a value, or with an error. A sum
-- type because the two columns are independently nullable and a row carrying
-- both would be simultaneously successful and failed. Mirrors Rust
-- @Outcome@.
data Outcome
  = OutcomeOutput (Maybe Text)
  | OutcomeError Text
  deriving stock (Eq, Show)

-- | The terminal status this outcome puts a workflow in. Mirrors
-- @Outcome::status@.
outcomeStatus :: Outcome -> WorkflowStatus
outcomeStatus outcome =
  case outcome of
    OutcomeOutput _ -> Success
    OutcomeError _  -> Error

-- | The payload columns an outcome writes: a success carries output and no
-- error, a failure the reverse. Mirrors @Outcome::columns@.
outcomeColumns :: Outcome -> (Maybe Text, Maybe Text)
outcomeColumns outcome =
  case outcome of
    OutcomeOutput value -> (value, Nothing)
    OutcomeError message -> (Nothing, Just message)

-- | What an awaited workflow did. 'Nothing' output is a void return, which
-- is a success and not an absent result. Mirrors Rust @AwaitedOutcome@.
data AwaitedOutcome
  = AwaitedSucceeded {awaitedOutput :: Maybe Text, awaitedSerialization :: Maybe Text}
  | AwaitedFailed {awaitedError :: Text, awaitedSerialization :: Maybe Text}
  | AwaitedCancelled
  | AwaitedParked {awaitedRecoveryAttempts :: Int64}
  deriving stock (Eq, Show)

-- | An encoded payload and the format it is encoded in. Payloads cross this
-- boundary as opaque strings; the format travels with the value. Mirrors
-- Rust @EncodedValue@.
data EncodedValue = EncodedValue
  { encodedValue         :: Text,
    encodedSerialization :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | A key/value a workflow published, as @workflow_events@ holds it.
-- Mirrors Rust @EventRecord@.
data EventRecord = EventRecord
  { eventKey           :: Text,
    eventValue         :: Text,
    eventSerialization :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | One offset of a stream, read together with its producer's liveness.
-- Mirrors Rust @StreamRead@.
data StreamRead = StreamRead
  { streamStatus :: WorkflowStatus,
    streamValues  :: [EncodedValue]
  }
  deriving stock (Eq, Show)

-- | What a blocking stream read found. The close sentinel is returned in
-- 'Values'; only an empty final look reports 'Ended'. Mirrors Rust
-- @AwaitedStream@.
data AwaitedStream
  = Values [EncodedValue]
  | Ended
  | TimedOut
  deriving stock (Eq, Show)

-- | One entry of a workflow's stream, as @streams@ holds it. Mirrors Rust
-- @StreamRecord@.
data StreamRecord = StreamRecord
  { streamKey           :: Text,
    streamOffset        :: Int32,
    streamValue         :: Text,
    streamSerialization :: Maybe Text,
    streamStepId        :: Int32
  }
  deriving stock (Eq, Show)

-- | A message sent to a workflow, as @notifications@ holds it. Mirrors Rust
-- @NotificationRecord@.
data NotificationRecord = NotificationRecord
  { notificationRecordMessageUuid   :: Text,
    notificationRecordTopic         :: Maybe Text,
    notificationRecordMessage       :: Text,
    notificationRecordSerialization :: Maybe Text,
    notificationRecordCreatedAt     :: Timestamp,
    notificationRecordConsumed      :: Bool
  }
  deriving stock (Eq, Show)

-- | A registered version of the application. Mirrors Rust @VersionInfo@.
data VersionInfo = VersionInfo
  { versionInfoAppName :: Maybe Text,
    versionInfoId              :: Text,
    versionInfoName            :: Text,
    versionInfoTimestamp       :: Timestamp,
    versionInfoCreatedAt       :: Timestamp
  }
  deriving stock (Eq, Show)

-- | A request to debounce a workflow onto a deduplication key. Every field
-- is named at the call site on purpose: five are optional texts, and
-- transposing two would compile. No smart constructor, for the same reason.
-- Mirrors Rust @DebounceRequest@.
data DebounceRequest = DebounceRequest
  { debounceRequestWorkflow        :: QualifiedWorkflowName,
    debounceRequestQueueName       :: Text,
    debounceRequestDeduplicationId :: Text,
    debounceRequestPeriod          :: Duration,
    debounceRequestInputs          :: Maybe Text,
    debounceRequestSerialization   :: Maybe Text,
    debounceRequestAppName         :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | Rejects the values no writer could have stored, so a bounce cannot
-- silently match nothing. The period is held to the rule @delay@ is: a
-- positive duration that fits in milliseconds. The key is matched on all
-- three parts, so a bounce extends only the same workflow; a
-- 'QualifiedWorkflowName' never holds an empty class or config, so only the
-- bare name can be empty here. Mirrors @DebounceRequest::validate@.
debounceValidate :: DebounceRequest -> Either Error ()
debounceValidate request
  | durationIsZero request.debounceRequestPeriod =
      Left (invalidInput "period" "must be a positive, non-zero duration")
  | otherwise = case durationToMs "period" request.debounceRequestPeriod of
      Left err -> Left err
      Right _ -> case findRequired required of
        Just field -> Left (invalidInput field "must not be empty")
        Nothing -> case findEmpty optionals of
          Just field -> Left (invalidInput field "must be absent rather than empty")
          Nothing -> Right ()
  where
    required =
      [ ("workflow.name", qualifiedName request.debounceRequestWorkflow),
        ("queue_name", request.debounceRequestQueueName),
        ("deduplication_id", request.debounceRequestDeduplicationId)
      ]
    optionals =
      [ ("inputs", request.debounceRequestInputs),
        ("serialization", request.debounceRequestSerialization),
        ("application_name", request.debounceRequestAppName)
      ]
    findRequired fields = case find (Text.null . snd) fields of
      Just (field, _) -> Just field
      Nothing         -> Nothing
    findEmpty fields = case find (maybe False Text.null . snd) fields of
      Just (field, _) -> Just field
      Nothing         -> Nothing

-- | What a debounce did, or why it could not. Three outcomes rather than a
-- flat record of which exactly one group is populated. Mirrors Rust
-- @Debounce@.
data Debounce
  = Debounced {debounceWorkflowId :: Text}
  | DebounceHeld DebounceHolder
  | DebounceUnheld
  deriving stock (Eq, Show)

-- | The step output encoding for a bounce, in the shape serde writes: an
-- externally tagged enum, so a replay in any SDK reads what this one wrote.
instance ToJSON DebounceHolder where
  toJSON holder =
    object
      [ "workflow_id" .= holder.debounceHolderWorkflowId,
        "is_debounced" .= holder.debounceHolderIsDebounced,
        "workflow_name" .= holder.debounceHolderWorkflowName,
        "class_name" .= holder.debounceHolderClassName,
        "config_name" .= holder.debounceHolderConfigName,
        "application_name" .= holder.debounceHolderAppName
      ]

instance FromJSON DebounceHolder where
  parseJSON = withObject "DebounceHolder" $ \o ->
    DebounceHolder
      <$> o .: "workflow_id"
      <*> o .: "is_debounced"
      <*> o .: "workflow_name"
      <*> o .: "class_name"
      <*> o .: "config_name"
      <*> o .: "application_name"

instance ToJSON Debounce where
  toJSON (Debounced wid) =
    object ["Bounced" .= object ["workflow_id" .= wid]]
  toJSON (DebounceHeld holder) = object ["Held" .= holder]
  toJSON DebounceUnheld = String "Unheld"

instance FromJSON Debounce where
  parseJSON (String "Unheld") = pure DebounceUnheld
  parseJSON (Object o) =
    (Debounced <$> (o .: "Bounced" >>= bouncedId))
      <|> (DebounceHeld <$> o .: "Held")
  parseJSON _ = fail "Debounce must be Unheld, Bounced, or Held"

bouncedId :: Value -> Parser Text
bouncedId (Object inner) = inner .: "workflow_id"
bouncedId _              = fail "Bounced must hold an object"

-- | The workflow holding a deduplication key, described rather than merely
-- reported so the caller can tell a collision from a coincidence. Mirrors
-- Rust @DebounceHolder@.
data DebounceHolder = DebounceHolder
  { debounceHolderWorkflowId      :: Text,
    debounceHolderIsDebounced     :: Bool,
    debounceHolderWorkflowName    :: Maybe Text,
    debounceHolderClassName       :: Maybe Text,
    debounceHolderConfigName      :: Maybe Text,
    debounceHolderAppName         :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | One workflow to fork, and where its fork picks up. A struct per fork
-- rather than three parallel lists, so lengths cannot disagree. Mirrors
-- Rust @Fork@.
data Fork = Fork
  { forkSourceId  :: Text,
    forkForkedId  :: Maybe Text,
    forkStartStep :: Int32
  }
  deriving stock (Eq, Show)

-- | A fork restarting from the beginning, with a generated id. Mirrors
-- @Fork::new@.
forkNew :: Text -> Fork
forkNew source =
  Fork
    { forkSourceId = source,
      forkForkedId = Nothing,
      forkStartStep = 0
    }

-- | Rejects ids the schema cannot key on. Mirrors @Fork::validate@.
forkValidate :: Fork -> Either Error ()
forkValidate fork = case forkProblems fork of
  Nothing -> Right ()
  Just (field, detail) -> Left (invalidInput field detail)


-- | Which refusal a fork call carries, with the pieces the engine needs
-- to report it: a batch arm's complete detail, or a per-fork problem
-- with its fork and an option problem bare. Mirrors the arms of Rust
-- @refuse_invalid_forks@.
data ForkCallRefusal
  = ForkBatchRefusal Text
  | ForkRefusal Fork Text Text
  | ForkOptionsRefusal Text Text
  deriving stock (Eq, Show)

-- | The first problem a fork call carries, in the oracle's order: each
-- fork in turn — its own check, then whether its pinned id is an
-- original, then whether an earlier fork already pinned it — and the
-- options last. The batch arms name the id in a complete detail, as the
-- oracle's batch refusal does. Mirrors Rust @refuse_invalid_forks@; the
-- system database has no batch rules (its @fork_workflows@ runs only
-- the option and per-fork checks), so only the engine refuses through
-- here.
refuseInvalidForks :: [Fork] -> ForkOptions -> Maybe ForkCallRefusal
refuseInvalidForks forks options = case go forks Set.empty of
  Just refusal -> Just refusal
  Nothing -> case forkOptionProblems options of
    Just (field, detail) -> Just (ForkOptionsRefusal field detail)
    Nothing -> Nothing
  where
    originals = [fork.forkSourceId | fork <- forks]
    go [] _ = Nothing
    go (fork : rest) seen = case forkProblems fork of
      Just (field, detail) -> Just (ForkRefusal fork field detail)
      Nothing -> case fork.forkForkedId of
        -- No null guard: the per-fork check above already refuses
        -- @Just ""@, exactly as the oracle's @fork.validate()?@ runs
        -- before its batch checks.
        Just pinned
          | pinned `elem` originals -> Just (ForkBatchRefusal ("`" <> pinned <> "` is both a forked id and an original id"))
          | Set.member pinned seen -> Just (ForkBatchRefusal ("`" <> pinned <> "` is the forked id of more than one fork"))
          | otherwise -> go rest (Set.insert pinned seen)
        _ -> go rest seen

-- | The first problem a fork carries, if any: the rules shared by the
-- engine refusal (the management layer's @InvalidArgument@) and the
-- system-database refusal below — so the two cannot disagree on what is
-- invalid, only on how they report it. Mirrors @Fork::validate@.
forkProblems :: Fork -> Maybe (Text, Text)
forkProblems fork
  | Text.null fork.forkSourceId =
      Just ("original_id", "must not be empty")
  | fork.forkForkedId == Just "" =
      Just ("forked_id", "must be absent rather than empty")
  | fork.forkStartStep < 0 =
      Just ("start_step", "must not be negative")
  | otherwise = Nothing

-- | Which step a fork restarts from, when the caller wants it worked out
-- rather than stated. 'Step' is prefixed because 'WrittenBy' owns the bare
-- name in this module. Mirrors Rust @ForkPoint@.
data ForkPoint
  = ForkLastFailure
  | ForkLastStep
  | ForkStep Int32
  | ForkStepNamed Text
  deriving stock (Eq, Show)

-- | How forked workflows are created. Mirrors Rust @ForkOptions@.
data ForkOptions = ForkOptions
  { forkOptionsAppVersion  :: Maybe Text,
    forkOptionsQueueName           :: Maybe Text,
    forkOptionsQueuePartitionKey   :: Maybe Text,
    forkOptionsTimeout             :: Maybe Duration,
    -- | Child workflow ids to rewrite as the fork's steps are copied:
    -- @(original, replacement)@ pairs. Every copied step that names child
    -- @original@ is rewritten to name @replacement@ — the start step and any
    -- await, so a fork replayed at the awaiting step waits on the
    -- replacement and carries on with its result; a recorded result is never
    -- touched. The replacement must already exist, so start the fork at the
    -- step that awaits the child or earlier. A map naming one original
    -- twice, or either side empty, is refused before anything is written.
    forkOptionsReplacementChildren :: [(Text, Text)]
  }
  deriving stock (Eq, Show)

-- | All options unset. Mirrors @ForkOptions::default@.
defaultForkOptions :: ForkOptions
defaultForkOptions =
  ForkOptions
    { forkOptionsAppVersion = Nothing,
      forkOptionsQueueName = Nothing,
      forkOptionsQueuePartitionKey = Nothing,
      forkOptionsTimeout = Nothing,
      forkOptionsReplacementChildren = []
    }

-- | Applies the same rules 'validateNewWorkflow' applies to the same
-- columns, plus the replacement map's own: one child named twice would
-- match a copied step twice. Mirrors @ForkOptions::validate@.
forkOptionsValidate :: ForkOptions -> Either Error ()
forkOptionsValidate options = case forkOptionProblems options of
  Nothing -> Right ()
  Just (field, detail) -> Left (invalidInput field detail)

-- | The first problem the options carry, if any: the rules shared by the
-- engine refusal and the system-database refusal below.
forkOptionProblems :: ForkOptions -> Maybe (Text, Text)
forkOptionProblems options =
  case findEmpty optionals of
    Just field -> Just (field, "must be absent rather than empty")
    Nothing -> case options.forkOptionsTimeout of
      Just timeout | durationIsZero timeout -> Just ("timeout", "must be absent rather than zero")
      -- As on a workflow: an oversized timeout is refused up front
      -- rather than truncated on write. 'durationToMs' fails only as
      -- 'InvalidInput', so the pair carries straight across.
      Just limit -> case durationToMs "timeout" limit of
        Left (InvalidInput problemField detail) -> Just (problemField, detail)
        -- Total by construction: 'durationToMs' fails only as
        -- 'InvalidInput' today, but any future failure is still a
        -- timeout problem, never a pass.
        Left _ -> Just ("timeout", "must fit in milliseconds as a 64-bit integer")
        Right _ -> validateChildren options.forkOptionsReplacementChildren
      Nothing -> validateChildren options.forkOptionsReplacementChildren
  where
    optionals =
      [ ("application_version", options.forkOptionsAppVersion),
        ("queue_name", options.forkOptionsQueueName),
        ("queue_partition_key", options.forkOptionsQueuePartitionKey)
      ]
    findEmpty fields = case find (maybe False Text.null . snd) fields of
      Just (field, _) -> Just field
      Nothing         -> Nothing
    validateChildren children = go children []
      where
        go [] _ = Nothing
        go ((original, replacement) : rest) seen
          | Text.null original =
              Just ("replacement_children", "a replaced child id must not be empty")
          -- A fork rewritten to wait on @""@ waits on a workflow that can
          -- never exist.
          | Text.null replacement =
              Just ("replacement_children", "the replacement for " <> original <> " must not be empty")
          | original `elem` seen =
              Just ("replacement_children", original <> " is replaced more than once")
          | otherwise = go rest (original : seen)

-- | Where a rewound workflow re-runs. Mirrors Rust @RewindOptions@: the cut
-- step rides with the options (unlike the sysdb-internal split, whose
-- lifetimes need no translation). Only what is given changes: the version,
-- the queue and its partition each keep the workflow's own when unset.
data RewindOptions = RewindOptions
  { rewindStartStep           :: Int32,
    rewindAppVersion          :: Maybe Text,
    rewindQueueName           :: Maybe Text,
    rewindQueuePartitionKey   :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | The system-database half of a rewind: everything but the cut, which
-- the trait takes as its own argument. Mirrors Rust @SysRewindOptions@ —
-- the split exists there for lifetimes (the management form borrows, the
-- sysdb form is built per call); here the field prefix keeps the two
-- records unambiguous under @DuplicateRecordFields@.
data SysRewindOptions = SysRewindOptions
  { sysRewindAppVersion :: Maybe Text,
    sysRewindQueueName          :: Maybe Text,
    sysRewindQueuePartitionKey  :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | A rewind from the beginning under the workflow's own version and queue.
-- Mirrors @RewindOptions::default@.
defaultRewindOptions :: RewindOptions
defaultRewindOptions =
  RewindOptions
    { rewindStartStep = 0,
      rewindAppVersion = Nothing,
      rewindQueueName = Nothing,
      rewindQueuePartitionKey = Nothing
    }

-- | The sysdb half of engine options, dropping the cut the trait takes
-- separately. Both layers build it from the same fields, so a new option
-- cannot reach one layer and miss the other.
sysRewindOptions :: RewindOptions -> SysRewindOptions
sysRewindOptions options =
  SysRewindOptions
    { sysRewindAppVersion = options.rewindAppVersion,
      sysRewindQueueName = options.rewindQueueName,
      sysRewindQueuePartitionKey = options.rewindQueuePartitionKey
    }

-- | Where a resumed workflow goes. Lives here rather than in Management
-- (the oracle's @management.rs@ home) so the system-database trait can take
-- it without importing the engine layer. Mirrors Rust @ResumeOptions@: only
-- the queue columns given change, the rest of the row resets as ever.
data ResumeOptions = ResumeOptions
  { resumeQueueName         :: Maybe Text,
    resumeQueuePartitionKey :: Maybe Text
  }
  deriving stock (Eq, Show)

-- | No queue move. Mirrors @ResumeOptions::default@.
defaultResumeOptions :: ResumeOptions
defaultResumeOptions =
  ResumeOptions
    { resumeQueueName = Nothing,
      resumeQueuePartitionKey = Nothing
    }

-- | The first problem the options carry, if any. Shared by the engine
-- refusal and the system-database refusal so the two cannot disagree.
resumeOptionProblems :: ResumeOptions -> Maybe (Text, Text)
resumeOptionProblems options =
  case find (maybe False Text.null . snd) optionals of
    Just (field, _) -> Just (field, "must be absent rather than empty")
    Nothing -> Nothing
  where
    optionals =
      [ ("queue_name", options.resumeQueueName),
        ("queue_partition_key", options.resumeQueuePartitionKey)
      ]

-- | Refuse empty queue options on the engine channel.
-- Mirrors @refuse_invalid_resume_options@.
resumeOptionsValidate :: ResumeOptions -> Either Error ()
resumeOptionsValidate options = case resumeOptionProblems options of
  Nothing -> Right ()
  Just (field, detail) -> Left (invalidInput field detail)

-- | The first problem the options carry, if any: the cut must not be
-- negative, and an empty option would replace rather than keep. Pure
-- rules, shared by both error channels — the engine refusal (the
-- management layer's @InvalidArgument@) and the system-database refusal
-- below — so the two cannot disagree on what is invalid, only on how they
-- report it.
rewindOptionProblems :: RewindOptions -> Maybe (Text, Text)
rewindOptionProblems options =
  rewindFieldsValid
    options.rewindStartStep
    options.rewindAppVersion
    options.rewindQueueName
    options.rewindQueuePartitionKey

-- | The same rules over the split sysdb type, reported as 'InvalidInput'.
-- Reunites the fields so both channels validate identically; the
-- system-database entry points (which take the cut separately, as the
-- oracle's trait does) refuse through this before opening a transaction.
sysRewindValidate :: Int32 -> SysRewindOptions -> Either Error ()
sysRewindValidate cut sys = case rewindFieldsValid cut (sys.sysRewindAppVersion) (sys.sysRewindQueueName) (sys.sysRewindQueuePartitionKey) of
  Nothing -> Right ()
  Just (field, detail) -> Left (invalidInput field detail)

-- | The shared rule body, positional over the wire fields.
rewindFieldsValid :: Int32 -> Maybe Text -> Maybe Text -> Maybe Text -> Maybe (Text, Text)
rewindFieldsValid cut version queue partition
  | cut < 0 = Just ("start_step", "must not be negative, got " <> showText cut)
  | otherwise = case find (maybe False Text.null . snd) optionals of
      Just (field, _) -> Just (field, "must be absent rather than empty")
      Nothing -> Nothing
  where
    optionals =
      [ ("application_version", version),
        ("queue_name", queue),
        ("queue_partition_key", partition)
      ]

-- | The workflow a @get_event@ runs on behalf of, and the steps it records
-- against. Two step ids because they are not interchangeable: one records
-- the read, the other the deadline. The token is the caller's own: both
-- records land only while the caller still owns its row. Mirrors Rust
-- @GetEventCaller@.
data GetEventCaller = GetEventCaller
  { getEventCallerWorkflowId    :: WorkflowId,
    getEventCallerStepId        :: Int,
    getEventCallerTimeoutStepId :: Int,
    getEventCallerToken         :: Text
  }
  deriving stock (Eq, Show)

-- | The workflow an @init_workflow@ creates a child on behalf of, and the
-- step the start is recorded under. Everything the parent contributes is
-- here, including the child's own id. The token is the parent's own: a
-- stale parent starts nothing. Mirrors Rust @InitWorkflowCaller@.
data InitWorkflowCaller = InitWorkflowCaller
  { initCallerParentWorkflowId :: WorkflowId,
    initCallerStepId           :: Int,
    initCallerStepName         :: Text,
    initCallerStartedAt        :: Timestamp,
    initCallerToken            :: Text
  }
  deriving stock (Eq, Show)

-- | A write's claim on its workflow: the row it targets and the token the
-- execution making the write holds. A write lands only while the row still
-- holds that token; anything else is a @WorkflowConflict@ and rolls back.
-- Once the row is cancelled, the write is refused with
-- @WorkflowCancelled@ instead. Mirrors Rust @WorkflowOwner@. The @None@-shaped
-- absence of one (a plain client or engine path with no execution) is
-- expressed at each call site with @Maybe@, never with a dummy token.
data WorkflowOwner = WorkflowOwner
  { ownerWorkflowId :: WorkflowId,
    ownerToken      :: Text
  }
  deriving stock (Eq, Show)

-- | A delete's caller: the execution whose row is fenced and, when the
-- call is being checkpointed, the step it records under. 'Nothing' step is
-- the leaf rule's shape — the fence still applies, nothing is recorded.
-- Mirrors the port's split of Rust's @StepCaller@ where only the owner and
-- the optional step matter.
data DeleteCaller = DeleteCaller
  { deleteCallerOwner :: WorkflowOwner,
    deleteCallerStep  :: Maybe Int
  }
  deriving stock (Eq, Show)

-- | A management call's caller: the execution, the step it records under,
-- and the token it owns its workflow by. The token fences the call on the
-- calling execution, so a hand-off refuses it before the work. Mirrors
-- Rust @StepCaller@ minus the codec (the port's management results use
-- portable JSON).
data StepCaller = StepCaller
  { stepCallerOwner :: WorkflowOwner,
    stepCallerStep  :: Int
  }
  deriving stock (Eq, Show)

-- | What the database said about a workflow after initialising it. Mirrors
-- Rust @WorkflowInitResult@.
data WorkflowInitResult = WorkflowInitResult
  { initResultStatus           :: WorkflowStatus,
    initResultRecoveryAttempts :: Int64,
    initResultDeadline         :: Maybe Timestamp,
    -- | The database's clock as the same statement saw it, which is what a
    -- wait for 'initResultDeadline' is measured from.
    initResultClock            :: DatabaseTime,
    -- | This call's creator token, which the row holds as @creator_xid@
    -- when 'initResultShouldExecute': a row inserted @PENDING@ is owned by
    -- its creator from the start, so this is also the @owner_xid@ the
    -- execution that runs it holds, and presents on every write it makes.
    -- Mirrors Rust @WorkflowInitResult::creator_xid@.
    initResultCreatorXid       :: Text,
    initResultSerialization    :: Maybe Text,
    -- | Whether this caller should go on to run the workflow: whether it
    -- created the row, by this call or by an earlier attempt of it whose
    -- acknowledgement was lost. @False@ means another caller created it,
    -- so the row is recorded but running it would be a second execution.
    -- The caller joins it instead, whatever has become of the row.
    initResultShouldExecute    :: Bool
  }
  deriving stock (Eq, Show)

-- | Who wrote to a stream, which decides whether the write is itself a
-- durable step. Mirrors Rust @WrittenBy@.
data WrittenBy
  = Workflow
  | Step
  deriving stock (Eq, Show)

-- | Where a workflow is in its lifecycle. Defined here because Rust defines
-- it in @types.rs@; the stored spellings are a wire format shared with every
-- other DBOS implementation. Mirrors Rust @WorkflowStatus@.
data WorkflowStatus
  = Pending
  | Success
  | Error
  | MaxRecoveryAttemptsExceeded
  | Cancelled
  | Enqueued
  | Delayed
  deriving stock (Eq, Show)

newtype WorkflowStatusDecodeError
  = UnknownWorkflowStatus Text
  deriving stock (Eq, Show)

-- | Parses a stored value; an unrecognised spelling reports rather than
-- guessing, because a status written by a newer implementation is a real
-- possibility in a shared database. Mirrors @WorkflowStatus::parse@.
parseWorkflowStatus :: Text -> Either WorkflowStatusDecodeError WorkflowStatus
parseWorkflowStatus raw =
  case raw of
    "PENDING" -> Right Pending
    "SUCCESS" -> Right Success
    "ERROR" -> Right Error
    "MAX_RECOVERY_ATTEMPTS_EXCEEDED" -> Right MaxRecoveryAttemptsExceeded
    "CANCELLED" -> Right Cancelled
    "ENQUEUED" -> Right Enqueued
    "DELAYED" -> Right Delayed
    other -> Left (UnknownWorkflowStatus other)

-- | The stored spelling.
workflowStatusText :: WorkflowStatus -> Text
workflowStatusText status =
  case status of
    Pending                     -> "PENDING"
    Success                     -> "SUCCESS"
    Error                       -> "ERROR"
    MaxRecoveryAttemptsExceeded -> "MAX_RECOVERY_ATTEMPTS_EXCEEDED"
    Cancelled                   -> "CANCELLED"
    Enqueued                    -> "ENQUEUED"
    Delayed                     -> "DELAYED"

-- | Whether the workflow has finished and will not run again. Parked rather
-- than finished, 'MaxRecoveryAttemptsExceeded' can still be resumed.
isTerminal :: WorkflowStatus -> Bool
isTerminal status =
  case status of
    Success   -> True
    Error     -> True
    Cancelled -> True
    _         -> False

-- | Whether a result is still waited for: the three statuses a rewind
-- refuses, since rewinding would delete the history the running execution
-- replays from. 'MaxRecoveryAttemptsExceeded' is not active and passes —
-- re-running a workflow that kept dying is what a rewind is for. Mirrors
-- Rust @WorkflowStatus::is_active@.
isActiveStatus :: WorkflowStatus -> Bool
isActiveStatus status =
  case status of
    Pending  -> True
    Enqueued -> True
    Delayed  -> True
    _        -> False

-- | Identity and payload wrappers over the oracle's @String@ fields. Rust
-- spells these as bare @String@/@&str@ in @types.rs@ and the modules above
-- it; the newtypes are the port's encoding of the same values, owned by this
-- module so @types.rs@ stays one Haskell module.
newtype WorkflowId = WorkflowId Text
  deriving stock (Eq, Show)

newtype WorkflowName = WorkflowName Text
  deriving stock (Eq, Ord, Show)

newtype ExecutorId = ExecutorId Text
  deriving stock (Eq, Show)

newtype ApplicationVersion = ApplicationVersion Text
  deriving stock (Eq, Show)

newtype Serialization = Serialization Text
  deriving stock (Eq, Show)

data SerializedWorkflowValue = SerializedWorkflowValue
  { serializedText :: Text,
    serializedSerialization :: Maybe Serialization
  }
  deriving stock (Eq, Show)

-- | An instant, as epoch milliseconds. Mirrors Rust @Timestamp@: exactly what
-- the @BIGINT@ columns hold, so reading and writing are lossless. Callers
-- wanting a calendar type convert at the edge ('timestampToSystemTime').
newtype Timestamp = Timestamp Int64
  deriving stock (Eq, Ord)

-- | Mirrors Rust @Timestamp@'s @Display@: @1786492800000ms@.
instance Show Timestamp where
  show (Timestamp ms) = show ms <> "ms"

-- | A span of time. Non-negative by construction: smart constructors return
-- 'Nothing' where Rust @duration_from_ms@/@duration_from_secs@ do (negative,
-- NaN, infinite, or larger than @std::time::Duration@ can hold). Stored as
-- 'NominalDiffTime' so both column units (integer milliseconds, fractional
-- seconds) share one in-memory type.
newtype Duration = Duration NominalDiffTime
  deriving stock (Eq, Ord, Show)

-- | Wraps a stored value. Total, like @Timestamp::from_epoch_ms@.
timestampFromEpochMs :: Int64 -> Timestamp
timestampFromEpochMs = Timestamp

-- | The stored value. Total, like @Timestamp::as_epoch_ms@.
timestampToEpochMs :: Timestamp -> Int64
timestampToEpochMs (Timestamp ms) = ms

-- | A reading of the system database's clock, carried forward by this
-- process's monotonic clock. Mirrors Rust @DatabaseTime@.
--
-- A deadline is an instant on the database's clock, so measuring the wait
-- for it against this host's wall clock would make an executor whose clock
-- disagrees with the database's cancel early or run late. Pairing the
-- database's reading with the monotonic instant it arrived at is what keeps
-- the wait honest. The monotonic instant is nanoseconds, the unit
-- @io-classes@ exposes.
data DatabaseTime = DatabaseTime
  { databaseTimeEpochMs :: Int64,
    databaseTimeReadAt  :: Word64
  }
  deriving stock (Eq, Show)

-- | A reading of @epochMs@, taken now.
databaseTimeRead :: MonadMonotonicTimeNSec m => Int64 -> m DatabaseTime
databaseTimeRead epochMs = DatabaseTime epochMs <$> getMonotonicTimeNSec

-- | When, on this process's monotonic clock (nanoseconds), the database's
-- clock reaches @instant@: the moment of the reading for an instant already
-- behind it.
databaseTimeReaches :: DatabaseTime -> Timestamp -> Word64
databaseTimeReaches clock instant =
  saturatingAddW64
    clock.databaseTimeReadAt
    (saturatingMulW64 (fromIntegral aheadMs) 1000000)
  where
    aheadMs = max 0 (saturatingSubI64 (timestampToEpochMs instant) clock.databaseTimeEpochMs)

-- | The database's clock now, as a reading carries it forward: the reading
-- plus however long this process's monotonic clock has run since. Behind
-- the database's own by the trip back, as a wait measured from the reading
-- is. Mirrors Rust @DatabaseTime::now@.
databaseTimeNow :: MonadMonotonicTimeNSec m => DatabaseTime -> m Timestamp
databaseTimeNow clock = do
  now <- getMonotonicTimeNSec
  -- A clock that started after the reading (a fresh IOSim timeline, a
  -- monotonic counter reset) has run zero time, not 2^64 nanoseconds.
  let elapsedNs = if now >= clock.databaseTimeReadAt then now - clock.databaseTimeReadAt else 0
      elapsedMs = min (toInteger (maxBound :: Int64)) (toInteger elapsedNs `div` 1000000)
  pure (timestampFromEpochMs (saturatingAddI64 clock.databaseTimeEpochMs (fromInteger elapsedMs)))

-- | Saturating arithmetic for values read from the database or the
-- monotonic clock. Rust uses the same bounds; a wrapping subtraction here
-- would turn a skewed clock into a deadline in the wrong era.
saturatingSubI64 :: Int64 -> Int64 -> Int64
saturatingSubI64 left right =
  clampI64 (toInteger left - toInteger right)

saturatingAddI64 :: Int64 -> Int64 -> Int64
saturatingAddI64 left right =
  clampI64 (toInteger left + toInteger right)

clampI64 :: Integer -> Int64
clampI64 value =
  fromInteger
    (max (toInteger (minBound :: Int64)) (min (toInteger (maxBound :: Int64)) value))

saturatingAddW64 :: Word64 -> Word64 -> Word64
saturatingAddW64 left right
  | maxBound - left < right = maxBound
  | otherwise = left + right

saturatingMulW64 :: Word64 -> Word64 -> Word64
saturatingMulW64 left right
  | right /= 0 && left > maxBound `div` right = maxBound
  | otherwise = left * right

-- | A recorded wake time, with the reading of the database's clock taken
-- as it was recorded or read back. What @record_sleep@ answers with, on a
-- first run and on a replay alike. The wake time is an instant on the
-- database's clock, which is the one clock every executor that may replay
-- the step shares; the reading is what lets this process wait for it on
-- its own monotonic clock, so a host whose wall clock is off the
-- database's wakes on time. Mirrors Rust @WakeTime@.
data WakeTime = WakeTime
  { wakeAt    :: Timestamp,
    wakeClock :: DatabaseTime
  }
  deriving stock (Eq, Show)

-- | When, on this process's monotonic clock (nanoseconds), the wake time
-- arrives: at once for one already past. Mirrors Rust @WakeTime::arrives@.
wakeArrives :: WakeTime -> Word64
wakeArrives wake = databaseTimeReaches wake.wakeClock wake.wakeAt

-- | How long until the wake time arrives on this process's monotonic
-- clock: zero for one already past. Past the deadline and exactly on it
-- are the same answer — no time left — and a zero wait returns at once, so
-- callers poll once more rather than spinning on it.
wakeRemaining :: MonadMonotonicTimeNSec m => WakeTime -> m Duration
wakeRemaining wake = do
  now <- getMonotonicTimeNSec
  let arrives = wakeArrives wake
      remainingNs = if arrives > now then arrives - now else 0
  pure (Duration (fromIntegral remainingNs / 1000000000))

-- | The current time, truncated to milliseconds. A clock set before 1970
-- gives the epoch rather than panicking, mirroring @Timestamp::now@.
-- Reads through 'MonadTime' rather than 'IO' so the same call returns real
-- time in production and virtual time under @IOSim@ (ADR-0008, amended).
timestampNow :: MonadTime m => m Timestamp
timestampNow = do
  now <- getCurrentTime
  let ms = truncate (1000 * utcTimeToPOSIXSeconds now) :: Int64
  pure (if ms < 0 then Timestamp 0 else Timestamp ms)

-- | Converts to a 'SystemTime', or 'Nothing' for an instant before the epoch,
-- mirroring @Timestamp::to_system_time@.
timestampToSystemTime :: Timestamp -> Maybe SystemTime
timestampToSystemTime (Timestamp ms)
  | ms < 0 = Nothing
  | otherwise = Just (MkSystemTime secs nanos)
  where
    secs = ms `div` 1000
    nanos = fromIntegral ((ms `mod` 1000) * 1000000) :: Word32

-- | Converts from a 'SystemTime', or 'Nothing' if it cannot be stored: before
-- the epoch, or so far after it that the milliseconds overflow 'Int64'.
-- Mirrors @Timestamp::from_system_time@.
timestampFromSystemTime :: SystemTime -> Maybe Timestamp
timestampFromSystemTime (MkSystemTime secs nanos)
  | secs < 0 = Nothing
  | ms > toInteger (maxBound :: Int64) = Nothing
  | otherwise = Just (Timestamp (fromInteger ms))
  where
    ms = toInteger secs * 1000 + toInteger nanos `div` 1000000

-- | Reads a duration stored as integer milliseconds. 'Nothing' for a
-- negative value, mirroring @duration_from_ms@.
durationFromMs :: Int64 -> Maybe Duration
durationFromMs ms
  | ms < 0 = Nothing
  | otherwise = Just (Duration (fromIntegral ms / 1000))

-- | A duration as the millisecond columns hold it. Refuses only what does
-- not fit in a 64-bit integer, naming the field, so a write binds a
-- storable value. Zero fits and is storable: whether zero is a refusal is
-- the caller's own rule ('validateNewWorkflow' refuses it, 'setWorkflowDelay'
-- accepts it). Mirrors Rust @duration_to_ms@.
durationToMs :: Text -> Duration -> Either Error Int64
durationToMs field duration@(Duration seconds)
  | seconds < 0 = Left (invalidInput field "must not be negative")
  | ms > toInteger (maxBound :: Int64) = Left (invalidInput field "must fit in milliseconds as a 64-bit integer")
  | otherwise = Right (fromInteger ms)
  where
    ms = durationAsMillis duration

-- | The instant a delay of this length from now elapses, saturating at the
-- largest storable instant instead of refusing: a saturated delay never
-- elapses. Mirrors the @LEAST(GREATEST(...))@ in @now_ms_plus_sql@, which
-- the writes use so one row never stops a batch.
saturateTimeout :: Timestamp -> Duration -> Timestamp
saturateTimeout (Timestamp start) duration = Timestamp (fromInteger clamped)
  where
    clamped = min (toInteger (maxBound :: Int64)) (max (toInteger (minBound :: Int64)) (toInteger start + durationAsMillis duration))

-- | Reads a duration stored as fractional seconds. 'Nothing' for anything
-- that is not one: negative, NaN, infinite, or larger than 'Duration' can
-- hold (the columns are wide enough to carry @1e300@). Mirrors
-- @duration_from_secs@, which uses @try_from_secs_f64@ for the same four.
durationFromSecs :: Double -> Maybe Duration
durationFromSecs secs
  | isNaN secs || isInfinite secs || secs < 0 = Nothing
  | toRational secs >= toRational (maxBound :: Word64) + 1 = Nothing
  | otherwise = Just (Duration (realToFrac secs))

-- | The total number of whole milliseconds contained by this 'Duration',
-- truncating any sub-millisecond part. 'Integer' rather than 'Int64' because
-- a large second-based duration can exceed what the millisecond columns hold;
-- callers bound-check via 'addTimeout'. Mirrors @Duration::as_millis@, whose
-- @u128@ is likewise wider than the storage.
durationAsMillis :: Duration -> Integer
durationAsMillis (Duration d) = floor (toRational (nominalDiffTimeToSeconds d) * 1000)

-- | The duration as fractional seconds. The constructor is not exported, so
-- modules that hand a duration to a seconds-valued column go through this
-- rather than matching on the representation.
durationSeconds :: Duration -> Double
durationSeconds (Duration d) = realToFrac d

-- | The duration as whole microseconds, truncating. The step and poll
-- timers wait in microseconds.
durationMicros :: Duration -> Int
durationMicros (Duration d) = round (d * 1000000)

-- | The duration multiplied by @factor@, or 'Nothing' where
-- 'durationFromSecs' refuses the product. The constructor stays the only
-- way a 'Double' becomes a 'Duration', so a negative or non-finite factor
-- cannot build one.
scaleDuration :: Double -> Duration -> Maybe Duration
scaleDuration factor duration = durationFromSecs (durationSeconds duration * factor)

-- | How long a system-database connection may sit idle inside an open
-- transaction before the server ends its session, as
-- @idle_in_transaction_session_timeout@. A process that stalls
-- mid-transaction (a frozen container, a network partition) would
-- otherwise hold the transaction's row locks, and the connection, for as
-- long as the stall lasts. Connection options that already set the
-- parameter keep their own, whatever this says; otherwise 'Default' and
-- 'After' replace the server's setting, one made with @ALTER ROLE@ or
-- @ALTER DATABASE@ included, and 'ServerSetting' leaves it alone.
-- Mirrors Rust @IdleTransactionTimeout@.
data IdleTransactionTimeout
  = Default
  | ServerSetting
  | After Duration
  deriving stock (Eq, Show)

-- | What 'Default' is: sixty seconds. Mirrors
-- @IdleTransactionTimeout::DEFAULT@.
idleTimeoutDefault :: Duration
idleTimeoutDefault = secondsDuration 60

-- | The longest timeout the server takes: the parameter is a 32-bit count
-- of milliseconds, about 24.8 days. Mirrors
-- @IdleTransactionTimeout::MAX@.
idleTimeoutMax :: Duration
idleTimeoutMax = Duration (2147483647 / 1000)

-- | The milliseconds to @SET@, if the connection sets any: 'Default'
-- resolves to sixty seconds; an 'After' under a millisecond is a
-- millisecond, since the server reads zero as no timeout; 'ServerSetting'
-- sets nothing. Mirrors @IdleTransactionTimeout::millis@.
idleTimeoutMillis :: IdleTransactionTimeout -> Maybe Integer
idleTimeoutMillis timeout = case timeout of
  Default -> Just (durationAsMillis idleTimeoutDefault)
  ServerSetting -> Nothing
  After duration -> Just (max 1 (durationAsMillis duration))

-- | Rejects an 'After' the server cannot take: zero, or longer than
-- 'idleTimeoutMax'. Zero is exact, not 'durationIsZero': a positive
-- value under a millisecond is valid and floors to one, while only zero
-- reads as no timeout to the server. Mirrors
-- @IdleTransactionTimeout::validate@.
idleTimeoutValidate :: IdleTransactionTimeout -> Either Error ()
idleTimeoutValidate timeout = case timeout of
  After duration
    | duration == secondsDuration 0 ->
        Left (invalidInput "idle_transaction_timeout" "must be more than zero; `ServerSetting` leaves the server's setting")
  After duration
    | durationAsMillis duration > durationAsMillis idleTimeoutMax ->
        Left (invalidInput "idle_transaction_timeout" "must be at most 2147483647 milliseconds (about 24.8 days)")
  _ -> Right ()

-- | The server parameter the timeout is set as.
idleTimeoutParameter :: Text
idleTimeoutParameter = "idle_in_transaction_session_timeout"

-- | The parameter names a libpq @options@ string assigns, as the server
-- reads them: split on unescaped whitespace (a backslash escapes the next
-- character), each assignment either @-c@ followed by @name=value@,
-- @-cname=value@, or @--name=value@, and the name compared lowercased
-- with dashes as underscores. Anything else, a value included, names
-- nothing. Mirrors Rust @option_names@.
idleTimeoutOptionNames :: Text -> [Text]
idleTimeoutOptionNames options = assignNames (splitWords (Text.unpack options))
  where
    splitWords = finish [] []
    finish found current [] = reverse (maybe found (: found) (nonEmpty current))
    finish found current ('\\' : next : rest) = finish found (next : current) rest
    finish found current ('\\' : []) = finish found current []
    finish found current (c : rest)
      | isSpace c = finish (maybe found (: found) (nonEmpty current)) [] rest
      | otherwise = finish found (c : current) rest
    nonEmpty [] = Nothing
    nonEmpty current = Just (reverse current)
    assignNames [] = []
    assignNames ("-c" : assignment : rest) = assign assignment <> assignNames rest
    assignNames (word : rest) = case word of
      ('-' : '-' : assigned) -> assign assigned <> assignNames rest
      ('-' : 'c' : assigned) -> assign assigned <> assignNames rest
      _ -> assignNames rest
    assign assignment = case break (== '=') assignment of
      (name, _ : _) -> [Text.pack (map dashToUnderscore (map toLower name))]
      _ -> []
    dashToUnderscore '-' = '_'
    dashToUnderscore c = c

-- | Whether the connection options a database URL resolves to already set
-- the idle-transaction parameter: the URL's @options@ parameter,
-- percent-decoded, or the @PGOPTIONS@ value passed alongside. A URL
-- without a query sets nothing, as does one that does not parse. Mirrors
-- Rust @options_set_idle_transaction_timeout@ minus the process
-- environment, which the caller reads.
urlSetsIdleTimeout :: Text -> Maybe Text -> Bool
urlSetsIdleTimeout url pgOptions =
  any (== idleTimeoutParameter) (concatMap idleTimeoutOptionNames (urlOptions url <> maybe [] (: []) pgOptions))
  where
    urlOptions u = concatMap decodeOption (Text.splitOn "&" (Text.drop 1 (snd (Text.breakOn "?" u))))
    decodeOption piece = case Text.breakOn "=" piece of
      (key, value)
        | Text.toLower (percentDecode key) == "options" -> [percentDecode (Text.drop 1 value)]
        | otherwise -> []
    percentDecode = Text.pack . goDecode . Text.unpack
    goDecode [] = []
    goDecode ('+' : rest) = ' ' : goDecode rest
    goDecode ('%' : a : b : rest) = case hexByte a b of
      Just byte -> chr byte : goDecode rest
      Nothing -> '%' : a : b : goDecode rest
    goDecode (c : rest) = c : goDecode rest
    hexByte a b = do
      high <- hexValue a
      low <- hexValue b
      pure (high * 16 + low)
    hexValue c
      | isHexDigit c = Just (digitToInt c)
      | otherwise = Nothing

-- | This instant plus a duration, or 'Nothing' on overflow. Mirrors
-- @Timestamp::checked_add@: adding a timeout to a deadline is checked, and a
-- deadline plus a deadline will not typecheck.
addTimeout :: Timestamp -> Duration -> Maybe Timestamp
addTimeout (Timestamp start) duration@(Duration seconds)
  | seconds < 0 = Nothing
  | total > toInteger (maxBound :: Int64) = Nothing
  | otherwise = Just (Timestamp (fromInteger total))
  where
    total = toInteger start + durationAsMillis duration

-- | How long after @earlier@ this instant is, or 'Nothing' if it is not
-- after it. Equal instants give @Just@ zero. Mirrors
-- @Timestamp::duration_since@.
durationSince :: Timestamp -> Timestamp -> Maybe Duration
durationSince (Timestamp later) (Timestamp earlier)
  | later < earlier = Nothing
  | otherwise = Just (Duration (fromInteger (toInteger later - toInteger earlier) / 1000))

-- | Formats as ISO-8601 in UTC: @2026-08-12T14:30:00.123Z@, or
-- @2026-08-12T00:00:00Z@ on a whole second. Via 'iso8601Show' over the
-- millisecond the columns hold: the fraction appears only when there is one.
-- For @workflow_schedules.last_fired_at@, the one column holding a formatted
-- instant rather than epoch milliseconds.
timestampToIso8601 :: Timestamp -> Text
timestampToIso8601 (Timestamp ms) =
  Text.pack (iso8601Show (posixSecondsToUTCTime (fromInteger (toInteger ms) / 1000)))

-- | Reads an ISO-8601 instant, or 'Nothing' if the text is not one. The
-- text is first normalized to the one spelling 'iso8601ParseM' reads:
-- Rust's @Rfc3339@ accepts any single separator byte at position 10 and a
-- lowercase @z@, while the library wants @T@ and @Z@; Rust rejects a bare
-- @±HH@ offset, which the library accepts, so the offset is required to be
-- @±HH:MM@ here. The library also rolls hour 24 and second 60 forward, so
-- the canonical clock positions are range-checked first.
--
-- A leap second (@:60@) stays rejected. Rust accepts it on June 30 and
-- December 31 and maps it to the last nanosecond of the minute; the port
-- deliberately keeps the older refusal because POSIX milliseconds hold no
-- distinct leap instant. Recorded as a deviation rather than silently
-- differing.
timestampFromIso8601 :: Text -> Maybe Timestamp
timestampFromIso8601 text = do
  normalized <- normalizeRfc3339 text
  guard (validClockFields normalized)
  let raw = Text.unpack normalized
  utc <- case iso8601ParseM raw of
    -- 'UTCTime' reads the @Z@ spelling but not numeric offsets;
    -- 'ZonedTime' reads the offsets but not @Z@. Together they read what
    -- the four implementations write.
    Just u  -> Just u
    Nothing -> zonedTimeToUTC <$> iso8601ParseM raw
  let ms = floor (toRational (utcTimeToPOSIXSeconds utc) * 1000) :: Integer
  guard (ms >= toInteger (minBound :: Int64) && ms <= toInteger (maxBound :: Int64))
  pure (Timestamp (fromInteger ms))
  where
    validClockFields t = case Text.uncons (snd (Text.break (== 'T') t)) of
      Just ('T', clock) ->
        case (parseFixed 2 (Text.take 2 clock), parseFixed 2 (Text.take 2 (Text.drop 3 clock)), parseFixed 2 (Text.take 2 (Text.drop 6 clock))) of
          (Just hh, Just mm, Just ss) -> hh <= 23 && mm <= 59 && ss <= 59
          _                           -> True
      _ -> True

-- | Normalize the RFC3339 spellings the oracle accepts. Position 10 is
-- the date/time separator, a single byte Rust skips rather than requiring
-- @T@; the zone is @Z@, @z@, or an offset of exactly @±HH:MM@. A bare
-- @±HH@ is refused here because the library would otherwise accept it and
-- shift the instant by an hour.
normalizeRfc3339 :: Text -> Maybe Text
normalizeRfc3339 text = do
  guard (Text.length text > 10)
  let body = Text.take 10 text <> "T" <> Text.drop 11 text
      afterSeconds = Text.drop 19 body
      (beforeZone, zone) = Text.break (\c -> c == '+' || c == '-') afterSeconds
  if Text.null zone
    then case Text.unsnoc beforeZone of
      Just (fraction, 'Z') -> pure (Text.take 19 body <> fraction <> "Z")
      Just (fraction, 'z') -> pure (Text.take 19 body <> fraction <> "Z")
      _                    -> Nothing
    else do
      guard (Text.length zone == 6)
      let clock = Text.drop 1 zone
      guard (Text.length clock == 5 && Text.index clock 2 == ':')
      hours <- parseFixed 2 (Text.take 2 clock)
      minutes <- parseFixed 2 (Text.drop 3 clock)
      guard (hours <= 23 && minutes <= 59)
      pure body

-- | An all-digit field of exactly the given width.
parseFixed :: Int -> Text -> Maybe Integer
parseFixed width t = do
  guard (Text.length t == width && not (Text.null t) && Text.all isDigit t)
  pure (parseDigits t)

parseDigits :: Text -> Integer
parseDigits = Text.foldl' (\n c -> n * 10 + toInteger (fromEnum c - fromEnum '0')) 0

-- | A whole number of seconds. Total, like @Duration::from_secs@.
secondsDuration :: Word64 -> Duration
secondsDuration secs = Duration (fromIntegral secs)

-- | A whole number of milliseconds. Total, like @Duration::from_millis@.
millisDuration :: Word64 -> Duration
millisDuration ms = Duration (fromIntegral ms / 1000)

-- | Whether this duration spans no time. Mirrors @Duration::is_zero@:
-- exact seconds, not the millisecond floor, so a positive sub-millisecond
-- duration is non-zero and still stores as 0 ms.
durationIsZero :: Duration -> Bool
durationIsZero (Duration duration) = duration == 0

-- * JSON codec (the replay envelope)
--
-- Management calls checkpointed as steps record their results as JSON, so
-- the rows they hand back need a round trip. The envelope is opaque: only
-- this port's replays decode it, so Haskell record names are the schema,
-- instants reuse their ISO-8601 spelling, and wire spellings are reused
-- where they already exist (statuses as @"PENDING"@, spans as epoch
-- milliseconds).

instance ToJSON WorkflowId where
  toJSON (WorkflowId text) = toJSON text

instance FromJSON WorkflowId where
  parseJSON = withText "WorkflowId" (pure . WorkflowId)

instance ToJSON WorkflowStatus where
  toJSON status = toJSON (workflowStatusText status)

instance FromJSON WorkflowStatus where
  parseJSON = withText "WorkflowStatus" $ \text ->
    case parseWorkflowStatus text of
      Right status -> pure status
      Left err -> fail (show err)

-- | Instants as ISO-8601 text, the same spelling the schema reads. Lives
-- here (not orphaned in @Postgres@) so statements and the replay envelope
-- share one shape.
instance ToJSON Timestamp where
  toJSON = toJSON . timestampToIso8601

instance FromJSON Timestamp where
  parseJSON = withText "Timestamp" $ \text ->
    case timestampFromIso8601 text of
      Just timestamp -> pure timestamp
      Nothing -> fail ("not an ISO-8601 instant: " <> Text.unpack text)

instance ToJSON Duration where
  toJSON duration = toJSON (durationAsMillis duration)

instance FromJSON Duration where
  parseJSON = withScientific "Duration" $ \ms ->
    if ms < 0
      then fail "a duration must not be negative"
      else pure (Duration (fromIntegral (floor ms :: Integer) / 1000))

instance ToJSON WorkflowRecord where
  toJSON record =
    object
      [ "workflowRecordId" .= record.workflowRecordId,
        "workflowRecordStatus" .= record.workflowRecordStatus,
        "workflowRecordName" .= record.workflowRecordName,
        "workflowRecordClassName" .= record.workflowRecordClassName,
        "workflowRecordConfigName" .= record.workflowRecordConfigName,
        "workflowRecordInput" .= record.workflowRecordInput,
        "workflowRecordOutput" .= record.workflowRecordOutput,
        "workflowRecordError" .= record.workflowRecordError,
        "workflowRecordSerialization" .= record.workflowRecordSerialization,
        "workflowRecordExecutorId" .= record.workflowRecordExecutorId,
        "workflowRecordApplicationVersion" .= record.workflowRecordAppVersion,
        "workflowRecordRecoveryAttempts" .= record.workflowRecordRecoveryAttempts,
        "workflowRecordQueueName" .= record.workflowRecordQueueName,
        "workflowRecordCreatedAt" .= record.workflowRecordCreatedAt,
        "workflowRecordUpdatedAt" .= record.workflowRecordUpdatedAt,
        "workflowRecordStartedAt" .= record.workflowRecordStartedAt,
        "workflowRecordCompletedAt" .= record.workflowRecordCompletedAt,
        "workflowRecordForkedFrom" .= record.workflowRecordForkedFrom,
        "workflowRecordParentWorkflowId" .= record.workflowRecordParentWorkflowId,
        "workflowRecordWasForkedFrom" .= record.workflowRecordWasForkedFrom,
        "workflowRecordOwnerXid" .= record.workflowRecordOwnerXid,
        "workflowRecordCreatorXid" .= record.workflowRecordCreatorXid,
        "workflowRecordApplicationId" .= record.workflowRecordAppId,
        "workflowRecordAuthenticatedUser" .= record.workflowRecordAuthenticatedUser,
        "workflowRecordAuthenticatedRoles" .= record.workflowRecordAuthenticatedRoles,
        "workflowRecordAssumedRole" .= record.workflowRecordAssumedRole,
        "workflowRecordRequest" .= record.workflowRecordRequest,
        "workflowRecordApplicationName" .= record.workflowRecordAppName,
        "workflowRecordDeduplicationId" .= record.workflowRecordDeduplicationId,
        "workflowRecordPriority" .= record.workflowRecordPriority,
        "workflowRecordQueuePartitionKey" .= record.workflowRecordQueuePartitionKey,
        "workflowRecordRateLimited" .= record.workflowRecordRateLimited,
        "workflowRecordScheduleName" .= record.workflowRecordScheduleName,
        "workflowRecordTimeout" .= record.workflowRecordTimeout,
        "workflowRecordDeadline" .= record.workflowRecordDeadline,
        "workflowRecordDelayUntil" .= record.workflowRecordDelayUntil,
        "workflowRecordDebounceDeadline" .= record.workflowRecordDebounceDeadline,
        "workflowRecordIsDebounced" .= record.workflowRecordIsDebounced,
        "workflowRecordAttributes" .= record.workflowRecordAttributes
      ]

instance FromJSON WorkflowRecord where
  parseJSON = withObject "WorkflowRecord" $ \o ->
    -- Only the two NOT NULL keys are required: a checkpoint is written by
    -- one build and replayed by the next, so every other field must carry a
    -- default the way the oracle's @#[serde(default)]@ does. A missing key
    -- otherwise makes the workflow fail on its replay path and never get
    -- past the step.
    WorkflowRecord
      <$> o .: "workflowRecordId"
      <*> o .: "workflowRecordStatus"
      <*> o .:? "workflowRecordName"
      <*> o .:? "workflowRecordClassName"
      <*> o .:? "workflowRecordConfigName"
      <*> o .:? "workflowRecordInput"
      <*> o .:? "workflowRecordOutput"
      <*> o .:? "workflowRecordError"
      <*> o .:? "workflowRecordSerialization"
      <*> o .:? "workflowRecordExecutorId"
      <*> o .:? "workflowRecordApplicationVersion"
      <*> fieldWithDefault o "workflowRecordRecoveryAttempts" 0
      <*> o .:? "workflowRecordQueueName"
      <*> fieldWithDefault o "workflowRecordCreatedAt" (timestampFromEpochMs 0)
      <*> fieldWithDefault o "workflowRecordUpdatedAt" (timestampFromEpochMs 0)
      <*> o .:? "workflowRecordStartedAt"
      <*> o .:? "workflowRecordCompletedAt"
      <*> o .:? "workflowRecordForkedFrom"
      <*> o .:? "workflowRecordParentWorkflowId"
      <*> fieldWithDefault o "workflowRecordWasForkedFrom" False
      <*> o .:? "workflowRecordOwnerXid"
      <*> o .:? "workflowRecordCreatorXid"
      <*> o .:? "workflowRecordApplicationId"
      <*> o .:? "workflowRecordAuthenticatedUser"
      <*> fieldWithDefault o "workflowRecordAuthenticatedRoles" []
      <*> o .:? "workflowRecordAssumedRole"
      <*> o .:? "workflowRecordRequest"
      <*> o .:? "workflowRecordApplicationName"
      <*> o .:? "workflowRecordDeduplicationId"
      <*> fieldWithDefault o "workflowRecordPriority" 0
      <*> o .:? "workflowRecordQueuePartitionKey"
      <*> fieldWithDefault o "workflowRecordRateLimited" False
      <*> o .:? "workflowRecordScheduleName"
      <*> o .:? "workflowRecordTimeout"
      <*> o .:? "workflowRecordDeadline"
      <*> o .:? "workflowRecordDelayUntil"
      <*> o .:? "workflowRecordDebounceDeadline"
      <*> fieldWithDefault o "workflowRecordIsDebounced" False
      <*> o .:? "workflowRecordAttributes"

instance ToJSON StepRecord where
  toJSON record =
    object
      [ "stepRecordWorkflowId" .= record.stepRecordWorkflowId,
        "stepRecordStepId" .= record.stepRecordStepId,
        "stepRecordStepName" .= record.stepRecordStepName,
        "stepRecordOutput" .= record.stepRecordOutput,
        "stepRecordError" .= record.stepRecordError,
        "stepRecordChildWorkflowId" .= record.stepRecordChildWorkflowId,
        "stepRecordSerialization" .= record.stepRecordSerialization,
        "stepRecordStartedAt" .= record.stepRecordStartedAt,
        "stepRecordCompletedAt" .= record.stepRecordCompletedAt
      ]

instance FromJSON StepRecord where
  parseJSON = withObject "StepRecord" $ \o ->
    -- The primary key and the name a replay matches on stay required:
    -- defaulting them would let an unreadable record pass as step 0 of an
    -- unnamed step. Everything else defaults, as the oracle's record does.
    StepRecord
      <$> o .: "stepRecordWorkflowId"
      <*> o .: "stepRecordStepId"
      <*> o .: "stepRecordStepName"
      <*> o .:? "stepRecordOutput"
      <*> o .:? "stepRecordError"
      <*> o .:? "stepRecordChildWorkflowId"
      <*> o .:? "stepRecordSerialization"
      <*> o .:? "stepRecordStartedAt"
      <*> o .:? "stepRecordCompletedAt"

-- | A field that may be absent from a checkpoint written by an older
-- build. Aeson's @.:?@ also reads an explicit null as absent, so a null
-- takes the default here where the oracle's serde default substitutes only
-- a missing key. The difference is benign for a forward-compatible decoder;
-- a strict-null variant would need a key-membership check first.
fieldWithDefault :: FromJSON a => Object -> Text -> a -> Parser a
fieldWithDefault object' key def = object' .:? Key.fromText key .!= def
