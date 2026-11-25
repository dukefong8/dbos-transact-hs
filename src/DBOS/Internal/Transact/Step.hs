{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings   #-}

-- | Internal step runner. Mirrors @step.rs@ for plain steps: run the body
-- once and record its output, or replay the recorded outcome without running
-- the body. A throwing body propagates: the failure is recorded at the
-- workflow level by 'runWorkflow', never as a step error row — a step that
-- throws re-runs on recovery by design.
module DBOS.Internal.Transact.Step
  ( StepError (..),
    WorkflowEvent (..),
    runStep,
    runNestedStep,
    runStepWith,
    replayStep,
    pendingStep,
    pendingStepWith,
    stepOptionsDefault,
    stepBackoff,
    StepOptions (..),
    ShouldRetry,
  )
where

import Data.Aeson (FromJSON, ToJSON)
import Data.Text qualified as Text
import DBOS.Internal.Prelude
import DBOS.Internal.SystemDB.Class qualified as SystemDB
import DBOS.Internal.SystemDB.Error qualified as SystemDBError
import DBOS.Internal.SystemDB.Types (AwaitedOutcome (..), Duration, Outcome (..), Serialization (..), SerializedWorkflowValue (..), StepRecord (..), StepTiming (..), WorkflowId (..), WorkflowRecord (..), WorkflowStatus (..), durationAsMillis, durationFromSecs, durationMicros, durationSeconds, secondsDuration, timestampNow)
import DBOS.Internal.Transact.Checkpoint (PendingStep (..), StepDurability (..), StepPlacement (..), checkHereOn, placeCall)
import DBOS.Internal.Transact.Config (Serializer (..), serializerName)
import DBOS.Internal.Transact.Connection (Connection (..))
import DBOS.Internal.Transact.Context (StepCtx (stepCtxWorkflow), WorkflowCtx (wctxConn, wctxTracer), cancelToken, cancellationToken, firstStepStatus, insideAStep, nextStepId, nextWorkflowMarker, ownerToken, stepCtxBoundary, stepStatusAt, trySync, withInheritedStepScope, withStep, withSystemDB, workflowId)
import DBOS.Internal.Transact.Error qualified as TransactError
import DBOS.Internal.Transact.Logger (LogEvent (..), LogSeverity (..), runTracer)
import DBOS.Internal.Transact.Serialization (CodecError, SerializationError, codecErrorText, codecUnknownTag, decodeWorkflowValue, encodeWorkflowValue)
import DBOS.Internal.Transact.Serialization qualified as Serialization
import System.Log.FastLogger (ToLogStr (..))

data StepError
  = StepRecordedError SerializedWorkflowValue
  | StepDatabaseError SystemDBError.Error
  | StepDecodeFailure CodecError
  | StepUnexpectedChildWorkflow WorkflowId
  | StepMissingRecordedOutput Int
  | StepInsideStep Text
  deriving stock (Eq, Show)

-- | Step-run and workflow-execution events: the announcements
-- 'runStep'/'runStepWith' make across the retry seam —
-- plain runs, replays, control ends, declines, retries, recorded outcomes,
-- preemptions and timeouts — plus the execution announcements from
-- 'DBOS.Internal.Transact.Workflow' (joins, deadlines, outcomes). Mirrors @step.rs@
-- and @workflow.rs@: span fields ride on the constructors so FastLogger
-- lines carry the same @key=value@ pairs.
data WorkflowEvent
  = StepRunning { workflowStepName :: Text, workflowStepId :: Int }
  | StepReplaying { workflowStepName :: Text, workflowStepId :: Int }
  | StepPlain { plainStepName :: Text }
  | StepControlEnded { controlStepName :: Text, controlStepId :: Int, controlAttempt :: Int }
  | StepDeclined { declinedStepName :: Text, declinedStepId :: Int, declinedAttempt :: Int, declinedDetail :: Text }
  | StepRetrying { retryingStepName :: Text, retryingStepId :: Int, retryingAttempt :: Int, retryingAttempts :: Int, retryingBackoffMs :: Integer, retryingDetail :: Text }
  | StepOutputRecorded { recordedStepName :: Text, recordedStepId :: Int }
  | StepErrorRecorded { recordedStepName :: Text, recordedStepId :: Int }
  | StepPreempted { preemptedStepName :: Text, preemptedStepId :: Int }
  | StepPreemptionUnreadable { preemptionStepName :: Text, preemptionStepId :: Int, preemptionDetail :: Text }
  | StepValueUnreadable { unreadableStepName :: Text, unreadableStepId :: Int, unreadableSerialization :: Text }
  | StepAttemptTimedOut { timedOutStepName :: Text, timedOutStepId :: Int, timedOutAfterMs :: Integer }
  | WorkflowStartErrorReplayed { workflowStartErrorParent :: Text, workflowStartErrorStep :: Int, workflowStartErrorDetail :: Text }
  | WorkflowDedupJoined { workflowHolderId :: Text, workflowDeduplicationId :: Text }
  | WorkflowChildJoined { workflowParentId :: Text, workflowParentStepId :: Int, workflowJoinedChildId :: Text }
  | WorkflowEnqueued { workflowEnqueuedId :: Text, workflowEnqueuedQueue :: Text }
  | WorkflowAlreadyOwned { workflowOwnedId :: Text }
  | WorkflowDeadlineCancelled { workflowDeadlineId :: Text }
  | WorkflowDeadlineRecordFailed { workflowDeadlineFailedId :: Text, workflowDeadlineDetail :: Text }
  | WorkflowControlEnded { workflowControlDetail :: Text }
  | WorkflowOutcomeRecordFailed { workflowOutcomeDetail :: Text }
  | WorkflowCompleted { workflowCompletedId :: Text }
  | WorkflowFailed { workflowFailedId :: Text }
  | WorkflowSuperseded { workflowSupersededId :: Text }
  | WorkflowPanicked { workflowPanickedId :: Text }
  deriving stock (Eq, Show)

instance LogEvent WorkflowEvent where
  eventSeverity StepRunning {}                  = SeverityDebug
  eventSeverity StepReplaying {}                = SeverityDebug
  eventSeverity StepPlain {}                    = SeverityDebug
  eventSeverity StepControlEnded {}             = SeverityDebug
  eventSeverity StepDeclined {}                 = SeverityDebug
  eventSeverity StepRetrying {}                 = SeverityWarning
  eventSeverity StepOutputRecorded {}           = SeverityDebug
  eventSeverity StepErrorRecorded {}            = SeverityDebug
  eventSeverity StepPreempted {}                = SeverityDebug
  eventSeverity StepPreemptionUnreadable {}     = SeverityWarning
  eventSeverity StepValueUnreadable {}          = SeverityWarning
  eventSeverity StepAttemptTimedOut {}          = SeverityDebug
  eventSeverity WorkflowStartErrorReplayed {}   = SeverityDebug
  eventSeverity WorkflowDedupJoined {}          = SeverityDebug
  eventSeverity WorkflowChildJoined {}          = SeverityDebug
  eventSeverity WorkflowEnqueued {}             = SeverityDebug
  eventSeverity WorkflowAlreadyOwned {}         = SeverityDebug
  eventSeverity WorkflowDeadlineCancelled {}    = SeverityInfo
  eventSeverity WorkflowDeadlineRecordFailed {} = SeverityError
  eventSeverity WorkflowControlEnded {}         = SeverityWarning
  eventSeverity WorkflowOutcomeRecordFailed {}  = SeverityWarning
  eventSeverity WorkflowCompleted {}            = SeverityDebug
  eventSeverity WorkflowFailed {}               = SeverityDebug
  eventSeverity WorkflowSuperseded {}           = SeverityWarning
  eventSeverity WorkflowPanicked {}             = SeverityError
  renderEvent (StepRunning name stepId') = "running step " <> name <> " (" <> showText stepId' <> ")"
  renderEvent (StepReplaying name stepId') = "replaying recorded step " <> name <> " (" <> showText stepId' <> ")"
  renderEvent (StepPlain name) =
    "the step body runs plainly step_name=" <> name
  renderEvent (StepControlEnded name stepId' attempt) =
    "a control signal ended the step; it is not retried and nothing is checkpointed step_id=" <> showText stepId' <> " step_name=" <> name <> " attempt=" <> showText attempt
  renderEvent (StepDeclined name stepId' attempt detail) =
    "the retry predicate declined this failure; the step is not retried step_id=" <> showText stepId' <> " step_name=" <> name <> " attempt=" <> showText attempt <> " error=" <> detail
  renderEvent (StepRetrying name stepId' attempt attempts backoffMs detail) =
    "the step failed and will be retried step_id=" <> showText stepId' <> " step_name=" <> name <> " attempt=" <> showText attempt <> " attempts=" <> showText attempts <> " backoff_ms=" <> showText backoffMs <> " error=" <> detail
  renderEvent (StepOutputRecorded name stepId') =
    "the step ran; its output is recorded step_id=" <> showText stepId' <> " step_name=" <> name
  renderEvent (StepErrorRecorded name stepId') =
    "the step failed; its error is recorded step_id=" <> showText stepId' <> " step_name=" <> name
  renderEvent (StepPreempted name stepId') =
    "the workflow was cancelled elsewhere; the step is preempted and records nothing step_name=" <> name <> " step_id=" <> showText stepId'
  renderEvent (StepPreemptionUnreadable name stepId' detail) =
    "could not read the workflow status for a preemptible step; it will not be preempted step_name=" <> name <> " step_id=" <> showText stepId' <> " error=" <> detail
  renderEvent (StepValueUnreadable name stepId' tag) =
    "a recorded step value holds a serialization this process cannot read step_id=" <> showText stepId' <> " step_name=" <> name <> " serialization=" <> tag
  renderEvent (WorkflowStartErrorReplayed parentId parentStepId detail) =
    "the child workflow start failed; the replay returns the same error parent_workflow_id=" <> parentId <> " step_id=" <> showText parentStepId <> " error=" <> detail
  renderEvent (StepAttemptTimedOut name stepId' afterMs) =
    "the step attempt exceeded its timeout and was stopped step_name=" <> name <> " step_id=" <> showText stepId' <> " timeout_ms=" <> showText afterMs
  renderEvent (WorkflowDedupJoined holderId deduplicationId) =
    "the deduplication key is held; the handle joins its holder workflow_id=" <> holderId <> " deduplication_id=" <> deduplicationId
  renderEvent (WorkflowChildJoined parentId parentStepId childId) =
    "the child workflow was already started; the handle joins it parent_workflow_id=" <> parentId <> " step_id=" <> showText parentStepId <> " workflow_id=" <> childId
  renderEvent (WorkflowEnqueued workflowId queue) =
    "the workflow is enqueued workflow_id=" <> workflowId <> " queue=" <> queue
  renderEvent (WorkflowAlreadyOwned workflowId) =
    "the workflow is already owned; the handle joins the existing run workflow_id=" <> workflowId
  renderEvent (WorkflowDeadlineCancelled workflowId) =
    "the workflow exceeded its deadline and is cancelled workflow_id=" <> workflowId
  renderEvent (WorkflowDeadlineRecordFailed workflowId detail) =
    "could not record the deadline cancellation workflow_id=" <> workflowId <> " error=" <> detail
  renderEvent (WorkflowControlEnded detail) =
    "a control signal ended this execution: it records no outcome of its own error=" <> detail
  renderEvent (WorkflowOutcomeRecordFailed detail) =
    "could not record the workflow's outcome: the row stays PENDING error=" <> detail
  renderEvent (WorkflowCompleted workflowId) =
    "the workflow completed; its output is recorded workflow_id=" <> workflowId
  renderEvent (WorkflowFailed workflowId) =
    "the workflow failed; its error is recorded workflow_id=" <> workflowId
  renderEvent (WorkflowSuperseded workflowId) =
    "another execution recorded this workflow's outcome first workflow_id=" <> workflowId
  renderEvent (WorkflowPanicked workflowId) =
    "the workflow body panicked: no outcome is recorded, and the row stays PENDING for a later executor to recover workflow_id=" <> workflowId

instance ToLogStr WorkflowEvent where
  toLogStr = toLogStr . renderLine

-- | Execute or replay one checkpointed operation through the SystemDB
-- class. The id is allocated from the execution's counter on the explicit
-- context; the body sees that id in the context it is handed only while it
-- runs. Body exceptions escape without a checkpoint, so shutdown and
-- infrastructure failures remain recoverable rather than being recorded as
-- application results.
--
-- Leaf rule: a call made inside a step body runs plainly — no id is
-- allocated and nothing is checkpointed — mirroring @StepDurability::Plain@.
--
-- Run and replay announcements go through the context's tracer, so the
-- same call sites log to FastLogger in production and to the io-sim trace
-- in simulations with no logger argument at all.
runStep :: forall value e m exec. (FromJSON value, FromJSON e, ToJSON value, MonadSTM m, MonadTime m, MonadThread m, MonadMask m)
        => WorkflowCtx exec m -> Text -> (StepCtx exec m -> m value) -> m (Either (TransactError.Error e) value)
runStep wctx name body = do
  stepped <- insideAStep wctx
  if stepped
    then do
      runTracer wctx.wctxTracer (StepPlain name)
      value <- body (stepCtxBoundary wctx)
      pure (Right value)
    else do
      let workflowId' = WorkflowId (workflowId wctx)
      stepId' <- nextStepId wctx
      -- 'started_at' covers the lookup round-trip, as in the oracle.
      startedAt <- timestampNow
      checked <- withSystemDB wctx (\db -> SystemDB.checkStep db workflowId' stepId' name)
      case checked of
        Left err -> pure (Left (TransactError.fromExecution err))
        Right (Just recorded) -> do
          runTracer wctx.wctxTracer (StepReplaying name stepId')
          pure (replayStep name stepId' recorded)
        Right Nothing -> do
          runTracer wctx.wctxTracer (StepRunning name stepId')
          marker <- nextWorkflowMarker wctx
          value <- withStep wctx marker (firstStepStatus stepId') body
          completedAt <- timestampNow
          let encoded = encodeWorkflowValue value
              serialization = case encoded.serializedSerialization of
                Nothing                    -> Nothing
                Just (Serialization name') -> Just name'
          -- Force the payload now: a throwing ToJSON is recorded as the
          -- step's error (Rust 0.6's EncodedError::refused), not left to
          -- escape after the id was spent.
          forced <- trySync (pure $! Text.length encoded.serializedText) :: m (Either SomeException Int)
          case forced of
            Left exn -> do
              let refused = TransactError.ErrorSerialization {what = "result", message = showText exn}
                  refusedText =
                    TransactError.encodeErrorText
                      (TransactError.ErrorSerialization {what = "result", message = showText exn} :: TransactError.Error TransactError.EngineOnly)
              written <-
                withSystemDB
                  wctx
                  ( \db ->
                      SystemDB.recordStep
                        db
                        workflowId'
                        stepId'
                        name
                        (OutcomeError refusedText)
                        Nothing
                        (Just (StepTiming startedAt completedAt))
                        (ownerToken wctx)
                  )
              case written of
                Left err -> pure (Left (TransactError.fromExecution err))
                Right () -> do
                  runTracer wctx.wctxTracer (StepErrorRecorded name stepId')
                  pure (Left refused)
            Right _ -> do
              written <-
                withSystemDB
                  wctx
                  ( \db ->
                      SystemDB.recordStep
                        db
                        workflowId'
                        stepId'
                        name
                        (OutcomeOutput (Just encoded.serializedText))
                        serialization
                        (Just (StepTiming startedAt completedAt))
                        (ownerToken wctx)
                  )
              case written of
                Left err -> pure (Left (TransactError.fromExecution err))
                Right () -> do
                  runTracer wctx.wctxTracer (StepOutputRecorded name stepId')
                  pure (Right value)

-- | The step-scope entry: a call made inside a step body runs plainly —
-- no id is allocated and nothing is checkpointed — mirroring the leaf
-- rule. It cannot allocate even if asked: the narrowed view exposes no
-- allocator, and the allocating entry demands the workflow view this
-- scope does not hold.
runNestedStep :: Monad m
              => StepCtx exec m ->
                 Text ->
                 (StepCtx exec m -> m value) ->
                 m (Either (TransactError.Error e) value)
runNestedStep sctx name body = do
  runTracer sctx.stepCtxWorkflow.wctxTracer (StepPlain name)
  Right <$> body sctx

-- | The recorded outcome of a step, replayed without entering the body.
-- A recorded error replays as the typed error it was recorded as, so a
-- replay refuses again exactly as the first run did; a payload this build
-- cannot read keeps the previous generic failure. Mirrors the oracle,
-- where the recorded error deserializes back into the error the step
-- reported. A row carrying a child workflow id is decoded the same way:
-- the oracle ignores it and reads the outcome, and the child-start and
-- await paths adopt such rows through their own checks.
replayStep :: (FromJSON value, FromJSON e) => Text -> Int -> StepRecord -> Either (TransactError.Error e) value
replayStep name _stepId record =
  case record.stepRecordError of
      Just errorText -> case record.stepRecordSerialization of
        -- A tag this build cannot read is the oracle's
        -- UnknownSerialization, not a text decode failure.
        Just tag | tag /= serializerName PortableJson ->
          Left (TransactError.fromSerializationError (Serialization.UnknownSerialization {name = tag}))
        _ -> case TransactError.decodeErrorText errorText of
          Right err -> Left err
          Left _    -> Left (TransactError.StepFailed name errorText)
      Nothing ->
        -- A NULL output column is the recorded unit result, not a missing
        -- one: the oracle decodes it as JSON @null@. Keep the same codec
        -- path, with no payload to hand it.
        case
            decodeWorkflowValue
              "result"
              ((\output -> SerializedWorkflowValue output (Serialization <$> record.stepRecordSerialization)) <$> record.stepRecordOutput)
          of
          Left err    -> Left (codecFailure err)
          Right value -> Right value
  where
    codecFailure err = case codecUnknownTag err of
      Just tag -> TransactError.fromSerializationError (Serialization.UnknownSerialization {name = tag})
      Nothing  -> TransactError.fromSerializationError (Serialization.Deserialization "result" (codecErrorText err))

-- | How a step retries, times out and decides. Mirrors Rust @StepOptions@.
-- Defaults are the three-way majority: one attempt (no retrying), a
-- one-second interval, a 2.0 rate, and a one-hour cap.
--
-- 'ShouldRetry' is Rust's @ShouldRetry@ predicate alias (minus the @Arc@:
-- predicates here are plain functions, shared by reference, not by atomics).
type ShouldRetry e = TransactError.Error e -> Bool

data StepOptions e = StepOptions
  { maxAttempts :: Int,
    interval    :: Duration,
    backoffRate :: Double,
    maxInterval :: Duration,
    timeout     :: Maybe Duration,
    preemptible :: Bool,
    shouldRetry :: Maybe (ShouldRetry e)
  }

-- | The defaults above: a plain step does not retry.
stepOptionsDefault :: StepOptions e
stepOptionsDefault =
  StepOptions
    { maxAttempts = 1,
      interval = secondsDuration 1,
      backoffRate = 2.0,
      maxInterval = secondsDuration 3600,
      timeout = Nothing,
      preemptible = False,
      shouldRetry = Nothing
    }

instance Show (StepOptions e) where
  show options =
    "StepOptions {max_attempts = "
      <> show options.maxAttempts
      <> ", interval = "
      <> show options.interval
      <> ", backoff_rate = "
      <> show options.backoffRate
      <> ", max_interval = "
      <> show options.maxInterval
      <> ", timeout = "
      <> show options.timeout
      <> ", preemptible = "
      <> show options.preemptible
      <> ", should_retry = "
      <> show (isJust options.shouldRetry)
      <> "}"

-- | The wait before the attempt following @failures@ failures:
-- @interval * rate^failures@, capped, with a nonsensical rate saturating to
-- the cap rather than aborting. Mirrors @StepOptions::backoff@.
stepBackoff :: StepOptions e -> Int -> Duration
stepBackoff options failures =
  let grown = durationSeconds options.interval * (options.backoffRate ** fromIntegral failures)
   in case durationFromSecs grown of
        -- A nonsensical rate (negative, NaN, infinite) or a wait at or past
        -- the cap saturates to the cap rather than aborting.
        Just duration | duration < options.maxInterval -> duration
        _                                              -> options.maxInterval

-- | 'runStep' with the oracle's retry seam: the body returns its
-- failure as a value, the options decide whether it is worth retrying, each
-- attempt gets its own timeout, and the final outcome is checkpointed once.
-- A control error (a system-database failure, a cancellation) ends the step
-- without a checkpoint, so a cancelled or interrupted step re-runs rather
-- than replaying as permanently failed.
--
-- Leaf rule, as in 'runStep': inside a step body the call runs
-- plainly once, uncheckpointed.
runStepWith :: (FromJSON value, FromJSON e, ToJSON value, ToJSON e, Show e, MonadDelay m, MonadTime m, MonadAsync m, MonadMask m)
            => StepOptions e ->
               WorkflowCtx exec m ->
               Text ->
               (StepCtx exec m -> m (Either (TransactError.Error e) value)) ->
               m (Either (TransactError.Error e) value)
runStepWith options wctx name body =
  placeCall wctx >>= \placement -> driveStepWith options wctx name placement body

-- | A durable step built at its position and not yet run: the call claims
-- its id here, where it is written, and 'pendingRun' drives exactly what
-- 'driveStepWith' does when the pending value is awaited or raced.
-- Mirrors Rust @PendingStep@ for steps; a pending value that is dropped
-- unconsumed still spent its id, which is what keeps a replay's numbering
-- stable.
pendingStepWith :: (FromJSON value, FromJSON e, ToJSON value, ToJSON e, Show e, MonadDelay m, MonadTime m, MonadAsync m, MonadMask m)
                => StepOptions e ->
                   WorkflowCtx exec m ->
                   Text ->
                   (StepCtx exec m -> m (Either (TransactError.Error e) value)) ->
                   m (PendingStep exec m (Either (TransactError.Error e) value))
pendingStepWith options wctx name body = do
  placement <- placeCall wctx
  pure
    PendingStep
      { name = name,
        placement = Just placement,
        pendingRun = driveStepWith options wctx name placement body
      }

-- | 'pendingStepWith' with the default options: a plain step.
pendingStep :: (FromJSON value, FromJSON e, ToJSON value, ToJSON e, Show e, MonadDelay m, MonadTime m, MonadAsync m, MonadMask m)
            => WorkflowCtx exec m ->
               Text ->
               (StepCtx exec m -> m (Either (TransactError.Error e) value)) ->
               m (PendingStep exec m (Either (TransactError.Error e) value))
pendingStep = pendingStepWith stepOptionsDefault

-- | Drives a placed call: check where it stands, replay its recorded row,
-- or run and record it. Building and driving are separate so a race can
-- build every branch — claiming every id — before any branch runs.
driveStepWith :: (FromJSON value, FromJSON e, ToJSON value, ToJSON e, Show e, MonadDelay m, MonadTime m, MonadAsync m, MonadMask m)
              => StepOptions e ->
                 WorkflowCtx exec m ->
                 Text ->
                 StepPlacement exec m ->
                 (StepCtx exec m -> m (Either (TransactError.Error e) value)) ->
                 m (Either (TransactError.Error e) value)
driveStepWith options wctx name placement body = do
  placed <- checkHereOn wctx placement name
  case placed of
    Left err -> pure (Left err)
    Right DurabilityPlain -> do
      let sctx = case placement of
            PlacementInsideStep built -> built
            _                         -> stepCtxBoundary wctx
      runTracer sctx.stepCtxWorkflow.wctxTracer (StepPlain name)
      body sctx
    Right (DurabilityRecorded wctx' stepId') -> driveAt wctx' stepId'
  where
    driveAt wctx' stepId' = do
      let workflowId' = WorkflowId (workflowId wctx')
      -- 'started_at' covers the lookup round-trip, as in the oracle.
      startedAt <- timestampNow
      checked <- withSystemDB wctx' (\db -> SystemDB.checkStep db workflowId' stepId' name)
      case checked of
        Left err -> pure (Left (TransactError.fromExecution err))
        Right (Just recorded) -> do
          runTracer wctx'.wctxTracer (StepReplaying name stepId')
          pure (replayStep name stepId' recorded)
        Right Nothing -> do
          outcome <- attemptLoop workflowId' stepId' 1 []
          -- A control signal — a cancellation, an interruption, a database
          -- failure — is not an outcome: the step returns it with the row
          -- untouched, so a resume runs it again rather than replaying a
          -- verdict it never reached.
          case outcome of
            Left err | isControlError err -> pure (Left err)
            _ -> do
              completedAt <- timestampNow
              let timing = Just (StepTiming startedAt completedAt)
                  serialization = Just (serializerName wctx'.wctxConn.connSerializer)
              written <- case outcome of
                Right value -> do
                  let encoded = encodeWorkflowValue value
                      outputSerialization = case encoded.serializedSerialization of
                        Nothing                          -> serialization
                        Just (Serialization encodedName) -> Just encodedName
                  withSystemDB
                    wctx'
                    ( \db ->
                        SystemDB.recordStep
                          db
                          workflowId'
                          stepId'
                          name
                          (OutcomeOutput (Just encoded.serializedText))
                          outputSerialization
                          timing
                          (ownerToken wctx')
                    )
                Left err ->
                  withSystemDB
                    wctx'
                    ( \db ->
                        SystemDB.recordStep
                          db
                          workflowId'
                          stepId'
                          name
                          (OutcomeError (TransactError.encodeErrorText err))
                          serialization
                          timing
                          (ownerToken wctx')
                    )
              case written of
                Left err -> pure (Left (TransactError.fromExecution err))
                Right () -> case outcome of
                  Right _ -> do
                    runTracer wctx'.wctxTracer (StepOutputRecorded name stepId')
                    pure outcome
                  Left _ -> do
                    runTracer wctx'.wctxTracer (StepErrorRecorded name stepId')
                    pure outcome
      where
        attempts = max 1 options.maxAttempts
        attemptLoop workflowId' stepId' attempt failures = do
          -- A preemptible step observes an externally cancelled workflow before
          -- every attempt and stops without checkpointing, as the oracle's
          -- preemption does. Plain steps never poll.
          preempted <- if options.preemptible then checkCancelled workflowId' else pure False
          if preempted
            then do
              runTracer wctx'.wctxTracer (StepPreempted name stepId')
              pure (Left (TransactError.fromSystemDB (SystemDBError.WorkflowCancelled {workflowId = workflowId wctx'})))
            else do
              marker <- nextWorkflowMarker wctx'
              rest workflowId' stepId' attempt failures marker
        rest workflowId' stepId' attempt failures marker = do
          let status =
                stepStatusAt stepId' (fromIntegral attempt) (fromIntegral attempts)
          result <-
            withStep wctx' marker status $ \sctx -> do
              let timedOut task limit = do
                    -- The token fires before the body is dropped, as in the
                    -- oracle: work watching it stops first, then the task dies.
                    token <- cancellationToken sctx
                    cancelToken token
                    cancel task
                    runTracer wctx'.wctxTracer (StepAttemptTimedOut name stepId' (durationAsMillis limit))
                    pure (Left (TransactError.StepTimeout {step = name, timeout = limit}))
                  preempted task = do
                    token <- cancellationToken sctx
                    cancelToken token
                    cancel task
                    runTracer wctx'.wctxTracer (StepPreempted name stepId')
                    pure
                      ( Left
                          ( TransactError.fromSystemDB
                              (SystemDBError.WorkflowCancelled {workflowId = workflowId wctx'})
                          )
                      )
                  withObserver task observer = do
                    finished <- race (wait task) (wait observer)
                    case finished of
                      -- The body is the preferred arm: a body that finished
                      -- at the same instant keeps its outcome. The observer
                      -- is cancelled here because 'race' only cancels the
                      -- losing wait, not the async behind it.
                      Left value -> cancel observer >> pure value
                      Right ()   -> preempted task
                  withObserverAndTimeout task observer limit = do
                    finished <- race (race (wait task) (wait observer)) (threadDelay (durationMicros limit))
                    case finished of
                      Left (Left value) -> cancel observer >> pure value
                      Left (Right ()) -> preempted task
                      Right () -> do
                        -- The timer won the wait, but the oracle polls the
                        -- body before the expiry: one that finished at the
                        -- same instant keeps its outcome rather than being
                        -- recorded as a timeout.
                        atExpiry <- poll task
                        case atExpiry of
                          Just (Right value) -> cancel observer >> pure value
                          -- The body panicked at the same instant: propagate
                          -- the panic, never record it as a timeout.
                          Just (Left exn)    -> cancel observer >> throwIO exn
                          _                  -> timedOut task limit >>= \outcome -> cancel observer >> pure outcome
                  withoutObserver limit = do
                    task <- async (withInheritedStepScope wctx' sctx (body sctx))
                    finished <- race (wait task) (threadDelay (durationMicros limit))
                    case finished of
                      Left value -> pure value
                      -- As above: a body that completed by the time the
                      -- timer arm runs wins the tie.
                      Right () -> do
                        atExpiry <- poll task
                        case atExpiry of
                          Just (Right value) -> pure value
                          -- As above: a body that panicked at the expiry
                          -- propagates its exception instead of a timeout.
                          Just (Left exn)    -> throwIO exn
                          _                  -> timedOut task limit
              if options.preemptible
                then do
                  task <- async (withInheritedStepScope wctx' sctx (body sctx))
                  observer <- async observeCancellation
                  case options.timeout of
                    Nothing    -> withObserver task observer
                    Just limit -> withObserverAndTimeout task observer limit
                else case options.timeout of
                  Nothing    -> body sctx
                  Just limit -> withoutObserver limit
          case result of
            Right value -> pure (Right value)
            Left err
              | isControlError err -> do
                  runTracer wctx'.wctxTracer (StepControlEnded name stepId' attempt)
                  pure (Left err)
              | attempt >= attempts -> pure (Left (finalFailure attempt (failures <> [err])))
              | declined err -> do
                  runTracer wctx'.wctxTracer (StepDeclined name stepId' attempt (TransactError.renderTransactError err))
                  pure (Left (finalFailure attempt (failures <> [err])))
              | otherwise -> do
                  let backoff = stepBackoff options (attempt - 1)
                  runTracer wctx'.wctxTracer (StepRetrying name stepId' attempt attempts (durationAsMillis backoff) (TransactError.renderTransactError err))
                  threadDelay (durationMicros backoff)
                  attemptLoop workflowId' stepId' (attempt + 1) (failures <> [err])
        finalFailure attemptCount errs
          | null (init errs) = last errs
          | otherwise =
              TransactError.MaxStepRetriesExceeded
                { step = name,
                  attempts = attemptCount,
                  errors = errs
                }
        declined err = case options.shouldRetry of
          Just predicate -> not (predicate err)
          Nothing        -> False
        isControlError err = case TransactError.controlOf err of
          Just _  -> True
          Nothing -> False
        checkCancelled workflowId' = do
          found <- withSystemDB wctx' (\db -> SystemDB.getWorkflow db workflowId')
          pure $ case found of
            Right (Just WorkflowRecord {workflowRecordStatus = status}) -> status == Cancelled
            _                                                           -> False
        -- A preemptible step watches the workflow for its whole life, not
        -- only before an attempt: it waits on its own row's settlement, as
        -- the oracle's @await_workflow_result@ observer does, and only a
        -- cancellation fires it. A terminal outcome that is not a
        -- cancellation (or a read the retry policy will not retry) means
        -- there is nothing to preempt for, so the observer parks and lets
        -- the attempt finish on its own terms.
        observeCancellation = do
          waited <-
            withSystemDB wctx' $ \db ->
              SystemDB.awaitWorkflowResult
                db
                (WorkflowId (workflowId wctx'))
                wctx'.wctxConn.connOutcomePollInterval
                True
          case waited of
            Right AwaitedCancelled -> pure ()
            Right _ -> park
            Left err -> do
              runTracer wctx'.wctxTracer (StepPreemptionUnreadable name stepId' (SystemDBError.renderError err))
              park
        -- A timer, not an empty STM retry: GHC delivers
        -- 'BlockedIndefinitelyOnSTM' to an STM transaction that can never
        -- succeed, and this thread is meant to stay blocked until the step
        -- ends. A delay is interruptible, so cancelling the observer still
        -- ends the park.
        park = forever (threadDelay 60000000)
