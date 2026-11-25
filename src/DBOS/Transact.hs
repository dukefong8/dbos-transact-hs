module DBOS.Transact
  ( -- * Lifecycle (lifecycle-): configure, launch, recover, shut down
  -- lifecycle-config
    ApplicationVersion (..),
    Config (..),
    IdleTransactionTimeout (..),
    PollingConcurrency (PollingDefault, PollingUnlimited),
    pollingAtMost,
    configNew,
    configFromEnv,
    validateConfig,
    Environment (..),
    DBOS,
    newDBOS,
    Executor,
    isLaunched,
    launch,
    launchWithEnvironment,
    shutdown,
    shutdownWith,
    ShutdownOptions (..),
    shutdownOptionsDefault,
    registerWorkflow,
    registerWorkflowRef,

  -- * Workflow (workflow-): bodies, starts, handles, observations, control
  -- workflow-background: registration identity, starts, children
    WorkflowName (..),
    QualifiedWorkflowName,
    newQualifiedWorkflowName,
    methodQualifiedWorkflowName,
    instanceQualifiedWorkflowName,
    WorkflowRef,
    WorkflowCtx,
    runWorkflow,
    runWorkflowRef,
    startWorkflow,
    startChildWorkflow,
    awaitChild,

  -- error channel: returned by every body (no dedicated ref)
    Error (..),
    EngineOnly,
    DurableError,
    RegistryError,
    renderRegistryError,
    SerializationError,
    renderSerializationError,

  -- workflow-introspection: ids, records, statuses, handles, fan-out
    WorkflowId (..),
    WorkflowIdReusePolicy (..),
    AttributeUpdate (..),
    WorkflowStatus (..),
    WorkflowRecord (..),
    WorkflowFilter (..),
    defaultWorkflowFilter,
    AppScope (..),
    Timestamp,
    timestampFromEpochMs,
    timestampToEpochMs,
    VersionInfo (..),
    isTerminal,
    workflowStatusText,
    workflowId,
    retrieveWorkflow,
    retrieveWorkflowInWorkflow,
    listWorkflowSteps,
    ListWorkflowStepsOptions (..),
    defaultListWorkflowStepsOptions,
    listWorkflowStepsWith,
    listWorkflowStepsInWorkflow,
    listWorkflowStepsWithInWorkflow,
    listWorkflows,
    listQueuedWorkflows,
    listAppVersions,
    latestAppVersion,
    promoteAppVersion,
    promoteAppVersionFor,
    listWorkflowsInWorkflow,
    listWorkflowIdsByName,
    fetchWorkflowStatuses,
    getWorkflowStatus,
    getWorkflowRecord,
    StepInfo (..),
    StepOutcome (..),
    StepOutput (..),
    StepFailure (..),
    PortableWorkflowError (..),
    WorkflowHandle (workflowId),
    pollingHandle,
    handleStatus,
    handleResult,
    pendingAwait,
    selectWorkflow,
    joinWorkflows,
    waitForWorkflow,
    waitForFirstWorkflow,
    waitForWorkflows,

  -- workflow-timeout: budgets and deadlines
    Timeout (..),
    RunOptions (..),
    StartOptions (..),
    runOptionsDefault,
    startOptionsDefault,

  -- workflow-control: cancel, resume, delete, fork, attributes
    cancelWorkflow,
    cancelWorkflows,
    cancelWorkflowInWorkflow,
    cancelWorkflowsInWorkflow,
    resumeWorkflow,
    resumeWorkflows,
    resumeWorkflowInWorkflow,
    resumeWorkflowsInWorkflow,
    deleteWorkflow,
    deleteWorkflows,
    deleteWorkflowInWorkflow,
    deleteWorkflowsInWorkflow,
    ForkPoint (..),
    ForkOptions (..),
    defaultForkOptions,
    forkWorkflow,
    forkWorkflows,
    forkWorkflowInWorkflow,
    forkWorkflowsInWorkflow,
    forkFrom,
    forkFromInWorkflow,
    RewindOptions (..),
    defaultRewindOptions,
    ResumeOptions (..),
    defaultResumeOptions,
    rewindWorkflow,
    rewindWorkflows,
    rewindWorkflowInWorkflow,
    rewindWorkflowsInWorkflow,
    updateWorkflowAttributes,
    updateWorkflowAttributesInWorkflow,
    mergeWorkflowAttributes,
    mergeWorkflowAttributesInWorkflow,

  -- durable races (select.rs; arms are pendings, cf. fan-out above; no dedicated ref)
    SelectArm (..),
    Winner (..),
    selectStep,

  -- * Step (step-): durable units of work
  -- step-basics
    StepError (..),
    StepCtx,
    runStep,
    runNestedStep,
    pendingStep,
    pendingStepWith,
    PendingStep,

  -- step-retries, step-timeouts
    runStepWith,
    stepOptionsDefault,
    StepOptions (..),
    stepCtxCancellationToken,

  -- step-transactions (datasource.rs — port's own seam, ADR-0021)
    IsolationLevel (..),
    TransactionConfig (..),
    transactionConfigDefault,
    Tx (..),
    DataSource (..),
    runTxStep,
    runTxOutside,
    AppDataSource,
    acquireAppDataSource,
    acquireAppDataSourceIn,
    acquireAppDataSourceInFromEnv,
    releaseAppDataSource,
    verifyAppDataSource,
    runAppSession,
    toDataSource,
    registerDataSource,

  -- * Queue: concurrency control for workflows
  -- queue-basics
    Queue (..),
    QueueOptions (..),
    RateLimit (..),
    defaultQueueOptions,
    registerQueue,
    enqueueWorkflow,
    enqueueWorkflowByName,
    enqueueWorkflowByNameInWorkflow,

  -- queue-management: inspect and change queues at runtime
    queue,
    listQueues,
    updateQueue,
    QueueChange (..),
    Change (..),
    defaultQueueChange,
    deleteQueue,
    QueueConflict (..),

  -- queue-deduplication, queue-delay: the QueueRequest shape
    QueueRequest (..),
    DuplicationPolicy (..),
    queueRequestNew,
    validateEnqueue,
    WorkflowDelay (..),
    setWorkflowDelay,
    setWorkflowDelayInWorkflow,

  -- * Communication: events and messages between workflows
  -- comm-events
    setEvent,
    getEvent,
    pendingGetEvent,
    pendingSetEvent,
    getWorkflowEvent,
    getAllEvents,

  -- comm-messages
    Topic (..),
    IdempotencyKey (..),
    SendMessage (..),
    Forks (..),
    SendOptions (..),
    sendOptionsDefault,
    EncodedSendMessage (..),
    send,
    sendWith,
    sendBulk,
    sendBulkWith,
    sendWorkflowMessage,
    sendWorkflowMessages,
    recv,

  -- * Pattern (pattern-): composed durable shapes
  -- pattern-sleep
    Duration,
    millisDuration,
    secondsDuration,
    sleepStep,
    pendingSleep,
    sleepPlain,

  -- pattern-patch
    patchStep,
    deprecatePatchStep,
    pendingPatch,
    pendingDeprecatePatch,

  -- pattern-idempotency: WorkflowId, StartOptions.startWorkflowId (see Workflow)

  -- pattern-debouncing (TypeScript Debouncer options; Rust debouncer.rs engine surface, S10)
    DebounceOptions (..),
    Debouncer (..),
    DebouncerClient (..),
    debouncerClientNew,
    debouncerNew,
    debounceOptionsDefault,
    debounce,
    debounceWith,
    debounceClient,
    debounceClientWith,
    debounceInWorkflow,
    debounceOperation,

  -- * Durable streams
    StreamReader,
    ReadStreamOptions (..),
    defaultReadStreamOptions,
    readStream,
    readStreamFrom,
    writeStream,
    closeStream,
    toVectorStream,
    foldVectorStream,

  -- * Testing (test-): test-setup describes process, not API — no dedicated facade entries
  -- * Client (client-): external access without launch
  -- client-setup (mirrors the executor surface)
    Client,
    ClientConfig (..),
    clientConfigNew,
    clientConfigFromEnv,
    validateClientConfig,
    clientOutcomePollInterval,
    connectClient,
    closeClient,
    withClientTransaction,
    clientRetrieveWorkflow,
    clientWorkflowStatus,
    clientWorkflowRecord,
    clientWaitFirst,
    clientSendMessage,
    clientSendMessages,
    clientSendMessageInTx,
    clientSendMessagesInTx,
    clientGetEvent,
    clientCancelWorkflows,
    clientResumeWorkflows,
    clientDeleteWorkflows,
    clientForkWorkflows,
    clientRewindWorkflows,
    clientUpdateWorkflowAttributes,
    clientMergeWorkflowAttributes,
    clientSetWorkflowDelay,
    clientListQueues,
    clientListQueuedWorkflows,
    clientReadStream,
    clientReadStreamFrom,
    clientRegisterQueue,
    clientRetrieveQueue,
    clientUpdateQueue,
    clientDeleteQueue,
    clientListWorkflows,
    clientListWorkflowSteps,
    clientListWorkflowStepsWith,
    clientListAppVersions,
    clientLatestAppVersion,
    clientPromoteVersion,
    clientPromoteVersionFor,

  -- client-enqueue
    EnqueueOptions (..),
    enqueueOptionsNew,
    clientEnqueueWorkflow,
    clientEnqueueWorkflowInTx,
    clientEnqueueWorkflowWith,

  -- Serialization
    Serialization (..),
    SerializedWorkflowValue (..),
    Serializer (..),
    serializerName,
    CodecError (..),
    WorkflowInput,
    PortableArgs (..),
    decodeWorkflowInput,
    decodeWorkflowValue,
    decodeErrorText,
    encodeWorkflowInput,
    encodeWorkflowValue,

  -- domain-event tracing (app use-path: severity-tagged lines through a body's context)
    logDebug,
    logInfo,
    logWarn,
    logError,

  -- * Deferred (not yet ported): named here so the absence is documented
  -- where an app author would look for it. Schedules are deferred
  -- entirely (ADR-0036): no @Schedule*@ surface exists yet. The send and
  -- event paths take no serialization option: the port writes
  -- @portable_json@ everywhere and reads both native and portable rows
  -- (ADR-0038), so a @SendOptions.serialization@ or @SetEventOptions@
  -- would have exactly one legal value. The pending surface is partial:
  -- steps, sleeps, set events, instance-bound reads, and awaits all build
  -- pending values (@pendingStep@, @pendingSleep@, @pendingSetEvent@,
  -- @pendingGetEvent@, @pendingAwait@, raced with @selectStep@ and polled
  -- with @awaitChild@), but there is no pending send or recv, no
  -- instance-free pending @getEvent@, and no join combinator — the eager
  -- calls checkpoint the same rows.
  )
where

import DBOS.Internal.Transact.Checkpoint (PendingStep)
import DBOS.Internal.Transact.Client (Client (..), ClientConfig (..), EnqueueOptions (..), clientCancelWorkflows, clientConfigFromEnv, clientConfigNew, clientDeleteQueue, clientDeleteWorkflows, clientForkWorkflows, clientGetEvent, clientLatestAppVersion, clientListAppVersions, clientListQueues, clientListQueuedWorkflows, clientListWorkflowSteps, clientListWorkflowStepsWith, clientListWorkflows, clientOutcomePollInterval, clientPromoteVersion, clientReadStream, clientReadStreamFrom, clientRegisterQueue, clientRetrieveQueue, clientResumeWorkflows, clientRewindWorkflows, clientSetWorkflowDelay, clientSendMessage, clientSendMessageInTx, clientSendMessages, clientSendMessagesInTx, clientUpdateQueue, clientUpdateWorkflowAttributes, clientMergeWorkflowAttributes, clientPromoteVersionFor, closeClient, connectClient, clientEnqueueWorkflow, clientEnqueueWorkflowInTx, clientEnqueueWorkflowWith, enqueueOptionsNew, clientRetrieveWorkflow, validateClientConfig, withClientTransaction, clientWorkflowStatus, clientWorkflowRecord, clientWaitFirst)
import DBOS.Internal.Transact.Config (Config (..), Serializer (..), configFromEnv, configNew, serializerName, validateConfig)
import DBOS.Internal.Transact.Connection ()
import DBOS.Internal.Transact.Context (StepCtx, WorkflowCtx, stepCtxCancellationToken, workflowId)
import DBOS.Internal.Transact.Datasource (DataSource (..), IsolationLevel (..), TransactionConfig (..), Tx (..), runTxOutside, runTxStep, transactionConfigDefault)
import DBOS.Internal.Transact.Datasource.Postgres (AppDataSource, acquireAppDataSource, acquireAppDataSourceIn, acquireAppDataSourceInFromEnv, releaseAppDataSource, runAppSession, toDataSource, verifyAppDataSource)
import DBOS.Internal.Transact.Debouncer (DebounceOptions (..), Debouncer (..), DebouncerClient (..), debounce, debounceClient, debounceClientWith, debounceInWorkflow, debounceOperation, debounceOptionsDefault, debounceWith, debouncerClientNew, debouncerNew)
import DBOS.Internal.Transact.Error (DurableError, EngineOnly, Error (..), decodeErrorText)
import DBOS.Internal.Transact.Event (getEvent, pendingGetEvent, pendingSetEvent, setEvent)
import DBOS.Internal.Transact.Handle (WorkflowHandle (..), awaitChild, handleResult, handleStatus, pendingAwait, pollingHandle)
import DBOS.Internal.Transact.Identity (Environment (..))
import DBOS.Internal.Transact.Instance (DBOS, Executor, cancelWorkflow, cancelWorkflows, deleteWorkflow, deleteWorkflows, enqueueWorkflow, enqueueWorkflowByName, fetchWorkflowStatuses, forkFrom, forkWorkflow, forkWorkflows, getAllEvents, getWorkflowEvent, getWorkflowRecord, getWorkflowStatus, isLaunched, launch, launchWithEnvironment, listWorkflowIdsByName, listWorkflowSteps, listWorkflowStepsWith, listQueuedWorkflows, listWorkflows, mergeWorkflowAttributes, newDBOS, registerDataSource, registerWorkflow, registerWorkflowRef, resumeWorkflow, resumeWorkflows, retrieveWorkflow, rewindWorkflow, rewindWorkflows, runWorkflow, runWorkflowRef, sendWorkflowMessage, sendWorkflowMessages, setWorkflowDelay, shutdown, shutdownOptionsDefault, shutdownWith, ShutdownOptions (..), startWorkflow, updateWorkflowAttributes, listAppVersions, latestAppVersion, promoteAppVersion, promoteAppVersionFor)
import DBOS.Internal.Transact.Logger (logDebug, logError, logInfo, logWarn)
import DBOS.Internal.Transact.Management (ListWorkflowStepsOptions (..), PortableWorkflowError (..), StepFailure (..), StepInfo (..), StepOutcome (..), StepOutput (..), cancelWorkflowInWorkflow, cancelWorkflowsInWorkflow, defaultListWorkflowStepsOptions, deleteWorkflowInWorkflow, deleteWorkflowsInWorkflow, forkFromInWorkflow, forkWorkflowInWorkflow, forkWorkflowsInWorkflow, listWorkflowStepsInWorkflow, listWorkflowStepsWithInWorkflow, listWorkflowsInWorkflow, mergeWorkflowAttributesInWorkflow, resumeWorkflowInWorkflow, resumeWorkflowsInWorkflow, retrieveWorkflowInWorkflow, rewindWorkflowInWorkflow, rewindWorkflowsInWorkflow, setWorkflowDelayInWorkflow, updateWorkflowAttributesInWorkflow)
import DBOS.Internal.Transact.Message (Forks (..), SendMessage (..), SendOptions (..), recv, send, sendBulk, sendBulkWith, sendOptionsDefault, sendWith)
import DBOS.Internal.Transact.Patch (deprecatePatchStep, patchStep, pendingDeprecatePatch, pendingPatch)
import DBOS.Internal.Transact.Queue (Queue (..), QueueChange (..), QueueConflict (..), QueueOptions (..), defaultQueueChange, defaultQueueOptions, deleteQueue, listQueues, queue, registerQueue, updateQueue)
import DBOS.Internal.Transact.Registry (RegistryError, renderRegistryError)
import DBOS.Internal.Transact.Select (SelectArm (..), Winner (..), selectStep)
import DBOS.Internal.Transact.Serialization (CodecError (..), PortableArgs (..), SerializationError, WorkflowInput, decodeWorkflowInput, decodeWorkflowValue, encodeWorkflowInput, encodeWorkflowValue, renderSerializationError)
import DBOS.Internal.Transact.Sleep (pendingSleep, sleepPlain, sleepStep)
import DBOS.Internal.Transact.Step (StepError (..), StepOptions (..), pendingStep, pendingStepWith, runNestedStep, runStep, runStepWith, stepOptionsDefault)
import DBOS.Internal.Transact.Stream (ReadStreamOptions (..), StreamReader, closeStream, defaultReadStreamOptions, foldVectorStream, readStream, readStreamFrom, toVectorStream, writeStream)
import DBOS.Internal.Transact.Wait (joinWorkflows, selectWorkflow, waitForFirstWorkflow, waitForWorkflow, waitForWorkflows)
import DBOS.Internal.Transact.Workflow (DuplicationPolicy (..), QueueRequest (..), RunOptions (..), StartOptions (..), Timeout (..), WorkflowRef, enqueueWorkflowByNameInWorkflow, queueRequestNew, runOptionsDefault, startChildWorkflow, startOptionsDefault, validateEnqueue)

import DBOS.Internal.SystemDB.Types (AppScope (..), ApplicationVersion (..), AttributeUpdate (..), Change (..), Duration, ForkOptions (..), ForkPoint (..), IdempotencyKey (..), IdleTransactionTimeout (..), PollingConcurrency (PollingDefault, PollingUnlimited), RateLimit (..), ResumeOptions (..), RewindOptions (..), EncodedSendMessage (..), Serialization (..), SerializedWorkflowValue (..), Timestamp, Topic (..), VersionInfo (..), WorkflowDelay (..), WorkflowFilter (..), WorkflowId (..), WorkflowIdReusePolicy (..), QualifiedWorkflowName, WorkflowName (..), WorkflowRecord (..), WorkflowStatus (..), defaultForkOptions, defaultResumeOptions, defaultRewindOptions, defaultWorkflowFilter, isTerminal, instanceQualifiedWorkflowName, methodQualifiedWorkflowName, millisDuration, newQualifiedWorkflowName, pollingAtMost, secondsDuration, timestampFromEpochMs, timestampToEpochMs, workflowStatusText)
