import {
    type BridgeEthFinalizationStatus,
    type BridgeLastStageState,
    type KeyTransitionStageEstimatedTransitionTime,
    KeyTransitionStageMessageTypes,
    type SystemNoticeMessageExtensionMap,
    SystemNoticeMessageType,
    type TransitionNoticeMessageExtensionMap,
    TransitionNoticeMessageType,
    type WebSocketServiceTopicSubscriptionMessage,
} from '@nori-zk/pts-types';
import {
    hasAtLeastStructure,
    type InferSchemaType,
    isAnyOf,
    isArray,
    isAtLeastStructure,
    isBoolean,
    isNull,
    isNumber,
    isNumberArray,
    isOneOf,
    isOptionalField,
    isString,
    isStringArray,
    isStringArrayOfLength,
    isUint8Array,
    type ValidatorFn,
} from '../../utils/validation/index.js';

/**
 * The messages Nori's websocket server sends, as schemas: the topic messages
 * `@nori-zk/pts-types` types (`WebSocketServiceTopicSubscriptionMessage`),
 * the reply to a ping, and the reply to a message it could not read
 * (`websocket-server/src/index.ts`). Each notice pairs its `message_type`
 * with the extension `pts-types` maps it to, and each extension's check is
 * typed with that extension's type, so a check that accepts what the type
 * does not allow fails to compile. Each message needs the fields its type
 * gives it; the pipeline may send more, which are let through.
 */

// SP1 proofs, as proof-conversion's `src/api/sp1/schema.ts` checks them.

const plonkProofSchema = {
    public_inputs: isStringArrayOfLength(5),
    encoded_proof: isString,
    raw_proof: isString,
    plonk_vkey_hash: isUint8Array(32),
};

const groth16ProofSchema = {
    public_inputs: isStringArrayOfLength(5),
    encoded_proof: isString,
    raw_proof: isString,
    groth16_vkey_hash: isUint8Array(32),
};

const isSp1ProofInput = isAnyOf(
    isAtLeastStructure({
        proof: { Groth16: groth16ProofSchema },
        public_values: { buffer: { data: isNumberArray } },
        sp1_version: isString,
        tee_proof: isNull,
    }),
    isAtLeastStructure({
        proof: { Plonk: plonkProofSchema },
        public_values: { buffer: { data: isNumberArray } },
        sp1_version: isString,
        tee_proof: isNull,
    })
);

// What the transition notices carry.

/** A transition's input and output, which proof conversion's and the Ethereum processor's notices carry. */
const transitionSchema = {
    input_slot: isNumber,
    input_block_number: isNumber,
    input_store_hash: isString,
    input_queue_cursor: isNumber,
    output_slot: isNumber,
    output_block_number: isNumber,
    output_store_hash: isString,
    output_queue_cursor: isNumber,
    execution_state_root: isString,
};

/** A notice with nothing in its extension: a service starting, or a contract deploy. */
const isNothing = isAtLeastStructure({});

/** A bridge head job's input. */
const bridgeHeadJobSchema = {
    job_id: isNumber,
    input_slot: isNumber,
    input_block_number: isNumber,
    input_store_hash: isString,
    input_queue_cursor: isNumber,
};

/** A bridge head job created, with the output it is expected to reach. */
const bridgeHeadJobCreatedSchema = {
    ...bridgeHeadJobSchema,
    expected_output_slot: isNumber,
    expected_output_block_number: isNumber,
    expected_output_queue_cursor: isNumber,
};

const isBridgeHeadStarted = isAtLeastStructure({ latest_beacon_slot: isNumber, current_slot: isNumber, store_hash: isString, queue_cursor: isNumber });
const isBridgeHeadWarning = isAtLeastStructure({ message: isString });
const isBridgeHeadJobCreated = isAtLeastStructure(bridgeHeadJobCreatedSchema);
const isBridgeHeadJobSucceeded = isAtLeastStructure({
    ...bridgeHeadJobSchema,
    output_slot: isNumber,
    output_block_number: isNumber,
    output_store_hash: isString,
    output_queue_cursor: isNumber,
    execution_state_root: isString,
    verified_requests_root: isString,
    next_sync_committee_hash: isString,
    proof_request_queue_address: isString,
    verified_requests: isArray(
        isAtLeastStructure({ target: isString, collection_keys_count: isNumber, collection_keys: isStringArray, value: isString })
    ),
    elapsed_sec: isNumber,
});
const isBridgeHeadJobFailed = isAtLeastStructure({ ...bridgeHeadJobCreatedSchema, error: isString, elapsed_sec: isNumber, n_job_in_buffer: isNumber });
const isBridgeHeadFinalityTransitionDetected = isAtLeastStructure({ block_number: isNumber, slot: isNumber });
const isBridgeHeadAdvanced = isAtLeastStructure({ slot: isNumber, store_hash: isString, queue_cursor: isNumber });

/** A proof conversion job: its executor and job, and the transition it converts the proof of. */
const proofConversionJobSchema = { executor_id: isNumber, job_id: isNumber, ...transitionSchema };

const isProofConversionJobReceived = isAtLeastStructure(proofConversionJobSchema);
const isProofConversionJobSucceeded = isAtLeastStructure({ ...proofConversionJobSchema, elapsed_sec: isNumber });
const isProofConversionJobFailed = isAtLeastStructure({ ...proofConversionJobSchema, error: isString, elapsed_sec: isNumber });

/** A computational plan: its executor, job and name. */
const planSchema = { executor_id: isNumber, job_id: isNumber, plan_name: isString };

/** How a plan's stage runs. */
const isStageType = isOneOf(['serial-cmd', 'parallel-cmd', 'main-thread']);

/** A computational plan with its stages. */
const planStagesSchema = {
    ...planSchema,
    stages: isArray(isAtLeastStructure({ name: isString, type: isStageType, prerequisite: isBoolean, numaOptimized: isOptionalField(isBoolean) })),
    stage_count: isNumber,
};

/** A computational plan at one of its stages. */
const planStageSchema = { ...planStagesSchema, stage_idx: isNumber };

/** A command a plan's stage runs. */
const isProcessCmd = isAtLeastStructure({
    cmd: isString,
    args: isStringArray,
    emit: isOptionalField(isBoolean),
    capture: isOptionalField(isBoolean),
    printableArgs: isOptionalField(isNumberArray),
});

/** A computational plan at one of its stages, running a command. */
const planStageCmdSchema = { ...planStageSchema, cmd: isProcessCmd };

const isPlanStarted = isAtLeastStructure({ ...planStagesSchema, init: isBoolean, finally: isBoolean, input: isSp1ProofInput });
const isPlanInitCompleted = isAtLeastStructure(planStagesSchema);
const isPlanStagePrerequisiteDetermined = isAtLeastStructure({ ...planStageSchema, will_compute: isBoolean });
const isPlanStageExecutionStarted = isAnyOf(
    isAtLeastStructure(planStageSchema),
    isAtLeastStructure(planStageCmdSchema),
    isAtLeastStructure({ ...planStageSchema, cmds: isArray(isProcessCmd), substage_count: isNumber })
);
const isPlanSubStageExecutionCompleted = isAnyOf(
    isAtLeastStructure(planStageCmdSchema),
    isAtLeastStructure({ ...planStageCmdSchema, substage_count: isNumber, substages_completed: isNumber, substage_idx: isNumber })
);
const isPlanStageExecutionCompleted = isAtLeastStructure({ ...planStageSchema, elapsed_sec: isNumber });
const isPlanCompleted = isAtLeastStructure(planSchema);

/** The Ethereum processor's step on a transition succeeded, and how long it took. */
const ethProcessorSucceededSchema = { ...transitionSchema, elapsed_sec: isNumber };

/** The Ethereum processor's step on a transition failed, and why. */
const ethProcessorFailedSchema = { ...ethProcessorSucceededSchema, error: isString };

const isEthProcessorTransition = isAtLeastStructure(transitionSchema);
const isEthProcessorSucceeded = isAtLeastStructure(ethProcessorSucceededSchema);
const isEthProcessorFailed = isAtLeastStructure(ethProcessorFailedSchema);
const isEthProcessorTransactionSucceeded = isAtLeastStructure({ ...ethProcessorSucceededSchema, tx_hash: isString });
const isEthProcessorTransactionFinalizationFailed = isAtLeastStructure({ ...ethProcessorFailedSchema, tx_hash: isString });

// Transition notices.

/** The topic transition notices are published on. */
const isTransitionNoticesTopic = isOneOf(['notices.transition.*']);

/**
 * A transition notice of one message type, carrying the extension
 * `pts-types` maps that type to.
 *
 * @param messageType The notice's message type.
 * @param isExtension Its extension's check, typed with that extension's type.
 * @returns The notice's check.
 */
const isTransitionNotice = <TType extends TransitionNoticeMessageType>(
    messageType: TType,
    isExtension: ValidatorFn<TransitionNoticeMessageExtensionMap[TType]>
) =>
    isAtLeastStructure({
        topic: isTransitionNoticesTopic,
        datetime_iso: isString,
        message_type: isOneOf([messageType]),
        extension: isExtension,
    });

const isBridgeHeadNotice = isAnyOf(
    isTransitionNotice(TransitionNoticeMessageType.BridgeHeadStarted, isBridgeHeadStarted),
    isTransitionNotice(TransitionNoticeMessageType.BridgeHeadWarning, isBridgeHeadWarning),
    isTransitionNotice(TransitionNoticeMessageType.BridgeHeadJobCreated, isBridgeHeadJobCreated),
    isTransitionNotice(TransitionNoticeMessageType.BridgeHeadJobSucceeded, isBridgeHeadJobSucceeded),
    isTransitionNotice(TransitionNoticeMessageType.BridgeHeadJobFailed, isBridgeHeadJobFailed),
    isTransitionNotice(TransitionNoticeMessageType.BridgeHeadFinalityTransitionDetected, isBridgeHeadFinalityTransitionDetected),
    isTransitionNotice(TransitionNoticeMessageType.BridgeHeadAdvanced, isBridgeHeadAdvanced)
);

const isProofConversionNotice = isAnyOf(
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionStarted, isNothing),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionJobReceived, isProofConversionJobReceived),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionJobSucceeded, isProofConversionJobSucceeded),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionJobFailed, isProofConversionJobFailed),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionComputationalPlanStarted, isPlanStarted),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionComputationalPlanInitCompleted, isPlanInitCompleted),
    isTransitionNotice(
        TransitionNoticeMessageType.ProofConversionComputationalPlanStagePrequisiteDetermined,
        isPlanStagePrerequisiteDetermined
    ),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionComputationalPlanStageExecutionStarted, isPlanStageExecutionStarted),
    isTransitionNotice(
        TransitionNoticeMessageType.ProofConversionComputationalPlanStageExecutionSubStageExecutionCompleted,
        isPlanSubStageExecutionCompleted
    ),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionComputationalPlanStageExecutionCompleted, isPlanStageExecutionCompleted),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionComputationalPlanThenCompleted, isPlanCompleted),
    isTransitionNotice(TransitionNoticeMessageType.ProofConversionComputationalPlanFinallyCompleted, isPlanCompleted)
);

const isEthProcessorNotice = isAnyOf(
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorStarted, isNothing),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorDeployContractRequested, isNothing),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorDeployContractSucceeded, isNothing),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorProofRequest, isEthProcessorTransition),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorProofSucceeded, isEthProcessorSucceeded),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorProofFailed, isEthProcessorFailed),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorTransactionSubmitting, isEthProcessorTransition),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorTransactionSubmitSucceeded, isEthProcessorTransactionSucceeded),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorTransactionSubmitFailed, isEthProcessorFailed),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorTransactionFinalizationSucceeded, isEthProcessorTransactionSucceeded),
    isTransitionNotice(TransitionNoticeMessageType.EthProcessorTransactionFinalizationFailed, isEthProcessorTransactionFinalizationFailed)
);

// System notices: each service starting, then its heartbeats.

/** The topic system notices are published on. */
const isSystemNoticesTopic = isOneOf(['notices.system.*']);

/**
 * A system notice of one message type, carrying the extension `pts-types`
 * maps that type to.
 *
 * @param messageType The notice's message type.
 * @param isExtension Its extension's check, typed with that extension's type.
 * @returns The notice's check.
 */
const isSystemNoticeOf = <TType extends SystemNoticeMessageType>(
    messageType: TType,
    isExtension: ValidatorFn<SystemNoticeMessageExtensionMap[TType]>
) =>
    isAtLeastStructure({
        topic: isSystemNoticesTopic,
        datetime_iso: isString,
        message_type: isOneOf([messageType]),
        extension: isExtension,
    });

const isHeartbeat = isAtLeastStructure({ uptime_sec: isNumber });

const isSystemNotice = isAnyOf(
    isSystemNoticeOf(SystemNoticeMessageType.BridgeHeadStarted, isNull),
    isSystemNoticeOf(SystemNoticeMessageType.BridgeHeadHeartbeat, isHeartbeat),
    isSystemNoticeOf(SystemNoticeMessageType.ProofConversionStarted, isNull),
    isSystemNoticeOf(SystemNoticeMessageType.ProofConversionHeartbeat, isHeartbeat),
    isSystemNoticeOf(SystemNoticeMessageType.EthProcessorStarted, isNull),
    isSystemNoticeOf(SystemNoticeMessageType.EthProcessorHeartbeat, isHeartbeat)
);

// The server's own topics: how long each stage takes, the bridge's last stage and Ethereum's finality.

const isTransitionTimes: ValidatorFn<KeyTransitionStageEstimatedTransitionTime> = isAtLeastStructure({
    BridgeHeadJobCreated: isNumber,
    BridgeHeadJobSucceeded: isNumber,
    ProofConversionJobReceived: isNumber,
    ProofConversionJobSucceeded: isNumber,
    EthProcessorProofRequest: isNumber,
    EthProcessorProofSucceeded: isNumber,
    EthProcessorTransactionSubmitting: isNumber,
    EthProcessorTransactionSubmitSucceeded: isNumber,
    EthProcessorTransactionFinalizationSucceeded: isNumber,
});

/** A value the server does not know yet. */
const isUnknownValue = isOneOf(['unknown']);

const isBridgeLastStageState: ValidatorFn<BridgeLastStageState> = isAnyOf(
    isAtLeastStructure({
        stage_name: isOneOf(KeyTransitionStageMessageTypes),
        input_slot: isNumber,
        input_block_number: isNumber,
        output_slot: isNumber,
        output_block_number: isNumber,
        elapsed_sec: isNumber,
        last_finalized_job: { input_slot: isNumber, input_block_number: isNumber, output_slot: isNumber, output_block_number: isNumber },
    }),
    isAtLeastStructure({
        stage_name: isUnknownValue,
        input_slot: isUnknownValue,
        input_block_number: isUnknownValue,
        output_slot: isUnknownValue,
        output_block_number: isUnknownValue,
        elapsed_sec: isUnknownValue,
        last_finalized_job: isUnknownValue,
    })
);

const isBridgeEthFinalizationStatus: ValidatorFn<BridgeEthFinalizationStatus> = isAnyOf(
    isAtLeastStructure({ latest_finality_block_number: isNumber, latest_finality_slot: isNumber }),
    isAtLeastStructure({ latest_finality_block_number: isUnknownValue, latest_finality_slot: isUnknownValue })
);

const transitionTimingSchema = {
    topic: isOneOf(['timings.notices.transition']),
    message_type: isOneOf(['TransitionTiming']),
    datetime_iso: isString,
    extension: isTransitionTimes,
};

const bridgeStateUpdateSchema = {
    topic: isOneOf(['state.bridge']),
    message_type: isOneOf(['BridgeStateUpdate']),
    datetime_iso: isString,
    extension: isBridgeLastStageState,
};

const ethStateUpdateSchema = {
    topic: isOneOf(['state.eth']),
    message_type: isOneOf(['EthStateUpdate']),
    datetime_iso: isString,
    extension: isBridgeEthFinalizationStatus,
};

// The server's replies.

/** The reply to a ping. */
const pongSchema = { data: isOneOf(['pong']) };

/** The reply to a message the server could not read. */
const refusalSchema = { success: isOneOf([false]), error: isString };

/** A reply of Nori's server: to a ping, or to a message it could not read. */
export type NoriReply = InferSchemaType<typeof pongSchema> | InferSchemaType<typeof refusalSchema>;

/** A message Nori's websocket receives: a topic message, or a reply. */
export type NoriReceived = WebSocketServiceTopicSubscriptionMessage | NoriReply;

/**
 * Whether a value is a message Nori's server publishes on one of its topics.
 *
 * @param value A value parsed from a message.
 * @returns `true` for a topic message.
 */
const isNoriTopicMessage = (value: unknown) =>
    isBridgeHeadNotice(value) ||
    isProofConversionNotice(value) ||
    isEthProcessorNotice(value) ||
    isSystemNotice(value) ||
    hasAtLeastStructure(value, transitionTimingSchema) ||
    hasAtLeastStructure(value, bridgeStateUpdateSchema) ||
    hasAtLeastStructure(value, ethStateUpdateSchema);

/**
 * Whether a value is one of the server's replies: to a ping, or to a message it could not read.
 *
 * @param value A value parsed from a message.
 * @returns `true` for a reply.
 */
const isNoriReply = (value: unknown) => hasAtLeastStructure(value, pongSchema) || hasAtLeastStructure(value, refusalSchema);

/**
 * A message the server published on `state.bridge`: the bridge's last stage.
 *
 * @param sent A message as the socket received it.
 * @returns The message, or `undefined` for one of another shape.
 */
export const decodeBridgeStateUpdate = (sent: unknown) => (hasAtLeastStructure(sent, bridgeStateUpdateSchema) ? sent : undefined);

/**
 * A message the server published on `state.eth`: Ethereum's finality.
 *
 * @param sent A message as the socket received it.
 * @returns The message, or `undefined` for one of another shape.
 */
export const decodeEthStateUpdate = (sent: unknown) => (hasAtLeastStructure(sent, ethStateUpdateSchema) ? sent : undefined);

/**
 * A message the server published on `timings.notices.transition`: how long each stage takes.
 *
 * @param sent A message as the socket received it.
 * @returns The message, or `undefined` for one of another shape.
 */
export const decodeTransitionTiming = (sent: unknown) => (hasAtLeastStructure(sent, transitionTimingSchema) ? sent : undefined);

/**
 * A message the server published on `notices.transition.*`: a transition notice of the bridge head, proof
 * conversion or the Ethereum processor.
 *
 * @param sent A message as the socket received it.
 * @returns The notice, or `undefined` for one of another shape.
 */
export const decodeTransitionNotice = (sent: unknown) =>
    isBridgeHeadNotice(sent) || isProofConversionNotice(sent) || isEthProcessorNotice(sent) ? sent : undefined;

/**
 * A message the server published on `notices.system.*`: a service starting, or its heartbeat.
 *
 * @param sent A message as the socket received it.
 * @returns The notice, or `undefined` for one of another shape.
 */
export const decodeSystemNotice = (sent: unknown) => (isSystemNotice(sent) ? sent : undefined);

/**
 * How Nori's websocket text becomes a message.
 *
 * @param text A message's text.
 * @returns The message, or `undefined` for one of no shape the server sends.
 */
export const decodeNoriMessage = (text: string): NoriReceived | undefined => {
    const message: unknown = JSON.parse(text);
    if (isNoriTopicMessage(message) || isNoriReply(message)) return message;
    return undefined;
};
