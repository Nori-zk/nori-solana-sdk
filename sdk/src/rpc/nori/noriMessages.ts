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
    type InferSchemaType,
    isAnyOf,
    isArray,
    isBoolean,
    isExactStructure,
    isNull,
    isNumber,
    isNumberArray,
    isOneOf,
    isOptionalField,
    isString,
    isStringArray,
    isStringArrayOfLength,
    isStructure,
    isUint8Array,
    type ValidatorFn,
} from '../../utils/validation/index.js';

/**
 * The messages Nori's websocket server sends, as schemas: the topic messages
 * `@nori-zk/pts-types` types (`WebSocketServiceTopicSubscriptionMessage`),
 * the reply to a ping, and the reply to a message it could not read
 * (`websocket-server/src/index.ts`). Each notice pairs its `message_type`
 * with the extension `pts-types` maps it to, and each extension's validator
 * is typed with that extension's type, so a schema that accepts what the
 * type does not allow fails to compile.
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

const sp1PlonkInputSchema = {
    proof: { Plonk: plonkProofSchema },
    public_values: { buffer: { data: isNumberArray } },
    sp1_version: isString,
    tee_proof: isNull,
};

const sp1Groth16InputSchema = {
    proof: { Groth16: groth16ProofSchema },
    public_values: { buffer: { data: isNumberArray } },
    sp1_version: isString,
    tee_proof: isNull,
};

// Transition notices.

/**
 * A transition notice of one message type, carrying the extension
 * `pts-types` maps that type to.
 *
 * @param messageType The notice's message type.
 * @param isExtension Its extension's validator, typed with that extension's type.
 * @returns The notice's schema.
 */
const transitionNoticeSchema = <TType extends TransitionNoticeMessageType>(
    messageType: TType,
    isExtension: ValidatorFn<TransitionNoticeMessageExtensionMap[TType]>
) => ({
    topic: isOneOf(['notices.transition.*']),
    datetime_iso: isString,
    message_type: isOneOf([messageType]),
    extension: isExtension,
});

// The bridge head's.

const verifiedRequestSchema = {
    target: isString,
    collection_keys_count: isNumber,
    collection_keys: isStringArray,
    value: isString,
};

const bridgeHeadJobInputSchema = {
    job_id: isNumber,
    input_slot: isNumber,
    input_block_number: isNumber,
    input_store_hash: isString,
    input_queue_cursor: isNumber,
};

const bridgeHeadJobCreatedSchema = {
    ...bridgeHeadJobInputSchema,
    expected_output_slot: isNumber,
    expected_output_block_number: isNumber,
    expected_output_queue_cursor: isNumber,
};

const bridgeHeadJobSucceededSchema = {
    ...bridgeHeadJobInputSchema,
    output_slot: isNumber,
    output_block_number: isNumber,
    output_store_hash: isString,
    output_queue_cursor: isNumber,
    execution_state_root: isString,
    verified_requests_root: isString,
    next_sync_committee_hash: isString,
    proof_request_queue_address: isString,
    verified_requests: isArray(isStructure(verifiedRequestSchema)),
    elapsed_sec: isNumber,
};

const bridgeHeadJobFailedSchema = { ...bridgeHeadJobCreatedSchema, error: isString, elapsed_sec: isNumber, n_job_in_buffer: isNumber };

const isBridgeHeadNotice = isAnyOf(
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.BridgeHeadStarted,
            isStructure({ latest_beacon_slot: isNumber, current_slot: isNumber, store_hash: isString, queue_cursor: isNumber })
        )
    ),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.BridgeHeadWarning, isStructure({ message: isString }))),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.BridgeHeadJobCreated, isStructure(bridgeHeadJobCreatedSchema))),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.BridgeHeadJobSucceeded, isStructure(bridgeHeadJobSucceededSchema))),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.BridgeHeadJobFailed, isStructure(bridgeHeadJobFailedSchema))),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.BridgeHeadFinalityTransitionDetected,
            isStructure({ block_number: isNumber, slot: isNumber })
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.BridgeHeadAdvanced,
            isStructure({ slot: isNumber, store_hash: isString, queue_cursor: isNumber })
        )
    )
);

// Proof conversion's and the Ethereum processor's, which carry a transition's input and output.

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
const isEmptyExtension = isStructure({});

const proofConversionJobReceivedSchema = { executor_id: isNumber, job_id: isNumber, ...transitionSchema };

const computationalStageSchema = {
    name: isString,
    type: isOneOf(['serial-cmd', 'parallel-cmd', 'main-thread']),
    prerequisite: isBoolean,
    numaOptimized: isOptionalField(isBoolean),
};

const processCmdSchema = {
    cmd: isString,
    args: isStringArray,
    emit: isOptionalField(isBoolean),
    capture: isOptionalField(isBoolean),
    printableArgs: isOptionalField(isNumberArray),
};

const computationalPlanSchema = { executor_id: isNumber, job_id: isNumber, plan_name: isString };

const computationalPlanStagesSchema = {
    ...computationalPlanSchema,
    stages: isArray(isStructure(computationalStageSchema)),
    stage_count: isNumber,
};

const computationalPlanStageSchema = { ...computationalPlanStagesSchema, stage_idx: isNumber };

const computationalPlanStageWithCmdSchema = { ...computationalPlanStageSchema, cmd: isStructure(processCmdSchema) };

const isProofConversionNotice = isAnyOf(
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.ProofConversionStarted, isEmptyExtension)),
    isStructure(
        transitionNoticeSchema(TransitionNoticeMessageType.ProofConversionJobReceived, isStructure(proofConversionJobReceivedSchema))
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionJobSucceeded,
            isStructure({ ...proofConversionJobReceivedSchema, elapsed_sec: isNumber })
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionJobFailed,
            isStructure({ ...proofConversionJobReceivedSchema, error: isString, elapsed_sec: isNumber })
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanStarted,
            isStructure({
                ...computationalPlanStagesSchema,
                init: isBoolean,
                finally: isBoolean,
                input: isAnyOf(isStructure(sp1Groth16InputSchema), isStructure(sp1PlonkInputSchema)),
            })
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanInitCompleted,
            isStructure(computationalPlanStagesSchema)
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanStagePrequisiteDetermined,
            isStructure({ ...computationalPlanStageSchema, will_compute: isBoolean })
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanStageExecutionStarted,
            isAnyOf(
                isStructure(computationalPlanStageSchema),
                isStructure(computationalPlanStageWithCmdSchema),
                isStructure({
                    ...computationalPlanStageSchema,
                    cmds: isArray(isStructure(processCmdSchema)),
                    substage_count: isNumber,
                })
            )
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanStageExecutionSubStageExecutionCompleted,
            isAnyOf(
                isStructure(computationalPlanStageWithCmdSchema),
                isStructure({
                    ...computationalPlanStageWithCmdSchema,
                    substage_count: isNumber,
                    substages_completed: isNumber,
                    substage_idx: isNumber,
                })
            )
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanStageExecutionCompleted,
            isStructure({ ...computationalPlanStageSchema, elapsed_sec: isNumber })
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanThenCompleted,
            isStructure(computationalPlanSchema)
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.ProofConversionComputationalPlanFinallyCompleted,
            isStructure(computationalPlanSchema)
        )
    )
);

const ethProcessorSucceededSchema = { ...transitionSchema, elapsed_sec: isNumber };

const ethProcessorFailedSchema = { ...ethProcessorSucceededSchema, error: isString };

const ethProcessorTransactionSucceededSchema = { ...ethProcessorSucceededSchema, tx_hash: isString };

const isEthProcessorNotice = isAnyOf(
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorStarted, isEmptyExtension)),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorDeployContractRequested, isEmptyExtension)),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorDeployContractSucceeded, isEmptyExtension)),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorProofRequest, isStructure(transitionSchema))),
    isStructure(
        transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorProofSucceeded, isStructure(ethProcessorSucceededSchema))
    ),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorProofFailed, isStructure(ethProcessorFailedSchema))),
    isStructure(transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorTransactionSubmitting, isStructure(transitionSchema))),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.EthProcessorTransactionSubmitSucceeded,
            isStructure(ethProcessorTransactionSucceededSchema)
        )
    ),
    isStructure(
        transitionNoticeSchema(TransitionNoticeMessageType.EthProcessorTransactionSubmitFailed, isStructure(ethProcessorFailedSchema))
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.EthProcessorTransactionFinalizationSucceeded,
            isStructure(ethProcessorTransactionSucceededSchema)
        )
    ),
    isStructure(
        transitionNoticeSchema(
            TransitionNoticeMessageType.EthProcessorTransactionFinalizationFailed,
            isStructure({ ...ethProcessorFailedSchema, tx_hash: isString })
        )
    )
);

// System notices: each service starting, then its heartbeats.

/**
 * A system notice of one message type, carrying the extension `pts-types`
 * maps that type to.
 *
 * @param messageType The notice's message type.
 * @param isExtension Its extension's validator, typed with that extension's type.
 * @returns The notice's schema.
 */
const systemNoticeSchema = <TType extends SystemNoticeMessageType>(
    messageType: TType,
    isExtension: ValidatorFn<SystemNoticeMessageExtensionMap[TType]>
) => ({
    topic: isOneOf(['notices.system.*']),
    datetime_iso: isString,
    message_type: isOneOf([messageType]),
    extension: isExtension,
});

const isHeartbeatExtension = isStructure({ uptime_sec: isNumber });

const isSystemNotice = isAnyOf(
    isStructure(systemNoticeSchema(SystemNoticeMessageType.BridgeHeadStarted, isNull)),
    isStructure(systemNoticeSchema(SystemNoticeMessageType.BridgeHeadHeartbeat, isHeartbeatExtension)),
    isStructure(systemNoticeSchema(SystemNoticeMessageType.ProofConversionStarted, isNull)),
    isStructure(systemNoticeSchema(SystemNoticeMessageType.ProofConversionHeartbeat, isHeartbeatExtension)),
    isStructure(systemNoticeSchema(SystemNoticeMessageType.EthProcessorStarted, isNull)),
    isStructure(systemNoticeSchema(SystemNoticeMessageType.EthProcessorHeartbeat, isHeartbeatExtension))
);

// The server's own topics: how long each stage takes, the bridge's last stage and Ethereum's finality.

const isTransitionTimes: ValidatorFn<KeyTransitionStageEstimatedTransitionTime> = isStructure({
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

const transitionTimingSchema = {
    message_type: isOneOf(['TransitionTiming']),
    extension: isTransitionTimes,
    datetime_iso: isString,
    topic: isOneOf(['timings.notices.transition']),
};

/** A value the server does not know yet. */
const isUnknownValue = isOneOf(['unknown']);

const isBridgeLastStageState: ValidatorFn<BridgeLastStageState> = isAnyOf(
    isStructure({
        stage_name: isOneOf(KeyTransitionStageMessageTypes),
        input_slot: isNumber,
        input_block_number: isNumber,
        output_slot: isNumber,
        output_block_number: isNumber,
        elapsed_sec: isNumber,
        last_finalized_job: {
            input_slot: isNumber,
            input_block_number: isNumber,
            output_slot: isNumber,
            output_block_number: isNumber,
        },
    }),
    isStructure({
        stage_name: isUnknownValue,
        input_slot: isUnknownValue,
        input_block_number: isUnknownValue,
        output_slot: isUnknownValue,
        output_block_number: isUnknownValue,
        elapsed_sec: isUnknownValue,
        last_finalized_job: isUnknownValue,
    })
);

const bridgeStateUpdateSchema = {
    message_type: isOneOf(['BridgeStateUpdate']),
    extension: isBridgeLastStageState,
    datetime_iso: isString,
    topic: isOneOf(['state.bridge']),
};

const isBridgeEthFinalizationStatus: ValidatorFn<BridgeEthFinalizationStatus> = isAnyOf(
    isStructure({ latest_finality_block_number: isNumber, latest_finality_slot: isNumber }),
    isStructure({ latest_finality_block_number: isUnknownValue, latest_finality_slot: isUnknownValue })
);

const ethStateUpdateSchema = {
    message_type: isOneOf(['EthStateUpdate']),
    extension: isBridgeEthFinalizationStatus,
    datetime_iso: isString,
    topic: isOneOf(['state.eth']),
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
    isExactStructure(value, transitionTimingSchema) ||
    isExactStructure(value, bridgeStateUpdateSchema) ||
    isExactStructure(value, ethStateUpdateSchema);

/**
 * Whether a value is one of the server's replies: to a ping, or to a message it could not read.
 *
 * @param value A value parsed from a message.
 * @returns `true` for a reply.
 */
const isNoriReply = (value: unknown) => isExactStructure(value, pongSchema) || isExactStructure(value, refusalSchema);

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
