import { type RunningMachine } from '@yaw-rx/ystate';
import { type ConnectionProbeMachine } from '../probe/connectionProbe.impl.js';

/**
 * What every transport the connections are built from gives: http, the
 * websockets and the wallet. `connection` is its running connection machine,
 * whose node says whether it serves, and `connectionProbe` is its running
 * probe, whose checks show what it found. Each transport adds its own
 * clients and controls beside them.
 */
export interface Transport {
    connection: RunningMachine;
    connectionProbe: ConnectionProbeMachine;
    /** The transport's own clients and controls. */
    [member: string]: unknown;
}
