import { define, type StateUnion } from '@yaw-rx/ystate';
import { connectionReadyOutcomesEdges } from '../../connectionReadyOutcomes.js';
import { connectionOf, wrongNetworkOf } from '../../connection.js';
import { pacedOf } from '../../pacedConnection.js';

const { nodes, edges } = connectionOf({});
const wrongNetwork = wrongNetworkOf({});
const paced = pacedOf(nodes.ready);

/**
 * Whether reads can run against an HTTP endpoint: one of its URLs answers
 * and serves the expected network, or the node says why not
 * (`connectionOf`), what becomes of `ready` from its probe and its chain
 * (`connectionReadyOutcomesEdges`), and the rate it takes requests at (`pacedOf`).
 * The same definition serves every chain; which chain an RPC URL is asked
 * for is the implementation's.
 *
 * - `connecting` checks the current URL; `waitingToRetry` and `wrongNetwork`
 *   connect again on the next URL, after a wait that doubles with each
 *   failed check.
 * - `wrongNetwork` connects again on that doubling wait
 *   (`wrongNetworkRechecked`), so a corrected endpoint recovers.
 * - With several URLs, one that answers nothing for a check's timeout while
 *   it turns every request away for too many is left: `overwhelmed`
 *   connects again on the next URL (`movedOnWhileTurnedAway`). With one URL
 *   there is nowhere to go, and its requests wait their turns.
 */
export const HttpConnectionGraph = define({
    nodes: { ...nodes, ...wrongNetwork.nodes, ...paced.nodes },
    edges: {
        ...edges,
        ...wrongNetwork.edges,
        ...connectionReadyOutcomesEdges,
        ...paced.edges,
        wrongNetworkRechecked: { from: 'wrongNetwork', to: 'connecting', on: 'recheckDue.next' },
        movedOnWhileTurnedAway: { from: 'overwhelmed', to: 'connecting', on: 'turnedAwayTooLong.next' },
    },
});

/** An HTTP connection's state: a node of the graph and its data. */
export type HttpConnectionState = StateUnion<typeof HttpConnectionGraph.nodes>;
