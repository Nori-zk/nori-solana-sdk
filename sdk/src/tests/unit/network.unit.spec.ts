import { jest } from '@jest/globals';
import { firstValueFrom, of } from 'rxjs';
import { createNetworkMachine } from '../../rpc/connection/network.impl.js';
import { createNetworkConnectionProbeMachine } from '../../rpc/connection/probe/probes/network/networkProbe.impl.js';
import { createTestEndpointsConnectionProbeMachine } from '../../rpc/connection/probe/probes/network/testEndpointsProbe.impl.js';
import { nodesUntil, statesDuring, waitForNode } from '../testUtils.js';

const FIRST_ENDPOINT = 'https://first-test-endpoint.test/';
const SECOND_ENDPOINT = 'https://second-test-endpoint.test/';

describe('network machine', () => {
    /** The test endpoints that answer; every other one gets no answer, as with no internet. */
    let answering = new Set<string>();
    const fetchSpy = jest.spyOn(globalThis, 'fetch');

    beforeEach(() => {
        answering = new Set([FIRST_ENDPOINT, SECOND_ENDPOINT]);
        fetchSpy.mockImplementation(async (input) => {
            const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
            if (!answering.has(url)) throw new TypeError('fetch failed');
            return new Response(null, { status: 204 });
        });
    });
    afterAll(() => fetchSpy.mockRestore());

    /**
     * The network machine over the network's probe, the union of one fallback loop per group of test endpoints,
     * each probing often.
     *
     * @param endpointGroups The test endpoints of each fallback loop.
     * @param probeIntervalMs How long after a check the next one falls due.
     * @returns The network machine, its probe, and `close()`.
     */
    function startNetwork(endpointGroups: string[][] = [[FIRST_ENDPOINT]], probeIntervalMs = 50) {
        const loops = endpointGroups.map((probeUrls) =>
            createTestEndpointsConnectionProbeMachine({ probeUrls, probeIntervalMs, probeTimeoutMs: 100 })
        );
        const probe = createNetworkConnectionProbeMachine(of(loops), probeIntervalMs);
        const network = createNetworkMachine(probe);
        return {
            network,
            probe,
            close: () => {
                network.stop();
                probe.stop();
                loops.forEach((loop) => loop.stop());
            },
        };
    }

    test('goes online when a check passes, offline when checks stop passing, and back', async () => {
        const { network, close } = startNetwork();
        expect(await nodesUntil(network, 'online')).toEqual(['online']);

        answering.clear();
        // Passing checks may keep it `online` until one fails.
        expect((await nodesUntil(network, 'offline')).filter((node) => node !== 'online')).toEqual(['offline']);
        const offline = await waitForNode(network, 'offline');
        expect(offline.data).toEqual({ since: expect.any(Number) });

        answering.add(FIRST_ENDPOINT);
        expect(await nodesUntil(network, 'online')).toEqual(['online']);
        close();
    });

    test('starts offline when the first check fails', async () => {
        answering.clear();
        const { network, close } = startNetwork();
        await waitForNode(network, 'offline');
        close();
    });

    test('a check that passes while online stays online without leaving it', async () => {
        const { network, close } = startNetwork([[FIRST_ENDPOINT]], 30);
        await waitForNode(network, 'online');
        const visited = (await statesDuring(network, 150)).map(({ node }) => node);
        close();
        expect(visited.filter((node) => node !== 'online')).toEqual([]);
        expect(visited.length).toBeGreaterThan(2);
    });

    test('if any member of the union is up, the network is up', async () => {
        answering = new Set([SECOND_ENDPOINT]);
        const { network, close } = startNetwork([[FIRST_ENDPOINT], [SECOND_ENDPOINT]]);
        await waitForNode(network, 'online');
        const visited = (await statesDuring(network, 200)).map(({ node }) => node);
        close();
        expect(visited.filter((node) => node !== 'online')).toEqual([]);
    });

    test('the network goes offline only once every member of the union has failed a check', async () => {
        const { network, close } = startNetwork([[FIRST_ENDPOINT], [SECOND_ENDPOINT]]);
        await waitForNode(network, 'online');
        answering.delete(FIRST_ENDPOINT);
        const whileOneAnswers = (await statesDuring(network, 200)).map(({ node }) => node);
        expect(whileOneAnswers.filter((node) => node !== 'online')).toEqual([]);
        answering.delete(SECOND_ENDPOINT);
        await waitForNode(network, 'offline');
        close();
    });

    test('stops from any node', async () => {
        const { network, close } = startNetwork();
        await waitForNode(network, 'online');
        network.stop();
        expect(await firstValueFrom(network.status$)).toBe('stopped');
        close();
    });
});
