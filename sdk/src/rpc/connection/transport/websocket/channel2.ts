import { type Observable } from 'rxjs';

/** A message a channel sent, and when it went out. */
export interface SentMessage<TOut> {
    at: number;
    message: TOut;
}

/**
 * A message a channel received, and when it came in: a reply, a
 * notification for a subscription, or a message nothing asked for. Which
 * it is, is read from the message by whoever needs to know.
 */
export interface ReceivedMessage<TIn> {
    at: number;
    message: TIn;
}

/** The endpoint closed the channel with a close frame, giving a code and a reason. */
export interface ChannelClosedByEndpoint {
    closed: 'byEndpoint';
    at: number;
    code: number;
    reason: string;
}

/** The channel was lost without a close frame. */
export interface ChannelLostWithoutCloseFrame {
    closed: 'lostWithoutCloseFrame';
    at: number;
}

/** We closed the channel. */
export interface ChannelClosedByUs {
    closed: 'byUs';
    at: number;
}

/**
 * How a channel ended, as observed: the endpoint closed it with a close
 * frame, giving a code and a reason; it was lost without a close frame; or
 * we closed it.
 */
export type ChannelClose = ChannelClosedByEndpoint | ChannelLostWithoutCloseFrame | ChannelClosedByUs;

/**
 * One connection's channel: everything that went through it, in both
 * directions, and how it ended, as observed and nothing more. What any of
 * it means (a reply to which request, a request that got no answer in time,
 * evidence the connection works, a limit the endpoint has) is read from it
 * by whoever needs to know. Each kind of connection gives its channel where
 * its traffic passes, with its own message types: on http, the transport
 * itself pairs a request with its response, so a received message is that
 * response or the failure the transport observed instead.
 *
 * @template TOut What the channel sends.
 * @template TIn What the channel receives.
 */
export interface ConnectionChannel<TOut, TIn> {
    /** Every message the channel sent, as it went out. */
    sent$: Observable<SentMessage<TOut>>;
    /** Every message the channel received, as it came in. */
    received$: Observable<ReceivedMessage<TIn>>;
    /** The channel ending, and how. */
    closes$: Observable<ChannelClose>;
}
