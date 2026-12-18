# Types to fix

This file lists, by concept, every way the types in this project are cheated, so each one can be found and fixed. It is about types only. The last part records what was changed in ystate to let the sdk type its shared spreads honestly, and what is still wrong with that change.

## What every cheat has in common

A type comes from its source: the graph (`StateUnion<typeof Graph.nodes>`), a generic threaded through, inference, an existing library type, or the literal the caller wrote. Every cheat in this file is a hand-rolled type instead: a type written by hand to force a fit, so that the type is decided by hand rather than proven by the code.

The tools are not the problem. `as`, `is`, `unknown` and `&` each have a use where they are right, and the section on each says where. What is wrong is reaching for a tool to make the compiler stop complaining, and, the other way round, banning a tool outright because it was once misused.

## 1. Casts with `as`

An `as` that overrides what the compiler could check is a cast to cheat the compiler. It makes the code look type-checked when it is not, and it hides real bugs. When the operator spec's fake source was typed with the real state instead of `as unknown as`, the compiler found that it fed the machine a `loading` node the recent-updates graph does not have, and `holding` data without `historyEnded`. The bridge state spec's fake account held two fields of a thirteen-field `NoriSolTokenBridge`, which the cast hid too.

Every such cast, and every `as unknown as`, has to go. A cast that exists because a value arrives typed as `never` or `unknown` is a sign that a type was thrown away earlier, and the fix is where it was thrown away, not at the cast. Fakes cast to a machine or to a library type (`NetworkMachine`, `EthereumProvider`, `SolanaRpc`, a wallet, a transport) hide how far the fake is from the real thing; a consumer that only reads `state$` takes `StartedMachine<TheState>`, and a fake of it is then typed with the real state and needs no cast.

### A cast over a generic

A cast over a generic is a different category: it states what the type system cannot express while the generic is unknown, and that is what `as` is for. The generic is never traded away to avoid one; hard-coding the types it stands for is the cheat of section 7.

It is needed because a guard narrows a generic value but never its type parameter. A guard on a value whose type is generic intersects it with what the guard proves: on `definition: ListDefinition<..., TIdentity>`, `hasAtLeastStructure(definition, { identityType: isNumber })` gives `ListDefinition<..., TIdentity> & { identityType: number }`, and `identity` still returns `TIdentity` and `read` still takes `IdentityRange<TIdentity>`. On a union of concrete types the same guard picks the member that matches, which is why a hand-written union of the concrete cases seems to work.

So: guard each value where it is used, keep the generic, and where a result built from the narrowed value has to go back into the generic, cast at that one spot, with a comment saying why. Arithmetic is the usual case. In the read-through, `arrived` is guarded to `TIdentity & number`, `arrived + 1` comes out as `number`, and it goes back into `next: TIdentity` through `as TIdentity`.

## 2. Hand-written type predicates (`x is T`)

A hand-written `is` is trusted without being checked: if its body does not prove the claim, nothing complains. Where TypeScript can infer the predicate from the body, writing it by hand is the same cheat as a cast. In guards on data from outside, whose claim nothing can infer, it is fine.

- `filter((x): x is T => x !== undefined)` is never needed. TypeScript (5.5 and later; this repo is on 5.9) infers that predicate from the body and checks it.
- A discriminant check on a union (`'answered' in r`, `state.node === 'connected' || ...`) is inferred from the body as well. Where a name must stay, its type is what `Extract` gives from the real union, never a shape written by hand.
- The named guards the design asks for (`isDeclined`, `isRefused`, `isSent`, `isSendFailed`, `isSwitchDeclined`, `isConnectDeclined`) keep their names and lose their hand-written return types, so the compiler infers and checks them.
- Checks on unknown input (`isRecord`, `isStandardWallet`, the feature guards, the connection options guards, `isMessageFor`, `isStage`, `isEthereumNetwork`, `isReadThroughEdge`, `isTransportNeed`) are claims about data from outside that cannot be inferred. Each has to be looked at on its own.
- A check that a guard already exists for uses that guard: the validation library (`utils/validation`) has `isNumber`, `isBigInt`, `isString`, `hasAtLeastStructure`, `isExactStructure` and the rest. A new predicate beside them is a hand-written one.

## 3. Hand-written types

A type written out by hand, a `Pick` or an inline shape standing in for one that already exists, drifts from the real one and checks nothing about it; hand-written types are, generally, loathed. Examples of the pattern: `{ failedReads: number }` as a handler's source, `{ state$: Observable<T> }` as a machine, `{ stop(): void }` as an owned machine, `{ node: string }` as a state, `{ url: string; checkedAt: number }` as a node's data, `{ status$: Observable<MachineStatus> }` as a running machine.

Before writing any type about a graph or a machine, look in ystate and in the sdk for the one that exists: `StateUnion`, `NodeState`, `ResolveNodeData`, `SourceNodeData`, `Widen`, `TransitionNames`, `RunningMachine`, `RunningMachineSet`, `RunningNamespace`, `RunningNode`, `MachineStatus`, and the sdk's `StartedMachine`, `ChainClock`, `ChainChanges`, each graph's own `...State`. A shape that several modules need is defined once and used everywhere, never written again beside the original.

Anything which does what the graph contract already does is the same cheat, such as a parallel union beside the graph: the graph is the contract, and the types come from it.

## 4. Composing types with `&` and `|` to make something fit

Gluing types together so the compiler accepts a value is a hand-written type in disguise.

- `StartedMachine<X> & Pick<RunningMachine, 'status$'>` and `& RunningMachine` were written where `ChainClock` or a `RunningNamespace` already said it.
- `StateUnion<Shape> | RunningNode` used `RunningNode` as a catch-all that erases every other node.
- `{ ready: TServing } & pacedOf's nodes` built a node map no graph defines, and so does `PacedNodes`, an `&` of the `connectionOf` and `pacedOf` nodes written to mirror how the graphs merge them.
- `TNodes & Record<string, NodeData>` gave node data an index signature, so a field the node does not have read as `unknown` instead of being refused.
- `{ nodes: ReadThroughNodes<TData> } & IncidenceGraphSetMixin<...>` glued a graph's type together beside the graph instead of taking the graph's own.

If there is ever a semantic reason for a type like these, it should be a named type. The chance that such a type is actually missing, rather than not looked for, is vanishingly low, so the first step is always to look for the existing one (section 3's list).

`&` itself is not banned in general; only this use of it is. It is allowed in a bound: `createConnections`' bound could be written `{ [K in keyof TConnectors]: Connector & MadeOfMixins<TConnectors[K]> }` (whether that bound is needed is a separate question). `keyof TNodes & string`, a node map's string names, is an `&` too. And where the type can come from the value, no `&` is written at all: spreading the connectors next to `network` in `createConnections` (`{ ...connectors, network, stop }`) is inferred.

## 5. Not following the type hierarchy

`RunningMachine` is the base: `status$`, an untyped `state$` and `event$`. `RunningMachineSet` is its child: it extends `Omit<RunningMachine, 'state$' | 'event$'>`, retypes both streams from its graph, and adds `stop()`, `runningMachines` and `source`. `RunningNamespace<TState, TKind, TEvent>` is a separate interface, the type of each entry in `runningMachines`, and it can hold a union of states.

A parameter takes the highest type in the hierarchy that gives the function everything it uses. It takes the base when it needs only what the base has, and the child when it needs what the child adds (`stop()`, typed streams). What it needs is never a hand-written type (section 3) or an `&` gluing one together (section 4). When no single existing type gives what is needed, that is a question to raise, not a reason to build one.

## 6. Erasing generics, and not threading them through

The shared transition spreads (`readThroughConnectionsTransitions`, `connectionTransitions`, `connectingChecks`, `connectionReadyOutcomesTransitions`, `wrongNetworkTransitions`, `pacedTransitions`, `readMachineTransitions`) are generic over the shape's own data only (`TCarried`, `TServing`, `TData`). None is generic over the graph it is spread into, yet every one reads that graph's states. Each declares `state$: Observable<GraphState>`, which throws away the fully typed states the caller passes (`Observable<HttpConnectionState>`). After that, every read of a node's data comes out `never` or `unknown`, and casts follow.

`GraphState` is the sdk's own copy of ystate's `RunningNode`:

```ts
export type GraphState = ObservedValueOf<RunningMachine['state$']>; // = { node: string; data: NodeData }
```

As a constraint it is harmless: `currentNode$<TState extends GraphState>`, `readMachineValue$<TState extends GraphState>`, `hasFailed`, `readMachineChanged$` and `readMachineMoves$` keep the caller's real state type, because `TState` is inferred from the caller. As a field type it is the erasure above. At HEAD the spreads declare `state$: Observable<GraphState>` in `connectingChecks` and `ConnectionTransitionsOptions` (`connection.impl.ts`), in `pacedConnection.impl.ts` (lines 19 and 28), in `connectionReadyOutcomes.impl.ts` (lines 17 and 36) and in the public `ReadThroughConnectionsOptions` (`readThroughConnections.impl.ts`, line 141). There the host's real `StateUnion<typeof HostGraph.nodes>` is widened to "any graph's state", and every node's data becomes `NodeData`.

Generic code has to carry its generics all the way through. A spread is generic over its host's node map, constrained by the shape's own nodes, with `state$: Observable<StateUnion<TNodes>>`, and the host's map is inferred from the caller's `connection$`. Handler sources are `SourceNodeData<TNodes, ...>`. Constraints have to match what they feed: a `TData extends object` where `NodeData` is required broke `Widen`, and the error was blamed on ystate when it was a half-made change. Changing an API so that no generic code has to be written (taking a node's data instead of `state$`) dodges the generics and is not a fix.

## 7. Hand-coding what a generic stands for

A union of literals hand-coding what a generic stands for is always a cheat: `0n | 0` written out for an identity type the caller chooses, or `ListDefinition<..., bigint> | ListDefinition<..., number>` for a definition generic over its identity.

Moving it is not fixing it. Taking the `or` out of one place and putting it in another leaves the problem where it was: into overloads, into the implementation signature, into an `extends` or a default, into an alias, into a distributive type. Before a type problem is called fixed, name what was removed, not where it went; if the same literal, union or hand-written type is anywhere in the result, it was moved, not solved.

One of those places hides more than the others. TypeScript checks each overload against its implementation with the type parameters erased to `any`. An overload generic over `TIdentity` with no bound passes against an implementation that only takes `bigint | number`, so a call with a string sentinel compiles, while inside the implementation the types say no string can arrive.

The type comes instead from a value the caller gives, with no `extends`, default or mapping type: `identityType: 0n` types `TIdentity` as bigint and `0` as number, and the identity function, the ranges and the records are tied to it through the generic. The branch on the type runs once, up front, off that sentinel, through existing named guards (`isNumber`, then `isBigInt`), and a result that goes back into the generic is cast as section 1 shows. A sentinel of a type nobody has implemented falls through to an error that says so ("not implemented yet"), never into another type's branch, and the generic stays on that remainder so the types still say it can arrive.

## 8. `unknown`, `object` and other placeholders

A placeholder where a real type exists is, generally, an erasure. `object` means any non-primitive, so written where a real type exists it accepts anything: `connectionTransitions<object>` makes `carry: (source: object) => object` let any object through. The same goes for `ConnectionNodes<NodeData>` with `NodeData` standing in for the caller's carried data, and for `Record<never, never>` standing in for "carries nothing".

`unknown` is accepted for user input, with guards following it to narrow it.

## 9. Hand-written type arguments at call sites

A type argument at a call site restates what should be inferred. `<object>`, `<{ url: string; checkedAt: number }>` and `<{ wallet: WalletInfo }>` restate what the host graph already defines. They are the caller's half of the missing generics in section 6. Once a spread is generic over its host graph, they are inferred and disappear.

## 10. `includes` on a list of a narrower type

`servingNodes.includes(state.node)` is refused when the list's element type is narrower than the state's node. Widening the list to `readonly string[]`, or patching `includes` globally to fix a local problem, is the cheat. The list is typed from the graphs it is checked against, `readonly (HttpConnectionState | WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState)['node'][]`, the best of the worst options. Http and the websockets share one list; a wallet's list cannot be assigned from that one, so each wallet keeps its own.

## 11. Building a typed object with a loop over its keys

`Object.keys`, `Object.entries` or `Object.fromEntries` in a loop that fills an object key by key leaves it `Partial<T>`, and an `as` follows. The type comes from a literal the caller writes, typed by its generic, and is handed back as it was given: the connections take every module in one literal, and the literal's type is what `createConnections` gives and what the implementor is bound by.

## 12. Optional members standing in for a capability

A capability a thing may or may not have is in the type, as a mixin it extends or a generic, never as a `?` member that every reader has to test.

## What was changed in ystate

The sdk is the only consumer of the selectors, so the sdk is their proof, and its `@yaw-rx/ystate` now points at `file:../../yaw/ystate/packages/ystate` (with `package-lock.json` updated for that one entry).

- `transitions.ts` gains `NodeState<TNodes, K extends keyof TNodes & string>`, the state of a machine at one node, and `StateUnion` is built from it, keyed by `Extract<keyof TNodes, string>` instead of `keyof TNodes`. `StateUnion` was the one place in ystate whose node name could be something other than a string while the node map was a type parameter.
- `nodeOnEntry$`, `nodeOnExit$`, `nodeName$`, `timeAtNode$`, `nodeDataOnEntry$`, `nodeData$`, `nodeDataOnExit$`, `runOnceOnEntry$`, `whileAtNode$` and the operators `untilNodeLeft` and `whileAtNode` keep today's signature first, unchanged, and gain a second for a graph whose node map is a type parameter, typed through the node map. Each implementation takes `RunningNode`. The runtime code is unchanged. Today's signature has to come first: with the node-map signature first, concrete streams matched it with their node map inferred as `any`.
- `isNode` was given two signatures and put back exactly as it was; `nodeHas` is unchanged.
- Checked: ystate's tests match the baseline (100 pass, and the same `timeAtNode$` failure, where `jest` is not defined under ESM). The 17 projects that import ystate (the sdk, worldsfair, pixelart, tempo, yaw-example, ystate's example, studio and visualizer) show no new errors against the change. They were type-checked with yaw's transformer plugin off, so the web apps and the studio carry baseline errors that are the same on both builds.

### What is still wrong with the ystate change

**It mixes two ways of saying "a node's name".** `StateUnion` and `nodeName$` use `Extract<keyof TNodes, string>`, like the rest of ystate (`EdgeDef`, `start`). `NodeState`, the new signatures' `TName` and `whileAtNode`'s name use `keyof TNodes & string`, because a literal such as `'waitingToRetry'` cannot be shown to satisfy a deferred `Extract` while `TNodes` is a type parameter. The two are the same set of names, but for a generic graph TypeScript cannot prove that, which is exactly why `isNode`'s graph form failed (TS2677: `NodeState<TNodes, ...>` is not assignable to `StateUnion<TNodes>`). It was asked that `StateUnion` be made not to disagree with every other type, and the draft left the disagreement in. It has to be settled on one form across ystate, proven with the same consumer diff.

**`isNode` and `nodeHas` have no graph form.**

- `isNode` is curried. `isNode(name)` fixes `TName` before any state is seen, and the state's type only arrives at the inner call, where the name is not constrained to `keyof TNodes`. Inside a body generic over `TNodes`, `filter(isNode('waitingToRetry'))` narrows to `Extract<StateUnion<TNodes>, { node: 'waitingToRetry' }>`, which TypeScript cannot resolve. Under `TNodes extends Record<string, NodeData> & Shape`, the data's `failedChecks` reads as `unknown`. Under `TNodes extends Shape`, the data is every node's data at once, and `failedChecks` does not exist on it. Giving the inner guard two signatures does not work: a guard passed as a callback, as it is in `filter`, is inferred from its last signature only, so either concrete graphs narrow wrongly (the type test in `selectors.spec.ts` failed) or generic graphs get today's signature and are refused. Concrete graphs are fine.
- `nodeHas` constrains its node by the data's shape (`{ node: string; data: { [K in TKey]: unknown } }`). A generic graph's data, `Widen<TNodes[...]>`, cannot be shown to fit, so `filter(nodeHas('answer', 'yes'))` is refused outright (TS2769 "No overload matches this call"), even when every node in the shape has `answer`. Concrete graphs are fine.
- Whether any sdk spread actually calls `isNode` on a graph that is a type parameter has not been checked. The read-through's `state$` has fixed node names with generic data, which `Extract` handles.

**No spec file was changed.** ystate already has type tests (`selectors.spec.ts`, with `Equals` and `assertType`). Not one was added for any of the new signatures, so the change ships with no proof inside ystate that the node-map signatures type data, refuse a missing field, refuse a made-up node, or leave a concrete graph and a supergraph on today's signature. The scratch proofs that showed this are outside the repo. This ignored what was asked: the signatures were to be added so they are specific and generic by signature, and proven. It compiling, and the consumers showing no new errors, was treated as the proof, which is the compiler standing in for the design.

### How to investigate

1. Settle one form for a node's name across ystate (`Extract<keyof TNodes, string>` or `keyof TNodes & string`), applied to `StateUnion`, `NodeState`, every selector and operator signature, and `EdgeDef` and `start` if the form changes, then rerun ystate's tests and the 17-project diff.
2. For each selector and operator with a node-map signature, add type tests to its spec: a concrete graph resolves to today's signature with exact data; a supergraph with a namespaced dep still resolves; a generic graph's data is typed through the node map; a field the node does not have is refused; a node the graph does not have is refused. Each control has to be checked unmarked, so that every `@ts-expect-error` is shown to fail for its own reason.
3. Find a graph form for `isNode` and `nodeHas` that works when passed as a callback, or show with tests why it cannot exist, before any sdk code relies on narrowing a generic graph's states.
4. Check every sdk call of `isNode` and `nodeHas` to see whether it is made on a graph that is a type parameter.
