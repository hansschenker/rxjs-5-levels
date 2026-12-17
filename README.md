# RxJS — The Five Levels of Reactive Computation

*From algebraic structure to observable behavior*

**Framework and diagram** — [Hans Schenker](https://github.com/hansschenker)  
**Analysis, worked examples and documentation** — [ChatGPT](https://chatgpt.com/) (OpenAI)

A standalone edition of [CF-11 — The Five Levels of Reactive Computation](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-11.md) · 17 December 2026  
**Scope** — A method for describing and constructing reactive workflows, illustrated with RxJS 7.8.2.

## 1. Intuition

[CF-10](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-10.md) asked how many streams enter a search workflow and what travels through them. Now imagine that a reader searches for “reactive”, then quickly changes the query to “reactive algebra”. The second search finishes first. Should the first result still appear?

A type signature tells us that both results fit the display. To decide what belongs on screen, we need a rule about **which search still matters**.

> Structure tells us what can connect. Strategy describes the computation. Policy decides what happens when events compete. Parameters specialize the operation. Behavior tells us what to expect and what to observe over time.

These are five ways to describe one computation. They are not five stages that execute in sequence.

## 2. Specification

| Level | Question | Search example |
|---|---|---|
| 1. Structure | What can be connected? | One stream of queries enters and one stream of results leaves. Each query can produce an inner stream. |
| 2. Strategy | What computation do we intend? | Project each admitted query to a search and flatten the resulting streams. |
| 3. Policy | What should happen when another query arrives? | Only the latest search remains eligible to deliver results. |
| 4. Parameterization | Which functions, values or controls specialize the computation? | Supply the search function that maps a query to its result stream. |
| 5. Behavior | What happens over time? | The second query ends the first inner subscription. Only the second search delivers a result in this example. |

### 1. Structure

Write `A*` for an Observable of A. At the workflow boundary the configured operation has type `Query* → Result*`. Its projection has type `Query → Result*`. If we expose the flattening step separately, its type is `(Result*)* → Result*`.

The boundary matters. Flattening is unary by reactive arity and higher-order by stream nesting. Type signatures constrain composition. Algebraic laws describe which rewrites preserve a chosen meaning. A matching signature alone proves no such law.

### 2. Strategy

A strategy names the work in domain-independent terms. Here we turn values into inner streams and coordinate their delivery through one output. Search terms could become file names and searches could become file reads. The strategy survives that substitution.

[CF-08](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-08.md) helps locate the responsibility, here source coordination. The strategy describes how we approach that responsibility. Other strategies include retaining matching values, accumulating state and combining the latest values from several sources.

### 3. Policy

A policy answers a decision question under stated conditions. Ask what to do **while a search is active and another query arrives**.

| Policy | Decision | RxJS realization |
|---|---|---|
| Allow overlap | Start the new search and keep the active one. | `mergeMap` with default concurrency |
| Queue | Retain the query until the active search completes. | `concatMap` |
| Only latest | Unsubscribe from the active search and start the new one. | `switchMap` |
| Ignore while busy | Discard the incoming query and keep the active search. | `exhaustMap` |

A complete policy also covers termination. Under only latest, outer completion leaves the current search active until it completes. An unhandled outer or active inner error terminates the output. Downstream unsubscription tears down the outer and active inner subscriptions without delivering a completion notification. Whether a remote server stops work depends on the underlying implementation.

### 4. Parameterization

Parameters supply concrete functions, durations, counts, capacities, schedulers or control sources. In the search example the projection supplies domain knowledge, as discussed in [CF-09](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-09.md). The coordination policy needs no knowledge of the words in the query.

An API argument can express a policy choice. For example, `mergeMap(search, 1)` sets a numeric concurrency limit. With capacity one, later queries wait in arrival order. The number answers “how many?” and the waiting rule answers “what happens when full?”

A control source such as `stop$` can configure a lifetime rule and also count as a direct reactive input under CF-10. The two descriptions answer different questions.

### 5. Behavior

**Specified behavior** states a rule across admissible executions. **Observed behavior** is the trace recorded in one execution. An expected trace is a prediction to check against that recording.

A useful shorthand for design is **Behavior = Strategy + Policy + Parameterization**. Here “+” means that the choices work together. To predict a particular trace, also fix the input history, subscription lifetimes, scheduling and sharing.

## 3. One input history, four predictions

Use one subscription at 0 ms and a virtual clock. Query A arrives at 10 ms, query B at 30 ms and the query source completes at 40 ms. Each search is cold and unshared. Search A emits once 80 ms after its own subscription, B after 20 ms. Each completes immediately after emitting. There are no errors.

**Before reading the table, predict when B will finish under queueing.** Which event starts its clock?

| Policy | Inner subscription lifetimes (ms) | Expected output as time–value pairs (ms) | Output completes (ms) |
|---|---|---|---|
| Allow overlap | A 10–90, B 30–50 | `[(50, B), (90, A)]` | 90 |
| Queue | A 10–90, B 90–110 | `[(90, A), (110, B)]` | 110 |
| Only latest | A 10–30 (cancelled), B 30–50 | `[(50, B)]` | 50 |
| Ignore while busy | A 10–90, B never subscribed | `[(90, A)]` | 90 |

Under queueing, B arrives at 30 ms but starts at 90 ms. Its result arrives at 110 ms. The outer source has already completed when B starts. This is why a trace of query arrival times alone cannot explain the result.

For a search display, overlap could overwrite the newer answer with an older one at 90 ms. For a history of every completed search, that same delivery may be exactly what we want.

## 4. Verification obligations

Following [CF-05](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-05.md) and [CF-06](https://github.com/hansschenker/rxjs-cf/blob/main/docs/CF-06.md), choose what to observe before judging correctness. Record output notifications **and** subscription intervals against the same virtual clock.

- **Replacement.** Given A is active, when B arrives at 30 ms under only latest, then A ends at 30 ms and B starts at 30 ms. Check both intervals. Suppressing A’s result downstream could produce the same values while leaving A running.
- **Completion.** When the query source completes at 40 ms, the active B search may still emit at 50 ms. Check that its result precedes output completion.
- **Cancellation.** In a separate run, unsubscribe downstream at 35 ms. Check that the outer subscription and B both end at 35 ms and no result or completion reaches the consumer.
- **Error.** In another run, let B fail at 45 ms instead of succeeding. Expect one error at 45 ms and no subsequent notification.
- **Sharing.** Repeat with two concurrent independent subscriptions to a cold query source. Expect two independent sets of inner subscriptions. If the output is explicitly shared, specify the connection and reset rules before predicting the counts.

**Counterexample to inferring policy from one trace.** Move B to 100 ms and outer completion to 130 ms. A has finished before B arrives. All four policies now emit A at 90 ms and B at 120 ms. To distinguish the policies, create an overlap.

## 5. Use in teaching and workflow construction

For analysis, start with the signature and work toward a prediction. For construction, start with a desired behavior and ask which competing policies it rules out.

“Show only the latest result” leaves a question open. If A returns after B was requested but before B returns, may A appear? If the answer is no, A loses eligibility as soon as B arrives. If A must also stop consuming resources, require teardown evidence. The construction engine can preserve that distinction as a verification obligation.

Once those decisions are explicit, the implementation is short. Assume a query source and a function returning a cold search Observable for each query.

```typescript
import { switchMap, type Observable } from 'rxjs'

type Query = string
type Result = readonly string[]

declare const queries$: Observable<Query>
declare const search: (query: Query) => Observable<Result>

const searchResults$: Observable<Result> = queries$.pipe(
  switchMap(search)
)
```

This declaration describes the workflow. Subscribing activates it. Each subscriber gets independent coordination state. No sharing operator is applied here.

## 6. Applying the framework beyond flattening

Consider a drawing tool. A pointer moves continuously, but the tool should place a dot only when the user clicks. The position comes from a separate stream.

| Level | Description |
|---|---|
| Structure | `Click* × Position* → [Click, Position]*`. Two direct inputs, one output. |
| Strategy | Pair a click with the latest known position. |
| Policy | A position updates memory. Only a click triggers output. Ignore clicks until a position is available. |
| Parameterization | Supply the pointer position stream as the secondary input. |
| Behavior | Each eligible click produces one pair. Motion alone produces none. |

Assume one subscription at 0 ms to two live event sources. The workflow adds no sharing. Both sources remain active until the consumer unsubscribes at 60 ms, releasing both listeners.

| Time (ms) | Input | Click triggers output | Either input triggers output once both have emitted |
|---|---|---|---|
| 10 | Click C1 | — | — |
| 20 | Position P1 | — | (C1, P1) |
| 30 | Click C2 | (C2, P1) | (C2, P1) |
| 40 | Position P2 | — | (C2, P2) |
| 50 | Click C3 | (C3, P2) | (C3, P2) |

At 20 ms, the two policies disagree about whether the first click was remembered. At 40 ms, they disagree about whether motion can place a dot. These two observations distinguish `clicks$.pipe(withLatestFrom(positions$))` from `combineLatest([clicks$, positions$])` even though the output types agree.

## 7. A worksheet for a new workflow

Use the questions in order to explain existing code. To design a workflow, begin with the last row and work back from an example that distinguishes two possible decisions.

| Level | Record |
|---|---|
| Structure | Name the boundary, direct inputs, roles, nested streams and output type. |
| Strategy | Describe the work in one sentence without naming an operator. |
| Policy | For each relevant event, say what to remember, emit, ignore, start or cancel. Include errors and completion. |
| Parameterization | Supply the functions, values, control streams and scheduler choices that make the rule concrete. |
| Behavior | Give a timed input and expected output. Mark subscriptions, teardown and sharing. Change one event to challenge the prediction. |

A useful final check is to ask **which observation would prove the chosen policy wrong?** For the search, inspect when A was unsubscribed. For the drawing tool, move the pointer without clicking and watch for an extra dot.

## 8. Provenance and limits

Hans Schenker supplied the five-level diagram and proposed its inclusion in Conceptual Foundations. Developed with ChatGPT (OpenAI) from the discussion of algebraic structure and reactive semantics.

The framework organizes questions for teaching, specification and construction. The examples give predicted traces for the stated assumptions. They establish neither exhaustive coverage of RxJS nor independent verification. The original six milestones and their acceptance criteria remain unchanged.

Independent review and native verification are pending. See the [Conceptual Foundations series](https://github.com/hansschenker/rxjs-cf) and [The Algebra of Reactive Operations](https://github.com/hansschenker/rxjs-algebra-of-operations) for related work.
