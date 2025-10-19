# Clojure Multicore CPU Simulator

A comprehensive, production-grade multicore CPU simulator implemented in Clojure, showcasing **ALL** powerful async/concurrent libraries and patterns from the Clojure ecosystem.

## 🚀 Features

This implementation demonstrates:

### Core Libraries
- **core.async** - CSP-style concurrency with channels and go blocks
- **manifold** - Powerful streams, deferreds, and event buses
- **Atoms & Refs** - STM-based coordinated state management
- **Agents** - Asynchronous state updates
- **Promises** - One-time synchronization
- **Watch** - State change notifications

### Concurrency Patterns Implemented

#### 1. **Virtual Core Scheduler** (`scheduler.clj`)
- Multi-level cache hierarchy (L1, L2, L3)
- Channel-based command dispatch
- Broadcast interrupts using mult/tap
- State monitoring with manifold streams
- Barrier synchronization for core startup
- Semaphore-based resource control

#### 2. **Actor System** (`actor.clj`)
- Message-passing concurrency
- Supervisor hierarchies
- Mailbox-based communication
- Actor lifecycle management
- Query/response patterns

#### 3. **CSP Network** (`csp.clj`)
- Communicating Sequential Processes
- Ring topology process network
- Fan-out / Fan-in patterns
- Pipeline transformations
- Multiplexer / Demultiplexer
- Process synchronization

#### 4. **Dataflow Graphs** (`dataflow.clj`)
- Computation flow graphs
- Map, Reduce, Filter operations
- Data-driven execution
- Buffered processing
- Parallel branches
- Join operations

#### 5. **Pub/Sub System** (`pubsub.clj`)
- Topic-based messaging
- core.async pub/sub
- manifold event bus
- Filtered subscriptions
- Aggregating subscriptions
- Hierarchical topics
- Durable subscriptions with replay

#### 6. **Reactive Streams** (`reactive.clj`)
- Push-based data flow
- Backpressure handling
- Stream transformations:
  - Debounce
  - Throttle
  - Buffer
  - Window
  - Scan
  - Distinct
  - Retry
- Observable pattern
- Combine latest
- Merge streams

### Cache Hierarchy (`cache.clj`)
- **L1 Cache**: Per-core, fast atom-based access
- **L2 Cache**: Shared with semaphore control
- **L3 Cache**: Global with STM (refs)
- Cache invalidation notifications
- Write-through policy

## 📦 Installation

```bash
# Clone the repository
cd clj-multicores

# Run with Clojure CLI
clojure -M -m clj-multicores.main
```

## 🎮 Usage

### Run the full demo:

```bash
clojure -M -m clj-multicores.main
```

### REPL Examples:

```clojure
;; Start REPL
clj -M:repl

;; Load namespace
(require '[clj-multicores.scheduler :as sched])
(require '[clj-multicores.actor :as actor])
(require '[clj-multicores.csp :as csp])
(require '[clj-multicores.pubsub :as pubsub])
(require '[clj-multicores.reactive :as reactive])

;; 1. Create and use CPU scheduler
(def scheduler (sched/create-cpu-scheduler 10 10000))

;; Send work to core
@(sched/send-work-to-core scheduler 0 100 42)
;; => result value

;; Get core metrics
@(sched/get-core-metrics scheduler 0)
;; => [operations cache-hits cache-misses]

;; Broadcast interrupt
(sched/broadcast-interrupt scheduler (msg/pause-interrupt))

;; Shutdown
(sched/shutdown-all-cores scheduler)

;; 2. Actor System
(def actor-sys (actor/create-actor-system))
(def actor-id (actor/spawn-actor actor-sys))

(actor/send-to-actor actor-sys actor-id
  (msg/->ActorCompute 1 [1 2 3 4 5]))

@(actor/query-actor actor-sys actor-id)
;; => Actor state

;; 3. CSP Network
(def network (csp/create-csp-network 5))
(csp/send-to-process network 0 (msg/->CspData [1 2 3]))

;; 4. Pub/Sub
(def broker (pubsub/create-pubsub-broker))
(pubsub/create-topic broker "events")

(def [sub-id sub-ch] (pubsub/subscribe-topic broker ["events"]))
(pubsub/publish-message broker "events" [42] 1)

;; 5. Reactive Streams
(def publisher (reactive/create-stream-publisher))
(def sub-ch (reactive/subscribe-stream publisher 10))

@(reactive/emit-stream publisher {:data "hello"})
```

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    CPU Scheduler                            │
│  ┌────────────────────────────────────────────────────────┐ │
│  │  Core 0   Core 1   Core 2  ...  Core N                │ │
│  │  [L1]     [L1]     [L1]    ...  [L1]    ◄─ Per-core  │ │
│  └────────┬──────┬──────┬────────────┬────────────────────┘ │
│           │      │      │            │                       │
│         ┌─┴──────┴──────┴────────────┴──┐                   │
│         │     L2 Cache (Shared)         │  ◄─ Semaphore     │
│         └───────────────┬───────────────┘                   │
│                         │                                    │
│              ┌──────────┴──────────┐                        │
│              │  L3 Cache (Global)  │      ◄─ STM (Refs)     │
│              └─────────────────────┘                        │
└─────────────────────────────────────────────────────────────┘

Communication Layers:
├── Channels (core.async)
│   ├── Command channels (per-core)
│   ├── Broadcast mult/tap
│   └── Response channels (promise)
├── Streams (manifold)
│   ├── State streams
│   └── Event bus
└── State Management
    ├── Atoms (counters)
    ├── Refs (coordinated state)
    └── Watch (notifications)
```

## 🔬 Patterns Demonstrated

### 1. **Select-like behavior** (core.async `alts!`)
```clojure
(let [[val port] (alts! [cmd-ch broadcast-ch tick-ch])]
  (case port
    cmd-ch (handle-command val)
    broadcast-ch (handle-broadcast val)
    tick-ch (handle-tick)))
```

### 2. **Mult/Tap for broadcasting**
```clojure
(let [mult-ch (async/mult source-ch)]
  (async/tap mult-ch subscriber-ch))
```

### 3. **Pub/Sub with topics**
```clojure
(let [pub-ch (async/pub input-ch :topic)]
  (async/sub pub-ch "my-topic" subscriber-ch))
```

### 4. **Barrier synchronization**
```clojure
(defn wait-barrier [barrier]
  (when (= (swap! (:current barrier) inc) (:count barrier))
    (dotimes [_ (:count barrier)]
      (>! (:ch barrier) :go))))
```

### 5. **Backpressure with bounded channels**
```clojure
(chan 100) ; Bounded buffer of 100
```

### 6. **STM with refs**
```clojure
(dosync
  (alter l3-cache assoc addr value))
```

### 7. **Manifold deferreds for async results**
```clojure
(d/future
  (let [result (<!! channel)]
    result))
```

### 8. **Stream transformations**
```clojure
(s/map transform-fn source-stream)
(s/filter pred-fn source-stream)
(s/reduce reduce-fn init source-stream)
```

## 📊 Performance Characteristics

- **Channels**: Bounded/unbounded buffers, efficient blocking
- **Go blocks**: Lightweight (10,000+ concurrent)
- **Manifold streams**: High-throughput, composable
- **Atoms**: Lock-free CAS operations
- **Refs**: MVCC with snapshot isolation
- **Agents**: Asynchronous, error handling

## 🧪 Testing

```bash
# Run tests (when implemented)
clojure -M:test
```

## 📚 Key Differences from Rust Implementation

| Aspect | Rust (Tokio) | Clojure |
|--------|--------------|---------|
| **Concurrency** | Async/await, futures | Go blocks, channels |
| **State** | Arc<Mutex<T>>, Arc<RwLock<T>> | Atoms, Refs, Agents |
| **Channels** | mpsc, broadcast, watch | core.async, manifold |
| **Memory** | Ownership, borrowing | GC, immutable by default |
| **Typing** | Static, compile-time | Dynamic, runtime |
| **Async primitives** | Built-in async/await | Macro-based go blocks |

## 🎯 Advanced Features

### Cache Coherency
- Invalidation notifications via mult/tap
- Write-through policy
- Multi-level hierarchy

### Supervision Trees
- One-for-one strategy
- Actor restarts
- Failure isolation

### Stream Processing
- Windowing operations
- Debounce/throttle
- Retry with backoff
- Scan (accumulate)

### Dataflow Optimization
- Parallel branches
- Join operations
- Lazy evaluation

## 🔧 Configuration

Edit parameters in `main.clj`:

```clojure
(def num-cores 100)        ; Number of virtual cores
(def cache-size 10000)     ; Cache size per level
(def buffer-size 100)      ; Channel buffer size
```

## 📖 Documentation

Each namespace is fully documented with:
- Purpose and design
- Protocol definitions
- Function signatures
- Usage examples

## 🤝 Contributing

This is a demonstration project showcasing Clojure's async capabilities. Feel free to:
- Add more patterns
- Optimize performance
- Add visualizations
- Implement monitoring

## 📄 License

MIT License - see LICENSE file

## 🙏 Acknowledgments

Inspired by:
- Rust Tokio multicore simulator
- Rich Hickey's concurrency philosophy
- core.async design by Rich Hickey & team
- manifold library by Zach Tellman

## 📞 Contact

For questions or discussions about Clojure concurrency patterns, open an issue!

---

**Built with ❤️ using Clojure's powerful async ecosystem**
