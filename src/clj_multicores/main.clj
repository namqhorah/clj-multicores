(ns clj-multicores.main
  "Main entry point for Clojure multicore CPU simulator"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [manifold.deferred :as d]
            [manifold.stream :as s]
            [clj-multicores.messages :as msg]
            [clj-multicores.cache :as cache]
            [clj-multicores.core :as core]
            [clj-multicores.scheduler :as scheduler]
            [clj-multicores.actor :as actor]
            [clj-multicores.csp :as csp]
            [clj-multicores.dataflow :as dataflow]
            [clj-multicores.pubsub :as pubsub]
            [clj-multicores.reactive :as reactive])
  (:gen-class))

(defn print-header []
  (println "=== Advanced Clojure Multi-Core CPU Simulator ===")
  (println "Using ALL powerful async libraries:\n")
  (println "📡 core.async - Channels, go blocks, CSP patterns")
  (println "🌊 manifold - Streams, deferreds, event bus")
  (println "📢 pub/sub - Multi-cast communication")
  (println "👁️  watch/atom - State monitoring")
  (println "🔒 Semaphore - Resource access control (channels)")
  (println "🔔 mult/tap - Notification broadcasts")
  (println "🚧 Barrier - Core synchronization")
  (println "⏱️  timeout - Periodic operations")
  (println "🎯 promise - Request-response patterns")
  (println "🔄 Reactive Streams - Backpressure & transformations")
  (println "🎭 Actor System - Message-passing concurrency")
  (println "🔗 Dataflow - Computation graphs")
  (println))

(defn demo-core-scheduler []
  (println "=== 1. Testing Core Scheduler with core.async ===\n")
  
  (let [num-cores 10
        scheduler (scheduler/create-cpu-scheduler num-cores 10000)]
    
    (println (str "Started " num-cores " virtual cores...\n"))
    (<!! (timeout 100))
    
    ;; Send work to cores
    (println "Sending work to specific cores...")
    (doseq [i (range 5)]
      (let [result @(scheduler/send-work-to-core scheduler i (* i 100) i)]
        (println (str "  Core " i " completed operation, result: " result))))
    
    (<!! (timeout 200))
    
    ;; Broadcast interrupts
    (println "\nBroadcasting PAUSE interrupt to all cores...")
    (scheduler/broadcast-interrupt scheduler (msg/pause-interrupt))
    (<!! (timeout 150))
    
    (println "\nBroadcasting CACHE_FLUSH interrupt...")
    (scheduler/broadcast-interrupt scheduler (msg/cache-flush-interrupt))
    (<!! (timeout 150))
    
    ;; Monitor states
    (println "\nMonitoring core states...")
    (<!! (scheduler/monitor-states scheduler 100 3))
    
    ;; Get metrics
    (println "\nQuerying core metrics...")
    (doseq [core-id (range 0 num-cores 2)]
      (let [[ops hits misses] @(scheduler/get-core-metrics scheduler core-id)]
        (println (str "  Core " core-id ": ops=" ops ", cache_hits=" hits ", cache_misses=" misses))))
    
    ;; Let cores run
    (println "\nCores executing periodic work...")
    (<!! (timeout 1000))
    
    ;; Shutdown
    (println "\nShutting down all cores...")
    (let [total-ops (scheduler/shutdown-all-cores scheduler)]
      (println (str "Total operations: " total-ops)))
    
    (println "✓ Core scheduler demo complete\n")))

(defn demo-actor-system []
  (println "=== 2. Testing Actor System ===\n")
  
  (let [system (actor/create-actor-system)
        supervisor-id (actor/spawn-actor system)
        worker-ids (repeatedly 5 #(actor/spawn-actor system supervisor-id))]
    
    (println (str "Created supervisor and " (count worker-ids) " worker actors"))
    
    ;; Send compute tasks
    (doseq [[idx worker-id] (map-indexed vector worker-ids)]
      (actor/send-to-actor system worker-id
                          (msg/->ActorCompute idx (vec (range 10)))))
    
    (<!! (timeout 100))
    
    ;; Query actors
    (println "\nActor states:")
    (doseq [worker-id worker-ids]
      (let [state @(actor/query-actor system worker-id)]
        (println (str "  Actor " (:id state) ": processed=" (:messages-processed state)
                     ", completed=" (:tasks-completed state)))))
    
    ;; Cleanup
    (doseq [worker-id worker-ids]
      (actor/stop-actor system worker-id))
    
    (println (str "\n✓ Actor system demo complete (actors: " (actor/actor-count system) ")\n"))))

(defn demo-csp-network []
  (println "=== 3. Testing CSP Network ===\n")
  
  (let [network (csp/create-csp-network 5)]
    
    (println "Created CSP network with 5 processes in ring topology")
    
    ;; Inject data
    (csp/send-to-process network 0 (msg/->CspData [1 2 3 4 5]))
    (csp/send-to-process network 1 (msg/->CspData [10 20 30]))
    
    (<!! (timeout 200))
    
    ;; Send sync signal
    (println "\nSending synchronization signal...")
    (csp/broadcast-csp network (msg/->CspSync 12345))
    
    (<!! (timeout 100))
    
    ;; Terminate
    (println "Terminating CSP network...")
    (csp/terminate-network network)
    
    (println "✓ CSP network demo complete\n")))

(defn demo-dataflow-graph []
  (println "=== 4. Testing Dataflow Graph ===\n")
  
  (let [operations {0 (dataflow/map-node #(mapv (partial * 2) %))
                   1 (dataflow/filter-node #(> (reduce + %) 20))
                   2 (dataflow/map-node #(vector (reduce + %)))}
        graph (dataflow/create-dataflow-graph 4 operations)]
    
    (println "Created dataflow graph with map, filter, and reduce nodes")
    
    ;; Inject data
    (dataflow/inject-data graph 0 [1 2 3 4 5])
    (dataflow/inject-data graph 0 [10 20 30])
    
    (<!! (timeout 200))
    
    (println "✓ Dataflow graph demo complete\n")))

(defn demo-pubsub []
  (println "=== 5. Testing Pub/Sub System ===\n")
  
  (let [broker (pubsub/create-pubsub-broker)]
    
    ;; Create topics
    (pubsub/create-topic broker "compute")
    (pubsub/create-topic broker "sync")
    (pubsub/create-topic broker "control")
    
    ;; Create subscribers
    (let [[sub1-id sub1-ch] (pubsub/subscribe-topic broker ["compute" "sync"])
          [sub2-id sub2-ch] (pubsub/subscribe-topic broker ["control"])]
      
      (println (str "Created " (pubsub/topic-count broker) " topics"))
      (println (str "Subscriber 1 listening to: compute, sync"))
      (println (str "Subscriber 2 listening to: control"))
      
      ;; Start subscribers
      (let [subscriber1 (pubsub/create-subscriber sub1-id #{"compute" "sync"} sub1-ch)
            subscriber2 (pubsub/create-subscriber sub2-id #{"control"} sub2-ch)]
        (pubsub/run-subscriber subscriber1)
        (pubsub/run-subscriber subscriber2)
        
        ;; Publish messages
        (println "\nPublishing messages...")
        (pubsub/publish-message broker "compute" [1 2 3 4 5] 100)
        (pubsub/publish-message broker "sync" [99] 100)
        (pubsub/publish-message broker "control" [0] 100)
        
        (<!! (timeout 200))
        
        (println (str "  Subscriber 1 received: " (first (pubsub/get-subscriber-stats subscriber1)) " messages"))
        (println (str "  Subscriber 2 received: " (first (pubsub/get-subscriber-stats subscriber2)) " messages"))))
    
    (println "\n✓ Pub/Sub demo complete\n")))

(defn demo-reactive-streams []
  (println "=== 6. Testing Reactive Streams ===\n")
  
  ;; Publisher/Subscriber pattern
  (let [publisher (reactive/create-stream-publisher)
        sub1 (reactive/subscribe-stream publisher 10)
        sub2 (reactive/subscribe-stream publisher 10)]
    
    (println (str "Created reactive publisher with " (reactive/subscriber-count publisher) " subscribers"))
    
    ;; Create subscribers
    (let [subscriber1 (reactive/create-stream-subscriber 1 sub1)
          subscriber2 (reactive/create-stream-subscriber 2 sub2)]
      
      (reactive/process-stream subscriber1 #(println (str "  Sub1 received: " (:data %))))
      (reactive/process-stream subscriber2 #(println (str "  Sub2 received: " (:data %))))
      
      ;; Emit events
      (println "\nEmitting events...")
      (doseq [i (range 5)]
        @(reactive/emit-stream publisher {:value i :timestamp (System/currentTimeMillis)}))
      
      (<!! (timeout 200))
      
      (println (str "\nSubscriber 1 processed: " (second (reactive/get-stream-stats subscriber1)) " events"))
      (println (str "Subscriber 2 processed: " (second (reactive/get-stream-stats subscriber2)) " events"))))
  
  ;; Observable pattern
  (println "\n--- Observable Pattern ---")
  (let [observable (reactive/create-observable 0)]
    
    (reactive/observe observable
                     (fn [old new]
                       (println (str "  Observable changed: " old " -> " new))))
    
    (println "Observing value changes...")
    (doseq [i (range 1 4)]
      (reactive/next-value observable i)
      (<!! (timeout 50)))
    
    (reactive/complete-observable observable))
  
  ;; Stream transformations
  (println "\n--- Stream Transformations ---")
  (let [input (chan 10)
        output (chan 10)
        debounced (chan 10)]
    
    ;; Throttle
    (reactive/throttle-stream input output 100)
    
    (println "Testing throttle (100ms)...")
    (go
      (doseq [i (range 10)]
        (>! input i)
        (<! (timeout 30))))
    
    (go-loop [count 0]
      (when (< count 3)
        (when-let [val (<! output)]
          (println (str "  Throttled value: " val))
          (recur (inc count)))))
    
    (<!! (timeout 500)))
  
  (println "\n✓ Reactive streams demo complete\n"))

(defn demo-advanced-patterns []
  (println "=== 7. Testing Advanced Patterns ===\n")
  
  ;; Fan-out / Fan-in
  (println "--- Fan-out / Fan-in ---")
  (let [in (chan)
        out1 (chan)
        out2 (chan)
        out3 (chan)
        merged (chan)]
    
    (csp/fan-out in [out1 out2 out3])
    (csp/fan-in [out1 out2 out3] merged)
    
    (go
      (doseq [i (range 5)]
        (>! in i)))
    
    (go-loop [count 0]
      (when (< count 5)
        (when-let [val (<! merged)]
          (println (str "  Merged value: " val))
          (recur (inc count)))))
    
    (<!! (timeout 200)))
  
  ;; Pipeline with transformations
  (println "\n--- Pipeline ---")
  (let [in (chan)
        out (chan)]
    
    (csp/pipeline in out #(* % 2))
    
    (go
      (doseq [i (range 5)]
        (>! in i)))
    
    (go-loop [count 0]
      (when (< count 5)
        (when-let [val (<! out)]
          (println (str "  Transformed: " val))
          (recur (inc count)))))
    
    (<!! (timeout 200)))
  
  (println "\n✓ Advanced patterns demo complete\n"))

(defn -main
  "Main entry point"
  [& args]
  (print-header)
  
  (try
    (demo-core-scheduler)
    (demo-actor-system)
    (demo-csp-network)
    (demo-dataflow-graph)
    (demo-pubsub)
    (demo-reactive-streams)
    (demo-advanced-patterns)
    
    (println "=== All Demos Complete ===")
    (println "\n=== Library Usage Summary ===")
    (println "✓ clojure.core.async - Channels, go blocks, pub/sub, mult/tap")
    (println "✓ manifold - Streams, deferreds, event bus")
    (println "✓ Atoms & Refs - State management with STM")
    (println "✓ Promises - Synchronization primitives")
    (println "✓ Agent - Asynchronous state updates")
    (println "✓ Watch - State change notifications")
    (println "✓ All Async Patterns - Actor, CSP, Dataflow, PubSub, Reactive")
    
    (catch Exception e
      (println "Error:" (.getMessage e))
      (.printStackTrace e)))
  
  (println "\nSimulation complete!")
  (shutdown-agents))

(comment
  ;; REPL usage examples
  
  ;; Start a simple scheduler
  (def sched (scheduler/create-cpu-scheduler 4 1000))
  
  ;; Send work
  @(scheduler/send-work-to-core sched 0 100 42)
  
  ;; Get metrics
  @(scheduler/get-core-metrics sched 0)
  
  ;; Create actor system
  (def actor-sys (actor/create-actor-system))
  (def actor-id (actor/spawn-actor actor-sys))
  
  ;; Send message
  (actor/send-to-actor actor-sys actor-id
                       (msg/->ActorCompute 1 [1 2 3 4 5]))
  
  ;; Create CSP network
  (def csp-net (csp/create-csp-network 3))
  (csp/send-to-process csp-net 0 (msg/->CspData [1 2 3]))
  
  ;; Create pub/sub
  (def ps-broker (pubsub/create-pubsub-broker))
  (pubsub/create-topic ps-broker "test")
  (def [sid sch] (pubsub/subscribe-topic ps-broker ["test"]))
  (pubsub/publish-message ps-broker "test" [42] 1)
  
  ;; Reactive streams
  (def publisher (reactive/create-stream-publisher))
  (def sub-ch (reactive/subscribe-stream publisher 10))
  @(reactive/emit-stream publisher {:msg "hello"})
  )
