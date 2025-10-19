(ns clj-multicores.examples
  "Comprehensive examples of all patterns"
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
            [clj-multicores.reactive :as reactive]))

;; ============================================================================
;; Example 1: Parallel Work Distribution
;; ============================================================================

(defn example-parallel-work
  "Distribute work across multiple cores in parallel"
  []
  (println "\n=== Example: Parallel Work Distribution ===")
  (let [scheduler (scheduler/create-cpu-scheduler 8 1000)
        work-items (range 0 100 10)]
    
    ;; Submit all work in parallel using manifold
    (let [results (doall
                   (map-indexed
                    (fn [idx addr]
                      (scheduler/send-work-to-core
                       scheduler
                       (mod idx 8)  ; Round-robin to cores
                       addr
                       idx))
                    work-items))]
      
      ;; Wait for all results
      (doseq [result results]
        (println "Result:" @result))
      
      (scheduler/shutdown-all-cores scheduler)
      (println "✓ Parallel work complete\n"))))

;; ============================================================================
;; Example 2: Pipeline Processing
;; ============================================================================

(defn example-pipeline
  "Create a multi-stage processing pipeline"
  []
  (println "\n=== Example: Pipeline Processing ===")
  (let [input (chan 10)
        stage1 (chan 10)
        stage2 (chan 10)
        output (chan 10)]
    
    ;; Stage 1: Parse and validate
    (go-loop []
      (when-let [val (<! input)]
        (when (number? val)
          (>! stage1 (* val 2)))
        (recur)))
    
    ;; Stage 2: Transform
    (go-loop []
      (when-let [val (<! stage1)]
        (>! stage2 (+ val 10))
        (recur)))
    
    ;; Stage 3: Aggregate
    (go-loop [sum 0]
      (when-let [val (<! stage2)]
        (let [new-sum (+ sum val)]
          (>! output new-sum)
          (recur new-sum))))
    
    ;; Send data
    (go
      (doseq [i (range 10)]
        (>! input i))
      (close! input))
    
    ;; Collect results
    (go-loop [results []]
      (if-let [val (<! output)]
        (do
          (println "Pipeline output:" val)
          (recur (conj results val)))
        (do
          (println "✓ Pipeline complete with" (count results) "results\n")
          results)))
    
    (<!! (timeout 500))))

;; ============================================================================
;; Example 3: Actor-based Work Stealing
;; ============================================================================

(defn example-work-stealing
  "Implement work-stealing pattern with actors"
  []
  (println "\n=== Example: Work Stealing ===")
  (let [system (actor/create-actor-system)
        work-queue (atom (vec (range 100)))
        workers (repeatedly 4 #(actor/spawn-actor system))]
    
    ;; Workers steal work from shared queue
    (doseq [worker-id workers]
      (go-loop []
        (when-let [work (first (swap! work-queue
                                     (fn [q]
                                       (if (seq q)
                                         (subvec q 1)
                                         q))))]
          (actor/send-to-actor system worker-id
                              (msg/->ActorCompute work [work]))
          (<! (timeout 10))
          (recur))))
    
    (<!! (timeout 500))
    
    (println "Remaining work:" (count @work-queue))
    (println "✓ Work stealing complete\n")))

;; ============================================================================
;; Example 4: Reactive Stream Composition
;; ============================================================================

(defn example-reactive-composition
  "Compose multiple reactive transformations"
  []
  (println "\n=== Example: Reactive Composition ===")
  (let [source (chan 100)
        doubled (chan 100)
        filtered (chan 100)
        buffered (chan 100)
        output (chan 100)]
    
    ;; Compose transformations
    (csp/pipeline source doubled #(* % 2))
    (csp/pipeline doubled filtered #(when (> % 10) %))
    (reactive/buffer-stream filtered buffered 5)
    
    ;; Emit source data
    (go
      (doseq [i (range 20)]
        (>! source i)
        (<! (timeout 10))))
    
    ;; Consume results
    (go-loop [batch-count 0]
      (when-let [batch (<! buffered)]
        (println "Batch" batch-count ":" batch)
        (recur (inc batch-count))))
    
    (<!! (timeout 500))
    (println "✓ Reactive composition complete\n")))

;; ============================================================================
;; Example 5: Hierarchical Pub/Sub
;; ============================================================================

(defn example-hierarchical-pubsub
  "Demonstrate hierarchical topic subscriptions"
  []
  (println "\n=== Example: Hierarchical Pub/Sub ===")
  (let [broker (pubsub/create-pubsub-broker)]
    
    ;; Create hierarchical topics
    (doseq [topic ["system.cpu.core0"
                   "system.cpu.core1"
                   "system.memory"
                   "system.io"
                   "app.events"]]
      (pubsub/create-topic broker topic))
    
    ;; Subscribe to patterns
    (let [[id1 ch1] (pubsub/subscribe-topic broker ["system.cpu.core0" "system.cpu.core1"])
          [id2 ch2] (pubsub/subscribe-topic broker ["system.memory" "system.io"])]
      
      ;; Start subscribers
      (let [sub1 (pubsub/create-subscriber id1 #{"system.cpu.core0" "system.cpu.core1"} ch1)
            sub2 (pubsub/create-subscriber id2 #{"system.memory" "system.io"} ch2)]
        
        (pubsub/run-subscriber sub1)
        (pubsub/run-subscriber sub2)
        
        ;; Publish to various topics
        (println "Publishing to hierarchical topics...")
        (pubsub/publish-message broker "system.cpu.core0" [100] 1)
        (pubsub/publish-message broker "system.memory" [512] 2)
        (pubsub/publish-message broker "app.events" [99] 3)
        
        (<!! (timeout 200))
        
        (println "Subscriber 1 (CPU):" (second (pubsub/get-subscriber-stats sub1)) "messages")
        (println "Subscriber 2 (Mem/IO):" (second (pubsub/get-subscriber-stats sub2)) "messages")))
    
    (println "✓ Hierarchical pub/sub complete\n")))

;; ============================================================================
;; Example 6: Dataflow with Feedback Loop
;; ============================================================================

(defn example-dataflow-feedback
  "Create a dataflow graph with feedback loop"
  []
  (println "\n=== Example: Dataflow Feedback Loop ===")
  (let [input-ch (chan 10)
        process-ch (chan 10)
        feedback-ch (chan 10)
        output-ch (chan 10)]
    
    ;; Main processing
    (go-loop []
      (when-let [val (<! input-ch)]
        (if (< val 100)
          (>! process-ch (* val 2))
          (>! output-ch val))
        (recur)))
    
    ;; Feedback loop
    (go-loop []
      (when-let [val (<! process-ch)]
        (if (< val 50)
          (>! feedback-ch val)
          (>! output-ch val))
        (recur)))
    
    ;; Feed back to input
    (go-loop []
      (when-let [val (<! feedback-ch)]
        (>! input-ch (inc val))
        (recur)))
    
    ;; Inject initial data
    (>!! input-ch 1)
    
    ;; Collect outputs
    (go-loop [results []]
      (let [timeout-ch (timeout 500)
            [val port] (alts! [output-ch timeout-ch])]
        (if (= port output-ch)
          (do
            (println "Output:" val)
            (recur (conj results val)))
          (println "✓ Dataflow feedback complete with" (count results) "results\n"))))
    
    (<!! (timeout 1000))))

;; ============================================================================
;; Example 7: Multi-stage Map-Reduce
;; ============================================================================

(defn example-map-reduce
  "Implement map-reduce pattern using CSP"
  []
  (println "\n=== Example: Map-Reduce ===")
  (let [input (chan 10)
        map-out (vec (repeatedly 4 #(chan 10)))
        reduce-in (chan 10)]
    
    ;; Map stage - distribute to workers
    (go-loop []
      (when-let [val (<! input)]
        (let [worker-id (mod val (count map-out))]
          (>! (nth map-out worker-id) val))
        (recur)))
    
    ;; Workers process in parallel
    (doseq [out map-out]
      (go-loop []
        (when-let [val (<! out)]
          (>! reduce-in (* val val))
          (recur))))
    
    ;; Reduce stage
    (go-loop [sum 0 count 0]
      (let [timeout-ch (timeout 300)
            [val port] (alts! [reduce-in timeout-ch])]
        (if (= port reduce-in)
          (recur (+ sum val) (inc count))
          (println "✓ Map-Reduce: sum=" sum "count=" count "\n"))))
    
    ;; Send data
    (go
      (doseq [i (range 20)]
        (>! input i)))
    
    (<!! (timeout 500))))

;; ============================================================================
;; Example 8: Circuit Breaker Pattern
;; ============================================================================

(defn example-circuit-breaker
  "Implement circuit breaker for fault tolerance"
  []
  (println "\n=== Example: Circuit Breaker ===")
  (let [state (atom {:status :closed :failures 0 :threshold 3})
        input (chan 10)
        output (chan 10)]
    
    (go-loop []
      (when-let [val (<! input)]
        (let [current-state @state]
          (case (:status current-state)
            :closed
            (try
              ;; Simulate operation that might fail
              (if (< (rand) 0.7)
                (>! output (* val 2))
                (do
                  (swap! state update :failures inc)
                  (when (>= (:failures @state) (:threshold current-state))
                    (swap! state assoc :status :open)
                    (println "Circuit OPENED due to failures"))))
              (catch Exception e
                (swap! state update :failures inc)))
            
            :open
            (do
              (println "Circuit OPEN, request rejected")
              ;; Try to close after timeout
              (<! (timeout 100))
              (swap! state assoc :status :half-open :failures 0)
              (println "Circuit moved to HALF-OPEN"))
            
            :half-open
            (try
              (>! output (* val 2))
              (swap! state assoc :status :closed :failures 0)
              (println "Circuit CLOSED")
              (catch Exception e
                (swap! state assoc :status :open)))))
        (recur)))
    
    ;; Send requests
    (go
      (doseq [i (range 20)]
        (>! input i)
        (<! (timeout 50))))
    
    (<!! (timeout 1500))
    (println "✓ Circuit breaker demo complete\n")))

;; ============================================================================
;; Run all examples
;; ============================================================================

(defn run-all-examples []
  (println "\n" (str (apply str (repeat 60 "="))))
  (println "  COMPREHENSIVE CLOJURE ASYNC PATTERNS EXAMPLES")
  (println (str (apply str (repeat 60 "="))))
  
  (example-parallel-work)
  (example-pipeline)
  (example-work-stealing)
  (example-reactive-composition)
  (example-hierarchical-pubsub)
  (example-dataflow-feedback)
  (example-map-reduce)
  (example-circuit-breaker)
  
  (println "\n✅ All examples completed successfully!\n"))

(comment
  ;; Run individual examples
  (example-parallel-work)
  (example-pipeline)
  (example-work-stealing)
  (example-reactive-composition)
  (example-hierarchical-pubsub)
  (example-dataflow-feedback)
  (example-map-reduce)
  (example-circuit-breaker)
  
  ;; Run all
  (run-all-examples)
  )
