(ns clj-multicores.core
  "Virtual CPU core implementation using core.async and manifold"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [manifold.deferred :as d]
            [manifold.stream :as s]
            [clj-multicores.messages :as msg]
            [clj-multicores.cache :as cache]))

(defprotocol VirtualCoreOps
  "Operations on a virtual core"
  (run-core [this])
  (stop-core [this])
  (get-core-stats [this]))

(defrecord VirtualCore [id
                        cache
                        command-ch      ; core.async channel for commands
                        broadcast-ch    ; mult/tap for broadcasts
                        state-ch        ; manifold stream for state
                        operations      ; atom counter
                        cache-hits      ; atom counter
                        cache-misses    ; atom counter
                        running?]       ; atom boolean
  
  VirtualCoreOps
  (run-core [this]
    (go-loop [work-counter 0
              state :running]
      (when @running?
        ;; Update state
        (s/put! state-ch state)
        
        ;; Use alts! for select-like behavior
        (let [tick-ch (timeout 10)
              invalidate-ch (cache/subscribe-invalidations cache)
              [val port] (alts! [command-ch broadcast-ch tick-ch invalidate-ch])]
          
          (cond
            ;; Command channel
            (= port command-ch)
            (do
              (condp instance? val
                msg/Execute
                (let [{:keys [addr value respond-to]} val
                      result (<! (execute-operation this addr value))]
                  (when respond-to
                    (>! respond-to result)))
                
                msg/GetMetrics
                (let [{:keys [respond-to]} val
                      metrics [@operations @cache-hits @cache-misses]]
                  (>! respond-to metrics))
                
                msg/Shutdown
                (do
                  (s/put! state-ch :shutdown)
                  (reset! running? false)
                  (cache/unsubscribe-invalidations cache invalidate-ch)))
              (recur work-counter state))
            
            ;; Broadcast channel
            (= port broadcast-ch)
            (do
              (condp instance? val
                msg/CacheFlush
                (do
                  (s/put! state-ch :flushing)
                  (<! (timeout 100))
                  (cache/flush-cache cache id)
                  (recur work-counter :running))
                
                msg/Pause
                (do
                  (s/put! state-ch :paused)
                  (<! (timeout 100))
                  (recur work-counter :running))
                
                ;; Default
                (recur work-counter state)))
            
            ;; Tick channel - periodic work
            (= port tick-ch)
            (if (< work-counter 100)
              (let [addr (mod (+ (* id 1000) work-counter) 10000)]
                (<! (execute-operation this addr work-counter))
                (recur (inc work-counter) state))
              (recur work-counter state))
            
            ;; Invalidation notification
            (= port invalidate-ch)
            (do
              (swap! cache-misses inc)
              (recur work-counter state))
            
            :else
            (recur work-counter state))))))
  
  (stop-core [this]
    (reset! running? false)
    (>!! command-ch (msg/shutdown-msg)))
  
  (get-core-stats [this]
    [@operations @cache-hits @cache-misses]))

(defn execute-operation
  "Execute a single operation on the core"
  [core addr value]
  (go
    (swap! (:operations core) inc)
    (let [old-value @(cache/read-cache (:cache core) (:id core) addr)
          new-value (unchecked-add old-value value)]
      @(cache/write-cache (:cache core) (:id core) addr new-value)
      (swap! (:cache-hits core) inc)
      new-value)))

(defn create-virtual-core
  "Create a new virtual core"
  [id cache command-ch broadcast-ch state-ch]
  (let [core (map->VirtualCore
              {:id id
               :cache cache
               :command-ch command-ch
               :broadcast-ch broadcast-ch
               :state-ch state-ch
               :operations (atom 0)
               :cache-hits (atom 0)
               :cache-misses (atom 0)
               :running? (atom true)})]
    ;; Initialize L1 cache for this core
    (cache/init-l1 cache id)
    core))

(defn send-work-to-core
  "Send work to a specific core and await response"
  [command-ch addr value]
  (d/future
    (let [respond-ch (chan)]
      (>!! command-ch (msg/execute-msg addr value respond-ch))
      (<!! respond-ch))))

(defn get-core-metrics
  "Get metrics from a specific core"
  [command-ch]
  (d/future
    (let [respond-ch (chan)]
      (>!! command-ch (msg/get-metrics-msg respond-ch))
      (<!! respond-ch))))
