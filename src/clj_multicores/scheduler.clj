(ns clj-multicores.scheduler
  "CPU scheduler managing all cores with async primitives"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [manifold.deferred :as d]
            [manifold.stream :as s]
            [clj-multicores.messages :as msg]
            [clj-multicores.cache :as cache]
            [clj-multicores.core :as core]))

(defrecord CPUScheduler [num-cores
                         cache
                         core-channels     ; vector of command channels
                         broadcast-ch      ; channel for broadcasts
                         broadcast-mult    ; mult for broadcast
                         state-streams     ; vector of state streams
                         cores             ; vector of VirtualCore records
                         total-operations  ; atom counter
                         barrier-ch])      ; barrier for synchronization

(defn create-barrier
  "Create a barrier that waits for n participants"
  [n]
  (let [barrier-ch (chan n)]
    {:ch barrier-ch
     :count n
     :current (atom 0)}))

(defn wait-barrier
  "Wait at the barrier"
  [barrier]
  (go
    (swap! (:current barrier) inc)
    (if (= @(:current barrier) (:count barrier))
      ;; Last one to arrive, release everyone
      (dotimes [_ (:count barrier)]
        (>! (:ch barrier) :go))
      ;; Wait for release
      (<! (:ch barrier)))))

(defn initialize-cores
  "Initialize all cores with their communication channels"
  [scheduler]
  (let [{:keys [num-cores cache]} scheduler
        barrier (create-barrier num-cores)
        cores (atom [])
        channels (atom [])
        streams (atom [])
        broadcast-ch (chan)
        broadcast-mult (async/mult broadcast-ch)]
    
    ;; Create all cores
    (doseq [core-id (range num-cores)]
      (let [cmd-ch (chan 100)
            broadcast-tap-ch (chan)
            state-stream (s/stream 100)]
        
        ;; Tap into broadcast
        (async/tap broadcast-mult broadcast-tap-ch)
        
        ;; Create core
        (let [virtual-core (core/create-virtual-core
                            core-id cache cmd-ch broadcast-tap-ch state-stream)]
          
          ;; Start core with barrier synchronization
          (go
            (<! (wait-barrier barrier))
            (core/run-core virtual-core))
          
          ;; Store references
          (swap! cores conj virtual-core)
          (swap! channels conj cmd-ch)
          (swap! streams conj state-stream))))
    
    ;; Wait for all cores to be ready
    (<!! (timeout 100))
    
    (map->CPUScheduler
     {:num-cores num-cores
      :cache cache
      :core-channels @channels
      :broadcast-ch broadcast-ch
      :broadcast-mult broadcast-mult
      :state-streams @streams
      :cores @cores
      :total-operations (atom 0)
      :barrier-ch barrier})))

(defn create-cpu-scheduler
  "Create a new CPU scheduler"
  [num-cores cache-size]
  (let [cache (cache/create-cache-hierarchy cache-size (quot num-cores 10))
        scheduler (map->CPUScheduler
                   {:num-cores num-cores
                    :cache cache
                    :core-channels []
                    :broadcast-ch nil
                    :broadcast-mult nil
                    :state-streams []
                    :cores []
                    :total-operations (atom 0)
                    :barrier-ch nil})]
    (initialize-cores scheduler)))

(defn send-work-to-core
  "Send work to a specific core"
  [scheduler core-id addr value]
  (when (< core-id (count (:core-channels scheduler)))
    (core/send-work-to-core
     (nth (:core-channels scheduler) core-id)
     addr
     value)))

(defn broadcast-interrupt
  "Broadcast interrupt signal to all cores"
  [scheduler signal]
  (>!! (:broadcast-ch scheduler) signal))

(defn get-core-metrics
  "Get metrics from a specific core"
  [scheduler core-id]
  (when (< core-id (count (:core-channels scheduler)))
    (core/get-core-metrics
     (nth (:core-channels scheduler) core-id))))

(defn monitor-states
  "Monitor core states over time"
  [scheduler duration-ms sample-count]
  (go-loop [samples 0]
    (when (< samples sample-count)
      (<! (timeout duration-ms))
      (let [states (map #(deref (s/try-take! % :unknown 0 :timeout))
                        (:state-streams scheduler))
            state-counts (frequencies states)]
        (println "Core States:" state-counts))
      (recur (inc samples)))))

(defn shutdown-all-cores
  "Shutdown all cores gracefully"
  [scheduler]
  (doseq [cmd-ch (:core-channels scheduler)]
    (>!! cmd-ch (msg/shutdown-msg)))
  
  ;; Wait a bit for shutdown
  (<!! (timeout 200))
  
  ;; Collect total operations
  (let [total (reduce + (map #(first (core/get-core-stats %))
                                (:cores scheduler)))]
    (reset! (:total-operations scheduler) total)
    total))

(defn get-total-operations
  "Get total operations across all cores"
  [scheduler]
  @(:total-operations scheduler))
