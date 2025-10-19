(ns clj-multicores.utils
  "Utility functions for the multicore simulator"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [manifold.deferred :as d]
            [manifold.stream :as s]))

;; ============================================================================
;; Channel Utilities
;; ============================================================================

(defn drain-channel
  "Drain all values from a channel"
  [ch]
  (loop [values []]
    (if-let [val (async/poll! ch)]
      (recur (conj values val))
      values)))

(defn tee-channel
  "Split a channel into multiple outputs (tee)"
  [input outputs]
  (go-loop []
    (when-let [val (<! input)]
      (doseq [out outputs]
        (>! out val))
      (recur))))

(defn merge-channels
  "Merge multiple channels into one"
  [inputs]
  (let [output (chan)]
    (go-loop []
      (let [[val port] (alts! inputs)]
        (when val
          (>! output val)
          (recur))))
    output))

(defn timeout-channel
  "Add timeout to channel operations"
  [ch timeout-ms default-val]
  (let [output (chan)]
    (go
      (let [timer (timeout timeout-ms)
            [val port] (alts! [ch timer])]
        (>! output (if (= port ch) val default-val))))
    output))

;; ============================================================================
;; Backpressure & Flow Control
;; ============================================================================

(defn rate-limit
  "Rate limit a channel to max-per-second"
  [input output max-per-second]
  (let [delay-ms (/ 1000 max-per-second)]
    (go-loop []
      (when-let [val (<! input)]
        (>! output val)
        (<! (timeout delay-ms))
        (recur)))))

(defn batch-channel
  "Batch values from channel"
  [input output batch-size timeout-ms]
  (go-loop [batch []]
    (let [timer (timeout timeout-ms)
          [val port] (alts! [input timer])]
      (cond
        (= port input)
        (if val
          (let [new-batch (conj batch val)]
            (if (>= (count new-batch) batch-size)
              (do
                (>! output new-batch)
                (recur []))
              (recur new-batch)))
          (when (seq batch)
            (>! output batch)))
        
        (= port timer)
        (do
          (when (seq batch)
            (>! output batch))
          (recur []))))))

;; ============================================================================
;; Stream Utilities (Manifold)
;; ============================================================================

(defn stream-take-n
  "Take n items from a stream"
  [stream n]
  (let [result (atom [])]
    (dotimes [_ n]
      (when-let [val @(s/try-take! stream ::timeout 1000 ::timeout)]
        (when (not= val ::timeout)
          (swap! result conj val))))
    @result))

(defn stream-sample
  "Sample stream at regular intervals"
  [stream interval-ms]
  (let [output (s/stream)]
    (d/loop []
      (d/chain
       (d/timeout! (s/take! stream) interval-ms ::timeout)
       (fn [val]
         (when (not= val ::timeout)
           (s/put! output val)
           (d/recur)))))
    output))

;; ============================================================================
;; Performance Monitoring
;; ============================================================================

(defn throughput-monitor
  "Monitor throughput of a channel"
  [ch label]
  (let [counter (atom 0)
        start-time (atom (System/currentTimeMillis))]
    
    ;; Report every second
    (go-loop []
      (<! (timeout 1000))
      (let [count @counter
            elapsed (- (System/currentTimeMillis) @start-time)
            rate (/ (* count 1000.0) elapsed)]
        (println (format "%s: %d msgs, %.2f msgs/sec" label count rate))
        (recur)))
    
    ;; Wrap channel
    (let [monitored (chan)]
      (go-loop []
        (when-let [val (<! ch)]
          (swap! counter inc)
          (>! monitored val)
          (recur)))
      monitored)))

(defn latency-monitor
  "Monitor latency through a pipeline"
  [input output label]
  (go-loop []
    (when-let [val (<! input)]
      (let [start (System/nanoTime)]
        (>! output val)
        (let [latency-ns (- (System/nanoTime) start)
              latency-ms (/ latency-ns 1000000.0)]
          (println (format "%s latency: %.3f ms" label latency-ms))))
      (recur))))

;; ============================================================================
;; Error Handling
;; ============================================================================

(defn safe-go
  "Go block with error handling"
  [error-handler & body]
  (go
    (try
      (do ~@body)
      (catch Exception e
        (error-handler e)))))

(defn retry-async
  "Retry async operation with exponential backoff"
  [f max-retries initial-delay]
  (go-loop [retries 0
            delay initial-delay]
    (let [result (try
                  (f)
                  (catch Exception e
                    (if (< retries max-retries)
                      ::retry
                      (throw e))))]
      (if (= result ::retry)
        (do
          (<! (timeout delay))
          (recur (inc retries) (* delay 2)))
        result))))

;; ============================================================================
;; State Management Helpers
;; ============================================================================

(defn atomic-update
  "Atomically update multiple atoms"
  [atoms update-fn]
  (let [lock (Object.)]
    (locking lock
      (doseq [a atoms]
        (swap! a update-fn)))))

(defn coordinated-update
  "Coordinated update using refs"
  [refs update-fn]
  (dosync
    (doseq [r refs]
      (alter r update-fn))))

;; ============================================================================
;; Testing Utilities
;; ============================================================================

(defn channel-spy
  "Spy on channel values for testing"
  [ch]
  (let [spy (atom [])
        spied (chan)]
    (go-loop []
      (when-let [val (<! ch)]
        (swap! spy conj val)
        (>! spied val)
        (recur)))
    {:channel spied
     :values spy}))

(defn wait-for-condition
  "Wait for a condition to be true"
  [pred max-wait-ms]
  (let [start (System/currentTimeMillis)]
    (loop []
      (cond
        (pred) true
        (> (- (System/currentTimeMillis) start) max-wait-ms) false
        :else (do
                (<!! (timeout 10))
                (recur))))))

;; ============================================================================
;; Pretty Printing
;; ============================================================================

(defn print-table
  "Print data as a table"
  [headers rows]
  (let [col-widths (map (fn [h]
                         (apply max (count (str h))
                               (map #(count (str %)) (map h rows))))
                       headers)
        fmt-str (str "| "
                    (clojure.string/join " | "
                      (map #(str "%-" % "s") col-widths))
                    " |")]
    (println (apply format fmt-str (map name headers)))
    (println (str "|-" (clojure.string/join "-|-"
                          (map #(apply str (repeat % "-")) col-widths))
                 "-|"))
    (doseq [row rows]
      (println (apply format fmt-str (map #(get row %) headers))))))

(defn format-bytes
  "Format bytes into human-readable format"
  [bytes]
  (cond
    (< bytes 1024) (str bytes " B")
    (< bytes (* 1024 1024)) (format "%.2f KB" (/ bytes 1024.0))
    (< bytes (* 1024 1024 1024)) (format "%.2f MB" (/ bytes 1024.0 1024.0))
    :else (format "%.2f GB" (/ bytes 1024.0 1024.0 1024.0))))

(defn format-duration
  "Format duration in milliseconds"
  [ms]
  (cond
    (< ms 1000) (str ms " ms")
    (< ms 60000) (format "%.2f s" (/ ms 1000.0))
    :else (format "%.2f m" (/ ms 60000.0))))

;; ============================================================================
;; Profiling
;; ============================================================================

(defmacro time-async
  "Time async operations"
  [label & body]
  `(let [start# (System/nanoTime)
         result# (do ~@body)
         elapsed# (/ (- (System/nanoTime) start#) 1000000.0)]
     (println (format "%s: %.3f ms" ~label elapsed#))
     result#))

(defn profile-channel
  "Profile channel operations"
  [ch]
  (let [stats (atom {:puts 0 :takes 0 :bytes 0})]
    {:channel ch
     :stats stats
     :report #(println "Channel stats:" @stats)}))
