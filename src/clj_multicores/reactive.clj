(ns clj-multicores.reactive
  "Reactive Streams - push-based data flow with backpressure"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [manifold.stream :as s]
            [manifold.deferred :as d]
            [clj-multicores.messages :as msg]))

;; Core.async based reactive streams

(defrecord StreamPublisher [subscribers  ; atom of vector of channels
                            seq-counter]) ; atom counter

(defn create-stream-publisher
  "Create a reactive stream publisher"
  []
  (map->StreamPublisher
   {:subscribers (atom [])
    :seq-counter (atom 0)}))

(defn subscribe-stream
  "Subscribe to a stream publisher"
  [publisher buffer-size]
  (let [ch (chan buffer-size)]
    (swap! (:subscribers publisher) conj ch)
    ch))

(defn emit-stream
  "Emit data to all subscribers"
  [publisher data]
  (go
    (let [seq (swap! (:seq-counter publisher) inc)
          event (msg/->StreamEvent data seq)
          subs @(:subscribers publisher)
          sent (atom 0)]
      (doseq [sub subs]
        (when (>! sub event)
          (swap! sent inc)))
      @sent)))

(defn subscriber-count
  "Get number of subscribers"
  [publisher]
  (count @(:subscribers publisher)))

;; Stream subscriber

(defrecord StreamSubscriber [id
                             receiver      ; channel
                             events-processed  ; atom counter
                             running?])    ; atom boolean

(defn create-stream-subscriber
  "Create a stream subscriber"
  [id receiver]
  (map->StreamSubscriber
   {:id id
    :receiver receiver
    :events-processed (atom 0)
    :running? (atom true)}))

(defn process-stream
  "Process stream events with handler function"
  [subscriber handler-fn]
  (go-loop []
    (when @(:running? subscriber)
      (when-let [event (<! (:receiver subscriber))]
        (handler-fn event)
        (swap! (:events-processed subscriber) inc)
        (recur)))))

(defn get-stream-stats
  "Get subscriber statistics"
  [subscriber]
  [(:id subscriber) @(:events-processed subscriber)])

;; Observable pattern (hot observable)

(defrecord Observable [state          ; atom of current value
                       watchers])     ; atom of vector of watch functions

(defn create-observable
  "Create a hot observable"
  ([] (create-observable nil))
  ([initial-value]
   (map->Observable
    {:state (atom initial-value)
     :watchers (atom [])})))

(defn observe
  "Add a watcher to the observable"
  [observable callback]
  (let [watcher-id (gensym "watcher")]
    (add-watch (:state observable) watcher-id
               (fn [_ _ old new]
                 (callback old new)))
    (swap! (:watchers observable) conj watcher-id)
    watcher-id))

(defn next-value
  "Emit next value to observable"
  [observable value]
  (reset! (:state observable) value))

(defn complete-observable
  "Complete the observable"
  [observable]
  (doseq [watcher @(:watchers observable)]
    (remove-watch (:state observable) watcher))
  (reset! (:watchers observable) []))

(defn observer-count
  "Get number of observers"
  [observable]
  (count @(:watchers observable)))

;; Manifold-based reactive streams

(defrecord ManifoldPublisher [stream])

(defn create-manifold-publisher
  "Create a publisher using manifold streams"
  []
  (map->ManifoldPublisher
   {:stream (s/stream)}))

(defn manifold-subscribe
  "Subscribe to manifold publisher"
  [publisher]
  (let [downstream (s/stream)]
    (s/connect (:stream publisher) downstream)
    downstream))

(defn manifold-emit
  "Emit value to manifold publisher"
  [publisher value]
  (s/put! (:stream publisher) value))

(defn manifold-close
  "Close manifold publisher"
  [publisher]
  (s/close! (:stream publisher)))

;; Reactive Processor - transform streams

(defrecord ReactiveProcessor [input      ; input channel
                              output     ; output channel
                              transform  ; transform function
                              running?]) ; atom boolean

(defn create-reactive-processor
  "Create a reactive processor"
  [input output transform-fn]
  (map->ReactiveProcessor
   {:input input
    :output output
    :transform transform-fn
    :running? (atom true)}))

(defn run-reactive-processor
  "Run reactive processor"
  [processor]
  (go-loop []
    (when @(:running? processor)
      (when-let [data (<! (:input processor))]
        (let [result ((:transform processor) data)]
          (when result
            (>! (:output processor) result)))
        (recur)))))

;; Reactive Chain - pipeline of processors

(defrecord ReactiveChain [stages])  ; vector of processor handles

(defn create-reactive-chain
  "Create a reactive processing chain"
  []
  (map->ReactiveChain
   {:stages (atom [])}))

(defn add-chain-stage
  "Add a stage to the reactive chain"
  [chain input output transform-fn]
  (let [processor (create-reactive-processor input output transform-fn)
        handle (run-reactive-processor processor)]
    (swap! (:stages chain) conj handle)
    handle))

(defn chain-stage-count
  "Get number of stages in chain"
  [chain]
  (count @(:stages chain)))

(defn shutdown-chain
  "Shutdown all stages in chain"
  [chain]
  (doseq [handle @(:stages chain)]
    ;; Handles will complete when channels close
    nil))

;; Advanced reactive patterns

(defn debounce-stream
  "Debounce a stream - emit only after quiet period"
  [input output wait-ms]
  (go-loop [last-val nil
            timer-ch nil]
    (let [[val port] (alts! [input (or timer-ch (chan))])]
      (cond
        (= port input)
        (if val
          (recur val (timeout wait-ms))
          (close! output))
        
        timer-ch
        (do
          (when last-val
            (>! output last-val))
          (recur nil nil))))))

(defn throttle-stream
  "Throttle a stream - emit at most once per period"
  [input output period-ms]
  (go-loop [last-emit 0]
    (when-let [val (<! input)]
      (let [now (System/currentTimeMillis)]
        (if (> (- now last-emit) period-ms)
          (do
            (>! output val)
            (recur now))
          (recur last-emit))))))

(defn buffer-stream
  "Buffer stream values"
  [input output buffer-size]
  (go-loop [buffer []]
    (when-let [val (<! input)]
      (let [new-buffer (conj buffer val)]
        (if (>= (count new-buffer) buffer-size)
          (do
            (>! output new-buffer)
            (recur []))
          (recur new-buffer))))))

(defn window-stream
  "Window stream values by time"
  [input output window-ms]
  (go-loop [buffer []]
    (let [timer (timeout window-ms)
          [val port] (alts! [input timer])]
      (cond
        (= port input)
        (if val
          (recur (conj buffer val))
          (do
            (when (seq buffer)
              (>! output buffer))
            (close! output)))
        
        (= port timer)
        (do
          (when (seq buffer)
            (>! output buffer))
          (recur []))))))

(defn combine-latest
  "Combine latest values from multiple streams"
  [inputs output]
  (go-loop [latest (vec (repeat (count inputs) nil))]
    (let [[val port] (alts! inputs)
          idx (.indexOf inputs port)]
      (if val
        (let [new-latest (assoc latest idx val)]
          (when (every? some? new-latest)
            (>! output new-latest))
          (recur new-latest))
        (close! output)))))

(defn merge-streams
  "Merge multiple streams into one"
  [inputs output]
  (go-loop []
    (let [[val port] (alts! inputs)]
      (if val
        (do
          (>! output val)
          (recur))
        (close! output)))))

(defn scan-stream
  "Scan (accumulate) stream values"
  [input output init-val scan-fn]
  (go-loop [acc init-val]
    (if-let [val (<! input)]
      (let [new-acc (scan-fn acc val)]
        (>! output new-acc)
        (recur new-acc))
      (close! output))))

(defn distinct-stream
  "Only emit distinct consecutive values"
  [input output]
  (go-loop [last-val ::none]
    (when-let [val (<! input)]
      (when (not= val last-val)
        (>! output val))
      (recur val))))

(defn retry-stream
  "Retry failed operations on stream"
  [input output process-fn max-retries]
  (go-loop []
    (when-let [val (<! input)]
      (loop [retries 0]
        (let [result (try
                      (process-fn val)
                      (catch Exception e
                        (when (< retries max-retries)
                          ::retry)))]
          (if (= result ::retry)
            (recur (inc retries))
            (>! output result))))
      (recur))))
