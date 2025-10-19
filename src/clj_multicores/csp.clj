(ns clj-multicores.csp
  "CSP (Communicating Sequential Processes) implementation"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [clj-multicores.messages :as msg]))

(defrecord ProcessState [id messages-sent messages-received running?])

(defrecord CspProcess [id
                       input           ; input channel
                       outputs         ; vector of output channels
                       state           ; atom of ProcessState
                       running?])      ; atom boolean

(defn create-csp-process
  "Create a CSP process"
  [id input outputs]
  (map->CspProcess
   {:id id
    :input input
    :outputs outputs
    :state (atom (->ProcessState id 0 0 false))
    :running? (atom true)}))

(defn run-csp-process
  "Run CSP process"
  [process]
  (go-loop []
    (when @(:running? process)
      (swap! (:state process) assoc :running? true)
      
      (when-let [msg (<! (:input process))]
        (condp instance? msg
          msg/CspData
          (let [{:keys [data]} msg
                result (reduce + data)
                output-msg (msg/->CspData [result])]
            (swap! (:state process) update :messages-received inc)
            ;; Forward to all outputs
            (doseq [out (:outputs process)]
              (when (>! out output-msg)
                (swap! (:state process) update :messages-sent inc))))
          
          msg/CspControl
          (let [{:keys [signal]} msg]
            (case signal
              :terminate
              (do
                (swap! (:state process) assoc :running? false)
                (reset! (:running? process) false))
              
              :pause
              ;; Wait for resume
              (loop []
                (when-let [resume-msg (<! (:input process))]
                  (when (and (instance? msg/CspControl resume-msg)
                             (= (:signal resume-msg) :resume))
                    :resumed)
                  (when (not= (:signal resume-msg) :resume)
                    (recur))))
              
              :resume
              :continue))
          
          msg/CspSync
          (let [{:keys [sync-id]} msg]
            ;; Synchronization point
            (doseq [out (:outputs process)]
              (>! out msg)))
          
          ;; Default
          nil)
        
        (recur)))))

(defrecord CspNetwork [processes     ; vector of process channels
                       process-count
                       handles])     ; vector of go blocks

(defn create-csp-network
  "Create a CSP network with ring topology"
  [process-count]
  (let [channels (vec (repeatedly process-count #(chan 100)))
        processes (atom [])
        handles (atom [])]
    
    ;; Create processes with ring connections
    (doseq [id (range process-count)]
      (let [input (nth channels id)
            next-id (mod (inc id) process-count)
            outputs [(nth channels next-id)]
            process (create-csp-process id input outputs)]
        
        (swap! processes conj input)
        (swap! handles conj (run-csp-process process))))
    
    (map->CspNetwork
     {:processes @processes
      :process-count process-count
      :handles @handles})))

(defn send-to-process
  "Send message to a specific process"
  [network process-id msg]
  (when (< process-id (:process-count network))
    (>!! (nth (:processes network) process-id) msg)))

(defn broadcast-csp
  "Broadcast message to all processes"
  [network msg]
  (doseq [process (:processes network)]
    (>!! process msg)))

(defn terminate-network
  "Terminate all processes"
  [network]
  (broadcast-csp network (msg/->CspControl :terminate))
  (<!! (timeout 100)))

;; Advanced CSP patterns

(defn fan-out
  "Fan-out pattern: one input, multiple outputs"
  [in outs]
  (go-loop []
    (when-let [val (<! in)]
      (doseq [out outs]
        (>! out val))
      (recur))))

(defn fan-in
  "Fan-in pattern: multiple inputs, one output"
  [ins out]
  (go-loop []
    (let [[val port] (alts! ins)]
      (when val
        (>! out val)
        (recur)))))

(defn pipeline
  "Create a pipeline of transformations"
  [in out xform]
  (go-loop []
    (when-let [val (<! in)]
      (when-let [result (xform val)]
        (>! out result))
      (recur))))

(defn multiplexer
  "Multiplex multiple channels into one"
  [channels]
  (let [out (chan)]
    (go-loop []
      (let [[val port] (alts! channels)]
        (when val
          (>! out val)
          (recur))))
    out))

(defn demultiplexer
  "Demultiplex one channel into multiple based on predicate"
  [in pred-map]
  (go-loop []
    (when-let [val (<! in)]
      (doseq [[pred out] pred-map]
        (when (pred val)
          (>! out val)))
      (recur))))

(defn buffer-process
  "Buffering process with bounded queue"
  [in out buffer-size]
  (let [buf (chan buffer-size)]
    (go-loop []
      (when-let [val (<! in)]
        (>! buf val)
        (recur)))
    (go-loop []
      (when-let [val (<! buf)]
        (>! out val)
        (recur)))))
