(ns clj-multicores.dataflow
  "Dataflow programming model - computation flows through a graph"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [manifold.stream :as s]
            [manifold.deferred :as d]
            [clj-multicores.messages :as msg]))

(defrecord DataflowNode [id
                         inputs          ; vector of input channels
                         outputs         ; vector of output channels
                         operation       ; function to apply
                         buffer          ; atom of vector
                         running?])      ; atom boolean

(defn create-node
  "Create a dataflow node"
  [id inputs outputs operation]
  (map->DataflowNode
   {:id id
    :inputs inputs
    :outputs outputs
    :operation operation
    :buffer (atom [])
    :running? (atom true)}))

(defn process-buffer
  "Process buffered packets based on operation type"
  [node]
  (let [{:keys [id operation buffer]} node
        packets @buffer]
    (when (seq packets)
      (case (:type operation)
        :map
        (let [packet (first packets)
              result ((:fn operation) (:data packet))]
          (swap! buffer rest)
          (msg/->DataPacket id result (inc (:timestamp packet))))
        
        :reduce
        (when (>= (count packets) 2)
          (let [p1 (first packets)
                p2 (second packets)
                result ((:fn operation) (:data p1) (:data p2))]
            (swap! buffer #(drop 2 %))
            (msg/->DataPacket id result (inc (max (:timestamp p1) (:timestamp p2))))))
        
        :filter
        (let [packet (first packets)]
          (swap! buffer rest)
          (when ((:fn operation) (:data packet))
            packet))
        
        :merge
        (let [packet (first packets)]
          (swap! buffer rest)
          packet)
        
        :split
        (let [packet (first packets)]
          (swap! buffer rest)
          packet)
        
        nil))))

(defn run-dataflow-node
  "Run dataflow node processing"
  [node]
  (go-loop []
    (when @(:running? node)
      ;; Try to receive from any input
      (let [received? (atom false)]
        (doseq [input (:inputs node)]
          (when-let [packet (async/poll! input)]
            (swap! (:buffer node) conj packet)
            (reset! received? true)))
        
        ;; Process buffer when ready
        (when-let [result (process-buffer node)]
          ;; Send to all outputs
          (doseq [output (:outputs node)]
            (>! output result)))
        
        ;; Yield if nothing received
        (when-not @received?
          (<! (timeout 10)))
        
        (recur)))))

(defrecord DataflowGraph [nodes        ; vector of node input channels
                          node-count
                          handles])    ; vector of go blocks

(defn create-dataflow-graph
  "Create a dataflow computation graph"
  [node-count operations]
  (let [channels (vec (repeatedly node-count #(chan 100)))
        node-chs (atom [])
        handles (atom [])]
    
    ;; Create nodes in a pipeline
    (doseq [id (range node-count)]
      (let [input (nth channels id)
            next-id (mod (inc id) node-count)
            outputs (if (< id (dec node-count))
                     [(nth channels next-id)]
                     [])
            operation (or (get operations id)
                         {:type :map :fn identity})]
        
        (swap! node-chs conj input)
        
        (let [node (create-node id [input] outputs operation)
              handle (run-dataflow-node node)]
          (swap! handles conj handle))))
    
    (map->DataflowGraph
     {:nodes @node-chs
      :node-count node-count
      :handles @handles})))

(defn inject-data
  "Inject data into a specific node"
  [graph node-id data]
  (when (< node-id (:node-count graph))
    (>!! (nth (:nodes graph) node-id)
         (msg/->DataPacket node-id data 0))))

;; Higher-level dataflow patterns

(defn map-node
  "Create a map operation node"
  [f]
  {:type :map :fn f})

(defn reduce-node
  "Create a reduce operation node"
  [f]
  {:type :reduce :fn f})

(defn filter-node
  "Create a filter operation node"
  [pred]
  {:type :filter :fn pred})

(defn merge-node
  "Create a merge operation node"
  []
  {:type :merge})

(defn split-node
  "Create a split operation node"
  []
  {:type :split})

;; Manifold-based dataflow with streams

(defrecord StreamDataflow [stages       ; vector of manifold streams
                           transforms]) ; vector of transform functions

(defn create-stream-dataflow
  "Create a dataflow using manifold streams"
  [stage-count transforms]
  (let [stages (vec (repeatedly stage-count #(s/stream)))]
    
    ;; Connect stages with transforms
    (doseq [i (range (dec stage-count))]
      (s/connect-via
       (nth stages i)
       (fn [val]
         (d/future
           (let [xform (nth transforms i identity)
                 result (xform val)]
             (s/put! (nth stages (inc i)) result))))
       (nth stages (inc i))))
    
    (map->StreamDataflow
     {:stages stages
      :transforms transforms})))

(defn inject-stream-data
  "Inject data into stream dataflow"
  [dataflow data]
  (s/put! (first (:stages dataflow)) data))

(defn consume-stream-output
  "Consume output from stream dataflow"
  [dataflow]
  (s/take! (last (:stages dataflow))))

;; Advanced dataflow patterns

(defn parallel-dataflow
  "Create parallel dataflow branches"
  [branches]
  (let [in (chan)
        outs (vec (repeatedly (count branches) #(chan)))]
    
    ;; Split input to all branches
    (go-loop []
      (when-let [val (<! in)]
        (doseq [out outs]
          (>! out val))
        (recur)))
    
    ;; Process each branch
    (doseq [[idx branch-fn] (map-indexed vector branches)]
      (let [branch-in (nth outs idx)
            branch-out (chan)]
        (go-loop []
          (when-let [val (<! branch-in)]
            (>! branch-out (branch-fn val))
            (recur)))))
    
    {:input in :outputs outs}))

(defn join-dataflow
  "Join multiple dataflow branches"
  [inputs join-fn]
  (let [out (chan)]
    (go-loop [values (vec (repeat (count inputs) nil))]
      (let [[val port] (alts! inputs)
            idx (.indexOf inputs port)
            new-values (assoc values idx val)]
        (when (every? some? new-values)
          (>! out (apply join-fn new-values)))
        (recur new-values)))
    out))
