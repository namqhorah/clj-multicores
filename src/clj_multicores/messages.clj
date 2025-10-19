(ns clj-multicores.messages
  "Message types and protocols for core communication")

;; Core message types
(defrecord Execute [addr value respond-to])
(defrecord GetMetrics [respond-to])
(defrecord Shutdown [])

;; Interrupt signals for broadcast
(defrecord CacheFlush [])
(defrecord Pause [])
(defrecord Resume [])

;; Core states
(def core-states
  #{:idle :running :paused :flushing :shutdown})

;; Actor messages
(defrecord ActorCompute [task-id data])
(defrecord ActorQuery [query-id respond-to])
(defrecord ActorSupervise [child-id status])
(defrecord ActorStop [])

;; CSP messages
(defrecord CspData [data])
(defrecord CspControl [signal])
(defrecord CspSync [sync-id])

;; Dataflow packets
(defrecord DataPacket [source data timestamp])

;; PubSub messages
(defrecord PubSubMessage [topic payload publisher-id timestamp])

;; Reactive stream events
(defrecord StreamEvent [data seq])

;; Helper functions
(defn execute-msg
  "Create execute message"
  ([addr value] (->Execute addr value nil))
  ([addr value respond-to] (->Execute addr value respond-to)))

(defn get-metrics-msg
  "Create get metrics message"
  [respond-to]
  (->GetMetrics respond-to))

(defn shutdown-msg
  "Create shutdown message"
  []
  (->Shutdown))

(defn cache-flush-interrupt
  "Create cache flush interrupt"
  []
  (->CacheFlush))

(defn pause-interrupt
  "Create pause interrupt"
  []
  (->Pause))

(defn resume-interrupt
  "Create resume interrupt"
  []
  (->Resume))
