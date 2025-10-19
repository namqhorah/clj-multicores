(ns clj-multicores.pubsub
  "Publish-Subscribe pattern for core communication"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout pub sub unsub]]
            [manifold.stream :as s]
            [manifold.bus :as bus]
            [clj-multicores.messages :as msg]))

(defrecord Subscriber [id
                       subscriptions   ; set of topics
                       receiver        ; channel
                       messages-received  ; atom counter
                       running?])      ; atom boolean

(defn create-subscriber
  "Create a new subscriber"
  [id subscriptions receiver]
  (map->Subscriber
   {:id id
    :subscriptions subscriptions
    :receiver receiver
    :messages-received (atom 0)
    :running? (atom true)}))

(defn run-subscriber
  "Run subscriber message processing"
  [subscriber]
  (go-loop []
    (when @(:running? subscriber)
      (when-let [msg (<! (:receiver subscriber))]
        (swap! (:messages-received subscriber) inc)
        
        ;; Process based on topic
        (case (:topic msg)
          "compute"
          (let [result (reduce + (:payload msg))]
            result)
          
          "sync"
          :synced
          
          "control"
          :controlled
          
          ;; Default
          nil)
        
        (recur)))))

(defn get-subscriber-stats
  "Get subscriber statistics"
  [subscriber]
  [(:id subscriber) @(:messages-received subscriber)])

;; Core.async pub-sub implementation

(defrecord PubSubBroker [publication    ; pub channel
                         input-ch       ; input channel
                         subscribers    ; atom of map: topic -> vector of channels
                         next-id])      ; atom counter

(defn create-pubsub-broker
  "Create a pub-sub broker using core.async pub"
  []
  (let [input-ch (chan)
        publication (pub input-ch :topic)]
    (map->PubSubBroker
     {:publication publication
      :input-ch input-ch
      :subscribers (atom {})
      :next-id (atom 0)})))

(defn create-topic
  "Create a topic in the broker"
  [broker topic]
  (swap! (:subscribers broker) assoc topic []))

(defn subscribe-topic
  "Subscribe to topics"
  [broker topics]
  (let [id (swap! (:next-id broker) inc)
        ch (chan)]
    
    ;; Subscribe to each topic
    (doseq [topic topics]
      (sub (:publication broker) topic ch)
      (swap! (:subscribers broker) update topic (fnil conj []) ch))
    
    [id ch]))

(defn publish-message
  "Publish message to a topic"
  [broker topic payload publisher-id]
  (let [msg (msg/->PubSubMessage
             topic
             payload
             publisher-id
             (System/currentTimeMillis))]
    (>!! (:input-ch broker) msg)))

(defn unsubscribe-topic
  "Unsubscribe from a topic"
  [broker topic ch]
  (unsub (:publication broker) topic ch)
  (swap! (:subscribers broker) update topic
         (fn [subs] (vec (remove #(= % ch) subs)))))

(defn topic-count
  "Get number of topics"
  [broker]
  (count @(:subscribers broker)))

(defn subscriber-count
  "Get number of subscribers for a topic"
  [broker topic]
  (count (get @(:subscribers broker) topic [])))

;; Manifold-based pub-sub

(defrecord ManifoldPubSub [event-bus])

(defn create-manifold-pubsub
  "Create a pub-sub using manifold event bus"
  []
  (map->ManifoldPubSub
   {:event-bus (bus/event-bus)}))

(defn manifold-subscribe
  "Subscribe to a topic using manifold"
  [pubsub topic]
  (bus/subscribe (:event-bus pubsub) topic))

(defn manifold-publish
  "Publish to a topic using manifold"
  [pubsub topic message]
  (bus/publish! (:event-bus pubsub) topic message))

(defn manifold-unsubscribe
  "Unsubscribe from a topic using manifold"
  [pubsub topic stream]
  (s/close! stream))

;; Advanced pub-sub patterns

(defn filtered-subscription
  "Subscribe with a filter predicate"
  [broker topic pred]
  (let [[id ch] (subscribe-topic broker [topic])
        filtered-ch (chan)]
    
    (go-loop []
      (when-let [msg (<! ch)]
        (when (pred msg)
          (>! filtered-ch msg))
        (recur)))
    
    [id filtered-ch]))

(defn aggregating-subscription
  "Subscribe and aggregate messages"
  [broker topics aggregate-fn window-ms]
  (let [[id ch] (subscribe-topic broker topics)
        agg-ch (chan)
        buffer (atom [])]
    
    ;; Collect messages
    (go-loop []
      (when-let [msg (<! ch)]
        (swap! buffer conj msg)
        (recur)))
    
    ;; Periodically aggregate
    (go-loop []
      (<! (timeout window-ms))
      (let [msgs @buffer]
        (reset! buffer [])
        (when (seq msgs)
          (>! agg-ch (aggregate-fn msgs))))
      (recur))
    
    [id agg-ch]))

(defn broadcast-topics
  "Broadcast to multiple topics"
  [broker topics payload publisher-id]
  (doseq [topic topics]
    (publish-message broker topic payload publisher-id)))

(defn topic-bridge
  "Bridge messages from one topic to another with transformation"
  [broker from-topic to-topic transform-fn]
  (let [[_ ch] (subscribe-topic broker [from-topic])]
    (go-loop []
      (when-let [msg (<! ch)]
        (let [transformed (transform-fn msg)]
          (publish-message broker to-topic
                          (:payload transformed)
                          (:publisher-id msg)))
        (recur)))))

(defn hierarchical-topics
  "Support hierarchical topic patterns (e.g., 'system.cpu.core1')"
  [broker pattern]
  (let [pattern-re (re-pattern (clojure.string/replace pattern "*" ".*"))]
    (filter #(re-matches pattern-re %)
            (keys @(:subscribers broker)))))

(defn durable-subscription
  "Create a durable subscription that replays missed messages"
  [broker topic buffer-size]
  (let [[id ch] (subscribe-topic broker [topic])
        replay-buffer (atom (clojure.lang.PersistentQueue/EMPTY))
        durable-ch (chan)]
    
    ;; Buffer messages
    (go-loop []
      (when-let [msg (<! ch)]
        (swap! replay-buffer conj msg)
        (when (> (count @replay-buffer) buffer-size)
          (swap! replay-buffer pop))
        (>! durable-ch msg)
        (recur)))
    
    {:id id
     :channel durable-ch
     :replay #(doseq [msg @replay-buffer]
               (>!! durable-ch msg))}))
