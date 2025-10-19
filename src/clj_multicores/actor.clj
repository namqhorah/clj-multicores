(ns clj-multicores.actor
  "Actor-based message passing using core.async mailboxes"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [clj-multicores.messages :as msg]))

(defrecord ActorState [id messages-processed tasks-completed])

(defrecord Actor [id
                  mailbox           ; unbounded channel
                  supervisor        ; optional supervisor channel
                  state             ; atom of ActorState
                  running?])        ; atom boolean

(defn create-actor
  "Create a new actor with optional supervisor"
  [id supervisor-ch]
  (map->Actor
   {:id id
    :mailbox (chan)
    :supervisor supervisor-ch
    :state (atom (->ActorState id 0 0))
    :running? (atom true)}))

(defn run-actor
  "Run actor message processing loop"
  [actor]
  (go-loop []
    (when @(:running? actor)
      (when-let [msg (<! (:mailbox actor))]
        ;; Update message counter
        (swap! (:state actor) update :messages-processed inc)
        
        (condp instance? msg
          msg/ActorCompute
          (let [{:keys [task-id data]} msg
                result (reduce + data)]
            (swap! (:state actor) update :tasks-completed inc)
            ;; Report to supervisor if exists
            (when-let [supervisor (:supervisor actor)]
              (>! supervisor (msg/->ActorSupervise (:id actor) :healthy))))
          
          msg/ActorQuery
          (let [{:keys [query-id respond-to]} msg]
            (>! respond-to @(:state actor)))
          
          msg/ActorSupervise
          (let [{:keys [child-id status]} msg]
            ;; Supervisor logic - could restart failed actors
            (when (= status :failed)
              (println "Actor" child-id "failed, supervisor" (:id actor) "notified")))
          
          msg/ActorStop
          (reset! (:running? actor) false)
          
          ;; Default
          nil)
        
        (recur)))))

(defrecord ActorSystem [actors      ; atom of map: id -> actor
                        next-id])   ; atom counter

(defn create-actor-system
  "Create a new actor system"
  []
  (map->ActorSystem
   {:actors (atom {})
    :next-id (atom 0)}))

(defn spawn-actor
  "Spawn a new actor with optional supervisor"
  ([actor-system]
   (spawn-actor actor-system nil))
  ([actor-system supervisor-id]
   (let [id (swap! (:next-id actor-system) inc)
         supervisor-ch (when supervisor-id
                        (:mailbox (get @(:actors actor-system) supervisor-id)))
         actor (create-actor id supervisor-ch)]
     ;; Start actor
     (run-actor actor)
     ;; Register
     (swap! (:actors actor-system) assoc id actor)
     id)))

(defn send-to-actor
  "Send message to an actor"
  [actor-system actor-id msg]
  (if-let [actor (get @(:actors actor-system) actor-id)]
    (do
      (>!! (:mailbox actor) msg)
      :ok)
    :not-found))

(defn query-actor
  "Query actor state"
  [actor-system actor-id]
  (d/future
    (let [respond-ch (chan)]
      (send-to-actor actor-system actor-id
                     (msg/->ActorQuery actor-id respond-ch))
      (<!! respond-ch))))

(defn stop-actor
  "Stop an actor"
  [actor-system actor-id]
  (send-to-actor actor-system actor-id (msg/->ActorStop))
  (swap! (:actors actor-system) dissoc actor-id))

(defn actor-count
  "Get number of active actors"
  [actor-system]
  (count @(:actors actor-system)))

;; Supervision strategies
(defn one-for-one-supervisor
  "Create a one-for-one supervisor"
  [actor-system child-ids]
  (let [supervisor-id (spawn-actor actor-system)]
    (doseq [child-id child-ids]
      ;; Monitor children
      (go-loop []
        (when-let [status (get @(:actors actor-system) child-id)]
          (<! (timeout 1000))
          (recur))))
    supervisor-id))
