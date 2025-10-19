(ns clj-multicores.cache
  "Multi-level cache hierarchy using atoms, refs, and async primitives"
  (:require [clojure.core.async :as async :refer [go go-loop chan <! >! <!! >!! close! alts! timeout]]
            [manifold.deferred :as d]
            [manifold.stream :as s]))

(defprotocol CacheOps
  "Operations on cache hierarchy"
  (init-l1 [this core-id])
  (read-cache [this core-id addr])
  (write-cache [this core-id addr value])
  (flush-cache [this core-id])
  (invalidate-cache [this]))

(defrecord CacheHierarchy [l1-caches        ; atom of map: core-id -> atom of vector
                            l2-cache         ; atom of vector
                            l3-cache         ; ref of vector
                            l2-semaphore     ; core.async channel for rate limiting
                            l3-invalidate    ; mult channel for invalidation notifications
                            cache-size
                            max-l2-concurrent]
  
  CacheOps
  (init-l1 [this core-id]
    (swap! l1-caches assoc core-id (atom (vec (repeat 64 0)))))
  
  (read-cache [this core-id addr]
    (d/future
      (let [addr (mod addr cache-size)]
        ;; Try L1 first
        (if-let [l1 (get @l1-caches core-id)]
          (if (< addr (count @l1))
            @l1
            ;; L1 miss, try L2 with semaphore
            (do
              ;; Acquire semaphore permit
              (<!! l2-semaphore)
              (let [l2-val (get @l2-cache addr 0)]
                ;; Release permit
                (>!! l2-semaphore :release)
                ;; Update L1
                (when (< addr (count @l1))
                  (swap! l1 assoc addr l2-val))
                l2-val)))
          0))))
  
  (write-cache [this core-id addr value]
    (d/future
      (let [addr (mod addr cache-size)]
        ;; Write through all levels
        (when-let [l1 (get @l1-caches core-id)]
          (when (< addr (count @l1))
            (swap! l1 assoc addr value)))
        
        ;; L2 write with semaphore
        (<!! l2-semaphore)
        (swap! l2-cache assoc addr value)
        (>!! l2-semaphore :release)
        
        ;; L3 write using ref for STM
        (dosync
          (alter l3-cache assoc addr value))
        
        ;; Notify invalidation
        (go (>! (:source l3-invalidate) :invalidate))
        value)))
  
  (flush-cache [this core-id]
    (when-let [l1 (get @l1-caches core-id)]
      (reset! l1 (vec (repeat 64 0)))))
  
  (invalidate-cache [this]
    (go (>! (:source l3-invalidate) :invalidate))))

(defn create-cache-hierarchy
  "Create a new cache hierarchy with multi-level caching"
  [cache-size max-l2-concurrent]
  (let [l2-sem (chan max-l2-concurrent)
        invalidate-ch (chan)
        invalidate-mult (async/mult invalidate-ch)]
    ;; Initialize semaphore
    (go-loop [i 0]
      (when (< i max-l2-concurrent)
        (>! l2-sem :permit)
        (recur (inc i))))
    
    (map->CacheHierarchy
     {:l1-caches (atom {})
      :l2-cache (atom (vec (repeat cache-size 0)))
      :l3-cache (ref (vec (repeat cache-size 0)))
      :l2-semaphore l2-sem
      :l3-invalidate {:source invalidate-ch :mult invalidate-mult}
      :cache-size cache-size
      :max-l2-concurrent max-l2-concurrent})))

(defn subscribe-invalidations
  "Subscribe to cache invalidation notifications"
  [cache-hierarchy]
  (let [sub-ch (chan)]
    (async/tap (:mult (:l3-invalidate cache-hierarchy)) sub-ch)
    sub-ch))

(defn unsubscribe-invalidations
  "Unsubscribe from cache invalidation notifications"
  [cache-hierarchy sub-ch]
  (async/untap (:mult (:l3-invalidate cache-hierarchy)) sub-ch))
