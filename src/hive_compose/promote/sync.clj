(ns hive-compose.promote.sync
  "Three-way merge of the persisted state {:active {id Active} :current id}.

   Two addon instances can share one state file for a while: a hot remount
   mounts a new instance while a call still runs on the old one. Each instance
   keeps the state it last read or wrote (`base`). On every write it merges its
   own state (`mine`) with what the file holds now (`theirs`):

     - a key only one side changed takes that side's value, a removal included;
     - a key both sides changed to two maps merges them: claims key by key the
       same way, the rest from the side touched last, :last-touch the later;
     - a key one side removed while the other changed it stays, because losing a
       claim or a running section costs more than keeping an entry the reaper
       or the forget pass drops later.

   Stack runs are stricter: a run leaves the merge only through a per-run
   tombstone (`:stack-tombstones`, written by stack-down with `bury`), never
   because one side no longer holds it.

   Pure: no clock, no file.")

;; SPDX-License-Identifier: MIT

(defn- merge3
  "Merge maps by key against `base`. `both` resolves a key that both sides
   changed to two non-nil values."
  [base mine theirs both]
  (reduce (fn [acc k]
            (let [b (get base k) m (get mine k) t (get theirs k)
                  v (cond (= t b) m
                          (= m b) t
                          (nil? m) t
                          (nil? t) m
                          :else (both b m t))]
              (if (nil? v) (dissoc acc k) (assoc acc k v))))
          {}
          (distinct (concat (keys base) (keys mine) (keys theirs)))))

(defn- later-claim [_ m t]
  (if (>= (:seen m 0) (:seen t 0)) m t))

(defn- merge-entry
  "One active entry both sides changed: claims merged key by key, the rest from
   the side touched last."
  [b m t]
  (let [newer (if (>= (:last-touch m 0) (:last-touch t 0)) m t)
        claims (merge3 (:claims b) (:claims m) (:claims t) later-claim)]
    (cond-> (assoc newer :last-touch (max (:last-touch m 0) (:last-touch t 0)))
      (seq claims) (assoc :claims claims)
      (empty? claims) (dissoc :claims))))

(defn- merge-marks
  "Preexistence marks ({provider #{service}}) by service against `base`: a
   mark in base stays only while both sides keep it (a run that saw it gone
   dropped it, and that removal sticks); a mark not in base stays when
   either side added it. A side without the key (an older file) counts as
   unchanged, so it never removes a mark."
  [base mine theirs]
  (let [b (or base {}) m (or mine b) t (or theirs b)]
    (into {}
          (keep (fn [p]
                  (let [bs (set (get b p)) ms (set (get m p)) ts (set (get t p))
                        v (into (sorted-set)
                                (filter #(if (bs %) (and (ms %) (ts %)) (or (ms %) (ts %))))
                                (concat bs ms ts))]
                    (when (seq v) [p v]))))
          (distinct (concat (keys b) (keys m) (keys t))))))

(defn merge-run
  "One isolated run record both sides changed (M3). The same run (equal
   :base-project and :compose-project): an ended side wins. Two different
   runs under one id: the LIVE side is kept and flagged :conflict (naming the
   other's base and project), which `promote.isolated/removable` refuses, so
   neither side's volumes can be removed until a human resolves it."
  [_ m t]
  (let [same? (and (= (:base-project m) (:base-project t))
                   (= (:compose-project m) (:compose-project t)))]
    (if same?
      ;; m1: the pins and digests both sides recorded are kept key by key
      (-> (if (:ended-at t) t m)
          (assoc :images (merge (:images m) (:images t))
                 :digests (merge (:digests m) (:digests t))))
      (let [[keep other] (if (and (:ended-at m) (not (:ended-at t))) [t m] [m t])]
        (assoc keep :conflict {:base-project (:base-project other)
                               :compose-project (:compose-project other)})))))

;; ---------------------------------------------------------------------------
;; per-run tombstones (card 20261123154055-78bb6d45)
;;
;; A run is removed from the merged state only by a tombstone, never by its
;; absence from one side: a second writer (hot remount, second JVM, stale ctx)
;; that saves `:stacks {}` without the run used to drop it with its
;; containers still up. `:stack-tombstones {run {:at ms :by who :reason kw}}`
;; beside `:stacks`; stack-down writes one in the same swap that drops the
;; entry (`bury`).

(def default-tombstone-ttl-ms
  "How long a tombstone is kept: one week, far past any writer's staleness."
  (* 7 24 60 60 1000))

(defn buried?
  "True when tombstone `t` covers run entry `e`: the run started no later
   than the tombstone was written. A down always follows the start of the run
   it takes down, so a tombstone written in the same millisecond as that start
   (a coarse or fixed clock) covers it. A run started after it (the same run
   id up again) is not covered: keeping a dead entry costs less than losing a
   live run."
  [t e]
  (boolean (and t (<= (:started-at e 0) (:at t 0)))))

(defn compact-tombstones
  "`tombs` without the tombstones older than `ttl-ms` at `now`."
  [tombs now ttl-ms]
  (into {} (remove (fn [[_ t]] (< (:at t 0) (- now ttl-ms)))) tombs))

(defn bury
  "`tombs` with run `rid` buried at `now` (`who` {:by :reason}), compacted."
  [tombs rid who now ttl-ms]
  (-> (compact-tombstones tombs now ttl-ms)
      (assoc rid (merge {:at now} (select-keys who [:by :reason])))))

(defn- later-tomb [_ m t]
  (if (>= (:at m 0) (:at t 0)) m t))

(defn- merge-tombstones
  "Tombstones under `k` (default :stack-tombstones) merged by id like the
   other maps (a compaction by one side sticks, the later one wins an id both
   wrote); a side without the key (an older file) counts as unchanged."
  ([base mine theirs] (merge-tombstones base mine theirs :stack-tombstones))
  ([base mine theirs k]
   (let [b (get base k)
         side #(if (contains? % k) (get % k) b)]
     (merge3 b (side mine) (side theirs) later-tomb))))

(defn- merge-runs
  "Stack runs by run id. Absence never removes: a run either side or base
   holds is kept unless tombstone map `tombs` (the merged one) buries it."
  [base mine theirs tombs]
  (let [b (:stacks base) m (:stacks mine) t (:stacks theirs)]
    (reduce (fn [acc k]
              (let [live #(let [e (get % k)] (when-not (buried? (get tombs k) e) e))
                    bv (get b k) mv (live m) tv (live t)
                    v (if (and mv tv)
                        (cond (= tv bv) mv (= mv bv) tv :else (merge-entry bv mv tv))
                        (or mv tv (live b)))]
                (if v (assoc acc k v) acc)))
            {}
            (distinct (concat (keys b) (keys m) (keys t))))))

(defn merge-state
  "The persisted state from `base` (last synced), `mine` (this instance) and
   `theirs` (the file now). Each is {:active {..} :current id-or-nil}."
  [base mine theirs]
  (let [bc (:current base) mc (:current mine) tc (:current theirs)
        tombs (when (some :stack-tombstones [base mine theirs]) (merge-tombstones base mine theirs))]
    (cond-> {:active (merge3 (:active base) (:active mine) (:active theirs) merge-entry)
             :current (if (= tc bc) mc (if (= mc bc) tc mc))}
      ;; stack runs (hc-6): a run leaves only through its tombstone; absent
      ;; when no side has any
      (some :stacks [base mine theirs])
      (assoc :stacks (merge-runs base mine theirs tombs))
      tombs (assoc :stack-tombstones tombs)
      ;; sections taken down on purpose (pipeline.ops/entomb), merged like runs' tombstones
      (some :section-tombstones [base mine theirs])
      (assoc :section-tombstones (merge-tombstones base mine theirs :section-tombstones))
      ;; preexistence marks by service: an addition from either side lands, a
      ;; reconciled removal (a run saw the service gone) sticks
      ;; the reaper's last pass time (FUN-D R3-M2): the later one wins
      (some :reaper-at [base mine theirs])
      (assoc :reaper-at (reduce max 0 (keep :reaper-at [mine theirs base])))
      ;; isolated runs (FUN-D), by run id through merge-run
      (some :runs [base mine theirs])
      (assoc :runs (merge3 (:runs base) (:runs mine) (:runs theirs) merge-run))
      (some :preexisting [base mine theirs])
      (assoc :preexisting (merge-marks (:preexisting base) (:preexisting mine) (:preexisting theirs))))))
