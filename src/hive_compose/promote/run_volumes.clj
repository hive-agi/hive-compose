(ns hive-compose.promote.run-volumes
  "Pure: which volumes of a stack run's PRIVATE instances are the run's own,
   so `stack-down volumes=true` may remove them. A shared instance's volumes
   are its provider's and never come here.

   Two halves. At the up, the override puts the ownership labels on the
   volumes compose creates for that copy alone (`labels-of`). At the down, a
   volume is the run's only when it carries every label and was created no
   earlier than the run started (`why-kept`): a run id can be used again, and
   the volume an earlier run left under it carries the same labels. A name
   is never the proof."
  (:require [hive-compose.promote.isolated :as isolated]
            [hive-compose.promote.override :as override]
            [hive-compose.promote.stack :as stack]))

;; SPDX-License-Identifier: MIT

(defn- own-volumes
  "Keys of the top-level volumes of `model` that every copy of the project
   gets for itself: neither external nor explicitly named (compose shares a
   named volume between copies, whatever their -p). `model` must have been
   read under the copy's own compose project: only there does a name that
   compose derives differ from every name a file can give."
  [model]
  (let [named (set (override/explicit-volumes model))]
    (for [[k v] (get model "volumes")
          :when (not (true? (get v "external")))
          :when (not (named k))]
      k)))

(defn labels-of
  "{volume-key {label value}}: what the override of a private instance of
   shared project `base` in run `run` puts on the volumes of `model` (the
   provider's merged model, read under the compose project of the copy)."
  [model base run]
  (into (sorted-map)
        (map (fn [k] [k (isolated/ownership-labels base run)]))
        (own-volumes model)))

(defn private-projects
  "{compose-project base-project} of the private instances of stack run entry
   `e`: each runs under a compose project of its own. An instance whose
   provider `projects` no longer names is left out."
  [projects e]
  (into (sorted-map)
        (for [ip (vals (get-in e [:plan :stack/instances]))
              :let [proj (get projects (:instance/provider ip))
                    cp (:instance/compose-project ip)
                    base (when proj (stack/project-compose-name proj))]
              :when (and (not (:instance/share? ip)) cp base (not= cp base))]
          [cp base])))

(defn- owned?
  "True when `labels` carry the four labels of a volume that run `run`
   created under compose project `cp`, a private copy of `base`."
  [labels cp base run]
  (and (seq (get labels isolated/volume-label))
       (= {isolated/project-label cp isolated/run-label run isolated/base-label base}
          (select-keys labels [isolated/project-label isolated/run-label isolated/base-label]))))

(defn- since-start?
  "True when `created-at` is not before `started-at` (epoch ms). Docker gives
   whole seconds, so the start is cut to its second."
  [created-at started-at]
  (>= created-at (* 1000 (quot started-at 1000))))

(defn why-kept
  "nil when the volume with `facts` ({:labels {k v} :created-at ms}) under
   compose project `cp`, a private copy of `base`, was created by the run of
   entry `e`; else why it is not taken: :not-owned (a label is missing or
   another's), :age-unknown, or :older-than-run (left by an earlier run that
   had the same id)."
  [e cp base {:keys [labels created-at]}]
  (cond
    (not (owned? labels cp base (:run e))) :not-owned
    (not (and created-at (:started-at e))) :age-unknown
    (not (since-start? created-at (:started-at e))) :older-than-run))
