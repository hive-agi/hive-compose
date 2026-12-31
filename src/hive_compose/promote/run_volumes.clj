(ns hive-compose.promote.run-volumes
  "Pure: which volumes of a stack run's consumers and PRIVATE instances are
   the run's own, so `stack-down volumes=true` may remove them. A shared
   instance's volumes are its provider's and never come here.

   Two halves. At the up, the override puts the ownership labels on the
   volumes compose creates for that copy alone (`labels-of`). At the down, a
   volume is the run's only when it carries every label and was created no
   earlier than the run started (`why-kept`): a run id can be used again, and
   the volume an earlier run left under it carries the same labels. A name
   is never the proof, nor is the compose project it is listed under."
  (:require [hive-compose.promote.isolated :as isolated]
            [hive-compose.promote.override :as override]))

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
  "{volume-key {label value}}: what the override of a copy of shared project
   `base` in run `run` ({:rid}) puts on the volumes of `model` (the project's
   merged model, read under the compose project of the copy)."
  [model base {:keys [rid]}]
  (into (sorted-map)
        (map (fn [k] [k (isolated/ownership-labels base rid)]))
        (own-volumes model)))

(defn own-projects
  "Sorted compose projects that only the run of entry `e` uses: its
   consumers' and its private instances'. A shared instance runs in its
   provider's own and is left out."
  [e]
  (into (sorted-set)
        (concat (keep :compose-project (vals (:consumers e)))
                (keep :instance/compose-project
                      (remove :instance/share? (vals (get-in e [:plan :stack/instances])))))))

(defn- owned?
  "True when `labels` carry the labels of a volume that run `run` created
   under compose project `cp`."
  [labels cp run]
  (and (seq (get labels isolated/volume-label))
       (seq (get labels isolated/base-label))
       (= cp (get labels isolated/project-label))
       (= run (get labels isolated/run-label))))

(defn- since-start?
  "True when `created-at` is not before `started-at` (epoch ms). Docker gives
   whole seconds, so the start is cut to its second."
  [created-at started-at]
  (>= created-at (* 1000 (quot started-at 1000))))

(defn why-kept
  "nil when the volume with `facts` ({:labels {k v} :created-at ms}, nil when
   docker did not answer them) under compose project `cp` was created by the
   run of entry `e`; else why it is not taken: :labels-unknown, :not-owned (a
   label is missing or another's: the volume has a name of its own, or
   something else made it), :age-unknown, or :older-than-run (left by an
   earlier run that had the same id)."
  [e cp {:keys [labels created-at]}]
  (cond
    (nil? labels) :labels-unknown
    (not (owned? labels cp (:run e))) :not-owned
    (not (and created-at (:started-at e))) :age-unknown
    (not (since-start? created-at (:started-at e))) :older-than-run))
