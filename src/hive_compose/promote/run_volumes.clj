(ns hive-compose.promote.run-volumes
  "Pure: which volumes of a stack run's consumers and PRIVATE instances are
   the run's own, so `stack-down volumes=true` may remove them. A shared
   instance's volumes are its provider's and never come here.

   Two halves. At the up, the override puts the ownership labels on the
   volumes compose creates for that copy alone (`labels-of`). At the down, a
   volume is the run's only when it carries every label, the token of that
   very run among them, has the name compose gives it, and was created no
   earlier than the run started (`why-kept`): a run id can be used again, by
   a later run or by a second server with a state file of its own on the same
   docker daemon. A name alone is never the proof, nor is the compose project
   the volume is listed under; a name given by hand disproves it, whatever
   the labels say."
  (:require [hive-compose.promote.isolated :as isolated]
            [hive-compose.promote.override :as override]))

;; SPDX-License-Identifier: MIT

(def token-label
  "The label that holds the token of the run that created a volume. A token
   is drawn at random for each stack-up, so no two runs share one."
  "hive.compose.run-token")

(defn ownership-labels
  "The labels of a volume that run `run` ({:rid :token}) creates for its copy
   of shared project `base`: those of an isolated run, and the run's token."
  [base {:keys [rid token]}]
  (assoc (isolated/ownership-labels base rid) token-label token))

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
   `base` in run `run` ({:rid :token}) puts on the volumes of `model` (the
   project's merged model, read under the compose project of the copy)."
  [model base run]
  (into (sorted-map)
        (map (fn [k] [k (ownership-labels base run)]))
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
  "True when volume `nm` has the name compose gives a volume of compose
   project `cp`, `<cp>_<key>`, and its `labels` are those of one that a run
   named `run` created there."
  [nm labels cp run]
  (and (seq (get labels isolated/volume-label))
       (= nm (str cp "_" (get labels isolated/volume-label)))
       (seq (get labels isolated/base-label))
       (= cp (get labels isolated/project-label))
       (= run (get labels isolated/run-label))))

(defn- since-start?
  "True when `created-at` is not before `started-at` (epoch ms). Docker gives
   whole seconds, so the start is cut to its second."
  [created-at started-at]
  (>= created-at (* 1000 (quot started-at 1000))))

(defn why-kept
  "nil when volume `nm` with `facts` ({:labels {k v} :created-at ms}, nil
   when docker did not answer them) under compose project `cp` was created by
   the run of entry `e`; else why it is not taken: :labels-unknown,
   :not-owned (it has a name of its own, or a label is missing or another's:
   something else made it, or the run did and could not label it),
   :age-unknown, :older-than-run (left by an earlier run that had the same
   id), or :other-run (its token is another run's: a second server used the
   same id)."
  [e cp nm {:keys [labels created-at]}]
  (cond
    (nil? labels) :labels-unknown
    (not (owned? nm labels cp (:run e))) :not-owned
    (not (and created-at (:started-at e))) :age-unknown
    (not (since-start? created-at (:started-at e))) :older-than-run
    (or (nil? (:token e)) (not= (:token e) (get labels token-label))) :other-run))
