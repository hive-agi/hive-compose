(ns hive-compose.pipeline.stack-volumes
  "The named volumes of a stack run, over the context
   `hive-compose.pipeline.stacks` takes: the labels its private instances'
   volumes are created with (`labels`), and what a stack-down says of, or
   with volumes=true removes from, the volumes the run made (`release!`).
   Which volume is the run's own is decided in `promote.run-volumes`."
  (:require [hive-compose.port :as port]
            [hive-compose.promote.run-volumes :as run-volumes]
            [hive-compose.promote.stack :as stack]
            [hive-compose.promote.target :as target]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- projects [ctx] (get-in ctx [:settings :compose/projects]))

(defn- ok-or
  "The value of Result `x`, `default` when it is an error."
  [x default]
  (if (r/ok? x) (:ok x) default))

(defn labels
  "{volume-key {label value}} for the volumes instance `ip` creates in run
   `rid`, {} for a shared instance. {} too when the provider's model cannot
   be read: its volumes then carry no proof and stay at the down."
  [ctx engine rid ip]
  (let [proj (get (projects ctx) (:instance/provider ip))]
    (if (or (nil? proj) (:instance/share? ip) (not (satisfies? port/IIsolatedRuns engine)))
      {}
      (run-volumes/labels-of (ok-or (port/-model engine (target/project-profile proj)) nil)
                             (stack/project-compose-name proj) rid))))

(defn- consumer-volumes
  "[{:name}] of the volumes of the run's own consumer compose projects
   (`e`'s :consumers, run-scoped: `<consumer>-<run>`)."
  [engine e]
  (for [{cp :compose-project} (vals (:consumers e))
        nm (ok-or (port/-project-volumes engine cp) [])]
    {:name nm}))

(defn- private-volumes
  "[{:name :why?}] of the volumes under the compose projects of the run's
   private instances. :why (`run-volumes/why-kept`) marks one the run is not
   proven to have created: it is never removed."
  [ctx engine e]
  (for [[cp base] (run-volumes/private-projects (projects ctx) e)
        :let [names (ok-or (port/-project-volumes engine cp) [])
              facts (ok-or (port/-volume-facts engine names) {})]
        nm names
        :let [why (run-volumes/why-kept e cp base (get facts nm))]]
    (cond-> {:name nm} why (assoc :why why))))

(defn- remove!
  "`vol` removed (:removed? true) or, when docker refuses, with its :error."
  [engine vol]
  (let [x (port/-remove-volumes! engine [(:name vol)])]
    (if (r/ok? x)
      (assoc vol :removed? true)
      (assoc vol :error (select-keys x [:error :stderr :message])))))

(def ^:private hint
  (str "the run's volumes were kept; stack-down volumes=true removes those the run created "
       "(never a shared provider's, never one under :kept-because)"))

(defn- report
  "What the down answers of `vols` ([{:name :why? :removed? :error?}]):
   :removed-volumes, :kept-volumes, :kept-because {name reason}, the first
   :volumes-error and, when nothing was asked (`volumes?` false), a hint;
   each only when there is something to say."
  [vols volumes?]
  (let [{gone true kept false} (group-by (comp boolean :removed?) vols)
        because (into (sorted-map) (keep (fn [{:keys [name why]}] (when why [name why]))) kept)
        error (some :error kept)]
    (cond-> {}
      (seq gone) (assoc :removed-volumes (mapv :name gone))
      (seq kept) (assoc :kept-volumes (mapv :name kept))
      (seq because) (assoc :kept-because because)
      error (assoc :volumes-error error)
      (and (seq kept) (not volumes?)) (assoc :volumes-hint hint))))

(defn release!
  "`report` of the volumes of the run of entry `e`, its consumers' and its
   private instances', once their containers are gone. Only with `volumes?`
   are any removed, one by one, never forced. {} when there are none or the
   engine cannot list them."
  [ctx engine e volumes?]
  (if-not (satisfies? port/IProjectVolumes engine)
    {}
    (let [vols (sort-by :name (concat (consumer-volumes engine e) (private-volumes ctx engine e)))
          take? #(and volumes? (not (:why %)))]
      (report (mapv #(if (take? %) (remove! engine %) %) vols) volumes?))))
