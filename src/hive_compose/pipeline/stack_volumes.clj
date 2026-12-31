(ns hive-compose.pipeline.stack-volumes
  "The named volumes of a stack run: the labels the volumes of its consumers
   and private instances are created with (`labelled`), and what a stack-down
   says of, or with volumes=true removes from, the volumes under their
   compose projects (`release!`). Which volume is the run's own is decided in
   `promote.run-volumes`."
  (:require [clojure.string :as str]
            [hive-compose.boundary.files :as files]
            [hive-compose.port :as port]
            [hive-compose.promote.config :as config]
            [hive-compose.promote.run-volumes :as run-volumes]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- ok-or
  "The value of Result `x`, `default` when it is an error."
  [x default]
  (if (r/ok? x) (:ok x) default))

(defn- with-files
  "ProjectSpec `spec` naming the files its up reads. A copy comes up with an
   override, so from the first default file of its dir alone when its project
   names none: the partner of that file (compose.override.yaml) and a
   COMPOSE_FILE of its .env, which compose reads when it is given no -f, are
   not part of it. Unchanged when it names files, or the dir holds none."
  [spec]
  (if-let [f (when (and (empty? (:files spec)) (:dir spec))
               (files/first-existing (:dir spec) config/compose-default-files))]
    (assoc spec :files [f])
    spec))

(defn- copy-profile
  "The Profile that reads the model of ProjectSpec `spec`, a copy of shared
   project `base`, as its up does: under the COPY's compose project, where a
   volume compose names itself shows as <copy>_<key>, so any other name is
   the volume's own. Read under the provider's project, a `name:` equal to
   that project's default would pass for one compose gave."
  [spec base]
  (cond-> {:profile/id (:project spec)
           :profile/dir (:dir spec)
           :profile/project (:project spec)
           :profile/base-project base
           :profile/env (or (:env spec) {})}
    (seq (:files spec)) (assoc :profile/files (:files spec))))

(defn labelled
  "ProjectSpec `spec`, the copy of shared project `base` that `run` ({:rid
   :token}) brings up for a consumer or a private instance, with the
   :volume-labels of the volumes compose creates for that copy alone. The
   model that decides them is read from the very files the up then names
   (`with-files`). Unchanged when it cannot be read: its volumes then carry
   no proof and stay at the down."
  [spec engine run base]
  (let [named (with-files spec)
        model (when (satisfies? port/IIsolatedRuns engine)
                (ok-or (port/-model engine (copy-profile named base)) nil))
        labels (run-volumes/labels-of model base run)]
    (if (seq labels) (assoc named :volume-labels labels) spec)))

(defn- failure [err] (select-keys err [:error :stderr :message]))

(defn- volumes-of
  "[{:name :why?}] of the volumes under compose project `cp` of the run of
   entry `e`. :why (`run-volumes/why-kept`) marks one the run is not proven to
   have created: it is never removed. When docker cannot list them, one row
   with no name whose :error names the project."
  [engine e cp]
  (let [names (port/-project-volumes engine cp)]
    (if (r/err? names)
      [{:error (assoc (failure names) :compose-project cp)}]
      (let [facts (ok-or (port/-volume-facts engine (:ok names)) {})]
        (for [nm (:ok names)
              :let [why (run-volumes/why-kept e cp nm (get facts nm))]]
          (cond-> {:name nm} why (assoc :why why)))))))

(defn- remove!
  "`vol` removed (:removed? true) or, when docker refuses, kept for
   :docker-refused with its :error."
  [engine vol]
  (let [x (port/-remove-volumes! engine [(:name vol)])]
    (if (r/ok? x)
      (assoc vol :removed? true)
      (assoc vol :why :docker-refused :error (failure x)))))

(def ^:private hint
  (str "the run's volumes were kept and the run is no longer recorded: docker volume rm <name> removes one now. "
       "volumes=true on the stack-down itself removes those the run is proven to have created "
       "(never a shared provider's, never one under :kept-because)"))

(defn- report
  "What the down answers of `vols` ([{:name :why? :removed? :error?}], one
   with no :name a project docker did not list): :removed-volumes,
   :kept-volumes, :kept-because {name reason}, the first :volumes-error and,
   when nothing was asked (`volumes?` false), a hint; each only when there is
   something to say."
  [vols volumes?]
  (let [{gone true kept false} (group-by (comp boolean :removed?) (filter :name vols))
        because (into (sorted-map) (keep (fn [{:keys [name why]}] (when why [name why]))) kept)
        error (some :error vols)]
    (cond-> {}
      (seq gone) (assoc :removed-volumes (mapv :name gone))
      (seq kept) (assoc :kept-volumes (mapv :name kept))
      (seq because) (assoc :kept-because because)
      error (assoc :volumes-error error)
      (and (seq kept) (not volumes?)) (assoc :volumes-hint hint))))

(def said
  "The keys of `report`, for the answer of a stack-up that a stack-down
   cancelled: the down it ran itself removed no volume."
  [:kept-volumes :kept-because :volumes-error :volumes-hint])

(defn not-applied
  "What a stack-down with volumes=true says of `rids`, runs it only
   cancelled: their stack-ups take them down, and that down asks nothing of
   the volumes."
  [rids]
  (str "volumes=true was not applied to " (str/join ", " rids) ", still starting: the volumes created so far stay, "
       "and the cancelled stack-up names them under kept-volumes; docker volume rm <name> removes one"))

(defn release!
  "`report` of the volumes of the run of entry `e`, its consumers' and its
   private instances', once their containers are gone. Only with `volumes?`
   are any removed, one by one, never forced, and only those the run is
   proven to have created. {} when there are none or the engine knows no
   volumes."
  [engine e volumes?]
  (if-not (satisfies? port/IProjectVolumes engine)
    {}
    (let [vols (sort-by :name (mapcat #(volumes-of engine e %) (run-volumes/own-projects e)))
          take? #(and volumes? (:name %) (not (:why %)))]
      (report (mapv #(if (take? %) (remove! engine %) %) vols) volumes?))))
