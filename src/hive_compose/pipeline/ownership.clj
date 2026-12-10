(ns hive-compose.pipeline.ownership
  "The guard `up`, `switch` and `restart` pass before they create or recreate
   containers: refuse when a service the call would recreate is held by
   another live section, naming the section and the agents that own it (card
   20261113112930-07a70584). The decision is `promote.ownership/conflicts`;
   this namespace only gathers its inputs: the services the call touches
   and the active map.

   `allow?` (the tool's allow_shared) lets a refused call through and the
   answer names what it overrode. A failure to work out the services (compose
   rejects the config) is reported under :ownership-check and never blocks:
   the call itself will meet the same failure."
  (:require [hive-compose.port :as port]
            [hive-compose.promote.ownership :as ownership]
            [hive-compose.promote.plan :as plan]
            [hive-compose.promote.profile :as profile]
            [hive-dsl.result :as r]
            [hive-compose.pipeline.ops :as ops]
            [clojure.string :as str]))

;; SPDX-License-Identifier: MIT

(def override-param "allow_shared")

(defn- active-services [ctx p]
  (get-in @(:state ctx) [:active (:profile/id p) :services]))

(defn touched
  "Result<[service]>: what call `mode` (:up or :restart) on `p` would create
   or recreate. :restart touches the named services, else the active entry's,
   else the closure (as `restart-profile!`). :up touches the named services
   under no_deps, else their depends_on closure."
  [ctx p mode]
  (case mode
    :restart (if-let [s (or (seq (:profile/services p)) (seq (active-services ctx p)))]
               (r/ok (vec s))
               (port/-closure (:engine ctx) p))
    :up (if (and (:profile/no-deps? p) (seq (:profile/services p)))
          (r/ok (profile/up-services p nil))
          (port/-closure (:engine ctx) p))))

(defn- others-hold-anything?
  "True when another live section of `p`'s project holds any service at all:
   only then is the compose query for the touched services worth running."
  [ctx p]
  (let [active (:active @(:state ctx))]
    (boolean (seq (ownership/holders active (:profile/id p) (profile/project p)
                                     (mapcat plan/footprint (vals active)))))))

(defn- image-reader?
  "Whether the engine can tell a rebuilt image: the running containers'
   image ids (IRunningImages) and the ids their references name now
   (IImageBuilder)."
  [engine]
  (and (satisfies? port/IRunningImages engine) (satisfies? port/IImageBuilder engine)))

(defn images
  "{:images {:running {service id} :current {service id}}} of `services` of
   `p`'s project: the image id each running container was created from and
   the one its image reference names now. {:image-check {..}} instead when
   the engine cannot read them or the read failed: the guard then cannot see
   a rebuilt image, and the answer says so. Two docker reads; the caller
   runs it only for services another live section holds."
  [ctx p services]
  (let [engine (:engine ctx)]
    (if-not (image-reader? engine)
      {:image-check {:checked? false :reason "the compose engine cannot read image ids: a service rebuilt since its holder created it is not seen"}}
      (let [res (try (r/let-ok [running (port/-running-images engine p services)
                                ids (port/-image-ids engine (vec (distinct (keep :ref (vals running)))))]
                       (r/ok {:running (into {} (for [[s {:keys [id]}] running] [s id]))
                              :current (into {} (for [[s {:keys [ref]}] running
                                                      :let [id (get ids ref)]
                                                      :when id]
                                                  [s id]))}))
                     (catch Throwable t (r/err :compose/ownership-check-failed {:message (str t)})))]
        (if (r/ok? res)
          {:images (:ok res)}
          {:image-check {:checked? false :reason "reading the image ids failed"
                         :error (select-keys res [:error :message :stderr])}})))))

(defn check*
  "Result<{:conflicts [Conflict] :image-check {..}?}> of call `mode` on `p`
   (`recreate?` for a recreating restart). A plain restart recreates nothing
   and answers no conflict. For an up, the services another live section
   holds are also checked for an image rebuilt since their container was
   created (`images`): only when such a holder exists, so a call touching
   nothing shared costs no image read."
  [ctx p mode recreate?]
  (if (or (and (= :restart mode) (not recreate?))
          ;; no compose project: it recreates no container
          (false? (:profile/compose? p))
          (not (others-hold-anything? ctx p)))
    (r/ok {:conflicts []})
    (r/let-ok [services (touched ctx p mode)]
      (let [active (:active @(:state ctx))
            project (profile/project p)
            held (vec (sort (distinct (mapcat :services (ownership/holders active (:profile/id p) project services)))))
            {imgs :images image-check :image-check} (when (and (= :up mode) (seq held)) (images ctx p held))]
        (r/ok (cond-> {:conflicts (mapv #(cond-> % (ops/unowned-section? ctx (:section %)) (assoc :unowned? true))
                                        (ownership/conflicts {:active active
                                                              :self (:profile/id p)
                                                              :project project
                                                              :p p
                                                              :services services
                                                              :recreate? (boolean recreate?)
                                                              :images imgs}))}
                image-check (assoc :image-check image-check)))))))

(defn check
  "Result<[Conflict]> of call `mode` on `p`, see `check*`."
  [ctx p mode recreate?]
  (r/map-ok (check* ctx p mode recreate?) :conflicts))

(defn refusal
  "The error refusing `p` because live sections hold what it would recreate.
   A holder nobody answers for (`ops/unowned-section?`: no claim, and its
   inputs are assumed or nothing configured names it) is marked :unowned?;
   the hint says that consent releases its ownership."
  [p found]
  (let [unowned (vec (keep #(when (:unowned? %) (:section %)) found))]
    (r/err :compose/held-by-another-section
           {:profile (:profile/id p)
            :holders (mapv #(select-keys % [:section :agents :services :reason :differs :orphaned? :unowned?]) found)
            :message (str "another live section holds what this call would recreate: "
                          (ownership/describe found)
                          ". Recreating it now takes it from under that section."
                          (when (seq unowned)
                            (str " " (str/join ", " unowned) " is unowned: no claim, and nothing says"
                                 " which compose inputs it was started from or no configured preset"
                                 " or project names it.")))
            :hint (str "ask the owning agent first (or work in its section: claim its target), "
                       "or pass " override-param "=true to recreate anyway"
                       (when (seq unowned)
                         (str "; with " override-param "=true this call also releases the ownership of "
                              (str/join ", " unowned) ", so this section holds those services next")))})))

(defn- container-ids
  "{service id} of `services` of `p`'s project now, nil when the engine cannot
   tell (no IContainerIds) or the read failed: the outcome is then unknown."
  [ctx p services]
  (let [engine (:engine ctx)]
    (when (satisfies? port/IContainerIds engine)
      (let [res (try (port/-container-ids engine p services)
                     (catch Throwable _ nil))]
        (when (r/ok? res) (:ok res))))))

(defn- overridden
  "Result of `f` run with consent over the holders `found`: the ok answer
   carries :shared-overridden (each holder with its :outcome read from the
   container ids before and after, or :outcome-unknown) and, when unowned
   holders were released, :released-holders."
  [ctx p found f]
  (let [shared (vec (distinct (mapcat :services found)))
        before (container-ids ctx p shared)
        res (f)
        after (when (and before (r/ok? res)) (container-ids ctx p shared))
        ;; consent given: an unowned holder no longer holds what this call recreated
        released (when (r/ok? res)
                   (ops/forget-sections! ctx (keep #(when (:unowned? %) (:section %)) found)))]
    (r/map-ok res #(cond-> (assoc % :shared-overridden
                                  (mapv (fn [h]
                                          (cond-> (select-keys h [:section :agents :services :reason])
                                            after (assoc :outcome (ownership/outcomes (:services h) before after))
                                            (not after) (assoc :outcome-unknown true)))
                                        found))
                     (seq released) (assoc :released-holders released)))))

(defn guarded
  "Run `f` (a thunk answering a Result) unless another live section holds what
   call `mode` on `p` would recreate; `allow?` runs it anyway and the ok
   answer carries :shared-overridden, each holder row with :outcome {service
   \"recreated\"|\"kept\"} read from the container ids before and after the
   call (what the engine did), or :outcome-unknown true when the engine
   cannot name its containers. A holder nobody answers for (:unowned?, see
   `ops/unowned-section?`) is no longer tracked once the call succeeded: its
   ownership is released (:released-holders) and the services it held are
   this section's from then on."
  [ctx p mode recreate? allow? f]
  (let [c* (try (check* ctx p mode recreate?)
                (catch Throwable t (r/err :compose/ownership-check-failed {:message (str t)})))
        c (r/map-ok c* :conflicts)
        image-check (when (r/ok? c*) (get-in c* [:ok :image-check]))
        found (when (r/ok? c) (seq (:ok c)))
        f (if image-check
            ;; the guard could not see a rebuilt image of a shared service: say so
            (fn [] (r/map-ok (f) #(assoc % :image-check image-check)))
            f)]
    (cond
      (and found (not allow?)) (refusal p found)
      found (overridden ctx p found f)
      (r/err? c) (r/map-ok (f) #(assoc % :ownership-check (select-keys c [:error :message :category])))
      :else (f))))
