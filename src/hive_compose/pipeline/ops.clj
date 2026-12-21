(ns hive-compose.pipeline.ops
  "Section and profile operations over a context:

     {:engine   IComposeEngine
      :runner   IProgramRunner                   ; optional: host programs
      :settings Settings
      :state    (atom {:active {id Active} :current id-or-nil})
      :now      (fn [] epoch-ms)
      :save!    (fn [persisted-state] Result)}   ; optional

   A subject is a Profile: a configured preset (`lookup`) or a section resolved
   from a target against the configured compose projects (`resolve-target`).
   Every operation answers a Result (reap! and adopt! answer reports). The
   active map changes only after the engine confirmed the action.

   A section also holds the host programs paired with its services: they start
   once its containers are up and stop when the last section holding them is
   released. A program that fails to start is reported, never fatal."
  (:require [hive-compose.port :as port]
            [hive-compose.promote.config :as config]
            [hive-compose.promote.ownership :as ownership]
            [hive-compose.promote.plan :as plan]
            [hive-compose.promote.profile :as profile]
            [hive-compose.promote.program :as program]
            [hive-compose.promote.stack :as stack]
            [hive-compose.promote.stack-run :as stack-run]
            [hive-compose.promote.swarm :as swarm]
            [hive-compose.promote.target :as target]
            [hive-dsl.result :as r]
            [clojure.string :as str]
            [hive-compose.promote.sync :as sync]))

;; SPDX-License-Identifier: MIT

(defn- persist! [{:keys [state save!]}]
  (when save! (save! (select-keys @state [:active :current :section-tombstones]))))

(defn- entomb
  "State `st` remembering that section `id` was taken down on purpose at `now`
   (friction 20261122170129-1383e172): `removed` are the services that down
   took away from `project`. `adopt!` never takes such a section back while
   what it shared with others still runs; the tombstone ends when one of
   `removed` runs again (somebody started it), when nothing of the section
   runs any more, at an up of the section, or after a week. Pure."
  [st id {:keys [project removed now]}]
  (update st :section-tombstones
          #(assoc (sync/compact-tombstones (or % {}) now sync/default-tombstone-ttl-ms)
                  id {:at now :project project :removed (vec removed)})))

(defn tombstone-ended?
  "True when tombstone `tomb` of a section whose closure is `closure` no
   longer applies, `running` being what runs now: a service the down removed
   runs again, or no service of the closure runs at all. Pure."
  [tomb closure running]
  (let [running (set running)]
    (boolean (or (some running (:removed tomb))
                 (not-any? running closure)))))

(defn- configured [ctx id]
  (get-in ctx [:settings :compose/profiles id]))

(defn- active-entry [ctx id]
  (get-in @(:state ctx) [:active id]))

;; ---------------------------------------------------------------------------
;; subjects

(defn lookup
  "Result<Profile> for `id`: the configured preset, else the snapshot an active
   entry (a preset or a section) ran with. The snapshot of a section whose
   project is still configured is re-based on the project as configured now, so
   a release that follows a restart interpolates the files it names with the
   variables they need. What the snapshot's env says wins over the project's.
   A configured preset that is active keeps the env a call gave it
   (:profile/call-env of its snapshot), so a later up, restart or reaper pass
   never falls back to weaker env."
  [ctx id]
  (if-let [p (or (when-let [c (configured ctx id)]
                   (target/with-call-env c (get-in (active-entry ctx id) [:profile :profile/call-env])))
                 (when-let [snap (:profile (active-entry ctx id))]
                   (let [[pid section?] (str/split id #"/" 2)
                         proj (get-in ctx [:settings :compose/projects pid])]
                     ;; an isolated run's section keeps its run's project and
                     ;; override: re-basing would point it at the shared project
                     (if (and section? proj (not (:profile/run snap)))
                       (target/rebase-section nil proj snap)
                       snap))))]
    (r/ok p)
    (r/err :compose/unknown-profile
           {:profile id :known (vec (sort (keys (get-in ctx [:settings :compose/profiles]))))})))

(defn- expand-name
  "Result<[service] | nil>: what `nm` stands for in project `proj`: itself when
   it is a service, the members of the native profile when it is one, nil when
   the project defines neither. `env` is the call's own, added to the
   project's for these compose queries too. A project with no compose project
   (:project/compose? false) is asked nothing: its id or one of its program
   ids names its section, which runs no service."
  [engine proj nm env]
  (let [whole (cond-> (target/project-profile proj)
                (seq env) (update :profile/env merge env))]
    (if (program/programs-only? whole)
      (r/ok (when (contains? (into #{(:project/id proj)} (map :program/id) (:project/programs proj)) nm)
              []))
      (r/let-ok [profiles (port/-profiles engine whole)]
        (if (contains? profiles nm)
          (r/let-ok [with (port/-listed engine (assoc whole :profile/compose-profiles [nm]))
                     always (port/-listed engine whole)]
            (r/ok (target/profile-members with always)))
          (let [c (port/-closure engine (assoc whole :profile/services [nm]))]
            (cond
              (r/ok? c) (r/ok [nm])
              (target/unknown-service? c) (r/ok nil)
              :else c)))))))

(defn- expand-names
  "Result<[service] | nil> for all `names` in `proj`; nil when one is unknown there."
  [engine proj names env]
  (reduce (fn [acc nm]
            (let [x (expand-name engine proj nm env)]
              (cond
                (r/err? x) (reduced x)
                (nil? (:ok x)) (reduced (r/ok nil))
                :else (r/ok (into (:ok acc) (:ok x))))))
          (r/ok [])
          names))

(defn resolve-target
  "Result<Profile>: the section running exactly what `target-str` names
   (services or native compose profiles, see `promote.target/parse`), in the
   first configured project that defines all of them. Its services close over
   the compose file's depends_on when brought up. `env`, the call's own, is
   given to the compose queries that resolve the target, so a variable the
   YAML requires can come from the call."
  ([ctx target-str] (resolve-target ctx target-str nil))
  ([ctx target-str env]
   (let [{:keys [project names]} (target/parse target-str)
         projects (get-in ctx [:settings :compose/projects])
         candidates (if project
                      (some-> (get projects project) vector)
                      (map val (sort-by key projects)))]
     (cond
       (empty? names) (r/err :compose/missing-param {:param "target"})
       (and project (empty? candidates)) (r/err :compose/unknown-project
                                                 {:project project :known (vec (sort (keys projects)))})
       (empty? candidates) (r/err :compose/no-projects
                                  {:hint "declare compose projects under :compose/projects"})
       :else
       (loop [[proj & more] candidates]
         (if-not proj
           (r/err :compose/unknown-target {:target target-str :projects (vec (sort (keys projects)))})
           (let [x (expand-names (:engine ctx) proj names env)]
             (cond
               (r/err? x) x
               (nil? (:ok x)) (recur more)
               :else (r/ok (target/section proj names (:ok x)))))))))))

(defn subject
  "Result<Profile> for a tool call: `target` resolves a section, else `id`
   looks up a preset or an active section. A target is resolved against the
   config as it is now, so an active section picks up what its project gained
   since (a program, a TTL); the snapshot it ran with answers only when the
   target no longer resolves. `env` is the call's env, used by the compose
   queries that resolve the target."
  [ctx {:keys [target id env]}]
  (cond
    (seq target) (let [{:keys [project names]} (target/parse target)
                       sid (when project (target/section-id project names))
                       fresh (resolve-target ctx target env)]
                   (if (and (r/err? fresh) sid (active-entry ctx sid))
                     (lookup ctx sid)
                     fresh))
    (seq id) (lookup ctx id)
    :else (r/err :compose/missing-param {:param "profile or target"})))

(defn- peeled
  "`p` (as `lookup` answers it for `id`) with its remembered call env taken
   off :profile/env, so a var a call forgets falls back to what `id` declares."
  [ctx id p]
  (target/peel-call-env p (target/declared-env (:settings ctx) id (:profile/inputs-from p))))

(defn- dir-exists?
  "Whether `dir` exists, through the engine's IDirProbe; an engine without
   one counts every dir as present."
  [ctx dir]
  (let [e (:engine ctx)]
    (if (satisfies? port/IDirProbe e) (boolean (port/-dir-exists? e dir)) true)))

(defn- holder-of
  "{:holder Profile :section id} | {:none true} | {:disagree [..]}: the active
   section other than `self` whose compose inputs a call on `services` of
   compose project `project` runs with (`promote.ownership/pick-holder`), its
   remembered call env peeled off. `only` narrows to one section id."
  [ctx self project services only]
  (let [active (dissoc (:active @(:state ctx)) self)
        pick (ownership/pick-holder active project services (when-not (= only self) only))
        h (:holder pick)]
    (cond
      (nil? h) pick
      ;; its checkout was removed: it says nothing about where a recreate comes from
      (and (:profile/dir h) (not (dir-exists? ctx (:profile/dir h))))
      {:none true :holder-skipped {:section (:section pick) :dir (:profile/dir h)
                                   :reason "its dir no longer exists"}}
      :else (assoc pick :holder (peeled ctx (:section pick) h)))))

(defn effective-subject
  "Result<{:profile Profile :section holder-id-or-nil :holder-skipped ..}>:
   the subject of an engine-reaching call (up, switch, restart; claim's start)
   with the compose inputs it must run with, through
   `promote.target/effective-profile`:
   - `id` (profile=): the preset or active snapshot (`lookup`), its remembered
     call env re-applied under this call's `env`;
   - `target`, ACTIVE: its own snapshot is its holder (the dir, files and env
     it was created from, its remembered call env), unless its inputs are
     only assumed (an adoption nothing explained), when the active section
     holding its services decides as below;
   - `target`, not active: the section resolved from the project as configured
     now, re-addressed at the active section that holds the services it names
     (orphaned ones too: they still run that code), whose dir, files and env
     it then uses and whose id it records under :profile/inputs-from. A holder
     whose dir no longer exists is skipped (:holder-skipped names it). Holders
     that disagree are :compose/holders-disagree naming them; `id` beside a
     target names the one to use. Held by none: the project defaults.
   `env` is this call's env; a nil value forgets that var. :section names the
   holder the call ran from, nil when none."
  [ctx {:keys [target id env]}]
  (if-not (seq target)
    (r/let-ok [p (subject ctx {:id id})]
      (r/ok {:profile (target/effective-profile (peeled ctx id p) {:call-env env})}))
    (r/let-ok [p0 (subject ctx {:target target :env (target/set-values env)})]
      (let [sid (:profile/id p0)
            entry (active-entry ctx sid)
            own (:profile entry)
            services (vec (:profile/services p0))
            self? (and own (not= :assumed (:inputs entry)) (or (nil? id) (= id sid)))]
        (if self?
          ;; an active section is its own holder: what it was created from
          (r/ok {:profile (assoc (target/effective-profile (peeled ctx sid own) {:call-env env})
                                 :profile/services services)})
          (let [p (cond-> (peeled ctx sid p0) (seq (:profile/call-env own)) (assoc :profile/call-env (:profile/call-env own)))
                pick (holder-of ctx sid (profile/project p) services id)
                skipped (:holder-skipped pick)]
            (cond
              (:holder pick) (r/ok {:profile (assoc (target/effective-profile p {:holder (:holder pick) :call-env env})
                                                    :profile/services services
                                                    :profile/inputs-from (:section pick))
                                    :section (:section pick)})
              (:disagree pick) (r/err :compose/holders-disagree
                                      {:target sid :services services :holders (:disagree pick)
                                       :message (str "the active sections holding " (str/join ", " services)
                                                     " run with different compose inputs: "
                                                     (str/join ", " (map :section (:disagree pick))))
                                       :hint "name the section to run from with profile=<id>"})
              (and id (not= id sid) (not skipped)) (r/err :compose/not-a-holder
                                                          {:profile id :services services
                                                           :hint (str id " holds none of " (str/join ", " services))})
              :else (r/ok (cond-> {:profile (target/effective-profile p {:call-env env})}
                            skipped (assoc :holder-skipped skipped))))))))))

(defn claim-call
  "The `effective-subject` call of a claim on section `p` (as
   `section-subject` resolved it from target `tgt` / profile `id`): by id when
   `p` is active or a preset, else by the target, so a claim that starts or
   adopts it uses the inputs an up would."
  [ctx p tgt id]
  (let [sid (:profile/id p)]
    (if (or (active-entry ctx sid) (configured ctx sid))
      {:id sid}
      {:target tgt :id id})))

(defn adopt-profile
  "{:profile Profile :assumed? bool}: what section `p`, found running but not
   tracked, is recorded as having been started from. The active section that
   holds its services says (its dir, files and env, through
   `promote.target/effective-profile`); with none, or holders that disagree,
   nothing is known and `p` is recorded as an assumption."
  [ctx p]
  (let [services (vec (:profile/services p))
        pick (when (seq services)
               (holder-of ctx (:profile/id p) (profile/project p) services nil))]
    (if-let [h (:holder pick)]
      {:profile (assoc (target/effective-profile p {:holder h}) :profile/services services)
       :assumed? false}
      {:profile p :assumed? true})))

(defn remember-call-env!
  "Active entry `id` remembers call env `env` (a nil value forgets that var),
   as after an up: what a recreate ran with is what the section runs with.
   Nothing when `id` is not active or `env` is empty."
  [ctx id env]
  (when-let [snap (and (seq env) (:profile (active-entry ctx id)))]
    (swap! (:state ctx) update-in [:active id :profile]
           target/remember-call-env env (target/declared-env (:settings ctx) id (:profile/inputs-from snap)))
    (persist! ctx)))

(defn inputs-known!
  "A recreate of active entry `id` ran with Profile `p`: when its inputs were
   only assumed, they are now `p`'s (its services kept), no longer assumed."
  [ctx id p]
  (when (= :assumed (get-in @(:state ctx) [:active id :inputs]))
    (swap! (:state ctx) update-in [:active id]
           (fn [a] (-> a
                       (dissoc :inputs)
                       (assoc :profile (cond-> (assoc p :profile/id id)
                                         (get-in a [:profile :profile/services])
                                         (assoc :profile/services (get-in a [:profile :profile/services])))))))
    (persist! ctx)))

(defn drop-stale-call-env!
  "After a reload from Settings `old` to the ones in `ctx`: in every active
   entry, forget the remembered call env keys whose DECLARED value (preset
   env, or the project env of a section) changed, since the edit is the
   newer intent (`promote.target/stale-call-env-keys`). Answers {id [key]}
   of what was dropped."
  [ctx old]
  (let [new (:settings ctx)
        dropped (into (sorted-map)
                      (for [[id a] (:active @(:state ctx))
                            :let [ce (get-in a [:profile :profile/call-env])
                                  from (get-in a [:profile :profile/inputs-from])
                                  ks (when (seq ce)
                                       (target/stale-call-env-keys (target/declared-env old id from)
                                                                   (target/declared-env new id from) ce))]
                            :when (seq ks)]
                        [id ks]))]
    (when (seq dropped)
      (swap! (:state ctx) update :active
             (fn [m] (reduce-kv (fn [m id ks]
                                  (update-in m [id :profile] target/forget-call-env ks
                                             (target/declared-env new id (get-in m [id :profile :profile/inputs-from]))))
                                m dropped)))
      (persist! ctx))
    dropped))

(defn section-subject
  "Result<Profile> for claim and release, which name a section that usually
   runs already: `target` is first an ACTIVE section id (flow-payment,
   dc/api), then a preset id, and only then a target resolved as `subject`
   does (services or native profiles). `id` (profile=) works as in
   `subject`. So `claim target=flow-payment` finds the preset section the
   way `claim profile=flow-payment` does, instead of asking compose for a
   service of that name."
  [ctx {:keys [target] :as call}]
  (let [known? #(or (active-entry ctx %) (configured ctx %))
        {:keys [project names]} (when (seq target) (target/parse target))
        ;; dc/flow-payment: a preset or active id behind its compose project
        named (when (and project (= 1 (count names)) (known? (first names)))
                (let [id (first names)
                      p (:ok (lookup ctx id))
                      proj (get-in ctx [:settings :compose/projects project])]
                  (when (and p (contains? (set (remove nil? [project (some-> proj target/project-profile profile/project)]))
                                          (profile/project p)))
                    id)))]
    (cond
      (and (seq target) (known? target)) (lookup ctx target)
      named (lookup ctx named)
      :else (subject ctx call))))

(defn rebase-sections!
  "After the configured projects changed from `old-projects` to the ones in
   `ctx`'s settings, re-base the snapshot of every active section of a changed
   project on its project as configured now, so a release, ps or logs by id
   runs with the new files and env. Answers {:rebased [id] :kept [{:id :reason}]};
   a section whose project left the config keeps the snapshot it ran with."
  [ctx old-projects]
  (let [new-projects (get-in ctx [:settings :compose/projects])
        rows (for [[id a] (sort-by key (:active @(:state ctx)))
                   :let [pid (first (str/split id #"/" 2))]
                   :when (and (:profile a) (str/includes? id "/") (not (configured ctx id))
                              (not (get-in a [:profile :profile/run]))
                              (contains? old-projects pid)
                              (not= (get old-projects pid) (get new-projects pid)))]
               (if-let [proj (get new-projects pid)]
                 {:id id :profile (target/rebase-section (get old-projects pid) proj (:profile a))}
                 {:id id :reason :project-removed}))
        rebased (filter :profile rows)]
    (when (seq rebased)
      (swap! (:state ctx) update :active
             (fn [m] (reduce (fn [m {:keys [id profile]}] (assoc-in m [id :profile] profile)) m rebased)))
      (persist! ctx))
    (cond-> {:rebased (mapv :id rebased)}
      (seq (remove :profile rows)) (assoc :kept (vec (remove :profile rows))))))

;; ---------------------------------------------------------------------------
;; release

(defn runner
  "The program runner, nil when the context has none or programs are off."
  [ctx]
  (when (get-in ctx [:settings :compose/programs?] true) (:runner ctx)))

(defn- live-programs
  "{program-id Running} of the programs the active entries of `project` hold
   that are still alive."
  [ctx project]
  (if-let [rn (runner ctx)]
    (into {}
          (filter (fn [[_ run]] (port/-alive? rn (:pid run))))
          (program/running-in (:active @(:state ctx)) project nil))
    {}))

(def ^:private tail-lines
  "How many log lines an exited program reports."
  20)

(defn- exit-facts
  "{:status :exited :exited? true :exit-code :log-tail :advice} of started
   program `run` whose process is gone. The code and the tail come from a
   runner that keeps them (IProgramOutcome); without one only the death shows."
  [rn run]
  (let [outcome? (satisfies? port/IProgramOutcome rn)
        code (when outcome? (port/-exit-code rn (:pid run)))
        tail (if (and outcome? (:log run)) (port/-log-tail rn (:log run) tail-lines) [])]
    (cond-> {:status :exited :exited? true :log-tail tail
             :advice (program/exit-advice run code tail)}
      (some? code) (assoc :exit-code code))))

(defn- await-exit
  "True when `pid` is gone within the program grace (`:compose/program-grace-ms`,
   0 when the settings carry none): a program that dies right after its start."
  [ctx rn pid]
  (let [grace (get-in ctx [:settings :compose/program-grace-ms] 0)]
    (loop [left grace]
      (cond
        (not (port/-alive? rn pid)) true
        (<= left 0) false
        :else (let [step (min 100 left)]
                (Thread/sleep (long step))
                (recur (- left step)))))))

(defn- start-program!
  "Result<Running>: Program `p` of compose project `project`, completed from the
   build files of its directory and started. When its nREPL port already
   answers, somebody else runs it: nothing starts and the answer is
   {:external? true}, a program this addon does not hold and will not stop."
  [ctx project p]
  (let [rn (runner ctx)
        log (program/log-file (get-in ctx [:settings :compose/log-dir] "logs") project p)]
    (r/let-ok [facts (port/-facts rn (:program/dir p))
               ready (program/resolved p facts)]
      (let [nrepl (:program/nrepl-port ready)]
        (if (and nrepl (port/-listening? rn nrepl))
          (r/ok {:program/id (:program/id p) :external? true :nrepl-port nrepl
                 :dir (:program/dir p) :kind (:program/kind ready)})
          (r/let-ok [started (port/-start! rn ready log)]
            (let [run (cond-> {:program/id (:program/id p)
                               :pid (:pid started)
                               :log log
                               :dir (:program/dir p)
                               :kind (:program/kind ready)
                               :started-at ((:now ctx))}
                        nrepl (assoc :nrepl-port nrepl))]
              (r/ok (if (await-exit ctx rn (:pid run))
                      (merge run (exit-facts rn run))
                      run)))))))))

(defn- start-programs!
  "Start the programs `p` pairs with `services`, reusing the live ones in
   `carried`. Answers {:held {program-id Running} :report [..]}; a program
   running outside the addon is reported and not held."
  [ctx p services carried]
  (if-not (runner ctx)
    {:held {} :report []}
    (reduce (fn [acc prog]
              (let [id (:program/id prog)]
                (if-let [run (get carried id)]
                  (-> acc
                      (assoc-in [:held id] run)
                      (update :report conj (assoc run :reused? true)))
                  (let [res (start-program! ctx (profile/project p) prog)]
                    (cond
                      (r/err? res) (update acc :report conj {:program/id id :error res})
                      (:external? (:ok res)) (update acc :report conj (:ok res))
                      ;; died within the grace: reported, never held
                      (:exited? (:ok res)) (update acc :report conj (:ok res))
                      :else (-> acc
                                (assoc-in [:held id] (:ok res))
                                (update :report conj (assoc (:ok res) :started? true))))))))
            {:held {} :report []}
            (program/wanted (:profile/programs p) services))))

(defn start-section-programs!
  "{:held {program-id Running} :report [..]}: start the host programs `p`
   pairs with `services`, reusing the live ones its project's sections hold.
   Host only: nothing is asked of the engine. For a section taken as it runs
   (a claim's adopt), which never goes through `bring-up!`."
  [ctx p services]
  (start-programs! ctx p services (live-programs ctx (profile/project p))))

(defn- stop-programs!
  "Stop the programs only active entry `id` holds, those in `keep` spared.
   Answers one report row per program."
  [ctx id keep]
  (if-let [rn (runner ctx)]
    (mapv (fn [[program-id run]]
            (let [res (port/-halt! rn (:pid run))]
              (cond-> {:program/id program-id :pid (:pid run) :ok? (r/ok? res)}
                (r/err? res) (assoc :error res))))
          (sort-by key (program/release-programs (:active @(:state ctx)) id keep)))
    []))

(defn- execute-once! [{:keys [engine]} p {:keys [action services]}]
  (if (program/programs-only? p)
    ;; no compose project: docker has nothing to release, only programs stop
    (r/ok {:out "" :skipped :no-compose})
    (case action
      :stop (port/-stop! engine p services)
      :down (port/-down! engine p services))))

(def ^:private no-such-service "no such service: ")

(defn unknown-service-name
  "The service compose named in a `no such service: <name>` refusal, nil for
   any other result."
  [res]
  (when (target/unknown-service? res)
    (let [s (str (:stderr res))
          i (str/index-of s no-such-service)]
      (when i
        (first (str/split-lines (str/trim (subs s (+ i (count no-such-service))))))))))

(def ^:private missing-variable-re #"required variable (\S+) is missing a value")

(defn missing-variable
  "The variable compose named in a `required variable <name> is missing a
   value` refusal, nil for any other result."
  [res]
  (when (r/err? res)
    (second (re-find missing-variable-re (str (:stderr res))))))

(defn adopted-section?
  "True when `id` names the section adopt! keeps strays of a project in."
  [id]
  (str/ends-with? (str id) "/adopted"))

(defn- by-name? [{:keys [engine]}]
  (satisfies? port/IContainerControl engine))

(defn- execute-by-name!
  "Run Release `step` on `p` by container name: no compose file is loaded."
  [{:keys [engine]} p {:keys [action services]}]
  (r/map-ok (port/-stop-containers! engine p services action)
            #(assoc % :by :container-name)))

(defn- execute-by-service!
  "Run Release `step` on `p`. A service compose no longer defines (a stale
   snapshot: an adopted section, a file edited since) is dropped and the
   step retried, so one unknown name never keeps the rest running. Answers
   the result, with :unknown [service] when any were dropped."
  [ctx p step]
  (loop [step step dropped []]
    (let [res (execute-once! ctx p step)
          svc (unknown-service-name res)]
      (if (and svc (some #{svc} (:services step)) (< (count dropped) 64))
        (let [left (vec (remove #{svc} (:services step)))]
          (if (empty? left)
            (r/ok {:out "" :skipped :no-services :unknown (conj dropped svc)})
            (recur (assoc step :services left) (conj dropped svc))))
        (cond-> res (and (seq dropped) (r/ok? res)) (update :ok assoc :unknown dropped))))))

(defn- execute!
  "Run Release `step` on `p`. An adopted section is released by container
   name when the engine can: its strays may come from a compose file its
   project does not name, so compose would refuse them as unknown services.
   Any other section goes through compose; when compose cannot load the
   project's files because a variable is unset, the step falls back to
   container names and the answer names the variable under :missing-env, so
   one unset variable never keeps a section running pass after pass.
   Services a live stack run's instances keep alive (`:stacks` in the state,
   hc-6) are spared, so no section release stops a stack's shared service."
  [ctx p step0]
  (let [{id :profile/id :as step}
        (stack-run/spare-stack-held
         step0 (stack/stack-held (into {} (map (fn [[k e]] [k (:plan e)])) (:stacks @(:state ctx)))))]
    (cond-> (if (and (adopted-section? id) (by-name? ctx))
              (execute-by-name! ctx p step)
              (let [res (execute-by-service! ctx p step)
                    var (missing-variable res)]
                (cond
                  (nil? var) res
                  (by-name? ctx) (r/map-ok (execute-by-name! ctx p step) #(assoc % :missing-env var))
                  :else (assoc res :missing-env var
                               :hint (str var " is unset: set it in the project's :project/env")))))
      (not= (:kept step) (:kept step0))
      (r/map-ok #(assoc % :stack-kept (into (sorted-map)
                                            (map (fn [s] [s [[:stack]]]))
                                            (remove (set (:services step)) (:services step0))))))))

(defn- forget [st id]
  (-> st
      (update :active dissoc id)
      (update :current #(when-not (= % id) %))))

(defn- release!
  "Run Release `step`; on success the profile stops the programs it alone holds
   (those in `keep` spared) and leaves the active map. Answers the step with its
   :result."
  ([ctx step] (release! ctx step #{}))
  ([ctx {id :profile/id :as step} keep]
   (let [res (r/bind (lookup ctx id) #(execute! ctx % step))]
     (if (r/ok? res)
       (let [stopped (stop-programs! ctx id keep)]
         (swap! (:state ctx) forget id)
         (cond-> (assoc step :result res)
           (seq stopped) (assoc :programs stopped)))
       (assoc step :result res)))))

(defn- step-report [{:keys [result] :as step}]
  (cond-> (-> step (dissoc :result) (assoc :ok? (r/ok? result)))
    (r/err? result) (assoc :error result)
    (get-in result [:ok :unknown]) (assoc :unknown (get-in result [:ok :unknown]))
    (get-in result [:ok :by]) (assoc :by (get-in result [:ok :by]))
    (get-in result [:ok :stack-kept]) (-> (update :kept (fnil merge (sorted-map)) (get-in result [:ok :stack-kept]))
                                          (update :services #(vec (remove (set (keys (get-in result [:ok :stack-kept]))) %))))
    (or (:missing-env result) (get-in result [:ok :missing-env]))
    (assoc :missing-env (or (:missing-env result) (get-in result [:ok :missing-env])))))

;; ---------------------------------------------------------------------------
;; operations on a Profile

(defn required-closure
  "What `roots` need under the depends_on edges of `graph`
   ({service {dep {:required? bool}}}): {:start [service]} follows only the
   required edges (an edge without :required? is required); {:needs [service]}
   adds the `required: false` dependencies met on the way that are already in
   `running`, together with everything those require in turn (and the running
   optional ones they meet), so release never strands a kept service. What
   :needs adds is waited on and kept, never started. Pure."
  [graph roots running]
  (let [running (set running)
        optional? (fn [[_ e]] (false? (:required? e)))
        walk (fn [seen roots]
               (loop [seen seen optional #{} todo (vec roots)]
                 (if-let [[s & more] (seq todo)]
                   (if (seen s)
                     (recur seen optional (vec more))
                     (let [edges (get graph s)]
                       (recur (conj seen s)
                              (into optional (map key) (filter optional? edges))
                              (into (vec more) (map key) (remove optional? edges)))))
                   [seen optional])))
        [start optional] (walk #{} roots)]
    (loop [kept start optional optional]
      (let [fresh (vec (sort (remove kept (filter running optional))))]
        (if (empty? fresh)
          {:start (vec (sort start)) :needs (vec (sort kept))}
          (let [[kept more] (walk kept fresh)]
            (recur kept more)))))))

(defn- up-plan
  "Result<{:start :needs :pin?}> for bringing `p` up. The engine's closure
   follows every depends_on entry; when the engine also answers the dependency
   graph, the entries marked `required: false` are left out of :start (never
   built or started) and kept in :needs only when already running, with what
   they require. :pin? is true when something was left out, so compose must
   start exactly :start. Without a graph, with no optional edge in the
   closure, or with a graph that disagrees with the closure (a closure service
   it has no entry for, a required dependency outside the closure), :start and
   :needs are the closure and nothing is pinned, as before."
  [ctx p]
  (let [engine (:engine ctx)
        whole (fn [closure] (r/ok {:start closure :needs closure :pin? false}))]
    (r/let-ok [closure (port/-closure engine p)]
      (if-not (satisfies? port/IDependencyGraph engine)
        (whole closure)
        (r/let-ok [graph (port/-dependencies engine p)]
          (let [in-closure (set closure)
                complete? (every? #(contains? graph %) closure)
                optional? (some (fn [s] (some #(false? (:required? %)) (vals (get graph s))))
                                closure)]
            (if-not (and complete? optional?)
              (whole closure)
              (r/let-ok [roots (if (seq (:profile/services p))
                                 (r/ok (:profile/services p))
                                 (port/-listed engine p))
                         running (port/-running engine p)]
                (let [{:keys [start needs]} (required-closure graph (filter in-closure roots) running)]
                  (if-not (and (every? in-closure start) (every? in-closure needs))
                    (whole closure)
                    (r/ok {:start start :needs needs :pin? (not= start closure)})))))))))))

(defn- bring-up!
  "Start `services` of `p`, then the programs paired with them (`carried` are
   live ones to reuse), and track the profile as active. `needs` is the
   depends_on closure of `services`, kept when wider so release spares it.
   `pin?` starts exactly `services` (compose --no-deps), so compose does not
   pull in the optional dependencies the closure left out."
  [ctx p services needs carried pin?]
  (let [id (:profile/id p)]
    (r/let-ok [out (if (program/programs-only? p)
                     (r/ok {:out ""})
                     (port/-up! (:engine ctx) (cond-> p pin? (assoc :profile/no-deps? true)) services))]
      (let [now ((:now ctx))
            {:keys [held report]} (start-programs! ctx p services carried)
            wider (seq (remove (set services) needs))]
        (swap! (:state ctx) update-in [:active id]
               (fn [a] (cond-> {:profile/id id
                                :project (profile/project p)
                                :services services
                                :profile p
                                :started-at (or (:started-at a) now)
                                :last-touch now}
                         wider (assoc :needs (vec needs))
                         (seq held) (assoc :programs held)
                         (seq (:claims a)) (assoc :claims (:claims a)))))
        ;; brought up on purpose: an earlier down's tombstone no longer applies
        (swap! (:state ctx) update :section-tombstones dissoc id)
        (r/ok (cond-> {:profile id :project (profile/project p) :services services :out (:out out)}
                wider (assoc :needs (vec needs))
                (seq report) (assoc :programs report)))))))

(defn up-profile!
  "Bring `p` up alongside whatever is active. Becomes current when nothing is.
   A depends_on entry marked `required: false` is neither built nor started;
   it is only needed when already running. A profile with no compose project
   (`program/up-mode` :programs-only) asks compose nothing: it goes through
   the same bring-up with no service, so only its programs start."
  [ctx p]
  (r/let-ok [mode (program/up-mode p)
             {:keys [start needs pin?]} (if (= :programs-only mode)
                                          (r/ok {:start [] :needs [] :pin? false})
                                          (up-plan ctx p))
             up (bring-up! ctx p (profile/up-services p start) needs
                           (live-programs ctx (profile/project p)) pin?)]
    (swap! (:state ctx) update :current #(or % (:profile/id p)))
    (persist! ctx)
    (r/ok up)))

(defn switch-profile!
  "Make `p` current: release what only the previous current profile needs, then
   bring `p` up. Shared services and the programs `p` wants stay up throughout.
   Optional (`required: false`) dependencies are treated as in `up-profile!`."
  [ctx p]
  (r/let-ok [{:keys [start needs pin?]} (up-plan ctx p)]
    (let [id (:profile/id p)
          project (profile/project p)
          services (profile/up-services p start)
          {:keys [active current]} @(:state ctx)
          carried (live-programs ctx project)
          keep (if (= project (get-in active [current :project]))
                 (into #{} (map :program/id) (program/wanted (:profile/programs p) services))
                 #{})
          released (mapv #(step-report (release! ctx % keep))
                         (plan/switch-releases active current id project needs))
          up (bring-up! ctx p services needs carried pin?)]
      (when (r/ok? up) (swap! (:state ctx) assoc :current id))
      (persist! ctx)
      (r/map-ok up #(assoc % :released released)))))

(defn down-profile!
  "Take `p` down with `action` (:down removes containers, :stop keeps them;
   volumes are never touched). Services and programs another active profile
   needs stay up. The section is tombstoned (`entomb`): it was taken down on
   purpose, so `adopt!` does not take it back over the shared services that
   stayed up for others."
  [ctx p action]
  (let [id (:profile/id p)
        active (:active @(:state ctx))]
    (r/let-ok [services (if-let [a (get active id)]
                          (r/ok (:services a))
                          (if (program/programs-only? p)
                            (r/ok [])
                            (port/-closure (:engine ctx) p)))]
      (let [step (plan/down-release active id (profile/project p) services action)
            res (execute! ctx p step)
            stopped (when (r/ok? res) (stop-programs! ctx id #{}))
            ;; R3-M1: a STOPPED isolated section stays active (its claims, its
            ;; run): stop keeps containers and never ends the run
            keep? (and (= :stop action) (:profile/run p))]
        (when (r/ok? res)
          (if keep?
            (swap! (:state ctx) update-in [:active id] assoc :stopped-at ((:now ctx)))
            (swap! (:state ctx) #(-> % (forget id) (entomb id {:project (profile/project p) :removed (:services step) :now ((:now ctx))})))))
        (persist! ctx)
        (r/map-ok res (fn [o] (cond-> (-> (step-report (assoc step :result res)) (assoc :out (:out o)))
                                (seq stopped) (assoc :programs stopped))))))))

(defn touch!
  "Reset the idle clock of active profile `id`."
  [ctx id]
  (if (active-entry ctx id)
    (let [now ((:now ctx))]
      (swap! (:state ctx) assoc-in [:active id :last-touch] now)
      (persist! ctx)
      (r/ok {:profile id :last-touch now}))
    (r/err :compose/not-active {:profile id})))

(defn touch-all!
  "Reset the idle clock of every active profile, or only those of compose
   project `project` (the configured project id is accepted too)."
  [ctx project]
  (let [compose-name (some->> project
                              (get (get-in ctx [:settings :compose/projects]))
                              target/project-profile
                              profile/project)
        names (set (remove nil? [project compose-name]))
        wanted? (fn [a] (or (nil? project) (contains? names (:project a))))
        ids (vec (sort (for [[id a] (:active @(:state ctx)) :when (wanted? a)] id)))
        now ((:now ctx))]
    (swap! (:state ctx) update :active
           (fn [m] (reduce #(assoc-in %1 [%2 :last-touch] now) m ids)))
    (when (seq ids) (persist! ctx))
    (r/ok {:touched ids :last-touch now})))

(defn- touch-if-active! [ctx p]
  (when (active-entry ctx (:profile/id p)) (touch! ctx (:profile/id p))))

(defn unowned-section?
  "True when active section `id` answers to nobody (friction
   20261122170129-1383e172): no claim, and either its inputs are only assumed
   (an adoption nothing explained) or nothing configured names it (neither a
   preset nor a section of a configured project, e.g. a preset since
   deregistered). Its ownership of the services it holds can be released."
  [ctx id]
  (let [a (active-entry ctx id)
        [pid section?] (str/split (str id) #"/" 2)]
    (boolean (and a (empty? (:claims a))
                  (not (get-in a [:usage :in-use?]))
                  (or (= :assumed (:inputs a))
                      (not (or (configured ctx id)
                               (and section? (get-in ctx [:settings :compose/projects pid])))))))))

(defn forget-sections!
  "Stop tracking active sections `ids` WITHOUT touching their containers or
   programs: their ownership of what they hold is released, so a section that
   recreates those services holds them next. Answers the ids forgotten."
  [ctx ids]
  (let [gone (vec (filter #(active-entry ctx %) ids))]
    (when (seq gone)
      (swap! (:state ctx) #(reduce forget % gone))
      (persist! ctx))
    gone))

(defn ps-profile
  "Result<{:profile :needs :running}> for `p`; touches it when active. A
   profile with no compose project needs and runs no service."
  [ctx p]
  (r/let-ok [needs (if (program/programs-only? p) (r/ok []) (port/-closure (:engine ctx) p))
             running (if (program/programs-only? p) (r/ok #{}) (port/-running (:engine ctx) p))]
    (touch-if-active! ctx p)
    (r/ok {:profile (:profile/id p) :project (profile/project p) :needs needs
           :running (vec (filter (set running) needs))})))

(defn logs-profile
  "Result<{:out}>: the last `tail` log lines of `p`; touches it when active.
   A profile with no compose project has no container log to read and asks
   docker nothing: :compose/programs-only (its programs log under the log dir)."
  [ctx p tail]
  (if (program/programs-only? p)
    (r/err :compose/programs-only
           {:profile (:profile/id p) :verb :logs
            :hint "no compose project, so no container logs; its programs log to files under :compose/log-dir"})
    (r/let-ok [out (port/-logs (:engine ctx) p (or (:profile/services p) []) tail)]
      (touch-if-active! ctx p)
      (r/ok out))))

;; ---------------------------------------------------------------------------
;; the same by preset or active id

(defn up! [ctx id] (r/bind (lookup ctx id) #(up-profile! ctx %)))
(defn switch! [ctx id] (r/bind (lookup ctx id) #(switch-profile! ctx %)))
(defn down! [ctx id action] (r/bind (lookup ctx id) #(down-profile! ctx % action)))
(defn ps [ctx id] (r/bind (lookup ctx id) #(ps-profile ctx %)))
(defn logs [ctx id tail] (r/bind (lookup ctx id) #(logs-profile ctx % tail)))

;; ---------------------------------------------------------------------------
;; reaper

(defn reconcile!
  "Forget active profiles none of whose services still run (taken down outside
   the addon), stopping the programs they alone hold. Answers the forgotten ids.
   An isolated run's section (`:profile/run`) is never forgotten here: after a
   docker or host restart its containers are stopped, not gone, and its
   claims (wave claims included) must survive; such a section is left to the
   TTL reaper and its claims (FUN-D R2-B1)."
  [ctx]
  (let [dropped (vec (for [[id a] (:active @(:state ctx))
                           :when (not (get-in a [:profile :profile/run]))
                           :when (not (program/programs-only? (:profile a)))
                           :let [running (r/bind (lookup ctx id) #(port/-running (:engine ctx) %))]
                           :when (and (r/ok? running) (not-any? (:ok running) (:services a)))]
                       id))]
    (when (seq dropped)
      (doseq [id dropped]
        (stop-programs! ctx id #{})
        (swap! (:state ctx) forget id))
      (persist! ctx))
    dropped))

(defn- reap-step!
  "Release one reaper `step`, answering its report row. A throw is that
   section's error, never the pass's: the other sections are still reaped."
  [ctx step]
  (try
    (step-report (release! ctx step))
    (catch Throwable t
      (assoc step :ok? false :error (r/err :compose/release-threw {:message (str t)})))))

(defn reap!
  "One reaper pass: reconcile, then release every idle profile. Each section
   answers its own row: one that cannot be released (an unset variable, a
   throw) is reported with why and the rest are still reaped."
  [ctx]
  (let [reconciled (reconcile! ctx)
        steps (plan/reap-releases (:settings ctx) ((:now ctx)) (:active @(:state ctx)))
        reaped (mapv #(reap-step! ctx %) steps)]
    (when (seq reaped) (persist! ctx))
    {:reconciled reconciled :reaped reaped}))

(defn- adopt-entry
  ([p services now] (adopt-entry p services services now))
  ([p services needs now]
   (cond-> {:profile/id (:profile/id p) :project (profile/project p) :services (vec services)
            :profile p :started-at now :last-touch now}
     (seq (remove (set services) needs)) (assoc :needs (vec needs)))))

(defn merge-adopted
  "Active entry `old` with the newly adopted strays of entry `e` folded in;
   `e` itself when there is no `old`. Pure.

   The `:profile` snapshot's `:profile/services` follows the merged
   `:services`: logs and ps address a section through that snapshot, so a
   stale one would keep naming the subset adopted first. An entry without
   `:needs` needs exactly its `:services`, so a merged `:needs` starts from
   whichever of the two `old` carries."
  [old e]
  (if old
    (let [services (vec (distinct (into (:services old) (:services e))))]
      (cond-> (assoc old :services services)
        (:profile old) (assoc-in [:profile :profile/services] services)
        (or (:needs old) (:needs e))
        (assoc :needs (vec (distinct (into (or (:needs old) (:services old))
                                           (or (:needs e) (:services e))))))))
    e))

(defn- adopt-presets
  "{:entries [Active] :ended [id]}: the configured presets `adopt-plan` would
   take, and the tombstones it found ended. Reads the engine, writes nothing."
  [ctx now]
  (let [{:keys [engine settings]} ctx
        rows (for [[id p] (sort-by key (:compose/profiles settings))
                   :when (not (active-entry ctx id))
                   ;; no compose project: nothing runs in docker to adopt
                   :when (not (program/programs-only? p))
                   :let [closure (port/-closure engine p)]
                   :when (r/ok? closure)
                   :let [running (port/-running engine p)]
                   :when (r/ok? running)
                   ;; taken down on purpose: what still runs is another section's
                   :let [tomb (get-in @(:state ctx) [:section-tombstones id])
                         over? (boolean (and tomb (tombstone-ended? tomb (:ok closure) (:ok running))))]
                   :when (or (nil? tomb) over?)]
               {:ended (when over? id)
                :entry (when (some (:ok running) (:ok closure))
                         ;; what a holder says it runs from, else assumed
                         (let [{p' :profile assumed? :assumed?} (adopt-profile ctx p)]
                           (cond-> (adopt-entry p' (:ok closure) now)
                             assumed? (assoc :inputs :assumed))))})]
    {:entries (vec (keep :entry rows)) :ended (vec (keep :ended rows))}))

(defn- adopt-strays
  "[Active]: one `<project>/adopted` entry per configured compose project for
   its running services no entry of `active` (nor an earlier stray) accounts
   for. Reads the engine, writes nothing."
  [ctx active now]
  (let [{:keys [engine settings]} ctx
        owned (fn [project taken]
                (into #{} (comp (filter #(= project (:project %))) (mapcat :services))
                      (concat (vals active) taken)))]
    (reduce (fn [taken [_ proj]]
              (let [whole (target/project-profile proj)
                    running (port/-running engine whole)
                    ;; what a live stack run holds is the run's, never a stray
                    held (get (stack/stack-held (into {} (map (fn [[k e]] [k (:plan e)]))
                                                      (:stacks @(:state ctx))))
                              (profile/project whole) #{})
                    unowned (when (r/ok? running)
                              (vec (remove (some-fn (owned (profile/project whole) taken) held)
                                           (:ok running))))]
                (if (seq unowned)
                  (let [closure (port/-closure engine (assoc whole :profile/services unowned))
                        needs (if (r/ok? closure) (:ok closure) unowned)]
                    ;; nothing says which checkout a stray came from
                    (conj taken (assoc (adopt-entry (target/section proj ["adopted"] unowned)
                                                    unowned needs now)
                                       :inputs :assumed)))
                  taken)))
            []
            ;; a project with no compose project has no stray container
            (remove (comp program/programs-only? target/project-profile val)
                    (sort-by key (:compose/projects settings))))))

(defn adopt-plan
  "{:presets [Active] :strays [Active] :ended [id]}: what `adopt!` would take
   charge of now, and the down tombstones it would drop as ended. Asks the
   engine only what runs; changes no state and writes no file (friction
   20261129003439-7de7b951: `adopt dry_run=true` answers this)."
  [ctx]
  (let [now ((:now ctx))
        {:keys [entries ended]} (adopt-presets ctx now)
        active (into (:active @(:state ctx)) (map (juxt :profile/id identity)) entries)]
    {:presets entries :strays (adopt-strays ctx active now) :ended ended}))

(defn adopt-plan-view
  "The rows a dry-run adopt answers: one {:id :services :inputs} per entry of
   `plan` (`adopt-plan`), the presets first."
  [{:keys [presets strays]}]
  (mapv (fn [e] (cond-> {:id (:profile/id e) :project (:project e) :services (:services e)}
                  (:needs e) (assoc :needs (:needs e))
                  (= :assumed (:inputs e)) (assoc :inputs "assumed")))
        (concat presets strays)))

(defn adopt!
  "Take charge, with a fresh idle clock, of what runs without an owner:
   configured presets that are running, and the running services of configured
   compose projects that no active profile accounts for (as section
   `<project>/adopted`, needing their depends_on closure). Configured projects
   that share one compose project adopt each stray once, in id order. A preset
   taken down on purpose is left alone while its tombstone holds (`entomb`).
   Answers the adopted ids. `{:dry-run? true}` answers `adopt-plan` instead
   and changes nothing."
  ([ctx] (adopt! ctx {}))
  ([ctx {:keys [dry-run?]}]
   (let [{:keys [presets strays ended]} (adopt-plan ctx)]
     (if dry-run?
       (into presets strays)
       (let [adopted (into presets strays)]
         (swap! (:state ctx) update :active into (map (juxt :profile/id identity)) presets)
         (when (seq strays)
           (swap! (:state ctx) update :active
                  (fn [active] (reduce (fn [m e] (update m (:profile/id e) merge-adopted e))
                                       active strays))))
         (when (seq ended)
           (swap! (:state ctx) update :section-tombstones #(apply dissoc % ended)))
         (when (or (seq adopted) (seq ended)) (persist! ctx))
         (mapv :profile/id adopted))))))

;; ---------------------------------------------------------------------------
;; reads

(defn program-row
  "What is known of started program `run` right now: alive, and whether its
   nREPL answers. A port the program chose itself is read from its .nrepl-port.
   One whose process is gone is :status :exited, with its exit code when the
   runner kept it and the last lines of its log."
  [ctx run]
  (let [rn (runner ctx)
        alive? (when rn (port/-alive? rn (:pid run)))
        port (or (:nrepl-port run) (when rn (port/-nrepl-port rn (:dir run))))]
    (cond-> (select-keys run [:program/id :pid :kind :log :dir])
      rn (assoc :alive? alive? :status (if alive? :running :exited))
      (and rn (not alive?)) (merge (exit-facts rn run))
      port (assoc :nrepl-port port)
      (and rn port) (assoc :nrepl-ready? (port/-listening? rn port)))))

(defn config-health
  "{project-id {:compose-project name :ok? bool :error ..}}: whether `docker
   compose config` accepts each configured project as configured now (its
   files and env; references rendered, never read). A missing required
   variable, a bad file or an absent overlay shows here."
  [ctx]
  (into (sorted-map)
        (for [[id proj] (get-in ctx [:settings :compose/projects])
              :let [whole (target/project-profile proj)
                    res (if (program/programs-only? whole)
                          (r/ok [])
                          (port/-listed (:engine ctx) whole))]]
          [id (cond-> {:compose-project (profile/project whole) :ok? (r/ok? res)}
                (r/err? res) (assoc :error (select-keys res [:error :exit :stderr])))])))

(defn- claim-ttl-ms
  "The claim TTL `settings` decide, in ms, as `status` shows a claim:
   :compose/claim-ttl-minutes, else the default of `config/defaults`."
  [settings]
  (* 60000 (or (:compose/claim-ttl-minutes settings) (:compose/claim-ttl-minutes config/defaults))))

(defn status
  "Every configured preset and every active section, with activity, reaper
   countdown and the host programs it holds. Up front, :ok? and :config say
   whether compose accepts each configured project now; a row of a project it
   rejects carries :config-ok? false, and an active one :reap-blocked? true,
   since no compose call on that project, the reaper's included, can run."
  [ctx]
  (let [{:keys [settings]} ctx
        {:keys [active current]} @(:state ctx)
        now ((:now ctx))
        health (config-health ctx)
        broken (into {} (for [[id h] health :when (not (:ok? h))] [(:compose-project h) id]))
        row (fn [id p]
              (let [a (get active id)
                    ttl (if a (plan/effective-ttl-ms settings p a) (profile/ttl-ms settings p))
                    bad (get broken (profile/project p))]
                (cond-> {:id id
                         :project (profile/project p)
                         :active? (some? a)
                         :ttl-minutes (quot ttl 60000)
                         :idle-action (profile/idle-action settings p)
                         :activity (vec (sort (profile/activity (merge config/defaults settings) p)))}
                  (:profile/description p) (assoc :description (:profile/description p))
                  ;; an isolated run's section: the run it belongs to
                  (:profile/run p) (assoc :run (:profile/run p))
                  ;; the checkout, files and env NAMES the section runs with (values of *_SRC only)
                  (:profile a) (merge (target/inputs-summary (:profile a)))
                  ;; adopted running with nothing to say how it was started
                  (= :assumed (:inputs a)) (assoc :inputs "assumed")
                  (get-in a [:profile :profile/inputs-from]) (assoc :inputs-from (get-in a [:profile :profile/inputs-from]))
                  bad (assoc :config-ok? false :config-project bad)
                  a (assoc :services (:services a)
                           :idle-seconds (quot (- now (:last-touch a)) 1000)
                           :reap-in-seconds (max 0 (quot (- (+ (:last-touch a) ttl) now) 1000)))
                  (and a bad) (assoc :reap-blocked? true)
                  (seq (:claims a)) (assoc :claims (swarm/claims-view (:claims a) now (claim-ttl-ms settings)))
                  (:orphaned-at a) (assoc :orphaned? true)
                  (:usage a) (assoc :usage (:usage a)
                                    :in-use-via (get-in a [:usage :sources] []))
                  (seq (:programs a)) (assoc :programs (mapv #(program-row ctx (val %))
                                                             (sort-by key (:programs a)))))))]
    (cond-> {:ok? (empty? broken)
             :config health
             :current current
             :projects (vec (sort (keys (:compose/projects settings))))
             :profiles (into (mapv (fn [[id p]] (row id p)) (sort-by key (:compose/profiles settings)))
                             (for [[id a] (sort-by key active)
                                   :when (not (configured ctx id))]
                               (assoc (row id (:profile a)) :section? true)))}
      (seq broken) (assoc :problem (str "compose rejects the config of "
                                        (str/join ", " (sort (vals broken)))
                                        "; every compose call on it fails, the reaper's included (see :config)")))))

(defn programs
  "Result<[row]>: every program the configured projects declare, as it would
   start (kind, command, nREPL port, the services it is paired with) and, when
   it runs, its pid and whether its nREPL answers."
  [ctx]
  (let [rn (runner ctx)]
    (r/ok
     (vec
      (for [[id proj] (sort-by key (get-in ctx [:settings :compose/projects]))
            :let [project (profile/project (target/project-profile proj))
                  live (live-programs ctx project)]
            p (:project/programs proj)
            :let [ready (if rn
                          (r/bind (port/-facts rn (:program/dir p)) #(program/resolved p %))
                          (r/ok p))
                  run (get live (:program/id p))]]
        (cond-> {:project id :program/id (:program/id p) :dir (:program/dir p)
                 :with (vec (:program/with p)) :running? (some? run)}
          (r/ok? ready) (merge (select-keys (:ok ready) [:program/kind :program/command :program/nrepl-port]))
          (r/err? ready) (assoc :error ready)
          run (merge (select-keys (program-row ctx run) [:pid :log :alive? :nrepl-ready?]))))))))

(defn- scope-ids
  "Result<[project-id] | nil> of the `project` param of `targets`: nil for the
   global listing (no param, or the literal \"all\"), else the configured ids
   it names (comma separated). A name that matches no configured project is
   an unknown-project naming what is configured, never a silent empty answer.
   Scoping is what keeps a call from reading a project it was not asked
   about: one unrelated registered project whose files are gone cannot fail
   it."
  [ctx project]
  (let [configured (into (sorted-set) (keys (get-in ctx [:settings :compose/projects])))
        s (some-> project str str/trim)]
    (cond
      (str/blank? s) (r/ok nil)
      (= "all" s) (r/ok nil)
      :else (let [ids (vec (distinct (remove str/blank? (map str/trim (str/split s #"[,+\s]+")))))
                  unknown (remove configured ids)]
              (if (seq unknown)
                (r/err :compose/unknown-project {:project (first unknown)
                                                 :projects (vec unknown)
                                                 :known (vec configured)})
                (r/ok ids))))))

(defn targets
  "Result<[{:project :services :profiles :generated}]>: what can be named as a
   target in each configured compose project, plus the generated paths each
   project declares and whether they are there.

   `project` scopes the listing: nil (and \"all\") keeps the whole-config
   answer it always gave; a name or comma-separated names resolve ONLY those
   projects, so a project registered beside them whose files are gone cannot
   fail the call. Per-project rows are unchanged.

   `:generated` names every :project/generated entry that is missing (the
   resolved path, its generator and the manifest declaring it) so the answer
   itself says what to produce; the path is reported, never created. `:problem`
   carries a project's dir/compose-file preflight result."
  ([ctx] (targets ctx nil))
  ([ctx project]
   (let [engine (:engine ctx)
         read? (:exists? ctx)]
     (r/bind (scope-ids ctx project)
             (fn [only]
               (let [projects (get-in ctx [:settings :compose/projects])
                     rows (if only (select-keys projects only) projects)]
                 (reduce (fn [acc [id proj]]
                           (let [whole (target/project-profile proj)
                                 none? (program/programs-only? whole)
                                 x (r/let-ok [services (if none? (r/ok []) (port/-listed engine whole))
                                              profiles (if none? (r/ok #{}) (port/-profiles engine whole))]
                                     (let [m (when read? (config/project-preflight read? proj))]
                                       (r/ok (cond-> {:project id :always-on services
                                                      :profiles (vec (sort profiles))
                                                      :generated (config/generated-missing read? proj)}
                                               (some? m) (assoc :problem m)))))]
                             (if (r/err? x)
                               (reduced (assoc x :project id))
                               (r/map-ok acc #(conj % (:ok x))))))
                         (r/ok [])
                         (sort-by key rows))))))))

(defn- label-files
  "The compose files docker recorded on a project's containers (`ls`
   ConfigFiles, comma-separated absolute paths)."
  [s]
  (vec (remove str/blank? (map str/trim (str/split (or s "") #",")))))

(defn- configured-files
  "Absolute compose files configured project `proj` runs with: its
   :project/files resolved against its dir, else compose's own defaults (nil)."
  [proj]
  (when-let [fs (seq (:project/files proj))]
    (mapv #(if (str/starts-with? % "/") % (str (str/replace (:project/dir proj) #"/+$" "") "/" %)) fs)))

(defn projects
  "Result<[project]>: every compose project on the host, managed ones marked.
   :label-files are the files docker recorded when its containers were
   created. For a project a configured one runs as, :configured lists those
   with their :files as configured now, and :stale-files the label files
   no configured project of that name uses (a different checkout, an overlay
   since dropped); :files-match? false says the running containers were not
   created from the files configured now."
  [ctx]
  (let [managed (into #{} (map :project) (vals (:active @(:state ctx))))
        by-name (group-by (comp profile/project target/project-profile)
                          (vals (get-in ctx [:settings :compose/projects])))]
    (r/map-ok (port/-projects (:engine ctx))
              (fn [ps]
                (mapv (fn [{nm :name :as row}]
                        (let [labels (label-files (:config-files row))
                              confs (get by-name nm)
                              conf-rows (vec (for [p (sort-by :project/id confs)]
                                               (cond-> {:id (:project/id p)}
                                                 (configured-files p) (assoc :files (configured-files p)))))
                              known (set (mapcat :files conf-rows))
                              explicit? (every? :files conf-rows)
                              stale (when (and (seq confs) explicit?) (vec (remove known labels)))]
                          (cond-> (-> row
                                      (dissoc :config-files)
                                      (assoc :managed? (contains? managed nm) :label-files labels))
                            (seq confs) (assoc :configured conf-rows)
                            (and (seq confs) explicit?)
                            (assoc :stale-files stale
                                   :files-match? (boolean (some #(= (set labels) (set (:files %))) conf-rows))))))
                      ps)))))
