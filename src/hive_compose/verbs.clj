(ns hive-compose.verbs
  "The `compose` tool's verbs as one registered table (card
   20261123235139-11ab9e63). A verb is a map: :verb/name, :verb/help (the line
   `help` answers), :verb/ctx? (false: runs before the addon is initialized)
   and :verb/run, a fn [env params] -> Result where env is {:ctx the addon
   context, :state the addon state as read for this call, :tick! and :reload!
   the addon's own passes}. Parameter coercion is pure (`call-options`,
   `stack-opts`, `test-opts`, `faults-request`, ...); the guards a call runs
   under are named higher-order functions (`guard`, `on-subject`,
   `on-effective`, `on-section`). `hive-compose.addon/dispatch` is lookup,
   call, and the unknown-command error."
  (:require [clojure.string :as str]
            [hive-compose.api :as api]
            [hive-compose.pipeline.build :as build]
            [hive-compose.pipeline.faults :as faults]
            [hive-compose.pipeline.flaky :as flaky]
            [hive-compose.pipeline.isolated :as isolated]
            [hive-compose.pipeline.ops :as ops]
            [hive-compose.pipeline.orphans :as orphans]
            [hive-compose.pipeline.ownership :as ownership]
            [hive-compose.pipeline.restart :as restart]
            [hive-compose.pipeline.stacks :as stacks]
            [hive-compose.pipeline.suites :as suites]
            [hive-compose.pipeline.swarm :as swarm]
            [hive-compose.pipeline.why :as why]
            [hive-compose.promote.build :as build-law]
            [hive-compose.promote.config :as config]
            [hive-compose.promote.env :as env]
            [hive-compose.promote.isolated :as iso-model]
            [hive-compose.promote.profile :as profile]
            [hive-compose.promote.target :as target]
            [hive-compose.schema :as schema]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

;; ---------------------------------------------------------------------------
;; parameters: pure

(defn param
  "Param `k` of `params`, under its string or its keyword key."
  [params k]
  (or (get params k) (get params (keyword k))))

(defn- str-param [params k] (some-> (param params k) str))

(defn flag
  "A boolean param as sent over MCP (true, \"true\"), nil when absent."
  [params k]
  (let [v (param params k)]
    (cond (nil? v) nil
          (string? v) (= "true" (str/lower-case v))
          :else (boolean v))))

(defn call-options
  "The per-call options of `up`/`switch`/`restart`, from the tool params. An
   env value {\"pass\" path} stays a reference, read only when containers are
   created."
  [params]
  {:no-deps? (flag params "no_deps")
   :wait? (flag params "wait")
   ;; a null value forgets that var from what the section remembers
   :env (some->> (param params "env")
                 (into {} (map (fn [[k v]] [(name k) (when (some? v) (env/from-param v))]))))})

(defn checked-options
  "Result<opts>: `opts` when its env is an Env, else why not. The problems
   name the variable and the rule broken, never a value."
  [opts]
  (if-let [problems (some->> (:env opts) target/set-values (schema/explain schema/Env))]
    (r/err :compose/invalid-param {:param "env" :problems problems
                                   :hint "a value is a string or {\"pass\": \"<store path>\"}"})
    (r/ok opts)))

(defn agent-param
  "The claiming agent: `agent`, else the `agent_id` the host stamps on a call."
  [params]
  (some-> (or (param params "agent") (param params "agent_id")) str))

(defn ttl-minutes-param
  "Result<minutes-or-nil>: the `ttl_minutes` of a claim (a JSON integer, or
   digits as text), nil when absent; anything else is an invalid-param."
  [params]
  (let [v (param params "ttl_minutes")]
    (cond
      (nil? v) (r/ok nil)
      (int? v) (r/ok (long v))
      (and (string? v) (re-matches #"\d{1,9}" v)) (r/ok (Long/parseLong v))
      :else (r/err :compose/invalid-param {:param "ttl_minutes" :value v
                                           :hint "a whole number of minutes, at least 1"}))))

(defn claim-opts
  "Result<{:note :ttl-minutes}> of a claim's params."
  [params]
  (r/map-ok (ttl-minutes-param params)
            (fn [t] {:note (str-param params "note") :ttl-minutes t})))

(defn stack-opts
  "The options of `stack-up`/`stack-down`/`stack-status`/`plan` from the tool
   params: stack, run, wait (stack-up waits by default)."
  [params]
  (cond-> {}
    (param params "stack") (assoc :stack (str (param params "stack")))
    (param params "run") (assoc :run (str (param params "run")))
    (some? (flag params "wait")) (assoc :wait? (flag params "wait"))))

(defn test-opts
  "The options of `test` from the tool params: suites, projects (\"X,Y\" or a
   list), run, keep_up, dry_run, wait."
  [params]
  (cond-> {}
    (param params "suites") (assoc :suites (param params "suites"))
    (param params "projects") (assoc :projects (param params "projects"))
    (param params "run") (assoc :run (str (param params "run")))
    (some? (flag params "keep_up")) (assoc :keep-up? (flag params "keep_up"))
    (some? (flag params "dry_run")) (assoc :dry-run? (flag params "dry_run"))
    (some? (flag params "wait")) (assoc :wait? (flag params "wait"))
    (param params "variants") (assoc :variants (param params "variants"))
    (some? (flag params "skip_fails")) (assoc :skip-fails? (flag params "skip_fails"))
    (some? (flag params "all")) (assoc :all? (flag params "all"))
    (str-param params "sha") (assoc :sha (str-param params "sha"))))

(def test-params
  "The params `test-opts` reads; `command-params` \"test\" must equal it
   (addon_test checks), so the API never refuses what `test` reads."
  #{"suites" "projects" "run" "keep_up" "dry_run" "wait" "variants" "skip_fails" "all" "sha"})

(defn faults-request
  "Result<request> of the `faults` command's params: run, op, proxy and toxic
   ({type attributes stream toxicity name}, keys as JSON gives them)."
  [params]
  (let [toxic (param params "toxic")]
    (if (and (some? toxic) (not (map? toxic)))
      (r/err :compose/invalid-param {:param "toxic" :hint "an object {type, attributes, stream, toxicity, name}"})
      (r/ok {:run (str-param params "run")
             :op (str-param params "op")
             :proxy (str-param params "proxy")
             :toxic (when toxic
                      (let [t (into {} (map (fn [[k v]] [(keyword (name k)) v])) toxic)]
                        (cond-> t
                          (map? (:attributes t)) (update :attributes #(into {} (map (fn [[k v]] [(name k) v])) %)))))}))))

(defn flaky-limit
  "The `limit` of `flaky`: a number or digits, at least 1, default 20."
  [params]
  (let [l (param params "limit")]
    (max 1 (cond (number? l) (long l)
                 (and (string? l) (re-matches #"\d+" l)) (Long/parseLong l)
                 :else 20))))

(defn isolated-opts
  "Result<{:run :ports :shared-volumes}> when the call asks for an isolated
   run (isolated=true, or run=<id> on up/switch), else nil."
  [params]
  (let [run (str-param params "run")
        iso? (flag params "isolated")
        shared (param params "shared_volumes")]
    (when (or iso? run)
      (cond
        (and shared (not (sequential? shared)))
        (r/err :compose/invalid-param {:param "shared_volumes" :hint "a list of volume keys"})
        :else
        (let [ports (iso-model/port-policy (param params "ports"))]
          (if (and ports (schema/explain schema/PortPolicy ports))
            (r/err :compose/invalid-param {:param "ports" :problems (schema/explain schema/PortPolicy ports)
                                           :hint "\"strip\" | \"ephemeral\" | \"keep\" | {\"offset\": n} | {\"publish\": {svc {port host}}}"})
            (r/ok (cond-> {}
                    run (assoc :run run)
                    ports (assoc :ports ports)
                    shared (assoc :shared-volumes (mapv str shared))))))))))

(defn- subject-call
  "The section a call names: {:target :id}. With run=<R> it is a section of
   isolated run R, the active entry <id>@R: profile=X run=R names X@R and
   target=T run=R the section T names, @R. up and switch start or join a run
   rather than address one of its sections: they never pass run here."
  [params]
  (let [run (str-param params "run")
        id (str-param params "profile")
        tgt (str-param params "target")]
    (if-not run
      {:target tgt :id id}
      {:target nil
       :id (or (some-> id (iso-model/section-id run))
               (when tgt
                 (let [{:keys [project names]} (target/parse tgt)]
                   (when project (iso-model/section-id (target/section-id project names) run)))))})))

;; ---------------------------------------------------------------------------
;; guards: named higher-order functions

(defn guard
  "Run thunk `f` for call `mode` on `p` under the ownership guard (refused
   while another live section holds what it would recreate, unless
   allow_shared), itself around the orphan guard (refused while a dead
   daemon's processes hold its volumes or ports, unless allow_orphans)."
  [ctx params p mode recreate? f]
  (ownership/guarded ctx p mode recreate? (flag params ownership/override-param)
                     #(orphans/guarded ctx p (flag params orphans/override-param) f)))

(defn on-subject
  "`f` of the section the call names (ops/subject), with the call's env."
  [ctx params f]
  (r/bind (checked-options (call-options params))
          (fn [o]
            (r/bind (ops/subject ctx (assoc (subject-call params) :env (:env o)))
                    #(f (profile/with-call-options % (select-keys o [:env])))))))

(defn on-effective
  "up, switch and restart: `f` [p section opts] of the subject with the
   compose inputs it must run with (remembered call env, holding section),
   see ops/effective-subject. A holder whose checkout is gone was not used:
   the answer says so under :holder-skipped."
  [ctx params f]
  (r/bind (checked-options (call-options params))
          (fn [o]
            (r/bind (ops/effective-subject ctx (assoc (subject-call params) :env (:env o)))
                    (fn [{:keys [profile section holder-skipped]}]
                      (cond-> (f (profile/with-call-options profile (dissoc o :env)) section o)
                        holder-skipped (r/map-ok #(assoc % :holder-skipped holder-skipped))))))))

(defn on-section
  "claim/release: `f` of the section the target names, first as an active
   section id or a preset id."
  [ctx params f]
  (r/bind (ops/section-subject ctx (subject-call params)) f))

(defn announced
  "`res` of an up or switch, with the swarm told about the section's shared
   nREPLs (:announced, when a notice went out)."
  [ctx res]
  (if (r/ok? res)
    (let [n (swarm/announce-up! ctx (get-in res [:ok :profile]))]
      (cond-> res (and n (r/ok? n)) (assoc-in [:ok :announced] true)))
    res))

;; ---------------------------------------------------------------------------
;; handlers: [env params] -> Result

(defn- status [{:keys [ctx state]} _]
  (r/ok (cond-> (merge (assoc (ops/status ctx) :last-pass (:last-pass state))
                       ;; isolated runs (FUN-D): ports, images, config-digest, volumes
                       (let [s (isolated/status ctx)] (when (seq (:runs s)) s)))
          ;; a build outlives a caller's timeout: say what still runs
          (seq (build/running)) (assoc :builds (build/running))
          (:api state) (assoc :api (:api state)))))

(defn- starting
  "up and switch: `start!` [ctx p] under the guards, announced."
  [start!]
  (fn [{:keys [ctx]} params]
    (announced ctx (on-effective ctx params
                                 (fn [p _ _] (guard ctx params p :up false #(start! ctx p)))))))

(defn- up
  "An isolated up (isolated=true, or run=<id>) starts from the same
   effective inputs a plain up would (remembered call env, holding section)
   and only then becomes the run's section <id>@<run>, in its own compose
   project: it is never a holder of the shared project's services, nor the
   other way round. Its run= names the run it starts or joins, so the
   subject is resolved without it."
  [{:keys [ctx] :as env} params]
  (let [base (dissoc params "run" :run)]
    (if-let [iopts (isolated-opts params)]
      (r/bind iopts
              (fn [io]
                (on-effective ctx base
                              (fn [p _ _]
                                (if (flag params "dry_run")
                                  (isolated/plan ctx p io)
                                  (orphans/guarded ctx p (flag params orphans/override-param)
                                                   #(isolated/up! ctx p io)))))))
      (if (flag params "dry_run")
        ;; M4: a plain up has no plan mode; never run it for real
        (r/err :compose/invalid-param {:param "dry_run" :hint "dry_run plans an isolated run: add isolated=true or run=<id>"})
        ((starting ops/up-profile!) env base)))))

(defn- switch [env params]
  (if (isolated-opts params)
    (r/err :compose/invalid-param {:param "run" :hint "an isolated run has no current section: use up run=<id>"})
    ((starting ops/switch-profile!) env params)))

(def ^:private run-kept-hint
  "the run's volumes are kept: up profile=<id> run=<run> revives it on them; down run=<run> volumes=true removes them")

(defn- claim-section
  "A claim on a section: adopt and start use the inputs an up would
   (remembered call env, holding section); the start passes up's guards. A
   claim on an isolated run's section cancels a pending volume removal."
  [ctx params o p0]
  (isolated/cancel-due! ctx (:profile/id p0))
  (let [{:keys [target id]} (subject-call params)]
    (r/let-ok [{p :profile} (ops/effective-subject ctx (ops/claim-call ctx p0 target id))]
      (swarm/claim! ctx p (agent-param params)
                    (assoc o :start! #(guard ctx params p :up false (fn [] (ops/up-profile! ctx p))))))))

(defn- claim [{:keys [ctx]} params]
  (r/bind (claim-opts params)
          (fn [o]
            (let [run (str-param params "run")]
              (cond
                (stacks/claim-run (:target (subject-call params)))
                (stacks/claim! ctx (stacks/claim-run (:target (subject-call params))) (agent-param params) o)
                ;; R2-M1: a run marked for volume removal has no section left
                ;; to resolve: the claim keeps its data by run id, first
                (and run (isolated/cancel-run-due! ctx run))
                (r/ok {:run run :mark-cancelled true :hint run-kept-hint})
                :else
                (on-section ctx params #(claim-section ctx params o %)))))))

(defn- release [{:keys [ctx]} params]
  (let [opts {:stop? (flag params "stop")}]
    (if-let [run (stacks/claim-run (:target (subject-call params)))]
      (stacks/release-claim! ctx run (agent-param params) opts)
      (on-section ctx params #(swarm/release-claim! ctx % (agent-param params) opts)))))

(defn- plan [{:keys [ctx]} params]
  ;; only stack-up takes wait: the others never read it (command-params)
  (let [o (dissoc (stack-opts params) :wait?)]
    (config/mark-plan (stacks/plan ctx o) (:settings ctx) (:stack o) (:exists? ctx))))

(defn why-answer
  "What the `why` verb answers of bundle `b` (friction
   20261123124454-26ebcb19): the paths, the summary, the case, the gaps, the
   span path and how many log lines each service has in the bundle files,
   never the logs, traces or markdown themselves (they cost the caller tens
   of thousands of tokens and the files already hold them). Pure."
  [b]
  (cond-> (select-keys b [:why/test-id :why/run :why/summary :why/case :why/files :why/gaps
                          :why/span-path :why/failing-span :why/log-anchor])
    (seq (:why/logs b)) (assoc :why/log-lines (into (sorted-map) (map (fn [[s ls]] [s (count ls)])) (:why/logs b)))))

(defn- why [{:keys [ctx]} params]
  (r/map-ok (why/why! ctx {:test (str-param params "test") :run (str-param params "run")})
            why-answer))

(defn- restart
  "A target is restarted from the live section holding its services (its
   dir, files and env); profile=<id> with a target names that section. A
   recreate's env is remembered by the section it ran from (the holder)."
  [{:keys [ctx]} params]
  ;; restart takes only env of the call options (restart-argv ignores wait
  ;; and no_deps): it reads no key its command-params lacks
  (on-effective ctx (dissoc params "no_deps" "wait" :no_deps :wait)
                (fn [p section o]
                  (let [recreate? (flag params "recreate")
                        res (guard ctx params p :restart recreate? #(restart/restart-profile! ctx p recreate?))]
                    (when (and recreate? (r/ok? res))
                      (ops/remember-call-env! ctx (or section (:profile/id p)) (:env o))
                      ;; recreated from p: an assumed section's inputs are now known
                      (ops/inputs-known! ctx (or section (:profile/id p)) p))
                    res))))

(defn- touch [{:keys [ctx]} params]
  (let [run (str-param params "run")
        {:keys [target id]} (subject-call params)]
    (cond
      ;; R2-M1: a marked run is kept by run id, before any section lookup
      (and run (isolated/cancel-run-due! ctx run))
      (r/ok {:run run :mark-cancelled true :hint run-kept-hint})
      ;; a run= with nothing else never falls through to touching every section
      (and run (nil? id) (nil? target))
      (r/err :compose/unknown-run {:run run :hint "touch run=<id> needs profile= or target= of a section of it"})
      (or target id)
      (on-subject ctx params #(do (isolated/cancel-due! ctx (:profile/id %))
                                  (ops/touch! ctx (:profile/id %))))
      :else (ops/touch-all! ctx (str-param params "project")))))

(defn- down
  "down run=<id> alone takes the whole isolated run down (volumes=true also
   removes the volumes it created); otherwise the named section. The run's
   LAST section taken down ends the run, its volumes kept and unmarked (N1:
   only volumes=true removes them)."
  [{:keys [ctx]} params]
  (let [run (str-param params "run")]
    (cond
      (and run (nil? (:id (subject-call params))))
      (isolated/down-run! ctx run (boolean (flag params "volumes"))
                          {:agent (agent-param params)
                           :allow-shared? (boolean (flag params ownership/override-param))})
      (flag params "volumes")
      (r/err :compose/invalid-param {:param "volumes" :hint "volumes=true needs run=<id> alone (an isolated run)"})
      :else
      (on-subject ctx params
                  (fn [p] (r/map-ok (ops/down-profile! ctx p :down)
                                    (fn [res] (if-let [row (isolated/end-if-empty! ctx (:profile/id p))]
                                                (assoc res :run-ended row)
                                                res))))))))

(defn- on-subject-verb
  "A verb that runs `f` [ctx p] on the section the call names."
  [f]
  (fn [{:keys [ctx]} params] (on-subject ctx params #(f ctx %))))

(defn- with-ctx
  "A verb that runs `f` [ctx] or, with `opts-of`, [ctx (opts-of params)]."
  ([f] (fn [{:keys [ctx]} _] (f ctx)))
  ([f opts-of] (fn [{:keys [ctx]} params] (f ctx (opts-of params)))))

(declare command-help)

;; stack-up/stack-down/claim/release and the reaper's stacks/reap! take the
;; one stack lock of ctx's state (stacks/serialized): never concurrent
(def verbs
  "Every verb, in the order `help` lists them."
  [{:verb/name "help" :verb/ctx? false
    :verb/help (str "this list. Every command refuses a param it does not take (did-you-mean names the nearest; "
                    ":compose/strict-params :warn answers with :warnings instead) and accepts the host keys: "
                    (api/host-params-line))
    :verb/run (fn [_ _] (r/ok {:commands command-help}))}
   {:verb/name "status"
    :verb/help "active sections: services, idle time, reaper countdown, host programs"
    :verb/run status}
   {:verb/name "targets"
    :verb/help "what each configured project offers as a target: services, native profiles and the generated paths it declares but lacks. project=A,B scopes the listing to those projects (default every configured one); a scoped call never reads a project it was not asked about, so an unrelated registered project whose files are gone cannot fail it"
    :verb/run (with-ctx ops/targets #(str-param % "project"))}
   {:verb/name "programs"
    :verb/help "host programs each project declares, how each starts, whether its nREPL answers"
    :verb/run (with-ctx ops/programs)}
   {:verb/name "up"
    :verb/help "start a section alongside the others; refused while processes of a dead docker daemon hold its volumes or ports. target|profile; no_deps (only the named services), wait (until healthy), env {VAR value | VAR {\"pass\": path}}, allow_orphans (go ahead anyway); refused when another live section holds a service it would recreate (other compose files, dir or env), naming the section and its agents, unless allow_shared"
    :verb/run up}
   {:verb/name "switch"
    :verb/help "make a section current, stopping what only the previous one needed. same params as up"
    :verb/run switch}
   {:verb/name "down"
    :verb/help "remove a section's containers (never volumes), keeping what other sections need; :kept names those and :note says when nothing was removed. target|profile"
    :verb/run down}
   {:verb/name "stop"
    :verb/help "stop a section's containers, keeping what other sections need; :kept names those and :note says when nothing was stopped. target|profile"
    ;; R3-M1: stop keeps containers; an isolated section stays active and
    ;; its run is never ended by a stop
    :verb/run (on-subject-verb #(ops/down-profile! %1 %2 :stop))}
   {:verb/name "restart"
    :verb/help "restart a section's services in place even when other sections need them; recreate=true recreates the containers (never their depends_on), refused when another live section holds one of them unless allow_shared. A target runs from the section holding its services (its dir, files and env); a recreate's env is remembered by that WHOLE section, so its other services that read a var get it at their next up. target|profile; env; allow_orphans; allow_shared"
    :verb/run restart}
   {:verb/name "build"
    :verb/help "build a section's images with the section's effective compose inputs (the dir, files and env an up of it runs with; a target runs from the section holding its services) under its compose project name, so the tags are the ones the project's containers run (<project>-<service> or the service's image:), never <checkout-dir>-<service>. Creates, recreates and stops no container itself, but compose's up recreates a container whose image changed: the next up (also a claim start or a reaper re-up) of any section holding a rebuilt service recreates it with the new image. :running-old-image names those sections with their agents (only services whose image id the build changed); an up by a section that is not the only holder of such a service is refused (held-by-another-section, reason image-changed) unless allow_shared; a live isolated run that pinned the old id refuses new joins with image-changed. An isolated run's section never builds. Builds of one compose project run one at a time (a second call is refused with build-busy; status lists running builds). target|profile; services=a,b (default every service of the section's closure that declares build:; one not in the section is unknown-names, one with no build: invalid-param); no_cache; pull. Answers built [{service image id}], project, dir, duration-ms; a failed build is build-failed with the failing service and the last lines of the build output"
    ;; a build runs with the inputs an up of the section would (its dir,
    ;; files, env and compose project; a target from its holder) and
    ;; creates no container, so no ownership or orphan guard
    :verb/run (fn [{:keys [ctx]} params]
                (on-effective ctx params
                              (fn [p _ _]
                                (build/build! ctx p {:services (build-law/parse-services (param params "services"))
                                                     :no-cache? (flag params "no_cache")
                                                     :pull? (flag params "pull")}))))}
   {:verb/name "touch"
    :verb/help "reset the idle clock. target|profile for one section; none for every active one; project to narrow"
    :verb/run touch}
   {:verb/name "ps"
    :verb/help "what a section needs and which of it runs. target|profile"
    :verb/run (on-subject-verb ops/ps-profile)}
   {:verb/name "logs"
    :verb/help "last log lines of a section. target|profile; tail"
    :verb/run (fn [{:keys [ctx]} params]
                (on-subject ctx params #(ops/logs-profile ctx % (or (some-> (param params "tail") long) 100))))}
   {:verb/name "claim"
    :verb/help "an agent declares it works on a section; on an active or fully running section it only renews or takes it (never starts or recreates a container), else it brings it up through the same guards as up (refused, naming the holder section and its agents, when that would recreate a service another live section holds); the answer names the shared nREPL per module to drive. target (an active section id, a preset id, or services) | profile | target=stack:<run>; agent (default agent_id); note; ttl_minutes (a wave claim, held whether or not the owner stays in the swarm; needs note). Renew before claim TTL"
    :verb/run claim}
   {:verb/name "release"
    :verb/help "an agent gives up its claim (a wave claim too; agent= names whose claim, and any caller may name any agent: there is no auth); with no claim left the section is reaped after the orphan TTL, or now with stop=true. target (an active section id, a preset id, or services) | profile | target=stack:<run>; agent; stop"
    :verb/run release}
   {:verb/name "who"
    :verb/help "per active section: claims (owner, note, wave?, expires-in-seconds), what the last pass saw using it (claims, agents working in its project, new nREPL connections), when it is reaped; per live agent the sections it works in"
    :verb/run (with-ctx swarm/who)}
   {:verb/name "nrepl"
    :verb/help "which shared nREPL drives a module: path (a file or dir) for the closest one, project to filter, none for all; each with advice"
    :verb/run (with-ctx swarm/nrepl (fn [params] {:path (str-param params "path")
                                                  :project (str-param params "project")}))}
   {:verb/name "reap"
    :verb/help "run the idle reaper now (usage pass, then reap)"
    :verb/run (fn [{:keys [tick!]} _] (r/ok (tick!)))}
   {:verb/name "adopt"
    :verb/help "take charge of running containers no section owns (a preset taken down on purpose stays down while what it shared runs for others). dry_run answers would-adopt (each section with its services) and changes no state"
    :verb/run (fn [{:keys [ctx]} params]
                (if (flag params "dry_run")
                  (r/ok {:dry-run true :adopted []
                         :would-adopt (ops/adopt-plan-view (ops/adopt-plan ctx))})
                  (r/ok {:adopted (ops/adopt! ctx)})))}
   {:verb/name "projects"
    :verb/help "every compose project on the host"
    :verb/run (fn [{:keys [ctx]} _]
                (r/map-ok (ops/projects ctx)
                          #(config/mark-projects % (get-in ctx [:settings :compose/projects]) (:exists? ctx))))}
   {:verb/name "flaky"
    :verb/help "test cases ranked by intermittent failure across recorded suite runs, each :flaky, :regression (failing since a named run and sha), :fixed or :stable. suite; project; limit (default 20)"
    :verb/run (fn [{:keys [ctx]} params]
                (flaky/flaky ctx {:suite (str-param params "suite") :project (str-param params "project")}
                             (flaky-limit params)))}
   {:verb/name "faults"
    :verb/help "fault injection on a stack run whose needs go :via :toxiproxy: op add|remove|reset|list (default list); run (run id); proxy (<consumer>.<capability>, see TOXIPROXY_PROXIES); toxic {type latency|timeout|bandwidth|reset_peer|slow_close|limit_data|slicer, attributes {name number}, stream upstream|downstream, toxicity 0..1, name}"
    :verb/run (fn [{:keys [ctx]} params] (r/bind (faults-request params) #(faults/faults! ctx %)))}
   {:verb/name "reload"
    :verb/help "re-read the config"
    :verb/run (fn [{:keys [reload!]} _] (reload!))}
   {:verb/name "stack-up"
    :verb/help "run a stack (:compose/stacks): resolve capabilities, start shared and private instances in order, each waited and health-gated, join them to each consumer's view network hive-<run>-<consumer>, then start the consumers with their wiring env. stack; run (default <stack><6 hex>); wait (default true)"
    :verb/run (with-ctx stacks/stack-up! stack-opts)}
   {:verb/name "stack-down"
    :verb/help "take a stack run down: consumers, view networks, then the instances no other live run or section keeps (never a shared provider's volume, never what ran before the run); the volumes of the run's own consumers and private instances are named under kept-volumes, and volumes=true removes those the run is proven to have created (kept-because says why another stays: not-owned when it has a name: of its own, something else made it, or the run made it but could not label it, older-than-run when an earlier run with this id left it, other-run when a run with this id on another server made it, labels-unknown, age-unknown, docker-refused); volumes=true is refused, and nothing taken down, while another agent claims one of the runs, unless allow_shared; a run still starting is cancelled at once (cancelling names it), its stack-up takes down what it started, and its volumes stay also with volumes=true (volumes-note says so). run, or stack for every run of it"
    :verb/run (with-ctx stacks/stack-down! #(cond-> (dissoc (stack-opts %) :wait?)
                                              (flag % "volumes")
                                              (assoc :volumes? true :agent (agent-param %)
                                                     :allow-shared? (boolean (flag % ownership/override-param)))))}
   {:verb/name "stack-status"
    :verb/help "stack runs with their instances' and consumers' containers now. stack; run"
    :verb/run (with-ctx stacks/stack-status #(dissoc (stack-opts %) :wait?))}
   {:verb/name "plan"
    :verb/help "what stack-up would start, share or find running (terraform-plan style). stack; run"
    :verb/run plan}
   {:verb/name "why"
    :verb/help "explain a failed test: its case, the deepest error span carrying a message (trace store, :compose/tempo-url), the span path from the root, container logs of its run in its time window and the stack plan; written to <state>/runs/<run>/why/<case>.md+.edn. test (case id or suite/project/case); run (default the newest run holding it)"
    :verb/run why}
   {:verb/name "test"
    :verb/help "run the suite x project matrix (:compose/suites): one stack for the union of what the cells need (or the live run named by run), each suite's runner (a container on the projects' view networks, or a host command) with HIVE_RUN_ID, TRACEPARENT and BAGGAGE test.id, JUnit/TAP read from its reports dir; a summary is written to <state>/runs/<run>/summary.edn; down when every cell passed or when no cell ran at all (an error before the first cell), kept up for inspection when one failed (the reaper TTL still applies); a reused run is never taken down. The answer starts with plan {projects, suites, cells, services (containers the stack starts)}. suites=X,Y and/or projects=A,B; with neither (and no run=<live run>) the call is refused, naming what it would run, unless all=true (every suite against every project); run (default test<6 hex>); keep_up (keep a passing stack up); dry_run (plan and runner specs only, nothing starts); wait (default true); variants=a,b (the :suite/variants to run, each a cell <suite>@<variant>, default all; every selected suite that declares variants must declare each named one, else the call is refused; a suite without variants runs once). The variant env is set on the suite RUNNER only: the stack and its consumers are NOT restarted or re-env'd per variant, so a variant that toggles a service's own flag tests nothing; skip_fails (a skipped case fails its cell); sha (the commit under test, stored with every result). exit 0 every cell passed, 1 a test failed, 2 something could not run. A cell passes only when its runner exited 0 and its report parsed: an unparsable report is could-not-run; a container suite, or one that declares :suite/reports-dir or :suite/report-format, must leave a report with at least one case unless :suite/report-required? false. Every case is listed with id, status and time; a could-not-run cell carries :reason and, when known, :service"
    :verb/run (with-ctx suites/test! test-opts)}])

(def command-help
  "One line per command: what it does and the params it reads."
  (apply array-map (mapcat (juxt :verb/name :verb/help) verbs)))

(def commands
  "Every command name, in help order."
  (mapv :verb/name verbs))

(def table
  "{command verb}."
  (into {} (map (juxt :verb/name identity)) verbs))

(defn lookup
  "The verb named `command`, nil when there is none."
  [command]
  (get table command))
