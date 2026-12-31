(ns hive-compose.addon
  "IAddon `hive.compose`. Construction is pure. `initialize!` reads the config
   and profiles file, loads the active map and starts the reaper; `shutdown!`
   stops the reaper. Containers and host programs are never touched by the
   lifecycle itself.

   The reaper is one daemon thread waking every `:compose/tick-seconds`. Its first
   pass adopts running stacks of configured profiles (when `:compose/adopt?`);
   every pass forgets profiles taken down outside the addon and releases the ones
   idle past their TTL.

   Config: see `hive-compose.promote.config`. `:compose/engine` injects an
   IComposeEngine in place of the docker CLI, `:compose/runner` an
   IProgramRunner in place of the host one, `:compose/history` an
   IFlakeHistory in place of the history file, `:compose/resolver` the
   {scheme ISecretBackend} env references are read through in place of `pass`."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [hive-addon.protocol :as addon]
            [hive-compose.adapter.cli :as cli]
            [hive-compose.adapter.host :as host]
            [hive-compose.adapter.suite-runner :as suite-runner]
            [hive-compose.pipeline.data :as data]
            [hive-compose.boundary.files :as files]
            [hive-compose.boundary.history :as history]
            [hive-compose.pipeline.flaky :as flaky]
            [hive-compose.pipeline.isolated :as isolated]
            [hive-compose.pipeline.ops :as ops]
            [hive-compose.pipeline.stacks :as stacks]
            [hive-compose.adapter.tempo :as tempo]
            [hive-compose.promote.config :as config]
            [hive-compose.port :as port]
            [hive-dsl.result :as r]
            [hive-compose.pipeline.swarm :as swarm]
            [hive-compose.adapter.swarm :as swarm-adapter]
            [hive-compose.adapter.procnet :as procnet]
            [hive-compose.adapter.meminfo :as meminfo]
            [hive-compose.adapter.procfs :as procfs]
            [hive-addon.host :as addon-host]
            [hive-compose.api :as api]
            [hive-compose.adapter.http :as http]
            [hive-compose.adapter.exec]
            [hive-compose.verbs :as verbs])
  (:import (java.util.concurrent Executors ScheduledExecutorService ThreadFactory TimeUnit)
           (java.util.concurrent.atomic AtomicBoolean)))

;; SPDX-License-Identifier: MIT

(def addon-id-value "hive.compose")

(defn- now-ms [] (System/currentTimeMillis))

(def default-tempo-url
  "Where `why` reads traces when `:compose/tempo-url` names none: the otel
   provider's Tempo port as published on the host."
  "http://127.0.0.1:3200")

(defn- daemon-scheduler ^ScheduledExecutorService []
  (Executors/newSingleThreadScheduledExecutor
   (reify ThreadFactory
     (newThread [_ runnable]
       (doto (Thread. ^Runnable runnable "hive-compose-reaper")
         (.setDaemon true))))))

;; ---------------------------------------------------------------------------
;; context

(defn- with-includes
  "{:cfg cfg' :includes [{:path :error?}]}: `cfg` with every
   :compose/include entry (a file, or a project directory holding
   .hive-compose.edn) merged in (`config/merge-include`): a project declares
   itself in its own repository (friction 20261123121835-70285201). An entry
   that cannot be read is named under :includes with its :error, never fatal."
  [cfg]
  (let [home (System/getProperty "user.home")
        rows (for [p (:compose/include cfg)
                   :let [path (str/replace (str p) #"^~(?=/|$)" home)]]
               (files/read-include path config/include-file))]
    {:cfg (reduce (fn [c {:keys [block dir]}] (if block (config/merge-include c block dir) c)) cfg rows)
     :includes (mapv #(select-keys % [:path :error]) rows)}))

(defn- build-settings
  "Result<Settings> from merged config `cfg` (its :compose/include files
   merged in, see `with-includes`), reading the profiles file."
  [cfg]
  (let [home (System/getProperty "user.home")
        cfg (:cfg (with-includes cfg))]
    (r/let-ok [file-profiles (files/read-profiles (config/profiles-file cfg home))]
      (config/settings cfg file-profiles home))))

(def ^:private host-declared-config
  "The host's reader of an addon's declared config block (`:addons <id>` in
   config.edn), the same one its init path merges into the config `initialize!`
   receives. Soft-resolved: the published addon never requires hive-mcp, and
   with no host it answers {}."
  (addon-host/soft 'hive-mcp.addons.core/addon-declared-config (constantly {})))

(defn- host-config-file
  "Path of the host config file the declared block is read from at reload:
   `:compose/host-config-file`, else the host's own path
   (hive-mcp.config.io/config-path, a string var), else
   ~/.config/hive-mcp/config.edn."
  [base]
  (or (:compose/host-config-file base)
      (let [v (some-> (addon-host/resolve-var 'hive-mcp.config.io/config-path) deref)]
        (when (string? v) v))
      (str (System/getProperty "user.home") "/.config/hive-mcp/config.edn")))

(defn- file-block
  "{:block m :path p} of the addon block in the host config FILE at `path`
   (`:addons \"hive.compose\"`, {} when absent), or {:error msg :path p} when
   the file is missing or does not read as a map. References are left as
   written (the addon renders them itself)."
  [path]
  (let [res (files/read-host-config path)]
    (if (and (r/ok? res) (map? (:ok res)))
      (let [m (get-in (:ok res) [:addons addon-id-value])]
        {:block (if (map? m) m {}) :path path})
      {:error (if (r/err? res) (str (or (:message res) (:error res))) "not a map") :path path})))

(defn- declared-config
  "{:block m :source s :config-file {..}?}: the addon config block as declared
   NOW and where it came from. `:compose/config-source` (a 0-arity fn, for
   tests and non-MCP hosts) when `base` carries one. Else, with `disk?`
   (reload), the host config FILE read afresh (friction
   20261123121830-71404302: the host keeps the config it loaded in memory, so
   an edit was invisible until `project config reload`); :config-file says
   which file and whether the host's loaded copy differs from it, and a file
   that cannot be read falls back to the host's copy with :config-file :error.
   Else (init) the host's declared-config reader. Anything but a map counts
   as {}."
  ([base] (declared-config base false))
  ([base disk?]
   (let [own (:compose/config-source base)
         host-read (or (:compose/host-declared-config base) #(host-declared-config addon-id-value))
         host (fn [] (let [m (host-read)] (if (map? m) m {})))]
     (cond
       own (let [m (own)] {:block (if (map? m) m {}) :source :config-source})
       disk? (let [{:keys [block error path]} (file-block (host-config-file base))
                   held (host)]
               (if error
                 {:block held :source :host-config :config-file {:path path :error error}}
                 {:block block :source :host-config-file
                  :config-file {:path path :differs-from-host? (not= block held)}}))
       :else (let [m (host-read)]
               {:block (if (map? m) m {})
                :source (if (map? m) :host-config :none)})))))

(defn- merged-config
  "The config the addon runs on: `seed`, then the declared block, then the
   caller's own options. `runtime-config` is what `initialize!` received; the
   host built it by merging the block declared at that time (`declared-then`)
   under its options, so the entries it still holds unchanged from that block
   are dropped and the block declared now takes their place. One function for
   init and reload, so a reload sees exactly what a fresh init would; `disk?`
   (reload) reads the declared block from the host config file itself (see
   `declared-config`)."
  ([seed runtime-config declared-then] (merged-config seed runtime-config declared-then false))
  ([seed runtime-config declared-then disk?]
   (let [base (merge (:addon/config seed) seed (:addon/config runtime-config))
         own (into {} (remove (fn [[k v]] (and (contains? declared-then k)
                                                (= v (get declared-then k)))))
                   runtime-config)
         {:keys [block source config-file]} (declared-config (merge base own) disk?)]
     (cond-> {:cfg (merge base block own)
              :declared block
              :source source}
       config-file (assoc :config-file config-file)))))

(defn- build-ctx
  "The context. Unless `:compose/save!` is injected, every save merges with the
   state file (`files/sync-state!`) and `:sync!` does the same from the reaper,
   so an instance sharing the file through a hot remount loses nothing."
  [cfg settings persisted]
  (let [st (merge {:active {} :current nil} (select-keys persisted [:active :current :stacks :preexisting :section-tombstones :runs :reaper-at]))
        state (atom st)
        base (atom st)
        sync! #(files/sync-state! (:compose/state-file settings) base state)]
    {:engine (or (:compose/engine cfg)
                 (cli/make-engine (merge settings (select-keys cfg [:compose/resolver]))))
     :runner (or (:compose/runner cfg) (host/make-runner cfg))
     ;; hc-8 suites under their hc-16b caps, secrets read at spawn
     :suite-runner (or (:compose/suite-runner cfg)
                       (suite-runner/make-runner (select-keys cfg [:compose/resolver :compose/systemd-scope?])))
     ;; every cell result goes to the flake history (hc-13) ...
     :record-run! (fn [ctx run] (flaky/record-run! ctx run))
     ;; ... and the stack's data lifecycle runs around and between suites (hc-9)
     :data-phase! (fn [ctx run phase] (data/run-phase! ctx run phase))
     :default-resources (:compose/default-resources settings)
     :swarm (or (:compose/swarm cfg) (swarm-adapter/make-swarm))
     :activity (or (:compose/activity-probe cfg) (procnet/make-activity))
     :processes (if (contains? cfg :compose/process-table)
                  (:compose/process-table cfg)
                  (when (get cfg :compose/orphan-guard? true) (procfs/make-process-table)))
     :host-memory (if (contains? cfg :compose/host-memory)
                    (:compose/host-memory cfg)
                    (meminfo/make-host-memory))
     :history (or (:compose/history cfg)
                  (history/file-history (:compose/history-file settings)))
     :settings settings
     ;; the existence port projects/plan preflight configured projects with
     :exists? (or (:compose/exists? cfg) files/path-state)
     :state state
     :faults (atom {})
     :toxiproxy (:compose/toxiproxy cfg)
     :now (or (:compose/now cfg) now-ms)
     :save! (or (:compose/save! cfg) (fn [_] (sync!)))
     :sync! (when-not (:compose/save! cfg) sync!)
     ;; hc-10 why: the trace store the otel provider runs (Tempo on its host port)
     :trace-query (or (:compose/trace-query cfg)
                      (tempo/make-query {:base-url (or (:compose/tempo-url cfg) default-tempo-url)}))
     ;; the state root: :compose/state-dir (legacy :compose/runs-dir, a trailing /runs stripped)
     :state-dir (config/state-dir cfg)
     :note! (:compose/why-note! cfg)}))

;; ---------------------------------------------------------------------------
;; reaper

(defn- reaper-clock!
  "Usage pass `observed`, marked :clock-jump? (with :reaper-prev-at) when it
   cannot be trusted to judge claims, after recording this pass's time.
   R2-M2: a pass far later than the previous one (a clock step, a suspend)
   judges every claim stale: a doubtful pass. R3-M2: the previous pass time
   is PERSISTED (:reaper-at in the state file), so an outage of hive-mcp
   counts as a jump too; a pass with no previous time (a first start, a lost
   state) is doubtful as well: it only records the time."
  [ctx observed]
  (let [now ((:now ctx))
        prev (:reaper-at @(:state ctx))]
    (swap! (:state ctx) assoc :reaper-at now)
    (when-let [save! (:save! ctx)]
      (save! (select-keys @(:state ctx) [:active :current :stacks :preexisting :stack-tombstones
                                         :section-tombstones :runs :reaper-at])))
    (cond-> observed
      (or (nil? prev) (isolated/clock-jump? (:settings ctx) prev now))
      (assoc :clock-jump? true :reaper-prev-at prev))))

(defn- reap-runs!
  "The section reaper's pass `reaped`, with the isolated runs' part of it: an
   isolated run whose last section was just reaped ends, and its own volumes
   go with it (Pedro, 2026-11-23). Step 2 first: volumes whose grace ran out
   on an EARLIER pass (:runs-swept); then the runs ended now (:runs-ended)."
  [ctx reaped observed]
  (let [runs-swept (isolated/sweep-due! ctx observed)
        _ (isolated/note-observed! ctx observed)
        runs-ended (into (isolated/after-reap! ctx (:reaped reaped) observed)
                         (isolated/end-orphans! ctx observed))]
    (cond-> reaped
      (seq runs-ended) (assoc :runs-ended runs-ended)
      (seq runs-swept) (assoc :runs-swept runs-swept))))

(defn tick!
  "One reaper pass on the calling thread: adopt once, then reap. Answers the
   pass, or {:skipped ..} when not active or a pass is running."
  [{:keys [state]}]
  (let [{:keys [ctx ^AtomicBoolean busy adopted?]} @state]
    (cond
      (nil? ctx) {:skipped :not-initialized}
      (not (.compareAndSet busy false true)) {:skipped :busy}
      :else
      (try
        (let [_ (when-let [sync! (:sync! ctx)] (sync!))
              adopted (when (and (not adopted?) (get-in ctx [:settings :compose/adopt?]))
                        (ops/adopt! ctx))
              observed (reaper-clock! ctx (swarm/observe! ctx))
              sections (ops/reap! ctx)
              _ (swarm/announce-reaped! ctx (:reaped sections))
              reaped (reap-runs! ctx sections observed)
              stack-runs (:reaped (stacks/reap! ctx))
              pass (cond-> (assoc reaped :observed observed)
                     (seq adopted) (assoc :adopted adopted)
                     (seq stack-runs) (assoc :stacks-reaped stack-runs))]
          (swap! state assoc :adopted? true :last-pass (assoc pass :at ((:now ctx))))
          pass)
        (catch Throwable t
          (swap! state assoc :last-pass {:at (now-ms) :error (str t)})
          {:error (str t)})
        (finally (.set busy false))))))

;; ---------------------------------------------------------------------------
;; tool

(defn- text-result [x]
  {:content [{:type "text" :text (json/write-str x :escape-slash false)}]})

(defn- result->content [res]
  (if (r/ok? res)
    (text-result (:ok res))
    (assoc (text-result res) :isError true)))

(def ^:private param verbs/param)

(def command-help
  "One line per command: what it does and the params it reads (the verb
   table's :verb/help, `hive-compose.verbs`)."
  verbs/command-help)

(def commands
  "Every command name, in help order."
  verbs/commands)

(def test-params
  "The params `test` reads (`hive-compose.verbs/test-params`)."
  verbs/test-params)

(def test-opts
  "The options `test` reads from the tool params (`hive-compose.verbs/test-opts`)."
  verbs/test-opts)

(declare reload! command-params)

(defn- run-command
  "Result of `command` with `params` on addon `a`, once `dispatch` let the
   params through. Lookup in the verb table (`hive-compose.verbs`), the
   lifecycle check for every verb that needs the context, then the verb's
   handler."
  [a command params]
  (let [st @(:state a)
        verb (verbs/lookup command)]
    (cond
      (and verb (false? (:verb/ctx? verb))) ((:verb/run verb) {:state st} params)
      (nil? (:ctx st)) (r/err :compose/not-initialized {:lifecycle (:lifecycle st)
                                                        :errors (:errors st)})
      (nil? verb) (r/err :compose/unknown-command {:command command :known commands
                                                   :hint "command=help lists what each does"})
      :else ((:verb/run verb) {:ctx (:ctx st) :state st
                               :tick! #(tick! a) :reload! #(reload! a)}
                              params))))

(defn strict-mode
  "`:compose/strict-params` of addon `a`'s running settings (see
   api/strict-modes); :refuse when not initialized or not set."
  [a]
  (let [m (get-in (:ctx @(:state a)) [:settings :compose/strict-params])]
    (if (contains? api/strict-modes m) m :refuse)))

(defn- unselected-test?
  "Whether `test` `params` select nothing: no suites, projects or run, no all."
  [params]
  (not-any? #(some? (param params %)) ["suites" "projects" "run" "all"]))

(defn- with-warnings
  "Result `res` carrying `warnings`: under :warnings of an error or a map
   answer; any other answer becomes {:result answer :warnings ..}."
  [res warnings]
  (cond
    (r/err? res) (assoc res :warnings warnings)
    (map? (:ok res)) (update res :ok assoc :warnings warnings)
    :else (assoc res :ok {:result (:ok res) :warnings warnings})))

(defn dispatch
  "Result of `command` with `params` (the tool's params, string or keyword
   keys) on addon `a`: the one dispatch both transports run, the MCP `compose`
   tool (`tool`) and the control API (`hive-compose.api`). First the one
   unknown-param check (api/unknown-params over `command-params`): under
   :compose/strict-params :refuse (default) a key the command does not take
   refuses the call before anything runs; under :warn the call runs and its
   answer carries :warnings [{:unknown :did-you-mean}]. `test` with an
   unknown key and no selection is refused in both modes: that is the call
   that once ran the whole matrix."
  [a command params]
  (let [known (get command-params command)
        checked (when known (api/unknown-params command known params))]
    (cond
      (or (nil? checked) (r/ok? checked)) (run-command a command params)

      (or (= :refuse (strict-mode a))
          (and (= "test" command) (unselected-test? params)))
      checked

      :else
      (with-warnings (run-command a command params)
        [(select-keys checked [:unknown :did-you-mean :valid :hint])]))))

(def ^:private tool-properties
  "The compose tool's inputSchema properties, one per param."
  {"command" {:type "string" :enum commands}
   "target" {:type "string" :description "[up|switch|down|stop|restart|build|touch|ps|logs] services or native profiles: name, project/name, or a,b"}
   "profile" {:type "string" :description "[up|switch|down|stop|restart|build|touch|ps|logs] preset or active section id"}
   "no_deps" {:type "boolean" :description "[up|switch] start only the named services, not their depends_on (which must already run)"}
   "wait" {:type "boolean" :description "[up|switch|stack-up|test] wait until the started services are healthy (stack-up and test: default true)"}
   "recreate" {:type "boolean" :description "[restart] recreate the containers (up --force-recreate --no-deps) instead of restarting them in place"}
   "allow_orphans" {:type "boolean" :description "[up|switch|restart|claim] go ahead although processes a dead docker daemon left running still hold the section's volumes or ports (refused by default, naming them)"}
   "allow_shared" {:type "boolean" :description "[up|switch|restart|claim|down|stack-down] recreate a service another live section holds (refused by default, naming the holder section and its agents); down run=<id> volumes=true: remove the run's volumes although another agent claims a section of it; stack-down volumes=true: remove the volumes although another agent claims one of the runs"}
   "env" {:type "object" :description "[up|switch|restart|build] extra environment for compose interpolation, e.g. {\"HOST_GATEWAY_IP\": \"192.168.1.5\"}; a value {\"pass\": \"<store path>\"} is read from pass when the containers are created (or, for build, when the build runs: a secret interpolated into a build arg stays in the image history), and shown only as pass:<path>. The section remembers it for later up/restart/reaper passes (status call-env-keys); a null value (\"VAR\": null) forgets VAR (a no-op when not remembered); a reload that changes VAR's declared value forgets it too"}
   "services" {:type "string" :description "[build] the services to build, a,b (default every service of the section's closure that declares build:); each must be in the section and declare build:"}
   "no_cache" {:type "boolean" :description "[build] build without the layer cache (--no-cache)"}
   "pull" {:type "boolean" :description "[build] pull newer base images first (--pull)"}
   "project" {:type "string" :description "[targets] scope the listing to these configured projects (A,B; default every one: a scoped call never reads a project it was not asked about); [touch] with no target: only the sections of this project; [nrepl] only this project's routes; [flaky] only runs against this project"}
   "suite" {:type "string" :description "[flaky] only cases of this suite"}
   "limit" {:type "integer" :description "[flaky] how many ranked cases (default 20)"}
   "agent" {:type "string" :description "[claim|release] the agent claiming; defaults to the caller's agent_id. [down|stack-down] with volumes=true (down: and run=<id>): the caller, whose own claims on the run do not block"}
   "note" {:type "string" :description "[claim] what the agent works on (required with ttl_minutes)"}
   "ttl_minutes" {:type "integer" :description "[claim] make it a WAVE claim: live for this many minutes (at most :compose/claim-max-ttl-minutes, default 480) whether or not the owner (an agent or a coordinator, agent=coordinator:..) stays in the swarm; claim again to move its end, release to end it now"}
   "volumes" {:type "boolean" :description "[stack-down] also remove the named volumes the run is proven to have created for its own consumers and private instances (never a shared provider's, an external one, one with a name: of its own, nor those of a run still starting), refused while another agent claims one of the runs unless allow_shared; every other one, and without it all of them, are named under kept-volumes. [down] with run=<id> alone: also remove the volumes the isolated run created (default false: kept, listed as stale-run-volumes); the reaper does it too when it reaps an isolated run"}
   "stop" {:type "boolean" :description "[release] stop the section now when no claim is left (what other sections need stays up)"}
   "path" {:type "string" :description "[nrepl] a file or directory: answers the shared nREPL that drives it"}
   "tail" {:type "integer" :description "[logs] lines per service (default 100)"}
   "stack" {:type "string" :description "[stack-up|stack-down|stack-status|plan] stack id under :compose/stacks"}
   "test" {:type "string" :description "[why] the failed test: a case id (orders.place_boom_order) or <suite>/<project>/<case>"}
   "run" {:type "string" :description "[stack-up|stack-down|stack-status|plan|faults|why|test] the stack run id, ^[a-z0-9]{3,40}$ (stack-up default <stack><6 hex>, test default test<6 hex>); claim/release a run with target=stack:<run>. [up|down|stop|restart|touch|ps|logs|claim|release] an ISOLATED run: up joins (or starts) run <id> as compose project <project>-<run>; the others address the section <id>@<run>; down run=<id> alone takes the whole run down"}
   "isolated" {:type "boolean" :description "[up] start the section in a new isolated run (a private copy of its compose project under -p <project>-<run>: no container_name, host ports per `ports`, fresh volumes of its own, the shared project's images pinned by id, never built); the answer names the run id"}
   "ports" {:type ["string" "object"] :description "[up] host ports of an isolated run, fixed at its first up: \"strip\" (default, none), \"ephemeral\" (127.0.0.1, docker picks; no HIVE_PORT_<SVC>_<PORT> vars then), \"keep\", {\"offset\": n} (each published port p as p+n), {\"publish\": {svc {port host}}}. status answers the host port per service and container port"}
   "shared_volumes" {:type "array" :description "[up] narrow the preset's :profile/run-shared-volumes: volumes an isolated run borrows from the shared project. BUILD CACHES ONLY (Go build/module cache, Maven repository), never a volume holding state; never removed with the run"}
   "suites" {:type "string" :description "[test] suite ids under :compose/suites, X,Y (default all)"}
   "projects" {:type "string" :description "[test] projects under test, A,B (default every project a selected suite applies to)"}
   "keep_up" {:type "boolean" :description "[test] keep the stack up even when every cell passed (a failed matrix always stays up)"}
   "dry_run" {:type "boolean" :description "[test|adopt] test: answer the matrix, the stack plan and every runner spec; start nothing. adopt: answer what would be adopted; change no state. [up] with isolated/run: plan only, no side effect: the override, ports, pinned images and the memory admission (need-mb, free-mb, verdict, and on refusal which sections would have to stop)"}
   "variants" {:type "string" :description "[test] only these env variants of the suites that declare :suite/variants, a,b (default every variant); each selected suite with variants must declare every named one, else refused; a suite without variants runs once. The variant env reaches the suite RUNNER only, never the stack's consumers (no restart or re-env per variant)"}
   "skip_fails" {:type "boolean" :description "[test] a skipped case fails its cell (the case stays skipped in the report); default each suite's :suite/skip-fails?, else false"}
   "sha" {:type "string" :description "[test] the commit the projects under test were built from, as you name it (a dirty tree too, e.g. 1a2b3c-dirty): stored as run/sha in each result.edn and in the flake history, never checked"}
   "all" {:type "boolean" :description "[test] run the whole matrix (every suite against every project its suites apply to) when neither suites nor projects is given; without it such a call is refused, naming what it would run (dry_run plans it anyway)"}
   "op" {:type "string" :enum ["add" "remove" "reset" "list"] :description "[faults] what to do (default list)"}
   "proxy" {:type "string" :description "[faults] proxy name <consumer>.<capability>"}
   "toxic" {:type "object" :description "[faults] {type, attributes, stream, toxicity, name}: type latency|timeout|bandwidth|reset_peer|slow_close|limit_data|slicer"}})

(def ^:private isolated-runs-help
  "The ISOLATED RUNS paragraph of the tool description (FUN-D)."
  (str "ISOLATED RUNS: up isolated=true (or run=<id> to join one) starts a section as a private copy "
       "of its compose project (-p <project>-<run>, override: no container_name, host ports per ports=, "
       "images of the shared project pinned by id, fresh volumes); several sections of one run share one "
       "project. Every compose call of a run gets HIVE_RUN, HIVE_RUN_PROJECT, HIVE_PORT_OFFSET and "
       "HIVE_PORT_<SERVICE>_<PORT> (none of the latter under ports=ephemeral: unknown before up); a call env "
       "naming one is refused. status answers runs with ports, images, config-digest and volumes. "
       "down run=<id> ends a run keeping its volumes; volumes=true removes only the volumes that run created "
       "(labelled hive.compose.run/hive.compose.base by its override), refused while another agent claims a "
       "section of the run unless allow_shared. When the reaper reaps a run's last section it only MARKS the "
       "volumes for removal after :compose/run-volumes-grace-minutes (default 60, status :stale-run-volumes "
       ":due-at); up run=<id>, a claim or a touch on its sections in that time keeps the data. A run must own "
       "its compose project: a project <project>-<run> that already exists is refused. A BIND mount is shared "
       "with the host and with the shared project (status :binds); an external volume is refused unless named in "
       ":profile/run-shared-volumes. :profile/run-shared-volumes borrows volumes of the shared "
       "project: BUILD CACHES ONLY, never a volume holding state. up dry_run=true answers the memory admission. "))

(defn tool [a]
  {:name "compose"
   :description (str "docker compose sections for local development. Name a TARGET (a service or native compose "
                     "profile of a configured compose project, e.g. target=sisf-web, target=sisf/frontend, "
                     "target=sisf-web,sisf-crm) and exactly that runs, closed over the YAML's depends_on; "
                     "the section's id is <project>/<targets>. Presets from compose-profiles.edn work via profile=ID. "
                     "A section also starts the host PROGRAMS its project pairs with its services (a shadow-cljs "
                     "watch, a JVM): a Clojure directory starts with its nREPL, and up/status answer the port. "
                     "A section keeps alive everything its services depend on, so releasing or reaping another "
                     "section never stops a dependency this one needs; down/stop name what they kept and why. "
                     "restart recycles the named services in place (recreate=true recreates them) even when "
                     "another section needs them, but never recreates (restart recreate=true, or up with other "
                     "compose files, dir or env) a service another live section holds unless allow_shared=true; "
                     "the refusal names that section and the agents owning it. "
                     "up/switch take no_deps (start only the named services, e.g. past a failing migration), "
                     "wait (until healthy) and env. touch with no target resets every active section. "
                     "SWARM: an agent working on an app claims its section (claim target=<section, preset or services> note=..; "
                     "renew within the claim TTL, release when done; claiming an active section never restarts it) "
                     "and gets the shared nREPL per module to drive instead of "
                     "starting its own JVM; nrepl path=<file> answers which port drives that file. The reaper keeps "
                     "a section while it is claimed, agents work in its project or new nREPL connections reach it, "
                     "and stops it when nobody does: after its TTL, or the shorter orphan TTL once its last claim ended. "
                     "A WAVE claim (claim ttl_minutes=.. note=.., up to 8 h, owner may be a coordinator) holds until it ends or is released, even when its owner parks or leaves the swarm. "
                     "BUILD: build target=<project/name>|profile=<id> [services=a,b] [no_cache] [pull] builds the section's images with its effective compose inputs under its compose project name (tags <project>-<service>, never <checkout-dir>-<service>); it recreates nothing itself, but the next up of a section holding a rebuilt service recreates it, so it names those sections and their agents, and an up by a non-sole holder of a rebuilt service is refused unless allow_shared. "
                     "STACKS: stack-up stack=<id> runs a stack of capability consumers (shared deps once, opt-outs private, "
                     "each consumer on its own view network, health-gated); stack-down, stack-status, plan; claim target=stack:<run>. "
                     isolated-runs-help
                     "SUITES: test suites=X,Y projects=A,B runs the suite x project matrix on one union stack and answers per-cell verdicts from exit code and JUnit/TAP; a failed matrix stays up for inspection. "
                     "test with neither suites nor projects is refused unless all=true. "
                     "STRICT PARAMS: a param a command does not take refuses the call before anything runs "
                     "(invalid-param naming unknown, valid and did-you-mean, e.g. suite -> suites); "
                     "the host's own keys are always accepted (" (api/host-params-line) "), and a null value is no param. "
                     "command=help lists every command with its params.")
   :inputSchema {:type "object"
                 :properties tool-properties
                 :required ["command"]}
   :handler (fn [params]
              (result->content (dispatch a (str (param params "command")) params)))})

(def ^:private subject-commands
  "Commands that resolve a section from target or profile (ops/subject)."
  #{"up" "switch" "down" "stop" "restart" "build" "touch" "ps" "logs" "claim" "release"})

(def command-params
  "{command #{param}}: the params each command reads, the one source the
   control API rejects unknown params by and the spec's Req_<command>
   schemas are generated from. Read off the [cmd|..] prefix of each param's
   description in the tool's inputSchema, plus target and profile for the
   commands that resolve a section and agent_id (stamped by the MCP host)
   for claim and release."
  (let [props (dissoc (get-in (tool nil) [:inputSchema :properties]) "command")
        by-desc (apply merge-with into {}
                       (for [[p {:keys [description]}] props
                             [_ cs] (re-seq #"\[([a-z|_-]+)\]" (str description))
                             c (str/split cs #"\|")]
                         {c #{p}}))]
    (into (sorted-map)
          (for [c commands]
            [c (cond-> (get by-desc c #{})
                 (subject-commands c) (into #{"target" "profile"})
                 (#{"claim" "release"} c) (conj "agent_id"))]))))

;; ---------------------------------------------------------------------------
;; lifecycle

(defn- start-api!
  "Serve the control API when `:compose/api` enables it. The bound address
   (or why it failed: the addon still starts) lands in the state's :api, which
   `status` answers; the server itself under :api-server."
  [a cfg]
  (let [{:keys [enabled?] :as acfg} (api/config cfg)]
    (when enabled?
      (let [deps {:dispatch (fn [command params] (dispatch a command params))
                  :commands commands
                  :params command-params
                  :strict (fn [] (strict-mode a))
                  :declared (get-in (tool a) [:inputSchema :properties])
                  :health (fn [] (addon/health a))
                  :spec api/spec-text}
            res (http/start! acfg #(api/route deps %))]
        (if (r/ok? res)
          (swap! (:state a) assoc :api-server (:ok res) :api (select-keys (:ok res) [:host :port :url]))
          ;; the keyword: MCP writes it bare, the API qualifies it, as every category
          (swap! (:state a) assoc :api {:error (:error res) :detail (dissoc res :error)}))))))

(defn- stop-api! [{:keys [state]}]
  (when-let [s (:api-server @state)] (http/stop! s))
  (swap! state dissoc :api-server :api))

(defn- start! [a cfg settings]
  (let [{:keys [state]} a
        persisted (files/load-state (:compose/state-file settings))
        ctx (build-ctx cfg settings (if (r/ok? persisted) (:ok persisted) {}))
        ^ScheduledExecutorService sched (daemon-scheduler)
        tick (:compose/tick-seconds settings)]
    (swap! state assoc :lifecycle :active :cfg cfg :ctx ctx :scheduler sched :adopted? false
           :errors (when (r/err? persisted) [(pr-str persisted)]))
    (.scheduleWithFixedDelay sched
                             ^Runnable (fn []
                                         (try (tick! a)
                                              (catch Throwable t
                                                (swap! state assoc :last-pass {:at (now-ms) :error (str t)}))))
                             (long (or (:compose/initial-delay-ms cfg) 5000))
                             (long (* 1000 tick))
                             TimeUnit/MILLISECONDS)
    (start-api! a cfg)
    {:success? true :errors []
     :metadata (cond-> {:profiles (count (:compose/profiles settings))
                        :active (count (:active @(:state ctx)))
                        :tick-seconds tick}
                 (:api @state) (assoc :api (:api @state)))}))

(defn reload!
  "Re-read the addon config block declared now and the profiles file into the
   running context, keeping the active map; the engine and program runner are
   rebuilt from the new config. Answers Result<report>: :source (where the
   block came from), :profiles and :projects (ids now), :changed (projects,
   profiles and settings that differ, by id or key, never by value),
   :sections (active sections re-based on their changed project: :rebased
   ids, :kept with why) and :not-reloaded (what applies only at the next
   initialize!, and that running containers keep the env they were created
   with until recreated)."
  [{:keys [state seed]}]
  (locking state
    (let [{:keys [runtime-config declared ctx] old-cfg :cfg} @state
          {:keys [cfg source config-file]} (merged-config seed runtime-config declared true)
          api-changed? (not= (api/config old-cfg) (api/config cfg))
          old (:settings ctx)]
      (r/let-ok [settings (build-settings cfg)]
        (let [fresh (build-ctx cfg settings {})
              ctx' (assoc ctx :settings settings :engine (:engine fresh) :runner (:runner fresh))
              diff (config/settings-diff old settings)
              _ (swap! state assoc :cfg cfg :ctx ctx')
              dropped (ops/drop-stale-call-env! ctx' old)
              sections (ops/rebase-sections! ctx' (:compose/projects old))]
          (r/ok (cond-> {:source source
                         :profiles (vec (sort (keys (:compose/profiles settings))))
                         :projects (vec (sort (keys (:compose/projects settings))))
                         :changed diff
                         :sections sections
                         :not-reloaded (cond-> ["env and files of running containers: they apply when the containers are recreated (up after the change, restart recreate=true)"]
                                         api-changed?
                                         (conj "the control API (:compose/api): it is rebound at the next initialize!")
                                         (seq (:restart-required diff))
                                         (conj (str "settings applied at the next initialize!: "
                                                    (str/join ", " (map name (:restart-required diff))))))}
                  ;; which host config file was read, and whether the host's loaded copy differs
                  config-file (assoc :config-file config-file)
                  ;; project-local declarations read (:compose/include), each with its error
                  (seq (:compose/include cfg)) (assoc :includes (:includes (with-includes cfg)))
                  (:differs-from-host? config-file)
                  (assoc :host-config-note "config.edn on disk differs from the copy hive-mcp holds in memory: this reload used the file; other hive-mcp readers see the edit after `project config reload`")
                  (empty? diff) (assoc :note "the declared config matches what was running; nothing changed")
                  ;; {section [var]}: remembered call env whose declared value the reload changed
                  (seq dropped) (assoc :call-env-dropped dropped))))))))

(defn- initialize-addon! [a seed runtime-config]
  (let [{:keys [state]} a]
    (locking state
      (if (= :active (:lifecycle @state))
        {:success? true :already-initialized? true}
        (let [{:keys [cfg declared]} (merged-config seed runtime-config {})
              settings (build-settings cfg)]
          (swap! state assoc :runtime-config runtime-config :declared declared)
          (if (r/err? settings)
            (do (swap! state assoc :lifecycle :error :errors [(pr-str settings)])
                {:success? false :errors [(str "invalid hive.compose config: " (pr-str settings))]})
            (try
              (start! a cfg (:ok settings))
              (catch Exception e
                (swap! state assoc :lifecycle :error :errors [(ex-message e)])
                {:success? false :errors [(ex-message e)]}))))))))

(defn- shutdown-addon! [{:keys [state] :as a}]
  (locking state
    (stop-api! a)
    (when-let [^ScheduledExecutorService sched (:scheduler @state)]
      (.shutdownNow sched))
    (swap! state #(-> % (dissoc :scheduler :ctx) (assoc :lifecycle :stopped))))
  nil)

(defrecord HiveComposeAddon [state seed]
  addon/IAddon
  (addon-id [_] addon-id-value)
  (addon-type [_] :native)
  (capabilities [_] #{:tools :health-reporting :compose})
  (initialize! [this runtime-config] (initialize-addon! this seed runtime-config))
  (shutdown! [this] (shutdown-addon! this))
  (tools [this] [(tool this)])
  (schema-extensions [_] {})
  (health [_]
    (let [{:keys [lifecycle ctx errors]} @state]
      (if (and (= :active lifecycle) ctx)
        (let [v (port/-version (:engine ctx))]
          {:status (if (r/ok? v) :ok :degraded)
           :details (cond-> {:profiles (count (get-in ctx [:settings :compose/profiles]))
                             :active (vec (sort (keys (:active @(:state ctx)))))}
                      (r/ok? v) (assoc :compose-version (:ok v))
                      (r/err? v) (assoc :engine-error v))})
        {:status :down :details {:lifecycle lifecycle :errors errors}})))
  (excluded-tools [_] #{})
  (hooks [this]
    {:compose/touch! (fn [id] (if-let [ctx (:ctx @state)] (ops/touch! ctx id) (r/err :compose/not-initialized)))
     :compose/status (fn [] (some-> (:ctx @state) ops/status))
     :compose/tick! (fn [] (tick! this))
     :compose/claim! (fn [target agent opts]
                       (if-let [ctx (:ctx @state)]
                         (r/bind (ops/subject ctx {:target target}) #(swarm/claim! ctx % agent (or opts {})))
                         (r/err :compose/not-initialized)))
     :compose/release! (fn [target agent opts]
                         (if-let [ctx (:ctx @state)]
                           (r/bind (ops/subject ctx {:target target}) #(swarm/release-claim! ctx % agent (or opts {})))
                           (r/err :compose/not-initialized)))
     :compose/nrepl-for (fn [path]
                          (if-let [ctx (:ctx @state)]
                            (swarm/nrepl ctx {:path path})
                            (r/err :compose/not-initialized)))
     :compose/who (fn [] (if-let [ctx (:ctx @state)] (swarm/who ctx) (r/err :compose/not-initialized)))
     ;; hc-8's suite runner records each run result here (see pipeline.flaky).
     :compose/record-run! (fn [run]
                            (if-let [ctx (:ctx @state)]
                              (flaky/record-run! ctx run)
                              (r/err :compose/not-initialized)))}))

(defn make-addon
  "Uninitialized IAddon. No thread, file or container is touched."
  ([] (make-addon {}))
  ([seed] (->HiveComposeAddon (atom {:lifecycle :new :busy (AtomicBoolean. false)})
                              (or seed {}))))

(defn addon-ctor
  "hive-addon.mount constructor: config -> uninitialized IAddon."
  [config]
  (make-addon config))
