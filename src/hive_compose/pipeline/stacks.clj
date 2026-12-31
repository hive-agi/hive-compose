(ns hive-compose.pipeline.stacks
  "Stack runs over a context (the one `hive-compose.pipeline.ops` takes; its
   engine must satisfy `hive-compose.port/IStackEngine`):

     stack-up!     resolve (hc-3) -> plan (hc-4) -> wiring (hc-5) -> view
                   networks -> instances in start order, each `up --wait`ed
                   and health-gated -> each instance joins its consumers'
                   view networks under its aliases -> consumers, each only
                   once every instance it binds is healthy, on its view
                   network alone, with its wiring env (secrets read at spawn).
     stack-down!   consumers, then the run's view networks (which detaches
                   shared instances from them), then instances in reverse
                   start order releasing only what no other live run, active
                   section, or the world before this run keeps (hc-4
                   instance-release). Volumes only when asked, and only
                   those the run made (pipeline.stack-volumes).
     stack-status  what each run's containers are doing now.
     plan          hc-4 plan-diff of a stack against what runs.
     reap!         takes down idle, unclaimed runs, as the reaper does sections.
     claim!/release-claim!  agents hold a run (`target=stack:<run>`).

   Runs persist under `:stacks {run entry}` in the state, beside `:active`.
   An entry: {:stack/id :run :token :started-at :last-touch :plan StackPlan
   :networks [name] :consumers {consumer {:compose-project :services}}
   :status :up|:partial :claims {agent Claim} :orphaned-at ms}. What ran
   before the runs is global, not per run: `:preexisting {provider-project
   #{service}}` beside `:stacks` (`run/mark-preexisting`,
   `run/reconcile-preexisting`). A run taken down leaves a tombstone
   `:stack-tombstones {run {:at :by :reason}}` in the same swap; the state
   merge drops a run only for it (`promote.sync`), compacted after a week.

   stack-up!, stack-down!, reap!, claim! and release-claim! are serialized
   on one lock per state: the monitor of the context's state atom (a
   reloaded context shares the atom, so it shares the lock). Each holds it
   across its plan, its engine IO and its state writes, so no down plans a
   release an up then relies on, and no probe reads a world another stack
   op is changing. Reads (stack-status, plan) take no lock."
  (:require [clojure.string :as str]
            [hive-compose.port :as port]
            [hive-compose.promote.capability :as capability]
            [hive-compose.promote.config :as config]
            [hive-compose.promote.plan :as plan]
            [hive-compose.promote.resources :as resources]
            [hive-compose.promote.stack :as stack]
            [hive-compose.promote.stack-run :as run]
            [hive-compose.promote.swarm :as sw]
            [hive-compose.promote.sync :as sync]
            [hive-compose.promote.target :as target]
            [hive-compose.promote.wiring :as wiring]
            [hive-compose.schema :as schema]
            [hive-dsl.result :as r]
            [malli.core :as m]
            [hive-compose.promote.hostports :as hostports]
            [hive-compose.pipeline.stack-volumes :as stack-volumes])
  (:import (java.security SecureRandom)))

;; SPDX-License-Identifier: MIT

(def claim-prefix "stack:")

(def default-claim-ttl-minutes
  "Length a claim holds when the settings name no :compose/claim-ttl-minutes:
   the default `hive-compose.promote.config/defaults` carries, read from
   there, never a second literal to drift from it."
  (:compose/claim-ttl-minutes config/defaults))

(defn claim-ttl-ms
  "The claim TTL `settings` decide, in milliseconds: :compose/claim-ttl-minutes,
   else `default-claim-ttl-minutes`. ONE reading, shared by claim!,
   claim-exclusive!, the reaper's idle test and what stack-status shows, so
   none of them can disagree about when a claim is live."
  [settings]
  (* 60000 (or (:compose/claim-ttl-minutes settings) default-claim-ttl-minutes)))

(m/=> claim-ttl-ms [:=> [:cat :map] :int])


(defn- persist! [{:keys [state save!]}]
  (when save! (save! (select-keys @state [:active :current :stacks :preexisting :stack-tombstones :section-tombstones]))))

(defn- now [ctx] ((:now ctx)))

(defn- stacks [ctx] (:stacks @(:state ctx) {}))

(defn- plans-of
  "{run StackPlan} of every run recorded in state value `st`."
  [st]
  (into {} (map (fn [[k e]] [k (:plan e)])) (:stacks st)))

(defn- live-plans
  "{run StackPlan} of every recorded run."
  [ctx]
  (plans-of @(:state ctx)))

(defmacro ^:private serialized
  "`body` holding the stack lock of `ctx`: the monitor of its state atom, one
   per state, reentrant (reap! and release-claim! call stack-down!)."
  [ctx & body]
  `(locking (:state ~ctx) ~@body))

(defn- random-hex []
  (let [b (byte-array 3)]
    (.nextBytes (SecureRandom.) b)
    (apply str (map #(format "%02x" (bit-and % 0xff)) b))))

(defn- stack-engine
  "Result<engine> when the context's engine can run stacks."
  [ctx]
  (let [e (:engine ctx)]
    (if (satisfies? port/IStackEngine e)
      (r/ok e)
      (r/err :compose/stacks-unsupported {:hint "the engine has no IStackEngine (networks, labelled projects)"}))))

(defn- all-ok
  "Result<[v]>: `f` over `xs` in order, stopping at the first error."
  [f xs]
  (reduce (fn [acc x] (let [y (f x)] (if (r/err? y) (reduced y) (r/map-ok acc #(conj % (:ok y))))))
          (r/ok []) xs))

(defn- stack-config [ctx stack-id]
  (if-let [s (get-in ctx [:settings :compose/stacks stack-id])]
    (r/ok s)
    (r/err :compose/unknown-stack {:stack stack-id
                                   :known (vec (sort (keys (get-in ctx [:settings :compose/stacks]))))})))

(defn- project-of [ctx project-id]
  (get-in ctx [:settings :compose/projects project-id]))

;; ---------------------------------------------------------------------------
;; health

(defn project-health
  "Result<{service {:state :health}}> of the containers of compose project
   `cp`, found by compose's own label (no compose file loaded)."
  [engine cp]
  (r/map-ok (port/-running-labelled engine {"com.docker.compose.project" cp})
            (fn [rows] (into (sorted-map) (map (fn [c] [(:service c) (select-keys c [:state :health])])) rows))))

(defn- gate
  "Result<ip>: ok when every service of instance plan `ip` is ready now, else
   :compose/instance-not-ready naming the instance (and `consumer`, waiting)."
  [engine ip consumer]
  (r/let-ok [h (project-health engine (:instance/compose-project ip))]
    (let [bad (run/not-ready h (:instance/services ip))]
      (if (empty? bad)
        (r/ok ip)
        (r/err :compose/instance-not-ready
               (cond-> {:instance (:instance/id ip) :compose-project (:instance/compose-project ip)
                        :not-ready bad}
                 consumer (assoc :consumer consumer)))))))

;; ---------------------------------------------------------------------------
;; planning against the engine

(defn- with-needs
  "Result<StackPlan> with every instance's depends_on closure
   (`:instance/needs`, hc-4 `stack/with-needs`), read from its provider
   project's own files, whatever -p the instance runs under."
  [engine settings sp]
  (r/map-ok
   (all-ok (fn [[_ ip]]
             (let [proj (get-in settings [:compose/projects (:instance/provider ip)])
                   p (assoc (target/project-profile proj) :profile/services [(:instance/service ip)])]
               (r/map-ok (port/-closure engine p)
                         (fn [c] [[(:instance/compose-project ip) (:instance/service ip)] (vec c)]))))
           (:stack/instances sp))
   (fn [rows] (stack/with-needs sp (into {} rows)))))

(defn- running-footprints
  "Result<{compose-project #{service}}>: what of each shared instance's
   footprint runs now, by the compose project it runs under (its provider's).
   Only the probe; what counts as preexisting is decided in
   `run/mark-preexisting`, against the state current at the swap."
  [engine settings sp]
  (r/map-ok
   (all-ok (fn [[_ ip]]
             (if (:instance/share? ip)
               (let [proj (get-in settings [:compose/projects (:instance/provider ip)])]
                 (r/map-ok (port/-running engine (target/project-profile proj))
                           (fn [up] [(:instance/compose-project ip)
                                     (into (sorted-set) (filter (set up))
                                           (map second (stack/instance-footprint ip)))])))
               (r/ok nil)))
           (:stack/instances sp))
   #(apply merge-with into {} (keep (fn [[k v]] (when (seq v) {k v})) %))))

(defn- section-held
  "{compose-project #{service}} the active sections hold (promote.plan footprint)."
  [ctx]
  (reduce (fn [m [_ a]] (update m (:project a) (fnil into #{}) (plan/footprint a)))
          {} (:active @(:state ctx))))

(defn resolve-plan
  "Result<{:resolution :plan :wirings :budget}> of stack `stack-id` for run
   `run-id`: resolution (hc-3), StackPlan (hc-4), Wirings (hc-5) and the
   capped-memory Budget (hc-16a). Pure, no engine.
   `extra` ({consumer Needs}, optional) adds consumers that run no containers
   of their own, such as a suite `suite:<id>` (hc-8): they are resolved,
   wired and budgeted, and the stack never starts them. nil or empty
   changes nothing."
  ([ctx stack-id run-id] (resolve-plan ctx stack-id run-id nil))
  ([ctx stack-id run-id extra]
   (let [settings (:settings ctx)
         projects (:compose/projects settings)]
     (r/let-ok [s (stack-config ctx stack-id)
                ;; a stack's own needs (otel, ...) are needs of every container
                ;; consumer in it, shared: one instance joins each view network.
                ;; Built as capability/resolve-stack builds it, so the budget
                ;; (hc-16a) sees the same Need :resources.
                needs (capability/consumer-needs projects (:stack/consumers s)
                                                 (cond-> (merge-with merge (run/stack-needs-per-consumer s) extra)
                                                   (seq (:stack/needs s))
                                                   (update (capability/stack-consumer s) merge (:stack/needs s))))
                res (capability/resolve-needs projects needs)
                sp (stack/stack-plan settings res run-id {:stack stack-id})
                ws (wiring/wirings settings res run-id (run/otlp-envs res run-id))]
       (r/ok {:resolution res :plan sp :wirings ws
              :budget (resources/budget settings s needs res)})))))

;; ---------------------------------------------------------------------------
;; resource caps (hc-16a)

(defn mem-available
  "MemAvailable in bytes from the context's IHostMemory, nil when there is
   none or it cannot be read (admission then checks the budgets alone)."
  [ctx]
  (when-let [m (:host-memory ctx)]
    (when (satisfies? port/IHostMemory m)
      (let [x (port/-mem-available m)] (when (r/ok? x) (:ok x))))))

(defn- running-instances
  "Ids of the shared instances of `sp` already up: held by another live run,
   or whose answering service runs now in its compose project (`running`,
   {compose-project #{service}} from `running-footprints`). They take no new
   host memory."
  [ctx sp running]
  (let [held (set (for [[_ other] (live-plans ctx)
                        [iid ip] (:stack/instances other)
                        :when (:instance/share? ip)]
                    iid))]
    (set (for [[iid ip] (:stack/instances sp)
               :when (:instance/share? ip)
               :when (or (held iid)
                         (contains? (get running (:instance/compose-project ip) #{})
                                    (:instance/service ip)))]
           iid))))

(defn others-mem
  "What :compose/budget is already spent on besides `budget` (this stack's):
   the capped memory (closures included) of every live run's instances.

   A SHARED instance is one container whoever binds it, so it is keyed by
   its id, counted once at the largest cap any run gives it, and for one
   this stack binds too only what the live runs give it beyond this stack's
   own count. A PRIVATE instance is a container per run: its id
   (`<provider>/<cap>@<consumer>`) carries no run, so it is keyed by its
   compose project and always adds; two runs of one stack sum, they never
   collapse into one. A run recorded before runs carried :budget counts 0."
  [ctx budget]
  (let [mine   (:budget/instances budget)
        key-of (fn [iid ip] (if (:instance/share? ip) iid [:private (:instance/compose-project ip) iid]))
        live   (reduce (fn [m [k c]] (update m k (fnil max 0) (resources/inst-mem c)))
                       {}
                       (for [[_ e] (stacks ctx)
                             [iid ip] (get-in e [:plan :stack/instances])]
                         [(key-of iid ip) (get-in e [:budget :budget/instances iid] {})]))]
    (reduce + 0 (for [[k m] live]
                  (if-let [c (when (string? k) (get mine k))]
                    (max 0 (- m (resources/inst-mem c)))
                    m)))))

(defn admit
  "Result<Budget>: `budget` admitted against :stack/budget, :compose/budget
   (host-wide: every live run's capped memory plus this stack's) and the
   host's MemAvailable minus :compose/host-reserve, the instances in
   `running` (ids) counting as already paid; else :compose/over-budget."
  [ctx stack-id budget running]
  (resources/admit budget
                   (resources/limits (:settings ctx)
                                     (get-in ctx [:settings :compose/stacks stack-id])
                                     (mem-available ctx))
                   running
                   (others-mem ctx budget)))

(defn- ok-read
  "The Result `thunk` answers when it is ok, else nil; a throw is nil too."
  [thunk]
  (let [x (try (thunk) (catch Throwable _ nil))]
    (when (and x (r/ok? x)) x)))

(defn- instance-bindings
  "The host bindings the services of instance plan `ip` (its closure
   included) publish, nil when there are none or they cannot be read."
  [ctx engine ip]
  (let [proj (project-of ctx (:instance/provider ip))
        svcs (vec (distinct (concat (:instance/services ip) (:instance/needs ip))))
        b (when (and proj (seq svcs))
            (ok-read #(port/-host-bindings engine (target/project-profile proj) svcs)))]
    (when (seq (:ok b)) (:ok b))))

(defn port-conflicts
  "[Conflict] (`promote.hostports/conflicts`) of the instances of `sp` that
   would START (not in `running`, ids already up or held by a live run, which
   hold their own ports): the host ports their services publish that a
   container or process holds now. [] when the engine cannot tell
   (no IHostPorts) or a read failed: the preflight never blocks on its own
   failure. Reads only (friction 20261127233900-75c4a678)."
  [ctx sp running]
  (let [engine (:engine ctx)]
    (if-not (satisfies? port/IHostPorts engine)
      []
      (let [wanted (for [[iid ip] (sort-by key (:stack/instances sp))
                         :when (not (contains? running iid))
                         :let [b (instance-bindings ctx engine ip)]
                         :when b]
                     {:instance iid :bindings b})
            ports (into (sorted-set) (for [{:keys [bindings]} wanted [_ bs] bindings {:keys [port]} bs] port))
            ls (when (seq ports) (ok-read #(port/-listeners engine ports)))]
        (if ls
          (hostports/conflicts wanted (:ok ls))
          [])))))

(defn consumer-mem
  "{consumer bytes} of the container consumers of `sp` whose project declares
   `:project/resources {:mem ..}`: the footprint its containers take, which
   the instance budget never counted (friction 20261123131731-0efefcbd)."
  [ctx sp]
  (into (sorted-map)
        (for [c (keys (:stack/consumers sp))
              :when (run/container-consumer? c)
              :let [m (some-> (project-of ctx (run/consumer-project-id c)) :project/resources :mem
                              resources/parse-mem)]
              :when m]
          [c m])))

(defn- host-pressure-reading
  "{:swap-free :swap-total :load1 :cpus} from the context's host when it
   answers IHostPressure, else nil."
  [ctx]
  (when-let [h (:host-memory ctx)]
    (when (satisfies? port/IHostPressure h)
      (let [x (try (port/-pressure h) (catch Throwable _ nil))]
        (when (and x (r/ok? x)) (:ok x))))))

(defn- swap-problem
  "[{:basis :swap ..}] when swap free is under `min-swap` bytes, else nil."
  [min-swap {:keys [swap-free swap-total]}]
  (when (and min-swap swap-free (pos? (or swap-total 0)) (< swap-free min-swap))
    [{:basis :swap :swap-free swap-free :swap-total swap-total :min-swap-free min-swap}]))

(defn- load-problem
  "[{:basis :load ..}] when the load per cpu is over `max-load`, else nil."
  [max-load {:keys [load1 cpus]}]
  (when (and max-load load1 (pos? (or cpus 0)) (> (/ load1 cpus) max-load))
    [{:basis :load :load1 load1 :cpus cpus :max-load-per-cpu max-load}]))

(defn pressure-problems
  "[{:basis :swap|:load ..}] of reading `p` against `settings`
   (:compose/min-swap-free bytes or \"1g\", :compose/max-load-per-cpu). Pure."
  [settings p]
  (vec (concat (swap-problem (resources/parse-mem (:compose/min-swap-free settings)) p)
               (load-problem (:compose/max-load-per-cpu settings) p))))

(defn- admit-consumers
  "Result<Budget>: `b` (admitted) with the consumers' footprint (`consumer-mem`)
   added to the host demand: refused as :compose/over-budget basis :host when
   instances still to start plus consumers exceed MemAvailable minus
   :compose/host-reserve."
  [ctx b sp running]
  (let [cm (consumer-mem ctx sp)
        lims (resources/limits (:settings ctx) nil (mem-available ctx))
        host (:host lims)
        inst (- (:budget/total-mem b)
                (reduce + 0 (keep (fn [[id c]] (when (contains? (set running) id) (resources/inst-mem c)))
                                  (:budget/instances b))))
        demand (+ inst (reduce + 0 (vals cm)))]
    (if (and host (seq cm) (> demand host))
      (r/err :compose/over-budget
             {:basis :host :limit host :total-mem demand :over (- demand host)
              :consumers cm :available (:available lims) :reserve (:reserve lims)
              :message (str "the stack needs " (resources/human-mem demand) " (instances to start "
                            (resources/human-mem inst) " plus consumers "
                            (resources/human-mem (reduce + 0 (vals cm))) ") but the host has "
                            (resources/human-mem host) " above its reserve")})
      (r/ok b))))

(defn- pressure-line
  "One problem of `pressure-problems` as the refusal message names it."
  [{:keys [basis] :as p}]
  (case basis
    :swap (str "swap free " (resources/human-mem (:swap-free p))
               " of " (resources/human-mem (:swap-total p))
               ", under " (resources/human-mem (:min-swap-free p)))
    :load (str "load " (:load1 p) " on " (:cpus p)
               " cpus, over " (:max-load-per-cpu p) " per cpu")))

(defn- admit-pressure
  "Result<Budget>: `b` when the host's swap and load (`pressure-problems`) are
   within the settings, else :compose/host-pressure naming each problem."
  [ctx b]
  (let [probs (some->> (host-pressure-reading ctx) (pressure-problems (:settings ctx)))]
    (if (seq probs)
      (r/err :compose/host-pressure
             {:pressure probs
              :message (str "the host is under pressure: " (str/join "; " (map pressure-line probs)))
              :hint "wait for the host to calm down, or raise :compose/min-swap-free / :compose/max-load-per-cpu"})
      (r/ok b))))

(defn preflight
  "Result<Budget>: `admit`, the consumers' declared footprint against the
   host (`admit-consumers`), the host's swap and load (`pressure-problems`,
   :compose/host-pressure), then the host-port preflight (`port-conflicts`,
   :compose/host-port-taken naming each port, its holder and the variable
   that moves it), all before anything is recorded or started. `in`:
   {:stack stack-id :budget Budget :plan StackPlan :running #{instance-id}}."
  [ctx {stack-id :stack budget :budget sp :plan running :running}]
  (r/let-ok [b (admit ctx stack-id budget running)
             b (admit-consumers ctx b sp running)
             b (admit-pressure ctx b)]
    (let [found (port-conflicts ctx sp running)]
      (if (seq found) (hostports/refusal found) (r/ok b)))))

(defn- service-facts
  "{service {:image :java-tool-options :mem-limit}} of `services` of the
   provider of `ip`, {} when the engine cannot tell."
  [ctx engine ip services]
  (if (and (seq services) (satisfies? port/IServiceImages engine))
    (let [proj (project-of ctx (:instance/provider ip))
          f (port/-service-facts engine (target/project-profile proj) (vec services))]
      (if (r/ok? f) (:ok f) {}))
    {}))

(defn- private-facts
  "{instance-id {service facts}} of every private instance's closure."
  [ctx engine sp]
  (into {} (for [[iid ip] (:stack/instances sp)
                 :when (not (:instance/share? ip))]
             [iid (service-facts ctx engine ip (distinct (concat (:instance/services ip) (:instance/needs ip))))])))

(defn- instance-caps-overrides
  "{service override} capping planned instance `ip`: a PRIVATE instance gets
   its caps and JVM flag in its stack override; a shared one runs from its
   provider's own files with no override (hc-6), so its caps are summed and
   admitted but not written (writing them would recreate it under the
   consumers already using it)."
  [ctx engine budget ip]
  (if (:instance/share? ip)
    {}
    (let [caps (get-in budget [:budget/instances (:instance/id ip)] {})
          facts (service-facts ctx engine ip (distinct (concat (:instance/services ip) (:instance/needs ip))))]
      (run/instance-overrides (:settings ctx) ip caps facts))))

(defn- consumer-services
  "Result<[service]>: what consumer `c` runs: the services of its section
   target, else every service its project enables, closed over depends_on."
  [engine proj c]
  (let [[_ tgt] (str/split c #"/" 2)
        whole (target/project-profile proj)]
    (r/let-ok [names (if tgt
                       (r/ok (:names (target/parse tgt)))
                       (port/-listed engine whole))]
      (port/-closure engine (assoc whole :profile/services (vec names))))))

;; ---------------------------------------------------------------------------
;; up

(defn- wait-timeout-s [ctx]
  (some-> (get-in ctx [:settings :compose/up-timeout-ms]) (quot 1000) (max 1)))

(defn- record! [ctx run-id f]
  (swap! (:state ctx) update-in [:stacks run-id] f)
  (persist! ctx))

(defn- up-instance!
  "Result<row>: instance `ip` of `run` (`start-run!`'s) up (waited and gated
   when `:wait?`) and joined to each of its consumers' view networks under
   its aliases."
  [ctx engine {:keys [wait? budget] :as run} ip]
  (let [spec (cond-> (run/instance-spec (:settings ctx) ip wait?)
               (not (:instance/share? ip))
               (stack-volumes/labelled engine run (stack/project-compose-name (project-of ctx (:instance/provider ip))))
               (and wait? (wait-timeout-s ctx)) (assoc :wait-timeout-s (wait-timeout-s ctx))
               true (run/with-overrides (instance-caps-overrides ctx engine budget ip)))
        iid (:instance/id ip)]
    (r/let-ok [_ (let [u (port/-up-project! engine spec)]
                   (if (r/err? u)
                     (r/err :compose/instance-unhealthy
                            {:instance iid :compose-project (:project spec)
                             :cause (select-keys u [:error :exit :stderr])})
                     u))
               _ (if wait? (gate engine ip nil) (r/ok ip))
               _ (all-ok (fn [net]
                           (port/-network-connect! engine net
                                                   {:project (:instance/compose-project ip)
                                                    :service (:instance/service ip)}
                                                   (:instance/aliases ip)))
                         (:instance/networks ip))]
      (r/ok {:id iid :compose-project (:instance/compose-project ip)
             :shared? (boolean (:instance/share? ip)) :services (:instance/services ip)
             :networks (:instance/networks ip)}))))

(defn- injected-vars
  "The variables of `w`'s env the stack adds (not the consumer's own env, but
   always HIVE_RUN_ID and the resource attributes): passed into containers."
  [settings consumer w]
  (let [own (set (keys (wiring/consumer-env settings consumer)))]
    (-> (into (sorted-set) (remove own) (keys (:wiring/env w)))
        (conj wiring/run-id-var wiring/resource-attributes-var))))

(defn- up-consumer!
  "Result<row>: consumer `c` of `run` (`start-run!`'s) up once every instance
   it binds is ready."
  [ctx engine {:keys [sp ws wait?] :as run} c]
  (let [settings (:settings ctx)
        cp (get-in sp [:stack/consumers c])
        w (get ws c)
        proj (project-of ctx (run/consumer-project-id c))]
    (r/let-ok [_ (if wait?
                   (all-ok #(gate engine (get-in sp [:stack/instances (:instance %)]) c) (:consumer/attach cp))
                   (r/ok nil))
               all (consumer-services engine proj c)
               ;; hc-4 :consumer/provider-of: what this consumer provides runs
               ;; as its instance (shared or private), never again as the consumer
               services (r/ok (run/without-provided all (map #(get-in sp [:stack/instances %])
                                                            (:consumer/provider-of cp))))
               ;; each compose service is its own OTel service, the consumer a
               ;; resource attribute (friction 20261123121827-2fe9f59b)
               _ (port/-up-project! engine
                                    (-> (run/consumer-spec settings (:stack/run sp) (:stack/id sp) c services w
                                                           (injected-vars settings c w) wait?)
                                        (stack-volumes/labelled engine run (stack/project-compose-name proj))
                                        (run/with-overrides (run/otel-service-overrides c services (:wiring/env w)))))]
      (r/ok {:consumer c :network (:wiring/network w)
             :compose-project (run/consumer-compose-project settings c (:stack/run sp))
             :services services}))))

(defn- pick-run-id
  "Result<rid>: `run-id`, else a fresh `<stack><6 hex>`, when it is a RunId.
   Whether it is free is decided only by `claim-run!`, inside its swap."
  [ctx stack-id run-id]
  (let [rid (or run-id (run/run-id stack-id ((or (:rand-hex ctx) random-hex))))]
    (if (m/validate schema/RunId rid)
      (r/ok rid)
      (r/err :compose/invalid-run {:run rid :problems (schema/explain schema/RunId rid)}))))

(defn- run-exists [rid]
  (r/err :compose/run-exists {:run rid :hint "stack-down run=<id> first, or omit run for a fresh id"}))

(defn- probed-footprints
  "#{[compose-project service]}: the footprints of `sp`'s shared instances,
   what `running-footprints` probed."
  [sp]
  (into #{} (comp (map val) (filter :instance/share?) (mapcat stack/instance-footprint))
        (:stack/instances sp)))

(defn- claim-run!
  "Result<rid>: record run `rid` (`entry`) in ONE swap that first checks the
   id is free (else :compose/run-exists, nothing changed), then reconciles
   the preexistence marks against this run's probe (`running` of the
   `probed` footprints): a mark the probe disproves is dropped
   (`run/reconcile-preexisting`), a world service found running is marked
   (`run/mark-preexisting`), both against the runs recorded at that moment."
  [ctx rid entry running probed held]
  (let [[old _] (swap-vals! (:state ctx)
                            (fn [st]
                              (if (contains? (:stacks st) rid)
                                st
                                (let [runs (plans-of st)]
                                  (-> st
                                      (update :preexisting run/reconcile-preexisting probed running runs rid)
                                      (update :preexisting run/mark-preexisting running runs rid held)
                                      (assoc-in [:stacks rid] entry))))))]
    (if (contains? (:stacks old) rid)
      (run-exists rid)
      (do (persist! ctx) (r/ok rid)))))

(defn- cancelled?
  "True when a stack-down asked run `rid` to stop while it was starting."
  [ctx rid]
  (boolean (get-in @(:state ctx) [:stacks rid :cancel-requested?])))

(defn- step!
  "Run `f` as step `label` of starting run `rid`: recorded as the run's :step
   (stack-status shows it), refused as :compose/stack-up-cancelled when a
   stack-down asked the run to stop."
  [ctx rid label f]
  (if (cancelled? ctx rid)
    (r/err :compose/stack-up-cancelled {:run rid :before label})
    (do (record! ctx rid #(assoc % :step label))
        (f))))

(declare down-run!)

(defn- start-consumer!
  "Result<row>: container consumer `c` of run `rid` up, as step
   `consumer <c>`. Recorded BEFORE its up: a failed up leaves containers that
   stack-down must still remove. `run` is `start-run!`'s."
  [ctx engine {:keys [rid] :as run} c]
  (step! ctx rid (str "consumer " c)
         (fn []
           (record! ctx rid #(assoc-in % [:consumers c]
                                       {:compose-project (run/consumer-compose-project
                                                          (:settings ctx) c rid)}))
           (r/map-ok (up-consumer! ctx engine run c)
                     (fn [row] (record! ctx rid #(assoc-in % [:consumers c]
                                                           (select-keys row [:compose-project :services])))
                       row)))))

(defn- start-run!
  "Result<{:run :stack :instances :consumers :networks}>: the recorded run
   `rid` of `stack-id` (plan `sp`, wirings `ws`) started: its view networks,
   its instances in start order, then its container consumers, each a step
   a stack-down may cancel before it begins."
  [ctx engine {:keys [rid stack-id sp] :as run}]
  (let [consumers (vec (filter run/container-consumer? (keys (:stack/consumers sp))))]
    (r/let-ok [nets (all-ok #(port/-network-create! engine % (stack/labels rid stack-id))
                            (:stack/networks sp))
               instances (all-ok (fn [{:step/keys [id]}]
                                   (step! ctx rid (str "instance " id)
                                          #(up-instance! ctx engine run (get-in sp [:stack/instances id]))))
                                 (filter #(= :instance (:step/kind %)) (:stack/start-order sp)))
               cs (all-ok #(start-consumer! ctx engine run %) consumers)]
      (if (cancelled? ctx rid)
        (r/err :compose/stack-up-cancelled {:run rid :before "done"})
        (r/ok {:run rid :stack stack-id :instances instances :consumers cs
               :networks (mapv :network nets)})))))

(defn- settle-run!
  "The answer of stack-up! for run `rid` from `res`, `start-run!`'s Result:
   ok marks the run :up; a cancel takes down what it started and names the
   volumes that stay; any other error leaves the run :partial for
   stack-down! to release."
  [ctx engine rid res]
  (cond
    (r/ok? res) (do (record! ctx rid #(-> % (assoc :status :up) (dissoc :step))) res)
    (= :compose/stack-up-cancelled (:error res))
    (let [down (down-run! ctx engine rid)]
      (cond-> (merge res {:run rid :message "a stack-down cancelled this stack-up; what it had started was taken down"}
                     (select-keys (:ok down) stack-volumes/said))
        (r/err? down) (assoc :down down :hint (str "taking it down failed; stack-down run=" rid " again"))))
    :else (do (record! ctx rid #(assoc % :status :partial))
              (assoc res :run rid :hint (str "the run is recorded as partial; stack-down run=" rid " releases it")))))

(defn stack-up!
  "Result<{:run :stack :instances [..] :consumers [..] :networks [..]}>: run
   stack `stack` (`opts` {:stack id :run id? :wait? (default true) :claim
   {agent {:seen ms? :note s?}}?}). The run is recorded :starting before
   anything starts, with the :step it is in, so stack-status tells starting
   from failed; a failure midway leaves it :partial and answers an error
   carrying `:run` that stack-down! releases. A stack-down! of the run while
   it starts marks it cancelled and answers at once; the up stops before its
   next step, takes down what it started and answers
   :compose/stack-up-cancelled (friction 20261123131731-0efefcbd). With
   `:claim` the run is recorded already claimed by those agents, in the same
   swap that records it (hc-8 test! holds its run from its first instant).
   Holds the stack lock throughout; a run id already recorded answers
   :compose/run-exists."
  [ctx {stack-id :stack run-id :run wait? :wait? extra :extra claim :claim :or {wait? true}}]
  (serialized ctx
    (r/let-ok [engine (stack-engine ctx)
               rid (pick-run-id ctx stack-id run-id)
               {sp0 :plan ws :wirings budget0 :budget} (resolve-plan ctx stack-id rid extra)
               sp (with-needs engine (:settings ctx) sp0)
               budget (r/ok (resources/with-closure budget0 (:settings ctx) sp (private-facts ctx engine sp)))
               running (running-footprints engine (:settings ctx) sp)
               ;; hc-16a: refused before anything is recorded or started; under
               ;; the stack lock, so no other up is admitted against the same room
               _ (preflight ctx {:stack stack-id :budget budget :plan sp
                                 :running (running-instances ctx sp running)})
               t (r/ok (now ctx))
               ;; on every volume the run creates (`promote.run-volumes`): the
               ;; run id alone may name another run too
               token (r/ok (str (random-uuid)))
               _ (claim-run! ctx rid (cond-> {:stack/id stack-id :run rid :token token :started-at t :last-touch t
                                              :plan sp :budget budget :networks (:stack/networks sp)
                                              :consumers {} :status :starting :step "networks"}
                                       ;; claimed from the moment it is recorded: no
                                       ;; window in which the run is up and unclaimed
                                       (seq claim) (assoc :claims (into {} (for [[a c] claim]
                                                                             [a (merge {:since t :seen t} c)]))))
                             running (probed-footprints sp) (section-held ctx))]
      (settle-run! ctx engine rid
                   (start-run! ctx engine {:rid rid :token token :stack-id stack-id :sp sp :ws ws
                                           :wait? wait? :budget budget})))))

;; ---------------------------------------------------------------------------
;; down

(defn- runs-of
  "Result<[run]>: `run` when given (it must exist), else every run of `stack-id`."
  [ctx {stack-id :stack run-id :run}]
  (let [all (stacks ctx)]
    (cond
      run-id (if (contains? all run-id) (r/ok [run-id]) (r/err :compose/unknown-run {:run run-id :known (vec (sort (keys all)))}))
      stack-id (let [rs (vec (sort (for [[k e] all :when (= stack-id (:stack/id e))] k)))]
                 (if (seq rs) (r/ok rs) (r/err :compose/no-runs {:stack stack-id})))
      :else (r/err :compose/missing-param {:param "stack or run"}))))


(defn- down-consumer! [ctx engine [c {:keys [compose-project]}]]
  (let [proj (project-of ctx (run/consumer-project-id c))]
    (r/map-ok (port/-down-project! engine (cond-> {:project compose-project :all? true}
                                           (:project/dir proj) (assoc :dir (:project/dir proj))
                                           (seq (:project/files proj)) (assoc :files (:project/files proj))))
              (constantly c))))

(defn- release-instance! [ctx engine sp step]
  (let [ip (get-in sp [:stack/instances (:instance step)])
        spec (run/instance-spec (:settings ctx) ip false)]
    (cond
      (run/whole-project? ip step)
      (r/map-ok (port/-down-project! engine (assoc spec :all? true)) (constantly step))
      (seq (:services step))
      (r/map-ok (port/-down-project! engine (assoc (dissoc spec :labels) :services (:services step)))
                (constantly step))
      :else (r/ok step))))

(def ^:private tombstone-writer
  "Who a tombstone names: this JVM, so a tombstone read back from the state
   file says which process took the run down."
  (str "hive-compose pid " (.pid (java.lang.ProcessHandle/current))))

(defn- down-run!
  "Result<report>: run `rid` taken down: its release planned against the
   state, the IO done and the entry dropped. Called under the stack lock
   (stack-down!), so no up records itself between the plan and the IO.
   `volumes?` also removes the volumes the run is proven to have created
   (`stack-volumes/release!`); the report names every other one under
   :kept-volumes. A down that fails removes none."
  ([ctx engine rid] (down-run! ctx engine rid false))
  ([ctx engine rid volumes?]
   (let [e (get (stacks ctx) rid)
         sp (:plan e)
         steps (mapv #(run/sparing-preexisting % (run/preexisting-of (:preexisting @(:state ctx)) %))
                     (stack/stack-releases (live-plans ctx) rid (:active @(:state ctx))))
         consumers (mapv #(down-consumer! ctx engine %) (sort-by key (:consumers e)))
         nets (mapv #(port/-network-rm! engine %) (:networks e))
         released (mapv #(release-instance! ctx engine sp %) steps)
         errors (vec (filter r/err? (concat consumers nets released)))]
     (if (empty? errors)
       ;; the entry leaves with its tombstone in ONE swap: the state merge
       ;; drops a run only for a tombstone, never for its absence
       (let [vols (stack-volumes/release! engine e volumes?)]
         (swap! (:state ctx) #(-> %
                                  (update :stacks dissoc rid)
                                  (update :stack-tombstones sync/bury rid {:by tombstone-writer :reason :stack-down}
                                          (now ctx) sync/default-tombstone-ttl-ms)))
         (persist! ctx)
         (r/ok (merge {:run rid :stack (:stack/id e)
                       :consumers (mapv :ok consumers)
                       :released (vec (for [s steps :when (seq (:services s))]
                                        (select-keys s [:instance :project :services])))
                       :kept (vec (for [s steps :when (:kept s)] (select-keys s [:instance :project :kept])))
                       :networks-removed (vec (for [n nets :when (get-in n [:ok :removed?])] (get-in n [:ok :network])))}
                      vols)))
       (r/err :compose/stack-down-incomplete {:run rid :errors errors
                                              :hint "the run stays recorded; stack-down again once fixed"})))))

(defn- request-cancel!
  "Mark the runs of `rids` that are still :starting as cancel-requested, in
   one swap, without the stack lock (the stack-up holding it reads the mark
   before each step). Answers the runs marked."
  [ctx rids]
  (let [[old _] (swap-vals! (:state ctx)
                            (fn [st] (reduce (fn [st rid]
                                               (if (= :starting (get-in st [:stacks rid :status]))
                                                 (assoc-in st [:stacks rid :cancel-requested?] true)
                                                 st))
                                             st rids)))
        marked (vec (filter #(= :starting (get-in old [:stacks % :status])) rids))]
    (when (seq marked) (persist! ctx))
    marked))

(defn- held-by-others
  "[{:run :agents}] of the runs `rids` that an agent other than `agent` holds
   with a live claim."
  [ctx rids agent]
  (let [t (now ctx)
        ttl (claim-ttl-ms (:settings ctx))]
    (vec (for [rid rids
               :let [holders (sort (for [[a c] (get-in (stacks ctx) [rid :claims])
                                         :when (and (not= a agent) (run/claim-live? c t ttl))]
                                     a))]
               :when (seq holders)]
           {:run rid :agents (vec holders)}))))

(defn- volumes-unclaimed
  "Result<nil>: a down of `rids` that removes volumes too is refused while an
   agent other than `:agent` holds a live claim on one of them, unless
   `:allow-shared?`, as `down run=<id> volumes=true` is for an isolated run."
  [ctx rids {:keys [volumes? agent allow-shared?]}]
  (let [held (when (and volumes? (not allow-shared?)) (held-by-others ctx rids agent))]
    (if (empty? held)
      (r/ok nil)
      (r/err :compose/held-by-another-section
             {:holders held
              :message (str "agents hold live claims on "
                            (str/join "; " (for [{:keys [run agents]} held]
                                             (str "stack run " run " (" (str/join ", " agents) ")"))))
              :hint (str "nothing was taken down. Ask the claiming agent first, leave volumes=true out, or pass "
                         "allow_shared=true to remove the volumes anyway"
                         (when (nil? agent) "; this call names no agent (agent/agent_id), so every claim counts as another's"))}))))

(defn stack-down!
  "Result<{:runs [report]}>: take down `opts` {:run id} or every run of
   {:stack id}. Volumes stay unless `opts` has :volumes? true, which only
   the stack-down verb sets, never the reaper nor a test matrix; it is
   refused, and nothing taken down, while an agent other than :agent holds a
   live claim on one of the runs, unless :allow-shared?. A run still
   STARTING is not waited for: it is marked cancelled and the answer names it
   under :cancelling at once; its stack-up stops before its next step and
   takes down what it started. Its volumes stay whatever :volumes? says, and
   :volumes-note says so when it was true. The others are taken down under
   the stack lock."
  [ctx opts]
  (r/let-ok [rids (runs-of ctx opts)
             _ (volumes-unclaimed ctx rids opts)]
    (let [volumes? (boolean (:volumes? opts))
          cancelling (request-cancel! ctx rids)
          rest-rids (vec (remove (set cancelling) rids))
          cancelled (cond-> {}
                      (seq cancelling) (assoc :cancelling cancelling)
                      (and volumes? (seq cancelling)) (assoc :volumes-note (stack-volumes/not-applied cancelling)))]
      (if (empty? rest-rids)
        (r/ok (merge {:runs [] :note "the run is still starting: its stack-up stops before its next step and takes down what it started; stack-status shows it until then"}
                     cancelled))
        (serialized ctx
          (r/let-ok [engine (stack-engine ctx)
                     ;; again under the lock a claim takes too: one made while
                     ;; this call waited for it counts
                     _ (volumes-unclaimed ctx rest-rids opts)
                     reports (all-ok #(down-run! ctx engine % volumes?) rest-rids)]
            (r/ok (merge {:runs reports} cancelled))))))))

;; ---------------------------------------------------------------------------
;; reads

(declare ttls)

(defn stack-status
  "Result<{:stacks [row]}>: every run (narrowed by `opts` {:stack :run}), its
   instances' and consumers' containers as they are now."
  [ctx {stack-id :stack run-id :run}]
  (r/let-ok [engine (stack-engine ctx)]
    (let [t (now ctx)
          rows (for [[rid e] (sort-by key (stacks ctx))
                     :when (and (or (nil? run-id) (= run-id rid))
                                (or (nil? stack-id) (= stack-id (:stack/id e))))]
                 (let [health #(let [h (project-health engine %)] (if (r/ok? h) (:ok h) {:error (:error h)}))]
                   (cond-> {:run rid :stack (:stack/id e) :status (:status e)
                            :started-at (:started-at e)
                            :idle-seconds (quot (- t (:last-touch e t)) 1000)
                            :networks (:networks e)
                            :instances (into (sorted-map)
                                             (for [[iid ip] (get-in e [:plan :stack/instances])]
                                               [iid {:compose-project (:instance/compose-project ip)
                                                     :shared? (boolean (:instance/share? ip))
                                                     :services (select-keys (health (:instance/compose-project ip))
                                                                            (:instance/services ip))}]))
                            :consumers (into (sorted-map)
                                             (for [[c {:keys [compose-project]}] (:consumers e)]
                                               [c {:compose-project compose-project :services (health compose-project)}]))}
                     (seq (:claims e)) (assoc :claims (sw/claims-view (:claims e) t (:claim-ttl-ms (ttls (:settings ctx)))))
                     (:orphaned-at e) (assoc :orphaned? true)
                     ;; a starting run names the step it is in, and whether a down cancelled it
                     (:step e) (assoc :step (:step e))
                     (:cancel-requested? e) (assoc :cancelling? true))))]
      (r/ok {:stacks (vec rows)}))))

(defn plan
  "Result<{:diff :text :budget :admission}>: hc-4 plan-diff of stack
   `stack-id` against what runs now (by compose project label), the capped
   memory of every instance with the total and what sharing saves (hc-16a),
   and the rendering of both. `:admission` is :ok, or the
   :compose/over-budget error stack-up would answer (then the text says so)."
  [ctx {stack-id :stack run-id :run extra :extra}]
  (r/let-ok [engine (stack-engine ctx)
             {sp0 :plan budget0 :budget} (resolve-plan ctx stack-id (or run-id (run/run-id stack-id "000000")) extra)
             sp (with-needs engine (:settings ctx) sp0)
             running (all-ok (fn [cp] (r/map-ok (project-health engine cp)
                                                (fn [h] (for [[s {:keys [state]}] h :when (= "running" state)]
                                                          {:project cp :service s}))))
                             (distinct (map :instance/compose-project (vals (:stack/instances sp)))))
             footprints (running-footprints engine (:settings ctx) sp)]
    (let [facts (private-facts ctx engine sp)
          budget (resources/with-closure budget0 (:settings ctx) sp facts)
          d (stack/plan-diff sp (apply concat running))
          ;; the same basis stack-up! admits on: held by a live run or running
          verdict (preflight ctx {:stack stack-id :budget budget :plan sp
                                  :running (running-instances ctx sp footprints)})
          admission (if (r/ok? verdict) :ok (dissoc verdict :ok))
          warns (resources/xmx-warnings budget facts)]
      (r/ok {:diff d
             :budget budget
             :admission admission
             :warnings warns
             :text (str (stack/render-diff d) "\n\n" (resources/summary budget)
                        (when (seq warns) (str "\n" (str/join "\n" warns)))
                        (when (not= :ok admission) (str "\nREFUSED: " (:message admission))))}))))

(defn start-count
  "Result<n>: how many containers stack-up! of `opts` {:stack :run :extra}
   would start now: every service of an instance not running yet (`plan`'s
   :to-start) plus every service each container consumer runs, less what it
   provides as an instance (as up-consumer! counts them). Reads only."
  [ctx {stack-id :stack rid :run extra :extra}]
  (r/let-ok [engine (stack-engine ctx)
             p (plan ctx {:stack stack-id :run rid :extra extra})
             {sp :plan} (resolve-plan ctx stack-id (or rid (run/run-id stack-id "000000")) extra)
             cs (all-ok (fn [c]
                          (r/map-ok (consumer-services engine (project-of ctx (run/consumer-project-id c)) c)
                                    (fn [all] (run/without-provided all (map #(get-in sp [:stack/instances %])
                                                                             (get-in sp [:stack/consumers c :consumer/provider-of]))))))
                        (filter run/container-consumer? (keys (:stack/consumers sp))))]
    (r/ok (+ (reduce + (map (comp count :to-start) (get-in p [:diff :instances])))
             (reduce + (map count cs))))))

;; ---------------------------------------------------------------------------
;; claims and the reaper

(defn claim-run
  "The run id named by a claim target `stack:<run>`, nil for any other target."
  [target]
  (when (and (string? target) (str/starts-with? target claim-prefix))
    (subs target (count claim-prefix))))

(defn claim!
  "Result<{:run :claims :claim}>: `agent` holds run `rid`; renews an existing
   claim. `ttl-minutes` makes it a wave claim, the same law as a section's
   (`promote.swarm/claim-end`, bounded by :compose/claim-max-ttl-minutes,
   needs a `note`). `seen` (epoch ms, plain claims only) is when the claim
   counts as last renewed: a time ahead of now leases a plain claim past the
   claim TTL for one long step (hc-8 test!'s lease before each cell)."
  [ctx rid agent {:keys [note ttl-minutes seen]}]
  (serialized ctx
    (let [t (now ctx)
          until (sw/wave-until t ttl-minutes
                               (or (:compose/claim-max-ttl-minutes (:settings ctx))
                                   (:compose/claim-max-ttl-minutes config/defaults)) note)]
      (cond
        (str/blank? agent) (r/err :compose/missing-param {:param "agent"})
        (r/err? until) until
        (not (contains? (stacks ctx) rid)) (r/err :compose/unknown-run {:run rid :known (vec (sort (keys (stacks ctx))))})
        :else (let [lapsed? (sw/lapsed-wave (get-in (stacks ctx) [rid :claims agent]) t (:ok until))]
                (record! ctx rid (fn [e] (-> e
                                             (update :claims sw/claim agent t {:note note :until (:ok until)})
                                             ;; a lease: a plain claim counts as renewed at `seen`
                                             (cond-> (and seen (nil? (:ok until))
                                                          (not (sw/wave? (get-in e [:claims agent]))))
                                               (assoc-in [:claims agent :seen] seen))
                                             (assoc :last-touch t)
                                             (dissoc :orphaned-at))))
                (let [claims (get-in (stacks ctx) [rid :claims])]
                  (r/ok (cond-> {:run rid :claims claims
                                 :claim (sw/claim-view (get claims agent) t (:claim-ttl-ms (ttls (:settings ctx))))}
                          lapsed? (assoc :wave-ended "your wave claim had ended; this renewal without ttl_minutes holds the run as a plain claim, renewed within the claim TTL")))))))))

(defn claim-exclusive!
  "Result<{:run :claims}>: `agent` claims run `rid` in ONE swap, iff the run
   is recorded, is :up, and holds no LIVE claim (claim TTL) of another agent
   whose id starts with `prefix`; else :compose/unknown-run,
   :compose/run-not-up or :compose/run-busy, and nothing is written. A dead
   claim of that prefix (a JVM that died mid-run) is taken over."
  [ctx rid agent {:keys [note seen prefix]}]
  (serialized ctx
    (let [t (now ctx)
          ;; the one claim TTL the settings decide, as the reaper reads it
          ttl (claim-ttl-ms (:settings ctx))
          verdict (atom nil)]
      (swap! (:state ctx)
             (fn [st]
               (let [e (get-in st [:stacks rid])
                     busy (when e (seq (for [[a c] (:claims e)
                                             :when (and prefix (str/starts-with? a prefix)
                                                        (run/claim-live? c t ttl))]
                                         a)))
                     v (cond (nil? e) :unknown (not= :up (:status e)) :not-up busy :busy :else :ok)]
                 (reset! verdict [v (:status e) busy])
                 (if (= :ok v)
                   (update-in st [:stacks rid]
                              #(-> %
                                   (assoc-in [:claims agent] (cond-> {:since t :seen (or seen t)} note (assoc :note note)))
                                   (assoc :last-touch t)
                                   (dissoc :orphaned-at)))
                   st))))
      (let [[v status busy] @verdict]
        (case v
          :ok (do (persist! ctx) (r/ok {:run rid :claims (get-in (stacks ctx) [rid :claims])}))
          :unknown (r/err :compose/unknown-run {:run rid})
          :not-up (r/err :compose/run-not-up {:run rid :status status
                                              :hint (str "the run is " (some-> status name)
                                                         "; stack-down run=" rid " first, or omit run for a stack of its own")})
          :busy (r/err :compose/run-busy {:run rid :claimed-by (vec (sort busy))
                                          :hint "another compose test works on this run; wait for it or omit run"}))))))

(defn attach-extra!
  "Result<[network]>: in live run `rid`, each consumer of `plan` (the run's
   StackPlan re-resolved with extra consumers, hc-8 suites) matching
   `consumer?` gets its view network, joined by the instances it binds, which
   must already run in the run. Each network is recorded on the run before
   anything joins it, so a stack-down removes it even when a connect fails;
   every network this call CREATED is conj'ed onto atom `created` as soon as
   its create answers, so the caller can detach them whatever happens. Holds
   the stack lock for the attach only, never across what runs afterwards."
  [ctx rid plan consumer? created]
  (serialized ctx
    (if-let [entry (get (stacks ctx) rid)]
      (let [engine (:engine ctx)
            live (get-in entry [:plan :stack/instances])
            extra (filter (fn [[c _]] (consumer? c)) (:stack/consumers plan))
            missing (vec (sort (for [[_ cp] extra {:keys [instance]} (:consumer/attach cp)
                                     :when (not (contains? live instance))]
                                 instance)))]
        (if (seq missing)
          (r/err :compose/suite-needs-not-in-run
                 {:run rid :instances missing
                  :hint "the reused run does not run what the suites need; omit run for a stack of their own"})
          (all-ok (fn [[_ cp]]
                    (let [net (:consumer/network cp)]
                      (r/let-ok [made (port/-network-create! engine net (stack/labels rid (:stack/id entry)))]
                        (when (:created? made) (swap! created conj net))
                        (swap! (:state ctx)
                               (fn [st] (if (contains? (:stacks st) rid)
                                          (update-in st [:stacks rid :networks] #(vec (distinct (conj (vec %) net))))
                                          st)))
                        (persist! ctx)
                        (r/let-ok [_ (all-ok (fn [{:keys [instance aliases]}]
                                               (let [ip (get live instance)]
                                                 (port/-network-connect! engine net
                                                                         {:project (:instance/compose-project ip)
                                                                          :service (:instance/service ip)}
                                                                         aliases)))
                                             (:consumer/attach cp))]
                          (r/ok net)))))
                  extra)))
      (r/err :compose/unknown-run {:run rid}))))

(defn detach-extra!
  "Remove networks `nets` (those `attach-extra!` created) from run `rid`, under
   the stack lock. A run gone meanwhile is left alone: its stack-down removed
   every network recorded on it. Answers the first error, nil when clean."
  [ctx rid nets]
  (let [nets (vec (distinct (remove nil? nets)))]
    (when (seq nets)
      (serialized ctx
        (when (contains? (stacks ctx) rid)
          (let [res (mapv #(port/-network-rm! (:engine ctx) %) nets)]
            (swap! (:state ctx)
                   (fn [st] (if (contains? (:stacks st) rid)
                              (update-in st [:stacks rid :networks] #(vec (remove (set nets) %)))
                              st)))
            (persist! ctx)
            (first (filter r/err? res))))))))

(defn release-claim!
  "Result<{:run :claims ..}>: `agent` gives up run `rid`. With no claim left the
   run is orphaned (reaped after the orphan TTL), or taken down now with `stop?`."
  [ctx rid agent {:keys [stop?]}]
  (serialized ctx
    (if-not (contains? (stacks ctx) rid)
      (r/err :compose/unknown-run {:run rid})
      (do (record! ctx rid (fn [e] (let [e (-> e (update :claims dissoc agent) (assoc :last-touch (now ctx)))]
                                     (if (empty? (:claims e)) (assoc e :orphaned-at (now ctx)) e))))
          (let [left (get-in (stacks ctx) [rid :claims])]
            (if (and stop? (empty? left))
              (r/map-ok (stack-down! ctx {:run rid}) #(assoc % :run rid :claims {}))
              (r/ok {:run rid :claims (or left {})})))))))

(defn end-claim!
  "{:others [agent] :down Result?}: `agent` ends its hold on run `rid` in ONE
   step under the stack lock: its claim is dropped and the run touched (a kept
   run gets a full idle TTL from now), then the claims left are re-read, and
   with `down?` and none left the run is taken down (stack-down!, reentrant).
   No claim can land between the check and the down. A run already gone
   answers {:others []} and is left alone. hc-8 test! ends every matrix
   through it."
  [ctx rid agent {:keys [down?]}]
  (serialized ctx
    (if-not (contains? (stacks ctx) rid)
      {:others []}
      (do (record! ctx rid (fn [e] (-> e (update :claims dissoc agent) (assoc :last-touch (now ctx)))))
          (let [others (vec (sort (keys (get-in (stacks ctx) [rid :claims]))))]
            (cond-> {:others others}
              (and down? (empty? others)) (assoc :down (stack-down! ctx {:run rid}))))))))

(defn- ttls [settings]
  {:ttl-ms (* 60000 (or (:compose/default-ttl-minutes settings) 60))
   :orphan-ttl-ms (* 60000 (or (:compose/orphan-ttl-minutes settings) (:compose/default-ttl-minutes settings) 60))
   :claim-ttl-ms (claim-ttl-ms settings)})

(defn- down-row [ctx rid extra]
  (let [x (try (stack-down! ctx {:run rid})
               (catch Throwable t (r/err :compose/release-threw {:message (str t)})))]
    (merge (if (r/ok? x) {:run rid :ok? true} {:run rid :ok? false :error x}) extra)))

(defn- pressure-idle-ms
  "How long a run must be untouched before the pressure guard may stop it:
   the orphan TTL (the reaper's shortest idle threshold), so a run in use
   just now is never taken."
  [settings]
  (:orphan-ttl-ms (ttls settings)))

(defn pressure-step!
  "The reaper's memory pressure guard (hc-16a): when the host's MemAvailable
   is below :compose/host-reserve, stop ONE run, the idle unclaimed run of
   the lowest :stack/priority (resources/pressure-victim). Answers its row
   (with :reason :memory-pressure, :available, :reserve), or nil."
  [ctx]
  (let [settings (:settings ctx)
        available (mem-available ctx)]
    (when (resources/under-pressure? settings available)
      (when-let [rid (resources/pressure-victim settings (stacks ctx) (now ctx)
                                                {:claim-ttl-ms (:claim-ttl-ms (ttls settings))
                                                 :idle-ms (pressure-idle-ms settings)})]
        (down-row ctx rid {:reason :memory-pressure
                           :available available
                           :reserve (resources/parse-mem (:compose/host-reserve settings))})))))

(defn reap!
  "{:reaped [report]}: take down every idle, unclaimed run, then, while the
   host is under memory pressure, the lowest-priority unclaimed run (one per
   pass, so the next pass sees what it freed). A run that cannot be taken
   down answers its error row and stays. Holds the stack lock from choosing
   the idle runs and the pressure victim to the last down, so no claim, up
   or down lands between a choice and its release."
  [ctx]
  (if-not (satisfies? port/IStackEngine (:engine ctx))
    {:reaped []}
    (serialized ctx
      (let [rids (run/idle-runs (stacks ctx) (now ctx) (ttls (:settings ctx)))
            idle (mapv #(down-row ctx % nil) rids)
            pressure (pressure-step! ctx)]
        {:reaped (cond-> idle pressure (conj pressure))}))))
