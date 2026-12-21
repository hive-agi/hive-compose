(ns hive-compose.promote.config
  "Addon config -> Settings. Pure: the profiles file's contents and the home
   directory arrive as values.

   Config keys (manifest `:addon/config`, then config.edn `:addons {\"hive.compose\" {..}}`):
     :compose/profiles             [Profile ..] or {id Profile}, inline
     :compose/profiles-file        EDN file of the same shape
                                   (default ~/.config/hive-mcp/compose-profiles.edn)
     :compose/projects             {id Project}: compose projects whose services
                                   and native profiles are addressable as targets
                                   (`<project>/<target>`)
     :compose/default-ttl-minutes  idle minutes before the reaper acts (default 60)
     :compose/default-idle-action  :stop | :down | :none (default :stop)
     :compose/tick-seconds         reaper period (default 60)
     :compose/state-file           default ~/.local/state/hive-compose/state.edn
     :compose/timeout-ms           per compose call (default 60000)
     :compose/up-timeout-ms        per `up`, pulls included (default 600000)
     :compose/build-timeout-ms     per `build` (default 1800000, 30 minutes)
     :compose/adopt?               adopt running stacks of configured profiles (default true)
     :compose/swarm?               count agents working in a project's directories as
                                   use of its sections (default true)
     :compose/notify?              shout nREPL routes and reaps to the swarm (default true)
     :compose/activity             #{:nrepl :published}: which new connections count as
                                   use; :published (the host ports containers publish:
                                   a browser, any host-side client) is opt-in (default
                                   #{:nrepl}). A project overrides it for its sections
                                   with :project/activity, a preset with
                                   :profile/activity. Connections from the project's
                                   own containers never count. :cpu (opt-in too)
                                   counts a running service busier than
                                   :compose/cpu-busy-percent, client or not
     :compose/cpu-busy-percent     CPU use, in percent of one core, above which a
                                   service of a :cpu section is busy (default 5)
     :compose/claim-ttl-minutes    a claim not renewed for this long ends (default 30)
     :compose/claim-max-ttl-minutes the longest wave claim (claim ttl_minutes=..) an
                                   agent or coordinator may hold; a longer request
                                   is refused, never clamped (default 480)
     :compose/orphan-ttl-minutes   idle minutes before the reaper acts on a section
                                   whose last claim ended, when shorter than its TTL
                                   (default 10)
     :compose/run-volumes-grace-minutes  how long the reaper keeps an isolated
                                   run's volumes after ending it (default 60)
     :compose/program-grace-ms     how long a host program is watched after its
                                   start; one that exits within it is reported
                                   :exited with its code and log tail (default 3000)
     :compose/strict-params        :refuse (default): a param a command does not
                                   take refuses the call, nothing runs; :warn: the
                                   call runs and its answer carries :warnings
                                   [{:unknown :did-you-mean}]. `test` with an
                                   unknown key and no selection is refused in both
     :compose/history-file         flake history, EDN lines (default
                                   flake-history.ednl beside the state file)
     :compose/flaky                flake thresholds {:window :min-runs
                                   :flip-rate :streak}, each optional (defaults
                                   in `hive-compose.promote.flaky/defaults`)
     :compose/stacks               [Stack ..] or {id Stack}: consumers brought up with
                                   every capability they need (optional)
     :compose/suites               [Suite ..] or {id Suite}: test runners in any
                                   language (optional)
   A project places itself in the capability graph with :project/provides
   {capability Provide} and :project/needs {capability Need} (see schema)."
  (:require [clojure.string :as str]
            [hive-compose.schema :as schema]
            [hive-dsl.result :as r]
            [hive-compose.promote.capability :as capability]
            [malli.core :as m]))

;; SPDX-License-Identifier: MIT

(def defaults
  {:compose/tick-seconds 60
   :compose/default-ttl-minutes 60
   :compose/default-idle-action :stop
   :compose/timeout-ms 60000
   :compose/up-timeout-ms 600000
   :compose/build-timeout-ms 1800000
   :compose/adopt? true
   :compose/programs? true
   :compose/swarm? true
   :compose/notify? true
   :compose/activity #{:nrepl}
   :compose/cpu-busy-percent 5
   :compose/claim-ttl-minutes 30
   :compose/claim-max-ttl-minutes 480
   :compose/orphan-ttl-minutes 10
   :compose/program-grace-ms 3000
   :compose/strict-params :refuse
   :compose/run-volumes-grace-minutes 60
   :compose/run-default-service-mem-mb 128})

(def default-profiles-file "~/.config/hive-mcp/compose-profiles.edn")
(def default-state-file "~/.local/state/hive-compose/state.edn")

(defn expand-home
  "`s` with a leading ~ replaced by `home`."
  [home s]
  (if (and home (string? s) (str/starts-with? s "~"))
    (str home (subs s 1))
    s))

(defn- as-seq [id-key coll]
  (if (map? coll)
    (map (fn [[k v]] (update v id-key #(or % (name k)))) coll)
    coll))

(def default-log-dir "~/.local/state/hive-compose/logs")

(defn under
  "`dir` as an absolute path: itself when absolute or under ~, else resolved
   against `base`."
  [home base dir]
  (cond
    (not (string? dir)) dir
    (str/starts-with? dir "~") (expand-home home dir)
    (str/starts-with? dir "/") dir
    (str/ends-with? base "/") (str base dir)
    :else (str base "/" dir)))

(defn normalize-programs
  "Programs with string ids and their dirs made absolute against `base`, the
   directory of the project or profile that declares them."
  [home base programs]
  (mapv (fn [p]
          (cond-> p
            (:program/id p) (update :program/id name)
            (:program/dir p) (update :program/dir #(under home base %))))
        (as-seq :program/id programs)))

(defn activity-set
  "A configured activity (a set, or a list of keywords or names, as JSON
   gives) as a set of keywords; a value that is no collection stays as is,
   for the schema to refuse."
  [v]
  (if (coll? v) (into #{} (map keyword) v) v))

(defn capability-keys
  "`m` ({capability v}) with its capability names as strings, as JSON and EDN
   keyword keys give them; a key that is no name stays as is, for the schema
   to refuse."
  [m]
  (into {} (map (fn [[k v]] [(if (ident? k) (name k) k) v])) m))

(defn normalize-resources
  "Resources as JSON or EDN give them: \"unbounded\" (or the keyword) as
   :unbounded, anything else as is, for the schema to judge."
  [v]
  (if (and (or (string? v) (keyword? v)) (= "unbounded" (name v))) :unbounded v))

(defn- normalize-in
  "`m` with `k` normalized by `f` when `m` is a map holding it."
  [m k f]
  (if (and (map? m) (contains? m k)) (update m k f) m))

(defn normalize-provides
  "Provides ({capability Provide}) with string capability names and
   normalized `:resources`."
  [provides]
  (into {}
        (map (fn [[k p]] [k (normalize-in p :resources normalize-resources)]))
        (capability-keys provides)))

(defn normalize-needs
  "Needs ({capability Need}) with string capability names, each `:via` a
   keyword, as JSON gives it a string, and normalized `:resources`."
  [needs]
  (if (map? needs)
    (into {}
          (map (fn [[k n]]
                 [k (-> n
                        (cond-> (and (map? n) (string? (:via n))) (update :via keyword))
                        (normalize-in :resources normalize-resources))]))
          (capability-keys needs))
    needs))

(defn- keyed-by
  "`xs` ([X] or {id X}) normalized with `f` and keyed by `id-key`, or `xs`
   untouched when it is no collection of maps, for the schema to refuse."
  [id-key f xs]
  (let [xs (if (and (map? xs) (every? map? (vals xs))) (as-seq id-key xs) xs)]
    (if (and (sequential? xs) (every? map? xs))
      (into {} (map (fn [x] (let [x (f x)] [(get x id-key) x]))) xs)
      xs)))

(defn normalize-profile
  "Profile with a string id, its dir expanded against `home` and its programs
   resolved against that dir."
  [home p]
  (let [p (cond-> p
            (:profile/id p) (update :profile/id name)
            (:profile/dir p) (update :profile/dir #(expand-home home %))
            ;; an absolute or ~ file may live outside the dir; a relative one
            ;; keeps resolving against it (compose's --project-directory)
            (sequential? (:profile/files p)) (update :profile/files #(mapv (partial expand-home home) %))
            (contains? p :profile/activity) (update :profile/activity activity-set))]
    (cond-> p
      (:profile/programs p) (update :profile/programs #(normalize-programs home (:profile/dir p) %)))))

(defn normalize-project
  "Project with a string id, its dir expanded against `home`, its programs
   resolved against that dir and its capability names as strings."
  [home p]
  (let [p (cond-> p
            (:project/id p) (update :project/id name)
            (:project/dir p) (update :project/dir #(expand-home home %))
            (sequential? (:project/files p)) (update :project/files #(mapv (partial expand-home home) %))
            (contains? p :project/activity) (update :project/activity activity-set)
            (map? (:project/provides p)) (update :project/provides normalize-provides)
            (map? (:project/needs p)) (update :project/needs normalize-needs))]
    (cond-> p
      (:project/programs p) (update :project/programs #(normalize-programs home (:project/dir p) %)))))

(defn- id-name [v] (if (ident? v) (name v) v))

(defn normalize-stacks
  "Stacks ([Stack] or {id Stack}) as {id Stack} with string ids and string
   capability names in their needs. A malformed value (no collection of maps,
   a stack without id) is left for the schema to refuse, never thrown on."
  [stacks]
  (keyed-by :stack/id
            (fn [s]
              (cond-> s
                (contains? s :stack/id) (update :stack/id id-name)
                (map? (:stack/needs s)) (update :stack/needs normalize-needs)
                (map? (:stack/resources s)) (update :stack/resources
                                                    #(into {} (map (fn [[k v]] [k (normalize-resources v)]))
                                                           (capability-keys %)))))
            stacks))

(defn normalize-suites
  "Suites ([Suite] or {id Suite}) as {id Suite} with string ids, `:suite/dir`
   expanded against `home`, string capability names in their needs and a
   keyword report format. A malformed value is left for the schema to refuse."
  [home suites]
  (keyed-by :suite/id
            (fn [s]
              (cond-> s
                (contains? s :suite/id) (update :suite/id id-name)
                (string? (:suite/dir s)) (update :suite/dir #(expand-home home %))
                (map? (:suite/needs s)) (update :suite/needs normalize-needs)
                (string? (:suite/report-format s)) (update :suite/report-format keyword)
                (contains? s :suite/resources) (update :suite/resources normalize-resources)))
            suites))


(defn profiles-file
  "Path of the profiles file `cfg` names, expanded against `home`."
  [cfg home]
  (expand-home home (or (:compose/profiles-file cfg) default-profiles-file)))

(defn state-dir
  "The state root of `cfg` (runs land under <state-dir>/runs/<run>/..), or nil
   for the default: `:compose/state-dir`, else the legacy `:compose/runs-dir`
   (friction 20261128023022-1403224c: that key always meant the state root, and
   a value naming the runs dir itself, ending in /runs, double-nested to
   runs/runs/; such a value is read as its parent). Pure."
  [cfg]
  (or (:compose/state-dir cfg)
      (some-> (:compose/runs-dir cfg) str
              (str/replace #"/+\z" "")
              (as-> s (if (str/ends-with? s "/runs") (subs s 0 (- (count s) 5)) s)))))

(def include-file
  "The file a project repository declares itself in (friction
   20261123121835-70285201): a :compose/include path naming a directory reads
   this file inside it."
  ".hive-compose.edn")

(defn- as-id-map
  "{id m} of `xs` (a vector of maps keyed by `k`, or already a map)."
  [k xs]
  (cond (map? xs) xs
        (sequential? xs) (into {} (map (juxt k identity)) xs)
        :else {}))

(defn- rebase-dir
  "`dir` resolved against `base` (the include file's directory) when relative;
   a ~ path or an absolute one is kept as written."
  [base dir]
  (let [d (str dir)]
    (if (or (str/starts-with? d "/") (str/starts-with? d "~"))
      d
      (let [p (.normalize (.toPath (java.io.File. (str base "/" d))))]
        (str p)))))

(defn merge-include
  "Config `cfg` with include block `block` (read from a file in directory
   `base`) merged in: its :compose/projects, :compose/profiles, :compose/stacks
   and :compose/suites are added by id; a relative :project/dir or
   :profile/dir resolves against `base`. What `cfg` declares itself wins on
   an id both name. Other keys of `block` are ignored: host-wide settings stay
   in the host config. Pure."
  [cfg block base]
  (let [proj (fn [p] (cond-> p (:project/dir p) (update :project/dir #(rebase-dir base %))))
        prof (fn [p] (cond-> p (:profile/dir p) (update :profile/dir #(rebase-dir base %))))
        add (fn [cfg k id-k f]
              (if-let [xs (get block k)]
                (assoc cfg k (merge (update-vals (as-id-map id-k xs) f) (as-id-map id-k (get cfg k))))
                cfg))]
    (-> cfg
        (add :compose/projects :project/id proj)
        (add :compose/profiles :profile/id prof)
        (add :compose/stacks :stack/id identity)
        (add :compose/suites :suite/id identity))))

(defn history-file
  "Path of the flake history file: `:compose/history-file` expanded against
   `home`, else `flake-history.ednl` beside the state file `state-file`."
  [cfg home state-file]
  (if-let [f (:compose/history-file cfg)]
    (expand-home home f)
    (let [parent (.getParent (java.io.File. ^String state-file))]
      (if parent (str parent "/flake-history.ednl") "flake-history.ednl"))))

(defn settings
  "Result<Settings> from merged addon config `cfg`, the profiles read from the
   profiles file (`file-profiles`, nil when absent) and `home`. Inline profiles
   override file profiles with the same id. Stacks and suites appear only when
   configured, so a config without them yields the Settings it always did."
  [cfg file-profiles home]
  (let [profiles (map #(normalize-profile home %)
                      (concat (as-seq :profile/id file-profiles)
                              (as-seq :profile/id (:compose/profiles cfg))))
        projects (map #(normalize-project home %) (as-seq :project/id (:compose/projects cfg)))
        state-file (expand-home home (or (:compose/state-file cfg) default-state-file))
        s (merge defaults
                 (cond-> (select-keys cfg (keys defaults))
                   (contains? cfg :compose/activity)
                   (update :compose/activity activity-set))
                 {:compose/state-file state-file
                  :compose/history-file (history-file cfg home state-file)
                  :compose/log-dir (expand-home home (or (:compose/log-dir cfg) default-log-dir))
                  :compose/projects (into {} (map (juxt :project/id identity)) projects)
                  :compose/profiles (into {} (map (juxt :profile/id identity)) profiles)})
        s (cond-> s
            (some? (:compose/flaky cfg)) (assoc :compose/flaky (:compose/flaky cfg))
            (contains? cfg :compose/stacks) (assoc :compose/stacks (normalize-stacks (:compose/stacks cfg)))
            (contains? cfg :compose/suites) (assoc :compose/suites (normalize-suites home (:compose/suites cfg)))
            (contains? cfg :compose/default-resources)
            (assoc :compose/default-resources (normalize-resources (:compose/default-resources cfg)))
            (contains? cfg :compose/budget) (assoc :compose/budget (:compose/budget cfg))
            (contains? cfg :compose/host-reserve) (assoc :compose/host-reserve (:compose/host-reserve cfg))
                   (contains? cfg :compose/min-swap-free) (assoc :compose/min-swap-free (:compose/min-swap-free cfg))
                   (contains? cfg :compose/max-load-per-cpu) (assoc :compose/max-load-per-cpu (:compose/max-load-per-cpu cfg)))]
    (if-let [problems (schema/explain schema/Settings s)]
      (r/err :compose/invalid-config {:problems problems})
      (r/ok s))))

(defn- keyed-diff
  "{:added :removed :changed} ids between maps `old` and `new`, each sorted;
   empty keys left out."
  [old new]
  (let [ks (fn [m] (set (keys m)))
        added (sort (remove (ks old) (keys new)))
        removed (sort (remove (ks new) (keys old)))
        changed (sort (for [[k v] new :when (and (contains? old k) (not= v (get old k)))] k))]
    (cond-> {}
      (seq added) (assoc :added (vec added))
      (seq removed) (assoc :removed (vec removed))
      (seq changed) (assoc :changed (vec changed)))))

(def ^:private live-only
  "Settings a running addon keeps from init: the reaper period and where its
   state lives. A change to them applies at the next initialize!."
  [:compose/tick-seconds :compose/state-file :compose/history-file])

(defn settings-diff
  "What differs between Settings `old` and `new`: projects and profiles by id,
   other settings by key, and among those the ones a reload cannot apply
   (`:restart-required`). Pure."
  [old new]
  (let [others (remove #{:compose/projects :compose/profiles} (distinct (concat (keys old) (keys new))))
        changed (vec (sort (filter #(not= (get old %) (get new %)) others)))
        pinned (vec (filter (set live-only) changed))]
    (cond-> {}
      (seq (keyed-diff (:compose/projects old) (:compose/projects new)))
      (assoc :projects (keyed-diff (:compose/projects old) (:compose/projects new)))
      (seq (keyed-diff (:compose/profiles old) (:compose/profiles new)))
      (assoc :profiles (keyed-diff (:compose/profiles old) (:compose/profiles new)))
      (seq changed) (assoc :settings changed)
      (seq pinned) (assoc :restart-required pinned))))

;; ---------------------------------------------------------------------------
;; preflight: a configured project whose directory or compose file is gone

(def compose-default-files
  "The files compose reads when given no -f, in its own order."
  ["compose.yaml" "compose.yml" "docker-compose.yaml" "docker-compose.yml"])

(def Exists
  "The existence port: what a path is. It answers :present, :missing or
   :unknown (it could not tell, e.g. permission denied); true and false read as
   :present and :missing, so a set of paths is a fake. A port that throws reads
   as :unknown. The addon injects the real filesystem
   (`hive-compose.boundary.files/path-state`); tests pass a set or a fn."
  [:=> [:cat :string] :any])

(def ProjectMissing
  "Why a configured project cannot be brought up, decided before docker runs.
   `:missing` :dir names the project dir in `:paths`; :compose-file names the
   configured files that are gone, or the dir and `:looked-for` (compose's
   default names) when it configures none."
  [:map
   [:reason [:= :compose/project-missing]]
   [:project :string]
   [:missing [:enum :dir :compose-file]]
   [:paths [:vector :string]]
   [:looked-for {:optional true} [:vector :string]]])

(def ProjectUnreadable
  "The preflight could not tell whether a project's dir or compose file exists
   (the probe threw or was denied): `:unreadable` names which, `:paths` the
   paths. Not a refusal: `up` may still work, docker answers then."
  [:map
   [:reason [:= :compose/project-unreadable]]
   [:project :string]
   [:unreadable [:enum :dir :compose-file]]
   [:paths [:vector :string]]
   [:looked-for {:optional true} [:vector :string]]])

(def ProjectProblem [:or ProjectMissing ProjectUnreadable])

(defn path-state
  "What `exists?` says of `path`: :present, :missing or :unknown. Total: a
   throw, or an answer that is none of these, never escapes; a throw is
   :unknown, truthy :present, falsy :missing."
  [exists? path]
  (try
    (let [v (exists? path)]
      (cond (#{:present :missing :unknown} v) v
            v :present
            :else :missing))
    (catch Exception _ :unknown)))

(m/=> path-state [:=> [:cat Exists :string] [:enum :present :missing :unknown]])

(defn compose-file-expected?
  "True when project `p` must have a compose file. The one place that says a
   project needs none: `:project/compose? false` declares a project without
   containers by design."
  [p]
  (not (false? (:project/compose? p))))

(m/=> compose-file-expected? [:=> [:cat :map] :boolean])

(defn project-preflight
  "ProjectMissing for project `p` when its dir, or the compose file it runs
   with, is missing by `exists?`; ProjectUnreadable when the probe cannot tell
   (and nothing it could tell is missing); nil when all are present. Pure over
   the probe and total: a project without a string dir is a missing dir, and a
   throwing probe is unreadable, never a throw."
  [exists? p]
  (let [dir (:project/dir p)
        id (str (:project/id p))
        problem (fn [state what paths]
                  (if (= :missing state)
                    {:reason :compose/project-missing :project id :missing what :paths (vec paths)}
                    {:reason :compose/project-unreadable :project id :unreadable what :paths (vec paths)}))
        dir-state (if (string? dir) (path-state exists? dir) :missing)]
    (cond
      (not= :present dir-state) (problem dir-state :dir [(str dir)])
      (not (compose-file-expected? p)) nil
      (seq (:project/files p))
      (let [states (group-by #(path-state exists? %) (map #(under nil dir %) (:project/files p)))]
        (cond (seq (:missing states)) (problem :missing :compose-file (:missing states))
              (seq (:unknown states)) (problem :unknown :compose-file (:unknown states))))
      :else
      (let [states (set (map #(path-state exists? (under nil dir %)) compose-default-files))]
        (when-not (:present states)
          (assoc (problem (if (:unknown states) :unknown :missing) :compose-file [dir])
                 :looked-for compose-default-files))))))

(m/=> project-preflight [:=> [:cat Exists :map] [:maybe ProjectProblem]])

(defn projects-preflight
  "{project-id ProjectProblem} of every project in `projects` ({id Project})
   that `project-preflight` marks, sorted by id; empty when all are present.
   `only`, when given, is the collection of ids to look at: a scoped call
   never reads a project it was not asked about, so one unrelated registered
   project whose files are gone cannot fail it."
  ([exists? projects] (projects-preflight exists? projects nil))
  ([exists? projects only]
   (into (sorted-map)
         (keep (fn [[id p]]
                 (when-let [m (project-preflight exists? p)] [id m]))
               (if only (select-keys projects only) projects)))))

(m/=> projects-preflight [:=> [:cat Exists [:maybe [:map-of :string :map]] [:any] :any]
                          [:map-of :string ProjectProblem]])

(defn generated-missing
  "The :project/generated entries of project `p` whose :generated/path is not
   there by `exists?`: things the checkout does not contain and something
   outside it must produce. Each answer names the project, the RESOLVED path
   it needs and, when the config already says so, what generates it and where
   that generator is declared. The path is reported, never created. Pure and
   total over the probe, like `project-preflight`."
  [exists? p]
  (let [dir (:project/dir p)
        id (str (:project/id p))]
    (vec (for [{:generated/keys [path generator manifest]} (:project/generated p)
               :let [resolved (under nil dir path)]
               :when (not= :present (path-state exists? resolved))]
           (cond-> {:reason :compose/generated-missing
                    :project id
                    :path resolved}
             generator (assoc :generator generator)
             manifest (assoc :manifest (under nil dir manifest)))))))

(m/=> generated-missing [:=> [:cat Exists :map] [:vector :map]])

(defn project-generated
  "`:project/generated` of project `p` as declared, [] when it declares none."
  [p]
  (vec (:project/generated p)))

(defn mark-projects
  "The `projects` rows with each configured entry of a missing or unreadable
   project carrying its ProjectProblem as `:problem`, and a row (status
   \"missing\" or \"unreadable\") for such a configured project docker knows
   nothing of. A present project's rows are unchanged."
  [rows projects exists?]
  (let [problems (projects-preflight exists? projects)
        mark (fn [c] (if-let [m (get problems (:id c))] (assoc c :problem m) c))
        rows (mapv (fn [row] (cond-> row (seq (:configured row)) (update :configured #(mapv mark %)))) rows)
        listed (set (keep :id (mapcat :configured rows)))
        absent (for [[id m] problems :when (not (listed id))]
                 {:name (capability/compose-project-name (get projects id))
                  :status (if (= :compose/project-missing (:reason m)) "missing" "unreadable")
                  :managed? false :label-files []
                  :configured [{:id id :problem m}]})]
    (into rows absent)))

(m/=> mark-projects [:=> [:cat [:sequential :map] [:maybe [:map-of :string :map]] Exists]
                     [:vector :map]])

(defn stack-projects
  "Sorted ids of the configured projects stack `stack-id` of `settings`
   brings up: its consumers' projects and, when its needs resolve, every
   provider. Empty for an unknown stack."
  [settings stack-id]
  (let [projects (:compose/projects settings)
        stack (get-in settings [:compose/stacks stack-id])
        res (when (map? stack) (capability/resolve-stack projects stack))
        providers (when (r/ok? res) (keep :instance/provider (vals (:resolution/instances (:ok res)))))
        consumers (keep #(when (string? %) (capability/consumer-project projects %)) (:stack/consumers stack))]
    (vec (sort (filter #(contains? projects %) (distinct (concat consumers providers)))))))

(m/=> stack-projects [:=> [:cat :map :any] [:vector :string]])

(defn project-problems
  "Preflight problems of configured projects `ids`, in the order given: the
   ProjectProblem of one whose dir or compose file is gone, then one
   :compose/generated-missing per declared generated path that is not there.
   Empty when they are all clean. IDs nobody configures are skipped: the
   caller names what it is about to run and nothing else is read."
  [settings ids exists?]
  (let [projects (:compose/projects settings)]
    (vec (mapcat (fn [id]
                   (when-let [p (get projects id)]
                     (concat (when-let [m (project-preflight exists? p)] [m])
                             (generated-missing exists? p))))
                 ids))))

(m/=> project-problems [:=> [:cat :map [:sequential :string] Exists] [:vector :map]])

(defn plan-problems
  "Every preflight problem of the projects `stack-id` brings up, in
   `stack-projects` order. The one source `plan` and a `test` dry run answer
   with, so the two agree about a stack's missing inputs. Only the stack's own
   projects are read: an unrelated registered project can never fail a plan."
  [settings stack-id exists?]
  (project-problems settings (stack-projects settings stack-id) exists?))

(defn resolution-projects
  "Sorted ids of the configured projects the bring-up a `resolution` settled
   actually reads: the project behind every instance (shared or private) and
   every consumer binding that names one. A `suite:` section is not a project
   and a name nobody configures is skipped, so a caller preflights what will
   really run, never a guess at it. Empty when `res` carries no resolution."
  [settings res]
  (let [projects (:compose/projects settings)]
    (vec (sort (filter #(contains? projects %)
                       (distinct (concat (map :instance/provider (vals (:resolution/instances res)))
                                         (keys (:resolution/bindings res)))))))))

(m/=> resolution-projects [:=> [:cat :map [:maybe :map]] [:vector :string]])

(defn bring-up-problems
  "Preflight problems of every project a settled bring-up `res` reads — the
   one source a `test` dry run answers with, so a narrow matrix over a wide
   bring-up cannot report an unmet input as runnable while `plan` names it.

   `res` is a Resolution (a plain map, as `resolve-plan` answers it). `ids`
   is what the caller already knew it would run; it is used only when the
   resolution names no configured project, so a preflight never shows LESS
   than the caller knew. A resolution that settled is never widened past the
   projects it needs, so a narrow matrix cannot be failed by a neighbour it
   does not bring up."
  [settings res ids exists?]
  (let [wanted (when (map? res) (resolution-projects settings res))]
    (project-problems settings (if (seq wanted) wanted (vec (distinct ids))) exists?)))

(m/=> bring-up-problems [:=> [:cat :map [:maybe :map] [:sequential :any] Exists] [:vector :map]])

(m/=> plan-problems [:=> [:cat :map :any Exists] [:vector :map]])

(defn- problem-line
  "The one line `:text` gains for a problem: what is missing, in which
   project, where, and — for a generated path — what makes it and where that
   is declared."
  [{:keys [project missing unreadable paths path generator manifest]}]
  (if path
    (str "GENERATED: project " project " needs " path
         (when generator (str " (generator " generator ")"))
         (when manifest (str " declared in " manifest)))
    (str (if missing "MISSING" "UNREADABLE") ": project " project " "
         (name (or missing unreadable)) " " (str/join ", " paths))))

(defn mark-plan
  "Result `res` of `plan` for stack `stack-id` with the preflight problems of
   every project the stack brings up (`plan-problems`) under `:problems`, on
   the plan (its `:text` saying so) or on the error. `res` unchanged when
   there are none."
  [res settings stack-id exists?]
  (let [problems (plan-problems settings stack-id exists?)]
    (cond
      (empty? problems) res
      (r/ok? res) (update res :ok #(cond-> (assoc % :problems problems)
                                     (string? (:text %))
                                     (update :text str "\n" (str/join "\n" (map problem-line problems)))))
      :else (assoc res :problems problems))))

(m/=> mark-plan [:=> [:cat :map :map :any Exists] :map])
