(ns hive-compose.stub
  "An in-memory IComposeEngine: a world of projects with running services, a
   recording of every call, and faults injectable per method."
  (:require [hive-compose.port :as port]
            [hive-compose.promote.profile :as profile]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- record! [world call]
  (swap! world update :calls conj call)
  ;; the call hook (`on-call!`) runs on the calling thread, before the call acts
  (when-let [f (:on-call @world)] (f call)))

(defn- fault [world method]
  (when (contains? (:fail @world) method)
    (r/err :stub/fault {:method method})))

(defn- undefined
  "compose's refusal when `services` names one the world marks :undefined."
  [world services]
  (when-let [s (first (filter (or (:undefined @world) #{}) services))]
    (r/err :compose/command-failed {:exit 1 :stderr (str "no such service: " s "\n")})))

(defn- unset
  "compose's refusal to load a project whose files need a variable the
   world marks unset (`unset!`)."
  [world p]
  (when-let [v (get-in @world [:unset (profile/project p)])]
    (r/err :compose/command-failed
           {:exit 1 :stderr (str "error while interpolating services: required variable "
                                 v " is missing a value: set it\n")})))

(defn unset!
  "Make every compose call that loads `project`'s files refuse, naming `var`
   as a required variable with no value. Container calls by name still work."
  [e project var]
  (swap! (:world e) assoc-in [:unset project] var))

(defn undefine!
  "Make compose refuse `services` as no longer defined."
  [e & services]
  (swap! (:world e) update :undefined (fnil into #{}) services))

(defn- enabled
  "Services of `model` enabled under native `profiles`: always-on plus members."
  [model profiles]
  (sort (for [[svc {ps :profiles}] model
              :when (or (empty? ps) (some (set profiles) ps))]
          svc)))

(defn- closure
  "`targets` plus everything they transitively depend on in `model`, the
   `required: false` (:optional) entries included, as `compose config` does."
  [model targets]
  (loop [seen (sorted-set) todo (vec targets)]
    (if-let [[s & more] (seq todo)]
      (if (seen s)
        (recur seen (vec more))
        (recur (conj seen s) (-> (vec more)
                                 (into (get-in model [s :deps]))
                                 (into (get-in model [s :optional])))))
      (vec seen))))

(defn- image-ref
  "The image reference service `s` of compose project `project` runs: its
   model :image, else <project>-<service>."
  [w project s]
  (or (get-in w [:projects project s :image]) (str project "-" s)))

(defn- current-image
  "The image id reference `ref` names now: the last build's, else a fixed
   initial id."
  [w ref]
  (get-in w [:image-ids ref] (str "sha256:initial-" ref)))

(defn- inputs-of
  "What compose recreates service `s` on, as the stub models it: dir, files,
   the env it reads (every var, unless `reads!` named its vars) and the id
   of the image its reference names now (a rebuilt image recreates it)."
  [w p s]
  (let [reads (get-in w [:reads (profile/project p) s])]
    [(:profile/dir p) (vec (:profile/files p))
     (cond-> (:profile/env p) reads (select-keys reads))
     (current-image w (image-ref w (profile/project p) s))]))

(defn- recreate-changed!
  "As compose: a service whose inputs changed (or that has no container, or
   any when `force?`) gets a new container id; the others keep theirs."
  [world p services force?]
  (let [project (profile/project p)]
    (swap! world
           (fn [w]
             (reduce (fn [w s]
                       (let [cur (get-in w [:cids project s])
                             in (inputs-of w p s)]
                         (if (and cur (not force?) (= in (get-in w [:cinputs project s])))
                           w
                           (-> w
                               (update :cid-seq (fnil inc 0))
                               (as-> w (assoc-in w [:cids project s] (str s "-" (:cid-seq w))))
                               (assoc-in [:cinputs project s] in)))))
                     w services)))))

(defrecord StubEngine [world]
  port/IComposeEngine
  (-version [_] (or (fault world :version) (r/ok (get @world :version "stub-2.29.0"))))
  (-closure [_ p]
    (record! world [:closure (:profile/id p)])
    (or (fault world :closure)
        (if-let [c (get-in @world [:closures (:profile/id p)])]
          (r/ok (vec (sort c)))
          ;; an isolated run's project is a copy of its base project's model
          (let [model (or (get-in @world [:projects (profile/project p)])
                          (get-in @world [:projects (:profile/base-project p)]))
                targets (or (seq (:profile/services p)) (enabled model (:profile/compose-profiles p)))]
            (if-let [missing (first (remove model targets))]
              (r/err :compose/command-failed {:exit 1 :stderr (str "no such service: " missing)})
              (r/ok (closure model targets)))))))
  (-listed [_ p]
    (or (fault world :listed)
        (r/ok (vec (enabled (get-in @world [:projects (profile/project p)]) (:profile/compose-profiles p))))))
  (-profiles [_ p]
    (r/ok (into #{} (mapcat :profiles) (vals (get-in @world [:projects (profile/project p)])))))
  (-running [_ p]
    (or (fault world :running)
        (r/ok (into (sorted-set) (get-in @world [:running (profile/project p)])))))
  (-projects [_]
    (r/ok (or (:ls @world)
              (mapv (fn [[k v]] {:name k :status (str "running(" (count v) ")") :config-files ""})
                    (:running @world)))))
  (-up! [_ p services]
    (record! world [:up (profile/project p) (vec services)])
    (swap! world assoc :last-up-no-deps? (boolean (:profile/no-deps? p)))
    (swap! world update :ups (fnil conj []) {:profile p :services (vec services)})
    (or (fault world :up)
        (when-let [stderr (get @world :up-stderr)]
          (r/err :compose/command-failed {:exit 1 :stderr stderr}))
        (do (recreate-changed! world p services false)
            (swap! world update-in [:running (profile/project p)] (fnil into #{}) services)
            (when (:profile/run p) ((resolve 'hive-compose.stub/create-run-volumes!) (->StubEngine world) p))
            (r/ok {:out ""}))))
  (-stop! [_ p services]
    (record! world [:stop (profile/project p) (vec services)])
    (or (fault world :stop)
        (unset world p)
        (undefined world services)
        (do (swap! world update-in [:running (profile/project p)] #(reduce disj (or % #{}) services))
            (r/ok {:out ""}))))
  (-down! [_ p services]
    (record! world [:down (profile/project p) (vec services)])
    (or (fault world :down)
        (unset world p)
        (undefined world services)
        (do (swap! world update-in [:running (profile/project p)] #(reduce disj (or % #{}) services))
            (r/ok {:out ""}))))
  (-restart! [_ p services recreate?]
    (record! world [(if recreate? :recreate :restart) (profile/project p) (vec services)])
    (swap! world update :restarts (fnil conj []) {:profile p :services (vec services) :recreate? recreate?})
    (or (fault world :restart)
        (do (when recreate? (recreate-changed! world p services true))
            (swap! world update-in [:running (profile/project p)] (fnil into #{}) services)
            (r/ok {:out ""}))))
  (-logs [_ p services tail]
    (record! world [:logs (profile/project p) (vec services) tail])
    (or (fault world :logs)
        (r/ok {:out (get-in @world [:logs (profile/project p)] "log")})))

  port/IDependencyGraph
  ;; As `compose config --format json [targets]`: the targets' closure when
  ;; the profile names services, else what its native profiles enable. A
  ;; graph injected under :graphs answers as is (an engine that disagrees).
  (-dependencies [_ p]
    (or (fault world :dependencies)
        (if-let [g (get-in @world [:graphs (profile/project p)])]
          (r/ok g)
          (let [model (get-in @world [:projects (profile/project p)])
                shown (set (closure model (or (seq (:profile/services p))
                                              (enabled model (:profile/compose-profiles p)))))]
            (r/ok (into {}
                        (for [[svc {:keys [deps optional]}] model
                              :when (shown svc)]
                          [svc (merge (zipmap deps (repeat {:required? true}))
                                      (zipmap optional (repeat {:required? false})))])))))))

  port/IContainerControl
  ;; By name: neither an unset variable nor an undefined service refuses it;
  ;; only a service with a running container is acted on.
  (-stop-containers! [_ p services action]
    (record! world [(if (= :down action) :rm-by-name :stop-by-name) (profile/project p) (vec services)])
    (or (fault world :stop-containers)
        (let [project (profile/project p)
              hit (vec (sort (filter (get-in @world [:running project] #{}) services)))]
          (swap! world update-in [:running project] #(reduce disj (or % #{}) hit))
          (r/ok {:out "" :containers (mapv #(str project "-" % "-1") hit)}))))

  port/IPublishedPorts
  ;; {service #{port}} set with `published!`, of the services running now.
  (-published [_ p]
    (or (fault world :published)
        (let [project (profile/project p)
              running (get-in @world [:running project] #{})]
          (r/ok (select-keys (get-in @world [:published project] {}) running)))))

  port/IContainerOwnership
  ;; #{id} set with `live!`; {service {:volumes :ports}} set with `holds!`.
  (-live-containers [_]
    (or (fault world :live-containers) (r/ok (get @world :live #{}))))
  (-resources [_ p services]
    (or (fault world :resources)
        (let [m (get-in @world [:holds (profile/project p)] {})]
          (r/ok {:volumes (into #{} (mapcat #(get-in m [% :volumes])) services)
                 :ports (into #{} (mapcat #(get-in m [% :ports])) services)}))))

  port/IContainerAddresses
  ;; #{ip} set with `addresses!`.
  (-addresses [_ p]
    (or (fault world :addresses)
        (r/ok (get-in @world [:addresses (profile/project p)] #{}))))

  port/IContainerLoad
  ;; {service percent} set with `load!`, of the services running now.
  (-cpu [_ p]
    (or (fault world :cpu)
        (let [project (profile/project p)
              running (get-in @world [:running project] #{})]
          (r/ok (select-keys (get-in @world [:load project] {}) running))))))

;; ---------------------------------------------------------------------------
;; IStackEngine: networks and labelled containers.
;;
;; World keys: :networks {name {:labels {k v} :members {container [alias]}}},
;; :containers {name {:project :service :labels :state :health :networks
;; #{name}}}, :health {[project service] :healthy|:unhealthy|:starting|:none}
;; (default :healthy) set with `health!`. A container is `<project>-<svc>-1`.

(defn- container-name [project svc] (str project "-" svc "-1"))

(defn- has-labels? [want labels]
  (every? (fn [[k v]] (= v (get labels k))) want))

(defn- missing-network [world spec]
  (when-let [n (first (remove (or (:networks @world) {}) (:networks spec)))]
    (r/err :compose/command-failed {:exit 1 :stderr (str "network " n " declared as external, but could not be found\n")})))

(defn- unhealthy [world spec]
  (when (:wait? spec)
    (when-let [s (first (filter #(#{:unhealthy :starting} (get-in @world [:health [(:project spec) %]]))
                                (:services spec)))]
      (r/err :compose/command-failed {:exit 1 :stderr (str "container " (container-name (:project spec) s)
                                                           " is unhealthy\n")}))))

(defn- model-of
  "What the files `files` of project `base` say: the model `file-model!` gave
   that very list ([] is compose's own lookup), else the one of `model!`."
  [w base files]
  (or (get-in w [:file-models base (vec files)])
      (get-in w [:models base])))

(defn- spec-volumes
  "{key volume} of the model ProjectSpec `spec` comes up with. A spec that
   names no file runs with an override, so from the base file alone, as the
   CLI engine brings it up."
  [w {:keys [dir files]}]
  (get (model-of w (profile/default-project dir) (or (seq files) ["compose.yaml"])) "volumes"))

(defn- labelled-external
  "As compose: an override that labels an external volume is refused."
  [world spec]
  (when-let [k (first (filter #(get-in (spec-volumes @world spec) [% "external"]) (keys (:volume-labels spec))))]
    (r/err :compose/command-failed
           {:exit 1 :stderr (str "volumes." k ": conflicting parameters \"external\" and \"labels\" specified\n")})))

(defn- create-spec-volumes
  "World `w` after compose created the volumes of ProjectSpec `spec`: every
   non-external volume of the files it comes up with, under the `name:` the
   file gives it, whatever that name looks like, else `<project>_<key>`,
   with compose's labels and the spec's :volume-labels. One that exists stays
   as it is."
  [w {:keys [project volume-labels] :as spec}]
  (reduce (fn [w [k v]]
            (let [nm (or (get v "name") (str project "_" k))]
              (update-in w [:volumes nm]
                         #(or % {:labels (merge {"com.docker.compose.project" project
                                                 "com.docker.compose.volume" k}
                                                (get volume-labels k))
                                 :created-at (:volume-time w 0)}))))
          w
          (remove #(get (val %) "external") (spec-volumes w spec))))

(extend-type StubEngine
  port/IStackEngine
  (-network-create! [{:keys [world]} network labels]
    (record! world [:network-create network labels])
    (or (fault world :network-create)
        (if (get-in @world [:networks network])
          (r/ok {:network network :created? false})
          (do (swap! world assoc-in [:networks network] {:labels (into {} labels) :members {}})
              (r/ok {:network network :created? true})))))
  (-network-rm! [{:keys [world]} network]
    (record! world [:network-rm network])
    (or (fault world :network-rm)
        (if-let [{:keys [members]} (get-in @world [:networks network])]
          (do (swap! world (fn [w]
                             (-> (reduce (fn [w c] (update-in w [:containers c :networks] disj network))
                                         w (keys members))
                                 (update :networks dissoc network))))
              (r/ok {:network network :removed? true :disconnected (vec (sort (keys members)))}))
          (r/ok {:network network :removed? false :disconnected []}))))
  (-network-connect! [{:keys [world]} network {:keys [project service]} aliases]
    (record! world [:network-connect network project service (vec aliases)])
    (or (fault world :network-connect)
        (let [c (container-name project service)]
          (cond
            (not (get-in @world [:networks network]))
            (r/err :compose/command-failed {:exit 1 :stderr (str "network " network " not found\n")})
            (not (get-in @world [:containers c]))
            (r/err :compose/no-container {:project project :service service :network network})
            :else
            (do (swap! world #(-> %
                                  (assoc-in [:networks network :members c] (vec aliases))
                                  (update-in [:containers c :networks] (fnil conj #{}) network)))
                (r/ok {:network network :containers [c]}))))))
  (-up-project! [{:keys [world]} spec]
    (record! world [:up-project (:project spec) (vec (:services spec))
                    (select-keys spec [:labels :networks :wait? :container-env :files :service-overrides])])
    (if (empty? (:services spec))
      (r/ok {:out "" :skipped :no-services})
      (or (fault world :up-project)
          (missing-network world spec)
          (labelled-external world spec)
          ;; as compose: `up` starts the depends_on of what it names (unless
          ;; :no-deps?); the model is the one of the project the files define.
          (let [{:keys [project labels networks]} spec
                ;; the files define the model: that of the project the dir names
                model (or (get-in @world [:projects project])
                          (get-in @world [:projects (profile/default-project (:dir spec))])
                          {})
                services (if (or (:no-deps? spec) (empty? model))
                           (vec (:services spec))
                           (closure model (filter model (:services spec))))
                services (vec (distinct (concat services (remove model (:services spec)))))]
            (swap! world
                   (fn [w]
                     (-> (reduce (fn [w s]
                                   (let [c (container-name project s)
                                         nets (set networks)
                                         w (reduce #(assoc-in %1 [:networks %2 :members c] [s]) w nets)]
                                     (assoc-in w [:containers c]
                                               {:project project :service s
                                                :labels (merge {"com.docker.compose.project" project
                                                                "com.docker.compose.service" s}
                                                               labels)
                                                :state "running"
                                                :health (get-in w [:health [project s]] :healthy)
                                                :networks nets})))
                                 w services)
                         (create-spec-volumes spec)
                         (update-in [:running project] (fnil into #{}) services))))
            (or (unhealthy world spec)
                (r/ok {:out ""}))))))
  (-down-project! [{:keys [world]} spec]
    (record! world [:down-project (:project spec) (if (:all? spec) :all (vec (:services spec)))])
    (or (fault world :down-project)
        (let [{:keys [project]} spec
              gone (if (:all? spec)
                     (set (or (get-in @world [:running project]) #{}))
                     (set (:services spec)))
              names (set (map #(container-name project %) gone))]
          (swap! world (fn [w]
                         (-> w
                             (update :containers #(apply dissoc % names))
                             (update :networks (fn [ns] (into {} (for [[n m] ns]
                                                                   [n (update m :members #(apply dissoc % names))]))))
                             (update-in [:running project] #(reduce disj (or % #{}) gone)))))
          (r/ok {:out ""}))))
  (-running-labelled [{:keys [world]} labels]
    (or (fault world :running-labelled)
        (r/ok (vec (sort-by :name
                            (for [[nm c] (:containers @world)
                                  :when (has-labels? labels (:labels c))]
                              (assoc (select-keys c [:project :service :labels :state :health]) :name nm)))))))
  (-networks-labelled [{:keys [world]} labels]
    (or (fault world :networks-labelled)
        (r/ok (vec (sort-by :name
                            (for [[nm n] (:networks @world)
                                  :when (has-labels? labels (:labels n))]
                              {:name nm :labels (:labels n)})))))))

(defn volume-time!
  "Volumes an up creates from now on are created at `ms`."
  [e ms]
  (swap! (:world e) assoc :volume-time ms))

(defn health!
  "Make the container of `service` in compose project `project` report `h`
   (:healthy :unhealthy :starting :none); `up --wait` fails on :unhealthy or
   :starting, as compose's does on a timeout."
  [e project service h]
  (swap! (:world e) (fn [w]
                      (cond-> (assoc-in w [:health [project service]] h)
                        (get-in w [:containers (container-name project service)])
                        (assoc-in [:containers (container-name project service) :health] h)))))

(defn networks
  "{name {:labels :members {container [alias]}}} of the stub world."
  [e]
  (:networks @(:world e) {}))

(defn containers
  "{name {:project :service :labels :state :health :networks}} of the stub world."
  [e]
  (:containers @(:world e) {}))

(defn engine
  "StubEngine over `closures` ({preset-id [service]}), `running`
   ({project #{service}}) and compose `projects`
   ({project {service {:deps [service] :profiles #{name}}}})."
  ([closures] (engine closures {}))
  ([closures running] (engine closures running {}))
  ([closures running projects]
   (->StubEngine (atom {:closures closures :running running :projects projects :calls [] :fail #{}}))))

(defn calls [e] (:calls @(:world e)))

(defn on-call!
  "Run `f` with every recorded call `[method ..]`, on the calling thread,
   before the call acts on the world: a test blocks a thread there to force
   an interleaving. nil removes the hook."
  [e f]
  (swap! (:world e) assoc :on-call f))
(defn running [e project] (get-in @(:world e) [:running project] #{}))
(defn fail! [e & methods] (swap! (:world e) update :fail into methods))

(defn published!
  "Make the running services of `project` publish host ports `m` ({service #{port}})."
  [e project m]
  (swap! (:world e) assoc-in [:published project] m))

(defn load!
  "Make the running services of `project` use CPU `m` ({service percent})."
  [e project m]
  (swap! (:world e) assoc-in [:load project] m))

(defn addresses!
  "Make the containers of `project` hold network addresses `ips`."
  [e project ips]
  (swap! (:world e) assoc-in [:addresses project] (set ips)))

(defn graph!
  "Make `-dependencies` answer `g` for `project`, whatever the model says."
  [e project g]
  (swap! (:world e) assoc-in [:graphs project] g))

(defn logs!
  "Make `-logs` of compose project `project` answer `text` (as `compose logs` prints it)."
  [e project text]
  (swap! (:world e) assoc-in [:logs project] text))

(defn holds!
  "Make the services of `project` mount volumes and publish ports `m`
   ({service {:volumes #{name} :ports #{port}}})."
  [e project m]
  (swap! (:world e) assoc-in [:holds project] m))

(extend-type StubEngine
  port/IHostPorts
  ;; {service [Binding]} set with `host-bindings!`; {port {:holder :kind}}
  ;; set with `listening!`.
  (-host-bindings [{:keys [world]} p services]
    (or (fault world :host-bindings)
        (r/ok (select-keys (get-in @world [:bindings (profile/project p)] {}) services))))
  (-listeners [{:keys [world]} ports]
    (or (fault world :listeners)
        (r/ok (select-keys (:listening @world {}) ports)))))

(defn host-bindings!
  "Make the services of `project` publish host port bindings `m`
   ({service [{:port :host-ip :target :override}]})."
  [e project m]
  (swap! (:world e) assoc-in [:bindings project] m))

(defn listening!
  "Make host ports `m` ({port {:holder :kind}}) held by something now."
  [e m]
  (swap! (:world e) assoc :listening m))

(extend-type StubEngine
  port/IProjectVolumes
  ;; world key :volumes {name {:labels {k v} :created-at ms}}: what an up
  ;; created, and what `project-volumes!` put there
  (-project-volumes [{:keys [world]} cp]
    (or (fault world :project-volumes)
        (r/ok (vec (sort (for [[n v] (:volumes @world)
                               :when (= cp (get-in v [:labels "com.docker.compose.project"]))]
                           n))))))
  (-volume-facts [{:keys [world]} names]
    (or (fault world :volume-facts)
        (r/ok (update-vals (select-keys (:volumes @world) names) #(select-keys % [:labels :created-at])))))
  (-remove-volumes! [{:keys [world]} names]
    (record! world [:remove-volumes (vec names)])
    (or (fault world :remove-volumes)
        (when-let [n (first (filter #(get-in @world [:volumes % :in-use?]) names))]
          (r/err :compose/command-failed {:exit 1 :stderr (str "volume is in use: " n "\n")}))
        (do (swap! world update :volumes #(apply dissoc % names))
            (r/ok {:removed (vec names)})))))

(defn project-volumes!
  "Make compose projects own named volumes `m` ({compose-project #{name}}),
   created at `volume-time!` with no label but compose's own."
  [e m]
  (swap! (:world e)
         (fn [w]
           (update w :volumes merge
                   (into {} (for [[cp names] m nm names]
                              [nm {:labels {"com.docker.compose.project" cp "com.docker.compose.volume" nm}
                                   :created-at (:volume-time w 0)}]))))))

(defn project-volumes
  "#{name} the stub world's compose project `cp` owns."
  [e cp]
  (set (:ok (port/-project-volumes e cp))))

;; ---------------------------------------------------------------------------
;; IDataExec: `docker exec` into a running container of the world. Every call
;; is recorded as [:exec project service argv env]; `exec-fails!` makes an
;; argv holding a given text exit non-zero with a stderr.

(extend-type StubEngine
  port/IDataExec
  (-exec! [{:keys [world]} {:keys [project service]} argv opts]
    (record! world [:exec project service (vec argv) (:env opts {})])
    (or (fault world :exec)
        (let [c (get-in @world [:containers (container-name project service)])]
          (if-not (= "running" (:state c))
            (r/err :compose/no-container {:project project :service service})
            (if-let [[_ stderr] (first (filter (fn [[text _]] (some #(.contains ^String % text) argv))
                                               (:exec-fails @world)))]
              (r/err :compose/command-failed {:exit 1 :stderr stderr})
              (r/ok {:exit 0 :out ""})))))))

(extend-type StubEngine
  port/IDirProbe
  ;; every dir exists unless `remove-dir!` named it
  (-dir-exists? [{:keys [world]} dir] (not (contains? (:missing-dirs @world #{}) dir))))

(defn remove-dir!
  "Make `dir` count as removed (a checkout deleted under a running section)."
  [e dir]
  (swap! (:world e) update :missing-dirs (fnil conj #{}) dir))

(extend-type StubEngine
  port/IContainerIds
  (-container-ids [{:keys [world]} p services]
    (or (fault world :container-ids)
        (r/ok (select-keys (get-in @world [:cids (profile/project p)] {}) services)))))

;; ---------------------------------------------------------------------------
;; IImageBuilder: a model service with :build? true declares `build:`; its
;; image is its :image, else <compose project>-<service>. Every build is
;; recorded as [:build project services opts] and under :builds with the
;; Profile it ran with; each built image gets a fresh id. `build-fails!`
;; makes a build fail with a given output.

(defn- image-of [project svc m]
  (or (:image m) (str project "-" svc)))

(extend-type StubEngine
  port/IImageBuilder
  (-build-facts [{:keys [world]} p]
    (record! world [:build-facts (:profile/id p)])
    (or (fault world :build-facts)
        (unset world p)
        (let [project (profile/project p)
              model (get-in @world [:projects project])
              targets (or (seq (:profile/services p)) (enabled model (:profile/compose-profiles p)))]
          (if-let [missing (first (remove model targets))]
            (r/err :compose/command-failed {:exit 1 :stderr (str "no such service: " missing)})
            (r/ok (into (sorted-map)
                        (for [s (closure model targets)
                              :let [m (get model s)]]
                          [s {:build? (boolean (:build? m)) :image (image-of project s m)}])))))))
  (-build! [{:keys [world]} p services opts]
    (record! world [:build (profile/project p) (vec services) opts])
    (swap! world update :builds (fnil conj []) {:profile p :services (vec services) :opts opts})
    (or (fault world :build)
        (:build-error @world)
        (when-let [out (:build-fails @world)]
          (r/err :compose/command-failed {:exit 17 :stderr out}))
        (let [project (profile/project p)
              model (get-in @world [:projects project])]
          ;; a fully cached build (`cached-builds!`) leaves every id as it was
          (when-not (:build-cached? @world)
            (swap! world (fn [w]
                           (reduce (fn [w s]
                                     (let [w (update w :image-seq (fnil inc 0))]
                                       (assoc-in w [:image-ids (image-of project s (get model s))]
                                                 (format "sha256:%064d" (:image-seq w)))))
                                   w services))))
          (r/ok {:out "built"}))))
  (-image-ids [{:keys [world]} refs]
    (record! world [:image-ids (vec refs)])
    (or (fault world :image-ids)
        (r/ok (into {} (for [ref refs] [ref (current-image @world ref)]))))))

;; IRunningImages: the image id a running container was created from is the
;; one its reference named at its last create (`recreate-changed!`); a
;; service started outside (`run-outside!`) has no known container.
(extend-type StubEngine
  port/IRunningImages
  (-running-images [{:keys [world]} p services]
    (record! world [:running-images (profile/project p) (vec services)])
    (or (fault world :running-images)
        (let [w @world
              project (profile/project p)
              running (get-in w [:running project] #{})]
          (r/ok (into (sorted-map)
                      (for [s services
                            :let [in (get-in w [:cinputs project s])]
                            :when (and (running s) in)]
                        [s {:id (peek in) :ref (image-ref w project s)}])))))))

(defn build-error!
  "Make every build answer Result error `err` as is (nil: builds pass)."
  [e err]
  (swap! (:world e) assoc :build-error err))

(defn cached-builds!
  "Make builds leave every image id as it was (`on?` true), as a build whose
   every layer is cached does."
  [e on?]
  (swap! (:world e) assoc :build-cached? (boolean on?)))

(defn build-fails!
  "Make every build fail (exit 17) with output `text`; nil makes builds pass."
  [e text]
  (swap! (:world e) assoc :build-fails text))

(defn builds
  "[{:profile :services :opts}] of every -build! so far."
  [e]
  (:builds @(:world e) []))

(defn image-ids
  "{ref id} of the images the stub world holds."
  [e]
  (:image-ids @(:world e) {}))

(defn ups
  "[{:profile :services}] of every -up! so far: the Profile each ran with."
  [e]
  (:ups @(:world e) []))

(defn restarts
  "[{:profile :services :recreate?}] of every -restart! so far."
  [e]
  (:restarts @(:world e) []))

(defn run-outside!
  "Make `services` of `project` run, as started outside the addon."
  [e project services]
  (swap! (:world e) update-in [:running project] (fnil into #{}) services))

(defn halt!
  "Make `services` of `project` stop running (a container that died)."
  [e project services]
  (swap! (:world e) update-in [:running project] #(reduce disj (or % #{}) services)))

(defn reads!
  "Make service `s` of `project` read only env vars `vars`: a call whose
   other vars differ leaves its container as it is."
  [e project s vars]
  (swap! (:world e) assoc-in [:reads project s] (vec vars)))

(defn container-ids
  "{service id} of compose project `project` in the stub world."
  [e project]
  (get-in @(:world e) [:cids project] {}))

(defn exec-fails!
  "Make every exec whose argv holds `text` in an argument fail with `stderr`."
  [e text stderr]
  (swap! (:world e) update :exec-fails (fnil assoc {}) text stderr))

(defn execs
  "[[:exec project service argv env] ...] recorded so far."
  [e]
  (filterv #(= :exec (first %)) (calls e)))

;; ---------------------------------------------------------------------------
;; IIsolatedRuns. World keys: :models {base-project model} (what the project's
;; files say, string keys: a volume with a "name" has one of its own, one
;; without gets it from the compose project, as `-model` answers it),
;; :images {tag id},
;; :volumes {name {:labels {k v} :in-use? bool}}, :run-bindings {compose-project
;; {svc {port host}}}, :image-of {compose-project {svc id}}. `-up!` of an
;; isolated profile creates the run's compose-derived volumes. Every call is
;; recorded: [:model project override], [:remove-volumes names].

(defn model! [e base model] (swap! (:world e) assoc-in [:models base] model))
(defn file-model!
  "Make the files `files` of project `base` say `model`, whatever `model!`
   says; [] is what compose finds when it is given no -f."
  [e base files model]
  (swap! (:world e) assoc-in [:file-models base (vec files)] model))
(defn images! [e m] (swap! (:world e) update :images merge m))
(defn volumes! [e m] (swap! (:world e) update :volumes merge m))
(defn volumes [e] (:volumes @(:world e) {}))
;; :run-bindings, apart from IHostPorts' :bindings ({service [Binding]})
(defn bindings! [e cp m] (swap! (:world e) assoc-in [:run-bindings cp] m))

(extend-type StubEngine
  port/IIsolatedRuns
  (-model [{:keys [world]} p]
    (record! world [:model (profile/project p) (:profile/override p)])
    (or (fault world :model)
        (let [base (or (:profile/base-project p) (profile/project p))]
          (if-let [m (model-of @world base (:profile/files p))]
            ;; as compose: a volume the file gives no `name:` is named after
            ;; the project it is read under; a `name:` stays what it is
            (r/ok (-> m
                      (assoc "name" (profile/project p))
                      ;; as compose interpolates ${HIVE_PORT_OFFSET} into a service's env
                      (cond-> (get (:profile/env p) "HIVE_PORT_OFFSET")
                        (assoc-in ["x-interpolated" "OFFSET"] (get (:profile/env p) "HIVE_PORT_OFFSET")))
                      (update "volumes" #(into {} (for [[k v] %]
                                                    [k (merge {"name" (str (profile/project p) "_" k)} v)])))))
            (r/err :compose/command-failed {:exit 1 :stderr "no configuration file provided: not found\n"})))))
  (-run-image-ids [{:keys [world]} images]
    ;; as the CLI adapter: a ref is matched normalised (`x` is `x:latest`)
    (r/ok (into (sorted-map)
                (keep (fn [i] (let [n ((requiring-resolve 'hive-compose.promote.isolated/normalize-ref) i)
                                    have (:images @world)]
                                (when-let [id (or (get have i) (get have n)
                                                  (get have (clojure.string/replace n #":latest$" "")))]
                                  [i id]))))
                images)))
  (-run-facts [{:keys [world]} p]
    (let [cp (profile/project p)]
      (r/ok {:ports (get-in @world [:run-bindings cp] {})
             :images (into (sorted-map) (for [s (get-in @world [:running cp])]
                                          [s (get-in @world [:image-of cp s] (str "sha256:" s))]))})))
  (-run-volumes [{:keys [world]} cp]
    (r/ok (vec (sort-by :name (for [[n v] (:volumes @world)
                                    :when (= cp (get-in v [:labels "com.docker.compose.project"]))]
                                {:name n :labels (:labels v)})))))
  (-remove-run-leftovers! [{:keys [world]} cp]
    (record! world [:remove-run-leftovers cp])
    (let [cs (for [[n c] (:containers @world) :when (= cp (get-in c [:labels "com.docker.compose.project"]))] [n c])
          running (vec (sort (for [[n c] cs :when (= "running" (:state c))] n)))
          gone (vec (sort (for [[n c] cs :when (not= "running" (:state c))] n)))]
      (swap! world update :containers #(apply dissoc % gone))
      (when (empty? running) (swap! world update-in [:running cp] (constantly #{})))
      (r/ok {:containers gone :networks [] :kept (mapv (fn [n] {:name n :reason :running}) running)})))
  (-remove-run-volumes! [{:keys [world]} names]
    (record! world [:remove-volumes (vec names)])
    (r/ok (reduce (fn [acc n]
                    (cond
                      (get-in @world [:volumes n :in-use?]) (update acc :kept conj {:name n :reason :in-use})
                      (get-in @world [:volumes n]) (do (swap! world update :volumes dissoc n)
                                                       (update acc :removed conj n))
                      :else (update acc :kept conj {:name n :reason :failed})))
                  {:removed [] :kept []}
                  names))))

(defn create-run-volumes!
  "What compose does on `up` of isolated profile `p`: create the run's own
   compose-derived volumes `<project>_<key>` of the model's non-external
   volumes without an explicit name, labelled with the run's project."
  [e p]
  (let [cp (profile/project p)
        base (:profile/base-project p)
        model (get-in @(:world e) [:models base])]
    (doseq [[k v] (get model "volumes")
            :when (not (get v "external"))
            ;; borrowed through the override (declared external there)
            :when (not (some->> (:profile/override p) slurp
                                (re-find (re-pattern (str "(?m)^  \"" k "\":\\n(?:    .*\\n)*?    \"external\": true")))))
            :when (nil? (get v "name"))]
      ;; as compose: the override's `labels:` of the volume land on it at creation
      (swap! (:world e) assoc-in [:volumes (str cp "_" k)]
             {:labels (merge {"com.docker.compose.project" cp "com.docker.compose.volume" k}
                             (when (some-> (:profile/override p) slurp
                                           (clojure.string/includes? "\"hive.compose.run\""))
                               {"hive.compose.run" (:profile/run p) "hive.compose.base" base}))}))))
