(ns hive-compose.port
  "The compose engine port. Every method answers a Result.")

;; SPDX-License-Identifier: MIT

(defprotocol IComposeEngine
  (-version [e]
    "Result<string>: the engine's version, or why it is unavailable.")
  (-closure [e profile]
    "Result<[service]>: the services `profile` needs, its depends_on closure included.")
  (-listed [e profile]
    "Result<[service]>: services enabled for `profile`: the always-on ones plus those of its native compose profiles.")
  (-profiles [e profile]
    "Result<#{name}>: native compose profiles declared by the profile's project.")
  (-running [e profile]
    "Result<#{service}>: services of the profile's project whose containers are running.")
  (-projects [e]
    "Result<[{:name :status :config-files}]>: every compose project on the host.")
  (-up! [e profile services]
    "Result<{:out}>: start `services` detached. An empty `services` is a no-op.")
  (-stop! [e profile services]
    "Result<{:out}>: stop `services`, keeping containers and volumes. Empty is a no-op.")
  (-down! [e profile services]
    "Result<{:out}>: remove the containers of `services`, never volumes. Empty is a no-op.")
  (-restart! [e profile services recreate?]
    "Result<{:out}>: restart the containers of `services` in place, or, when
     `recreate?`, recreate them (never their depends_on, never volumes). Empty is a no-op.")
  (-logs [e profile services tail]
    "Result<{:out}>: the last `tail` log lines of `services` (all when empty)."))

(defprotocol IDependencyGraph
  "Optional engine capability: the depends_on edges of a project, so `up` can
   leave out what the compose file marks `required: false`. An engine without
   it closes over every depends_on entry, as before."
  (-dependencies [e profile]
    "Result<{service {dep {:required? bool}}}>: the depends_on edges of the services the profile's project defines."))

(defprotocol IContainerControl
  "Optional engine capability: release a project's containers by name, found
   by their compose labels, without loading its compose files. What an
   adopted section runs may come from a file its project does not name, and
   a file that needs a variable nobody set cannot be loaded at all; neither
   keeps a release by name from running."
  (-stop-containers! [e profile services action]
    "Result<{:out :containers [name]}>: stop (`action` :stop) or remove
     (:down, never volumes) the containers of `services` in the profile's
     compose project, addressed by container name. A service with no
     container is skipped. Empty `services` is a no-op."))

(defprotocol IPublishedPorts
  "Optional engine capability: the host ports the running containers of a
   project publish, so connections to them can count as use."
  (-published [e profile]
    "Result<{service #{port}}>: the host ports published by the running containers of the profile's project."))

(defprotocol IHostPorts
  "Optional engine capability: the host ports services WOULD publish and who
   holds a host port now, so a stack is refused before its up fails on a port
   another container or process already binds (friction
   20261127233900-75c4a678)."
  (-host-bindings [e profile services]
    "Result<{service [{:port n :host-ip s? :target n? :override VAR?}]}>: the host ports `services` of the profile's project publish as configured now, with the variable whose value sets each port when the compose file interpolates one (${VAR:-default}).")
  (-listeners [e ports]
    "Result<{port {:holder s :kind :container|:process}}>: of `ports`, those something listens on now, and who: the container publishing it, else a host process."))

(defprotocol IHostPressure
  "Optional host capability beside IHostMemory: swap and load, so admission
   reads the host as it is now (friction 20261123131731-0efefcbd)."
  (-pressure [h]
    "Result<{:swap-free bytes :swap-total bytes :load1 n :cpus n}>, any key absent when unknown. Never a throw."))

(defprotocol IProjectVolumes
  "Optional engine capability: the named volumes a compose project owns,
   and removing named volumes. Used only by stack-down for the run-scoped
   projects of a run, its consumers and its private instances, and there only
   for the volumes the run is proven to have created
   (`hive-compose.promote.run-volumes`). Never for a shared provider."
  (-project-volumes [e compose-project]
    "Result<[name]>: the volumes labelled com.docker.compose.project=<compose-project>, sorted.")
  (-volume-facts [e names]
    "Result<{name {:labels {k v} :created-at ms}}>: the labels of volumes
     `names` and when docker created each (whole seconds; :created-at absent
     when docker does not say).")
  (-remove-volumes! [e names]
    "Result<{:removed [name]}>: remove volumes `names`."))

(defprotocol IContainerAddresses
  "Optional engine capability: the addresses the running containers of a
   project hold on their networks, so the connections they open to the
   project's own published ports are not taken for use of it."
  (-addresses [e profile]
    "Result<#{ip}>: the network addresses of the running containers of the profile's project."))

(defprotocol IContainerLoad
  "Optional engine capability: how busy the running containers of a project
   are, so a section working with no client connected (a batch job, a queue
   worker) can count as use."
  (-cpu [e profile]
    "Result<{service percent}>: the CPU use, in percent of one core, of each
     running service of the profile's project (the busiest of its containers)."))

(defprotocol IDirProbe
  "Optional engine capability: whether a project directory is there, so a
   section whose checkout was removed is not used as the source of a recreate."
  (-dir-exists? [e dir]
    "True when `dir` is an existing directory."))

(defprotocol IContainerIds
  "Optional engine capability: which container runs each service now, so a
   call can say whether it recreated a service or left it alone."
  (-container-ids [e profile services]
    "Result<{service id}>: the id of the container of each of `services` in the
     profile's compose project, by label (no compose file is loaded). A service
     with no container is absent."))

(defprotocol IImageBuilder
  "Optional engine capability: build the images of a section's services with
   the section's compose inputs and under its compose project name, so the
   tags are the ones the project's containers run (card
   20261123112858-6f2c31bc). A build creates, recreates and stops no
   container. See `hive-compose.promote.build` for the data."
  (-build-facts [e profile]
    "Result<{service {:build? bool :image ref}}>: every service of the
     profile's depends_on closure (its named services, else what its native
     profiles enable), whether it declares `build:`, and the image reference
     compose tags its build with (`image:`, else `<project>-<service>`).")
  (-build! [e profile services opts]
    "Result<{:out}>: `compose build` of `services` with the profile's dir,
     files, project name, native profiles and env (secret references read
     now, as for an up). `opts` {:no-cache? bool :pull? bool}. Runs under the
     build timeout. A failing build is :compose/command-failed carrying :exit
     and :stderr (clipped to its tail); one past the timeout :shell/timeout.")
  (-image-ids [e refs]
    "Result<{ref id}>: the image id (sha256:..) each of image references
     `refs` names now. A reference naming no image is absent."))

(defprotocol IRunningImages
  "Optional engine capability: what image each running container of a
   project was created from, so the ownership guard can tell that an `up`
   would recreate a held service because its image was rebuilt since
   (compose recreates a container whose image id changed, config or not).
   With `IImageBuilder/-image-ids` it gives both sides of that comparison.
   An engine without it: the guard cannot see a rebuilt image and says so."
  (-running-images [e profile services]
    "Result<{service {:id image-id :ref image-ref}}>: for each of `services`
     with a RUNNING container in the profile's compose project (by label, no
     compose file loaded), the image id the container was created from and
     the image reference it was created with. A service with no running
     container is absent."))

(defprotocol ISwarm
  "The agents working beside the addon and the channel that reaches them."
  (-agents [s]
    "Result<[{:agent/id :agent/status :agent/cwd}]>: the live agents of the
     swarm, or an error when no swarm answers (no host).")
  (-notify! [s event data]
    "Result<{:channel :direct|:broadcast ..}>: tell the swarm about `event` (a
     keyword) with `data` ({:message string ..}). With `:to` (an agent id) in
     `data` the notice is meant for that agent alone: :direct when it went to
     it, :broadcast (with :fallback? true) when no directed channel resolved.
     A notice that cannot be delivered is an error, never a throw."))

(defprotocol IActivity
  "Who talks to a local port right now."
  (-peers [a ports]
    "{port #{peer}}: the remote endpoints (\"addr:port\") of the TCP
     connections accepted on each of local `ports`, listening sockets left
     out. A port nobody is connected to is absent."))

(defprotocol IProgramRunner
  "Host programs: the processes a section runs outside compose."
  (-facts [r dir]
    "Result<{file-name parsed}>: the build files of `dir` (shadow-cljs.edn, deps.edn, bb.edn as EDN; project.clj as true).")
  (-start! [r program log]
    "Result<{:pid}>: start resolved `program` detached, leading its own process group, output appended to `log`.")
  (-alive? [r pid]
    "True while the process `pid` lives.")
  (-listening? [r port]
    "True when something accepts connections on local `port`.")
  (-nrepl-port [r dir]
    "The port in `dir`'s .nrepl-port file, nil when absent.")
  (-halt! [r pid]
    "Result<{:pid :stopped?}>: terminate the process group `pid` leads. Halting a dead pid succeeds."))

(defprotocol IProgramOutcome
  "Optional runner capability: what a started program left behind once its
   process is gone, so a program that dies right after start can say why. A
   runner without it reports the death alone."
  (-exit-code [r pid]
    "The exit code of `pid`, started by this runner and since exited; nil while
     it lives or when this runner did not start it (a pid kept across a restart).")
  (-log-tail [r log n]
    "[line]: the last `n` non-blank lines of the program log `log`, [] when it is absent."))

(defprotocol IProcessTable
  "The host's processes, as a value: what a dead rootless dockerd left
   running is read from it (see `hive-compose.promote.orphan`)."
  (-snapshot [t]
    "Result<Snapshot>: {:manager-pid :subuid :procs}, see
     `hive-compose.promote.orphan`. An error when the table cannot be read
     (another OS, no /proc), never a throw."))

(defprotocol ITraceQuery
  "The traces a stack's services exported, read back from the trace store
   (Tempo, ClickHouse ..), so a failed test can be explained by the spans
   that carry its test.id. See `hive-compose.promote.trace` for the data."
  (-find-traces [q query]
    "Result<[{:trace/id :trace/root-service :trace/root-name :trace/start-ms
     :trace/duration-ms}]>: the traces with a span matching every entry of
     `(:attrs query)` ({\"hive.run.id\" \"r1\" \"test.id\" \"t\"}) that started
     between `:start-ms` and `:end-ms` (epoch ms, both optional), at most
     `:limit` of them. None found is an empty vector, not an error.")
  (-trace [q trace-id]
    "Result<{:trace/id :trace/spans [{:span/id :span/parent-id :span/name
     :span/service :span/start-ms :span/duration-ms :span/status
     :span/status-message :span/attrs}]}>: every span of the trace `trace-id`
     (hex). :span/status is :ok, :error or :unset. A trace the store does not
     hold is :trace/not-found.")
  (-health [q]
    "Result<{:ready? true}>: the trace store answers, or why it does not."))

(defprotocol IHostMemory
  "The host's memory, so a stack plan can be admitted against what is free
   and the reaper can relieve pressure (hc-16a). Stubbed in tests."
  (-mem-available [m]
    "Result<long>: MemAvailable in bytes (Linux /proc/meminfo), or why it
     cannot be read. Never a throw."))

(defprotocol IContainerOwnership
  "Optional engine capability: which containers the daemon runs and what a
   section's services hold, so a process can be told apart from the
   containers that own it, and its holdings matched to a section."
  (-live-containers [e]
    "Result<#{id}>: full ids of every container the daemon reports running.")
  (-resources [e profile services]
    "Result<{:volumes #{name} :ports #{port}}>: the docker volumes (their real
     names) mounted by `services` of the profile's project and the host ports
     they publish."))

(defprotocol IServiceImages
  "Optional engine capability: what services of a project run, so a stack
   can tell a JVM image and keep its own JVM flags (hc-16a). An engine
   without it is treated as knowing nothing: only `:jvm? true` injects."
  (-service-facts [e profile services]
    "Result<{service {:image string :java-tool-options string? :mem-limit
     MemSize?}}>: the image each of `services` runs, the JAVA_TOOL_OPTIONS
     and the memory limit its compose file sets."))

(defprotocol IFlakeHistory
  "Append-only history of test case outcomes across runs (CaseOutcome rows,
   see `hive-compose.schema`), read by `hive-compose.promote.flaky`."
  (-append! [h rows]
    "Result<{:appended n}>: add `rows` to the history. Rows are never
     rewritten or removed; appending a run again adds its rows again (the
     reader keeps one per run). Empty `rows` is a no-op.")
  (-history [h query]
    "Result<[row]>: every row recorded, in append order, narrowed by `query`
     {:suite s :project p} (a nil or absent key matches any). An absent
     history is []."))

(defprotocol ISuiteRunner
  "Runs one suite runner to its end under its resource caps (hc-16b): a host
   command inside a memory-capped systemd user scope (ulimit -v when no user
   manager answers), a container with docker's memory and cpu flags. See
   `hive-compose.promote.oom` for the data.

   A value of `:env` may be a secret reference, read only here, at spawn.
   Every answer, ok or error, carries `:scrub` (fn [text]) -> text: the text
   with every value the runner resolved from a reference replaced by that
   reference's rendering. The caller passes every text it reads afterwards
   (the reports) through it; a runner that resolved references and answers
   no :scrub has its reports' free text redacted."
  (-run! [r spec]
    "Result<{:exit n-or-nil :started-at ms :finished-at ms :output [line]
     :timed-out? bool :cap {:mode :systemd|:ulimit|:docker|:none :mem bytes?
     :cpus n? :note s?} :oom Finding? :scrub fn}>: run `spec` (a runner spec,
     see `hive-compose.promote.suite/runner-spec`: :runner :command|:container,
     :command, :dir, :env, :timeout-ms, :pull-timeout-ms, :test-id,
     :reports-dir (created before the runner starts), :image, :name, :mounts,
     :network, :extra-networks, :labels, plus :resources {:mem bytes :cpus n})
     and wait for its end. A runner that exits non-zero, is OOM-killed or
     times out is an ok answer; an error (carrying :exit nil and :scrub) only
     when it could not be started at all: a secret that cannot be read, no
     docker, a pull that fails or times out."))

(defprotocol IStackEngine
  "Optional engine capability: what a stack run needs beyond sections. View
   networks (one per consumer and run), compose projects brought up with
   labels and networks a stack adds, and what runs under given labels.

   A ProjectSpec is {:project name :dir path :files [path] :services [svc]
   :env {VAR EnvValue} :container-env [VAR] :labels {k v} :networks [name]
   :volume-labels {volume-key {k v}} (put on a volume as it is created)
   :wait? bool :wait-timeout-s n :all? bool}. `:env` is the environment of
   the compose process (interpolation; its secret references read only when
   containers are created); `:container-env` names the variables of `:env`
   passed into every service of `:services`; `:labels` land on every
   container of `:services`; with `:networks` those services attach to these
   external networks instead of the project's default one (so Docker DNS on
   them is never ambiguous; list every service that must reach another). An engine applies labels, volume
   labels, networks and container-env through a generated compose override
   (compose has no label flag); a spec with none of them runs the project's
   own files untouched."
  (-network-create! [e network labels]
    "Result<{:network :created? bool}>: create bridge network `network` with
     `labels` ({k v}). Idempotent: an existing network answers :created? false.")
  (-network-rm! [e network]
    "Result<{:network :removed? bool :disconnected [container]}>: disconnect
     every container still attached to `network`, then remove it. An absent
     network answers :removed? false.")
  (-network-connect! [e network target aliases]
    "Result<{:network :containers [name]}>: connect every container of
     `target` ({:project :service}) to `network` under `aliases`. Idempotent: a
     container already attached counts as connected.")
  (-up-project! [e spec]
    "Result<{:out}>: `compose up -d` (`--wait` when :wait?) of ProjectSpec
     `spec`. Empty `:services` is a no-op.")
  (-down-project! [e spec]
    "Result<{:out}>: remove the containers of `spec`'s `:services`, or with
     `:all?` the whole compose project (its containers and own networks).
     Never volumes.")
  (-running-labelled [e labels]
    "Result<[{:name :project :service :labels {k v} :state :health}]>: every
     container, running or not, carrying all `labels` ({k v}). :state is the
     docker state string (\"running\", \"exited\"), :health one of :healthy
     :unhealthy :starting :none.")
  (-networks-labelled [e labels]
    "Result<[{:name :labels {k v}}]>: every network carrying all `labels`."))

(defprotocol IDataExec
  "Optional engine capability: run a data command (migrate, seed, reset)
   inside a running container of a stack instance (hc-9). Never removes a
   container or a volume."
  (-exec! [e target argv opts]
    "Result<{:exit 0 :out}>: `docker exec` of `argv` in the running container of
     `target` ({:project compose-project :service svc}), with `opts` {:env
     {VAR EnvValue} :timeout-ms n}; secret references in :env are read only
     now. A non-zero exit is :compose/command-failed carrying :exit and
     :stderr; no running container is :compose/no-container."))

(defprotocol IIsolatedRuns
  "Optional engine capability: what an isolated run of sections needs
   (FUN-D, `hive-compose.promote.isolated`). A Profile here may carry
   `:profile/override` (a path): the engine appends it as the last `-f`."
  (-model [e profile]
    "Result<model>: the merged compose model of `profile`'s files and env
     under its project name, every native profile enabled (`docker compose
     --profile * config --format json`), as JSON data with string keys, its
     `:profile/override` applied when it names one.")
  (-run-image-ids [e images]
    "Result<{image id}>: the local image id (sha256:..) of each of `images`
     (`<repo>[:tag]`) the daemon holds; an absent one is left out. Named
     apart from `IImageBuilder/-image-ids`: one namespace holds both
     protocols, and a shared method name would rebind one to the other.")
  (-run-facts [e profile]
    "Result<{:ports {service {\"<port>[/udp]\" host-port}} :images {service
     image-id}}>: the host port docker bound to each container port, and the
     image id, of the running containers of `profile`'s compose project.")
  (-run-volumes [e compose-project]
    "Result<[{:name :labels {k v}}]>: every docker volume labelled with
     compose project `compose-project`.")
  (-remove-run-leftovers! [e compose-project]
    "Result<{:containers [name] :networks [name] :kept [{:name :reason}]}>:
     the containers and networks labelled com.docker.compose.project =
     `compose-project` removed BY THAT LABEL, with no compose file (a run whose
     files are gone). A running container is never removed (kept :running),
     nothing is forced, no volume is touched, nothing without the label is
     selected.")
  (-remove-run-volumes! [e names]
    "Result<{:removed [name] :kept [{:name :reason}]}>: remove exactly the
     volumes `names`, one by one, never forced: a volume still in use is
     kept with :reason :in-use, any other refusal with :reason :failed.

     An EXCEPTION to the rule that hive-compose never removes a volume
     (decision of Pedro, 2026-11-23, card 20261123112858-3f8b3b8e; the other
     is `IProjectVolumes/-remove-volumes!`, stack-down volumes=true on a stack
     run's own consumers and private instances): only `hive-compose.pipeline.isolated` calls it, and only with the names
     `hive-compose.promote.isolated/removable` keeps (volumes of an isolated
     run recorded in the state, under that run's own compose project). No
     section, stack or data-lifecycle path reaches it."))

(defprotocol ICommandRunner
  "Optional runner capability: run a host command to completion (hc-9 data
   commands declared as `:command`), unlike `IProgramRunner/-start!`, which
   detaches a long-lived program."
  (-run-command! [r argv opts]
    "Result<{:exit 0 :out}>: run `argv` with `opts` {:dir path :env {VAR
     EnvValue} :timeout-ms n} and wait for it; secret references in :env are
     read only now. A non-zero exit is :compose/command-failed carrying :exit
     and :stderr."))

(defprotocol IToxiproxyClient
  "A Toxiproxy server's REST API (hc-12 fault injection). A proxy is
   {:name :listen :upstream :enabled :toxics [toxic]}, a toxic {\"name\"
   \"type\" \"stream\" \"toxicity\" \"attributes\"} as toxiproxy writes it.
   Every method answers a Result; an unreachable server is an error, never a
   throw."
  (-create-proxy! [c proxy]
    "Result<Proxy>: create `proxy` ({\"name\" \"listen\" \"upstream\"
     \"enabled\"}). Idempotent: an existing proxy of that name with the same
     listen and upstream answers itself; a different one is an error.")
  (-add-toxic! [c proxy-name toxic]
    "Result<toxic>: add `toxic` to proxy `proxy-name`, replacing a toxic of
     the same name.")
  (-remove-toxic! [c proxy-name toxic-name]
    "Result<{:removed? bool}>: remove toxic `toxic-name`; an absent one
     answers :removed? false.")
  (-reset! [c]
    "Result<{:reset true}>: remove every toxic and enable every proxy.")
  (-list [c]
    "Result<{name Proxy}>: every proxy with its toxics."))
