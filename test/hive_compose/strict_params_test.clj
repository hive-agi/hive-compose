(ns hive-compose.strict-params-test
  "Card 20261123144701-428fd846: a call whose param names the command does not
   take is refused before anything runs (MCP dispatch and the control API, one
   check), `test` with no selection is refused unless all=true, its answer
   starts with the plan, and a matrix that ran no cell takes its own stack
   down. Stub engine, stub suite runner, no redefs."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [hive-addon.protocol :as addon]
            [hive-compose.addon :as sut]
            [hive-compose.api :as api]
            [clojure.string]
            [hive-compose.pipeline.orphans :as orphans]
            [hive-compose.pipeline.ownership :as ownership]
            [hive-compose.pipeline.stacks :as stacks]
            [hive-compose.promote.config]
            [hive-compose.pipeline.suites :as suites]
            [hive-compose.promote.sync]
            [hive-compose.stub :as stub]
            [hive-compose.stub-runner :as sr]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "hive-compose-strict"
                                                (make-array java.nio.file.attribute.FileAttribute 0))))

(def ^:private projects
  {"pg" {:project/id "pg" :project/dir "/w/pg" :project/provides {"postgres" {:service "db"}}}
   "orders" {:project/id "orders" :project/dir "/w/orders" :project/needs {"postgres" {}}}
   "billing" {:project/id "billing" :project/dir "/w/billing" :project/needs {"postgres" {}}}})

(def ^:private world {"pg" {"db" {}} "orders" {"sync" {}} "billing" {"pay" {}}})

(def ^:private suite-defs
  [{:suite/id "sync" :suite/command "make e2e" :suite/projects ["orders"]}
   {:suite/id "pay" :suite/command "make e2e" :suite/projects ["billing"]}])

(def ^:dynamic *extra-config*
  "Config merged into every addon `with-addon` makes (a strict-params mode)."
  {})

(defn- make [dir engine runner]
  (sut/make-addon (merge {:compose/profiles [{:profile/id "api" :profile/dir "/w/shop"}]
                          :compose/profiles-file (str dir "/absent.edn")
                          :compose/state-file (str dir "/state.edn")
                          :compose/engine engine
                          :compose/suite-runner runner
                          :compose/swarm? false
                          :compose/initial-delay-ms 3600000
                          :compose/projects projects
                          :compose/suites suite-defs}
                         *extra-config*)))

(defn- call [a params]
  (let [{:keys [content isError]} ((:handler (first (addon/tools a))) params)]
    {:error? (boolean isError)
     :body (json/read-str (:text (first content)) :key-fn keyword)}))

(defmacro ^:private with-addon [[a engine runner] & body]
  `(let [dir# (temp-dir)
         ~engine (stub/engine {} {} world)
         ~runner (sr/suite-runner {})
         ~a (make dir# ~engine ~runner)]
     (addon/initialize! ~a {})
     (try ~@body (finally (addon/shutdown! ~a)))))

(deftest the-incident-call-is-refused-and-starts-nothing
  (with-addon [a engine runner]
    (let [res (call a {:command "test" :suite "sync" :project "orders"})]
      (is (:error? res))
      (is (= "invalid-param" (get-in res [:body :error])))
      (is (= ["project" "suite"] (get-in res [:body :unknown])))
      (is (= {:project "projects" :suite "suites"} (get-in res [:body :did-you-mean])))
      (is (= (vec (sort (get sut/command-params "test"))) (get-in res [:body :valid])))
      (is (empty? (stub/calls engine)) "the stub engine saw ZERO calls")
      (is (empty? (sr/suite-runs runner))))))

(deftest one-unknown-key-is-refused-on-every-command
  ;; generated over the command table: no command ignores a key it does not take
  (with-addon [a engine runner]
    (doseq [c sut/commands
            bogus ["bogus_key" "suite" "tragets"]
            :when (not (contains? (get sut/command-params c) bogus))]
      (let [res (call a {"command" c bogus "x"})]
        (is (:error? res) (str c " " bogus))
        (is (= "invalid-param" (get-in res [:body :error])) (str c " " bogus))
        (is (= [bogus] (get-in res [:body :unknown])) (str c " " bogus))))
    (is (empty? (stub/calls engine)) "no command reached the engine")
    (is (empty? (sr/suite-runs runner)))))

(deftest the-api-runs-the-same-check
  (let [declared (get-in (sut/tool nil) [:inputSchema :properties])]
    (doseq [c sut/commands]
      (let [res (api/check-params declared (get sut/command-params c) {"zzz_unknown" 1} c)]
        (is (= :compose/invalid-param (:error res)) c)
        (is (= ["zzz_unknown"] (:unknown res)) c)))
    (is (= {"project" "projects" "suite" "suites"}
           (:did-you-mean (api/check-params declared (get sut/command-params "test")
                                            {"suite" "sync" "project" "orders"} "test"))))
    (is (= 400 (api/http-status (api/unknown-params "test" #{"suites"} {"suite" "x"}))))))

(deftest host-keys-are-accepted-everywhere
  (let [host {"agent_id" "ling-1" "directory" "/tmp" "async" false "async-timeout-ms" 10
              "_meta" {} "_caller_id" "c" "_caller_cwd" "/tmp" "_caller_credential" "k"}]
    (is (every? api/host-param? (keys host)))
    (doseq [c sut/commands]
      (is (r/ok? (api/unknown-params c (get sut/command-params c) host)) c)
      (is (r/ok? (api/unknown-params c (get sut/command-params c)
                                     (into {} (map (fn [[k v]] [(keyword k) v])) host)))
          (str c " with keyword keys"))))
  (with-addon [a _engine _runner]
    (is (not (:error? (call a {"command" "status" "agent_id" "ling-1" "_caller_id" "c"
                               "_caller_cwd" "/tmp" "directory" "/tmp" "_meta" {}}))))))

(deftest nearest-suggests-by-prefix-or-edit-distance
  (is (= "suites" (api/nearest "suite" ["projects" "run" "suites"])))
  (is (= "projects" (api/nearest "project" ["projects" "run" "suites"])))
  (is (= "run" (api/nearest "runn" ["projects" "run" "suites"])))
  (is (nil? (api/nearest "zzzzzz" ["projects" "run" "suites"]))))

(deftest test-without-a-selection-is-refused-unless-all
  (with-addon [a engine runner]
    (let [res (call a {"command" "test"})]
      (is (:error? res))
      (is (= "missing-param" (get-in res [:body :error])))
      (is (= {:projects ["billing" "orders"] :suites ["pay" "sync"] :cells 2}
             (get-in res [:body :would-run])))
      (is (re-find #"all=true" (get-in res [:body :hint])))
      (is (empty? (filter #(#{:up-project :network-create} (first %)) (stub/calls engine))) "nothing started"))
    (testing "dry_run without a selection plans and starts nothing"
      (let [res (call a {"command" "test" "dry_run" true "run" "dry001"})]
        (is (not (:error? res)) (pr-str res))
        (is (= ["billing" "orders"] (get-in res [:body :plan :projects])))
        (is (= 2 (get-in res [:body :plan :cells])))
        (is (empty? (filter #(= :up-project (first %)) (stub/calls engine))))))
    (testing "all=true runs the whole matrix"
      (let [res (call a {"command" "test" "all" true "run" "all001"})]
        (is (not (:error? res)) (pr-str res))
        (is (= 2 (count (sr/suite-runs runner))))
        (is (= {:projects ["billing" "orders"] :suites ["pay" "sync"] :cells 2 :services 3}
               (get-in res [:body :plan])))))))

(defn- ctx []
  (let [hex (atom 0)]
    {:engine (stub/engine {} {} world)
     :suite-runner (sr/suite-runner {})
     :settings {:compose/projects projects :compose/profiles {}
                :compose/suites (into {} (map (juxt :suite/id identity)) suite-defs)
                :compose/default-ttl-minutes 60}
     :state (atom {:active {} :current nil})
     :now (constantly 5000)
     :state-dir (temp-dir)
     :rand-hex #(format "%06x" (swap! hex inc))
     :id-source (fn [n] (apply str (repeat (* 2 n) "a")))}))

(defn- ups [c] (filter #(= :up-project (first %)) (stub/calls (:engine c))))

(deftest the-plan-comes-first-and-counts-what-starts
  (let [c (ctx)
        dry (suites/test! c {:suites "sync" :dry-run? true})]
    (is (= {:projects ["orders"] :suites ["sync"] :cells 1 :services 2}
           (select-keys (get-in dry [:ok :plan]) [:projects :suites :cells :services]))
        "pg/db and orders's sync")
    (is (empty? (ups c))))
  (let [seen (atom nil)
        c (ctx)
        c (assoc c :progress! (fn [cx line] (reset! seen [line (count (ups cx))])))
        res (suites/test! c {:suites "sync,pay"})]
    (is (= {:projects ["billing" "orders"] :suites ["pay" "sync"] :cells 2 :services 3} (get-in res [:ok :plan])))
    (is (= :plan (first (keys (:ok res)))) "the plan is the first key of the answer")
    (is (= [(get-in res [:ok :plan]) 0] @seen) "the plan line goes out before anything starts")
    (is (= 3 (count (ups c))) "pg, orders, billing: as counted")))

(deftest a-matrix-that-ran-no-cell-takes-its-stack-down
  (testing "a :before-suite error: no cell ran, the run it started goes down"
    (let [c (assoc (ctx) :data-phase! (fn [_ _ _] (r/err :data/seed-failed {})))
          res (suites/test! c {:suites "sync"})]
      (is (= [:error 2] [(get-in res [:ok :status]) (get-in res [:ok :exit])]))
      (is (true? (get-in res [:ok :no-cell-ran?])))
      (is (false? (get-in res [:ok :stack-kept?])))
      (is (empty? (:stacks @(:state c))))
      (is (some #(= [:down-project "pg"] (take 2 %)) (stub/calls (:engine c))))))
  (testing "the incident: the state lost the run before the first phase; it is put back and taken down"
    (let [c (assoc (ctx) :data-phase! (fn [cx run _]
                                        (swap! (:state cx) update :stacks dissoc run)
                                        (r/err :compose/unknown-run {:run run})))
          res (suites/test! c {:suites "sync"})]
      (is (true? (get-in res [:ok :run-restored?])))
      (is (false? (get-in res [:ok :stack-kept?])) (pr-str res))
      (is (empty? (:stacks @(:state c))))
      (is (= #{} (stub/running (:engine c) "pg")))))
  (testing "keep_up keeps it"
    (let [c (assoc (ctx) :data-phase! (fn [_ _ _] (r/err :data/seed-failed {})))
          res (suites/test! c {:suites "sync" :keep-up? true})]
      (is (true? (get-in res [:ok :stack-kept?])))
      (is (= 1 (count (:stacks @(:state c)))))))
  (testing "another agent's live claim keeps it"
    (let [c (assoc (ctx) :data-phase! (fn [cx run _] (stacks/claim! cx run "ling-7" {}) (r/err :data/seed-failed {})))
          res (suites/test! c {:suites "sync"})]
      (is (true? (get-in res [:ok :stack-kept?])))
      (is (= ["ling-7"] (get-in res [:ok :claimed-by])))))
  (testing "a reused run is never taken down by this rule"
    (let [c (assoc-in (ctx) [:settings :compose/stacks "s"] {:stack/id "s" :stack/consumers ["orders"]})
          _ (stacks/stack-up! c {:stack "s" :run "reuse001"})
          c (assoc c :data-phase! (fn [_ _ _] (r/err :data/seed-failed {})))
          res (suites/test! c {:suites "sync" :run "reuse001"})]
      (is (true? (get-in res [:ok :stack-kept?])) (pr-str res))
      (is (contains? (:stacks @(:state c)) "reuse001")))))

;; ---------------------------------------------------------------------------
;; review of PR #65: legitimate calls must pass

(def ^:private handler-reads
  "What each command's handler reads (review list B), naming the override
   params by the constants the guard reads them through: every handler that
   runs `guard` (up, switch, restart, claim) reads both."
  (let [guarded [orphans/override-param ownership/override-param]]
    ;; run=<id> names a section of an isolated run (FUN-D) on every subject
    ;; command but switch and build; up also reads the isolated-run options
    {"up" (into ["target" "profile" "no_deps" "wait" "env"
                 "isolated" "run" "ports" "shared_volumes" "dry_run"] guarded)
     "switch" (into ["target" "profile" "no_deps" "wait" "env"] guarded)
     "restart" (into ["target" "profile" "env" "recreate" "run"] guarded)
     "build" ["target" "profile" "env" "services" "no_cache" "pull"]
     "claim" (into ["target" "profile" "agent" "agent_id" "note" "ttl_minutes" "run"] guarded)
     "release" ["target" "profile" "agent" "agent_id" "stop" "run"]
     "down" ["target" "profile" "run" "volumes" "agent" ownership/override-param]
     "stop" ["target" "profile" "run"] "ps" ["target" "profile" "run"]
     "logs" ["target" "profile" "tail" "run"]
     "touch" ["target" "profile" "project" "run"]
     "nrepl" ["path" "project"]
     "flaky" ["suite" "project" "limit"]
     "why" ["test" "run"]
     "faults" ["run" "op" "proxy" "toxic"]
     "stack-up" ["stack" "run" "wait"]
     "stack-down" ["stack" "run"] "stack-status" ["stack" "run"] "plan" ["stack" "run"]
     "test" (vec sut/test-params)
     "help" [] "status" [] "targets" [] "programs" [] "who" [] "reap" [] "adopt" []
     "projects" [] "reload" []}))

(deftest every-param-a-handler-reads-is-a-param-of-its-command
  (is (= (set sut/commands) (set (keys handler-reads))) "list B covers every command of the table")
  (doseq [[c reads] handler-reads
          k reads]
    (is (contains? (get sut/command-params c) k) (str c " reads " k " but command-params lacks it")))
  (testing "B1: claim with the overrides its own refusal names is accepted"
    (is (r/ok? (api/unknown-params "claim" (get sut/command-params "claim")
                                   {"target" "web" "note" "x" "allow_shared" true "allow_orphans" true})))))

(deftest null-values-are-no-params
  (let [props (keys (get-in (sut/tool nil) [:inputSchema :properties]))
        all-null (into {} (map (fn [p] [p nil])) props)]
    (doseq [c sut/commands]
      (is (r/ok? (api/unknown-params c (get sut/command-params c) (assoc all-null "command" c))) c)
      (is (r/ok? (api/unknown-params c (get sut/command-params c)
                                     (into {:command c} (map (fn [p] [(keyword p) nil])) props)))
          (str c " with keyword keys")))
    (with-addon [a _engine _runner]
      (doseq [c ["status" "who" "targets" "test" "stack-status"]]
        (is (nil? (get-in (call a (assoc all-null "command" c "run" nil)) [:body :unknown])) c)))
    (testing "a null never hides a real unknown key"
      (is (= ["bogus"] (:unknown (api/unknown-params "status" #{} {"target" nil "bogus" 1})))))))

(deftest every-host-key-passes-every-command
  (let [host (into {} (map (fn [k] [k "x"])) (keys api/host-params))]
    (is (every? #(contains? api/host-params %) ["timeout_ms" "compact" "project_id" "project-id" "tool"
                                                 "depends_on" "id" "entity_id"])
        "review M2/M3: hive-mcp's envelope set and the multi op keys")
    (doseq [c sut/commands]
      (is (r/ok? (api/unknown-params c (get sut/command-params c) host)) c))))

(deftest a-compose-op-in-the-multi-tool-passes
  ;; hive-mcp batch execute-op: drops :tool :depends_on :wave :entity_id and
  ;; re-adds the caller's op id as :id, keyword keys, plus the caller's cwd
  (with-addon [a _engine _runner]
    (let [res (call a {:id "up1" :command "status" :_caller_cwd "/tmp"})]
      (is (not (:error? res)) (pr-str res)))
    (let [res (call a {:id "st1" :entity_id "st1" :command "who" :timeout_ms 600000 :compact true})]
      (is (not (:error? res)) (pr-str res)))))

(deftest strict-params-warn-mode
  (testing ":refuse is the default"
    (with-addon [a _engine _runner]
      (is (= :refuse (sut/strict-mode a)))
      (is (:error? (call a {"command" "status" "bogus" 1})))))
  (binding [*extra-config* {:compose/strict-params :warn}]
    (with-addon [a engine runner]
      (is (= :warn (sut/strict-mode a)))
      (testing "the call runs and carries the warning"
        (let [res (call a {"command" "status" "bogus" 1})]
          (is (not (:error? res)) (pr-str res))
          (is (= [{:unknown ["bogus"] :valid []}] (mapv #(select-keys % [:unknown :valid]) (get-in res [:body :warnings]))))))
      (testing "test with an unknown key and a selection runs, warned"
        (let [res (call a {"command" "test" "suites" "sync" "dry_run" true "proj" "orders"})]
          (is (not (:error? res)) (pr-str res))
          (is (= {:proj "projects"} (get-in res [:body :warnings 0 :did-you-mean])))))
      (testing "the incident call is refused in :warn too and starts nothing"
        (let [n (count (stub/calls engine))
              res (call a {:command "test" :suite "sync" :project "orders"})]
          (is (:error? res))
          (is (= "invalid-param" (get-in res [:body :error])))
          (is (= n (count (stub/calls engine))))
          (is (empty? (sr/suite-runs runner)))))))
  (testing "the HTTP API defers the check to the dispatch under :warn"
    (let [seen (atom nil)
          deps {:dispatch (fn [c p] (reset! seen [c p]) (r/ok {}))
                :commands ["status"] :params {"status" #{}} :declared {}
                :strict (constantly :warn)}
          req {:method "POST" :path "/v1/status" :body "{\"bogus\":1}"
               :headers {"host" "127.0.0.1:1" "content-type" "application/json"}}]
      (is (= 200 (:status (api/route deps req))))
      (is (= ["status" {"bogus" 1}] @seen))
      (is (= 400 (:status (api/route (dissoc deps :strict) req))) "absent: refused as before")))
  (testing "a mode that is neither is an invalid config"
    (is (= :compose/invalid-config
           (:error (hive-compose.promote.config/settings {:compose/strict-params :loud} nil "/tmp"))))))

(deftest no-cell-ran-means-no-cell-started
  (testing "a cell that started and was cancelled mid-run: the stack stays for inspection"
    (let [c (assoc (ctx) :suite-runner (sr/suite-runner {"sync" {:error :compose/interrupted}}))
          res (suites/test! c {:suites "sync"})]
      (is (= :error (get-in res [:ok :status])) (pr-str res))
      (is (nil? (get-in res [:ok :no-cell-ran?])))
      (is (true? (get-in res [:ok :stack-kept?])))))
  (testing "cancelled before the first cell: no cell started, the run goes down"
    (let [c (assoc (ctx) :data-phase! (fn [_ _ _] (.interrupt (Thread/currentThread)) :ok))
          res (try (suites/test! c {:suites "sync"}) (finally (Thread/interrupted)))]
      (is (true? (get-in res [:ok :no-cell-ran?])) (pr-str res))
      (is (empty? (sr/suite-runs (:suite-runner c))))
      (is (false? (get-in res [:ok :stack-kept?]))))))

(deftest the-readme-names-the-host-keys-as-the-code-does
  (let [readme (slurp "README.md")
        [_ line] (re-find #"(?s)<!-- host-params -->\s*(.*?)\s*<!-- /host-params -->" readme)]
    (is (= (api/host-params-line) line))
    (is (clojure.string/includes? (get sut/command-help "help") (api/host-params-line)))))

(deftest a-state-file-without-stacks-never-drops-a-run
  ;; a writer that predates :stacks saves a file with no :stacks key: that is
  ;; no opinion on the runs, never a removal of one this side left unchanged
  (let [run {:stack/id "s" :run "r1" :last-touch 1 :claims {"test:r1:x" {:since 1 :seen 1}}}
        base {:active {} :current nil :stacks {"r1" run}}
        mine base
        theirs {:active {} :current nil}]
    (is (= {"r1" run} (:stacks (hive-compose.promote.sync/merge-state base mine theirs)))))
  (testing "an explicit removal still lands, through its per-run tombstone"
    (let [run {:stack/id "s" :run "r1" :last-touch 1}
          base {:active {} :current nil :stacks {"r1" run}}
          down {:active {} :current nil :stacks {}
                :stack-tombstones {"r1" {:at 5 :by "ling-1" :reason :stack-down}}}]
      (is (= {} (:stacks (hive-compose.promote.sync/merge-state base base down)))))))
