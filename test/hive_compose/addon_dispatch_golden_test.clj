(ns hive-compose.addon-dispatch-golden-test
  "Golden lock of `hive-compose.addon/dispatch`, one snapshot per verb (card
   20261123235139-11ab9e63): every command the `compose` tool answers, its ok
   paths and its refusals, driven through the MCP tool over stub ports (engine,
   program runner, suite runner, swarm, activity, history, trace store,
   toxiproxy) on a fixed clock. The answer is snapshotted as the client reads
   it: the tool's JSON text parsed back, with the temp dir written as <dir>.
   Written on the first run; UPDATE_GOLDEN=true rewrites them."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [clojure.walk :as walk]
            [hive-addon.protocol :as addon]
            [hive-compose.addon :as sut]
            [hive-compose.pipeline.faults :as faults]
            [hive-compose.promote.faults :as pfaults]
            [hive-compose.stub :as stub]
            [hive-compose.stub-history :as stub-history]
            [hive-compose.stub-runner :as stub-runner]
            [hive-compose.stub-swarm :as stub-swarm]
            [hive-compose.stub-toxiproxy :as stub-toxiproxy]
            [hive-compose.stub-trace :as stub-trace]
            [hive-test.golden :as g]))

;; SPDX-License-Identifier: MIT

(def t0 1795367920000)

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "hc-golden" (make-array java.nio.file.attribute.FileAttribute 0))))

(def projects
  {"kafka" {:project/id "kafka" :project/dir "/w/kafka"
            :project/provides {"kafka" {:service "kafka"}}}
   "shop" {:project/id "shop" :project/dir "/w/shop"
           :project/needs {"kafka" {}}
           :project/programs [{:program/id "repl" :program/dir "/w/shop/api" :program/with ["api"]}]}})

(defn- world
  "A fresh addon over stub ports in its own temp dir. Answers {:a :dir
   :engine :toxiproxy :call}; `call` answers {:error? :body} as a client reads
   the tool's text."
  []
  (let [dir (temp-dir)
        engine (stub/engine {"api" ["api" "db"] "blog" ["ghost"]} {}
                            {"kafka" {"kafka" {}} "shop" {"api" {} "db" {}}})
        tp (stub-toxiproxy/client)
        a (sut/make-addon
           {:compose/profiles [{:profile/id "api" :profile/dir "/w/shop"}
                               {:profile/id "blog" :profile/dir "/w/blog"}]
            :compose/projects projects
            :compose/stacks {"shop" {:stack/id "shop" :stack/consumers ["shop"]}}
            :compose/suites [{:suite/id "smoke" :suite/command "make e2e" :suite/projects ["shop"]}]
            :compose/profiles-file (str dir "/absent.edn")
            :compose/state-file (str dir "/state.edn")
            :compose/state-dir dir
            :compose/config-source (constantly {})
            :compose/engine engine
            :compose/runner (stub-runner/runner {"/w/shop/api" {"deps.edn" {:aliases {:nrepl {:main-opts ["-m" "nrepl.cmdline" "--port" "7999"]}}}}})
            :compose/suite-runner (stub-runner/suite-runner {"smoke/shop" {:exit 1 :passed 1 :failed 1}})
            :compose/swarm (stub-swarm/swarm [{:agent/id "ling-1" :agent/cwd "/w/shop"}])
            :compose/activity-probe (stub-swarm/activity)
            :compose/history (stub-history/history)
            :compose/trace-query (stub-trace/query)
            :compose/toxiproxy (fn [_] tp)
            :compose/process-table nil
            :compose/host-memory nil
            :compose/exists? (fn [p] (if (str/starts-with? (str p) "/w/") :present :missing))
            :compose/now (constantly t0)
            :compose/initial-delay-ms 3600000})]
    (addon/initialize! a {})
    {:a a :dir dir :engine engine :toxiproxy tp
     :call (fn [params]
             (let [{:keys [content isError]} ((:handler (sut/tool a)) params)]
               {:error? (boolean isError)
                :body (json/read-str (:text (first content)))}))}))

(defn- scrub
  "`v` with what differs per run made stable: the temp dir, and the random
   W3C trace and span ids `test` mints per cell."
  [dir v]
  (walk/postwalk #(if (string? %)
                    (-> %
                        (str/replace dir "<dir>")
                        (str/replace #"\b[0-9a-f]{32}\b" "<trace-id>")
                        (str/replace #"\b[0-9a-f]{16}\b" "<span-id>"))
                    %)
                 v))

(defmacro ^:private with-world
  {:clj-kondo/lint-as 'clojure.core/fn}
  [[w] & body]
  `(let [~w (world)]
     (try ~@body (finally (addon/shutdown! (:a ~w))))))

(defn- golden [w verb v]
  (g/assert-golden (g/anchor 'hive-compose.addon-dispatch-golden-test
                             (str "test/golden/addon_dispatch/" verb ".edn"))
                   (scrub (:dir w) v)))

(defn- calls
  "[[params answer]] of each of `ps` in order through `w`."
  [w & ps]
  (mapv (fn [p] [p ((:call w) p)]) ps))

(deftest golden-help
  (with-world [w] (golden w "help" (calls w {"command" "help"}))))

(deftest golden-not-initialized-and-unknown
  (let [a (sut/make-addon {:compose/profiles [{:profile/id "x"}]
                           :compose/profiles-file "/nonexistent/x.edn"})
        res (sut/dispatch a "status" {})]
    (is (= :compose/not-initialized (:error res)))
    (is (= :compose/not-initialized (:error (sut/dispatch a "bogus" {}))) "lifecycle is checked before the verb")
    (is (= {:commands sut/command-help} (:ok (sut/dispatch a "help" {}))) "help needs no ctx"))
  (with-world [w] (golden w "unknown" (calls w {"command" "bogus"} {"command" ""}))))

(deftest golden-status-targets-programs-projects
  (with-world [w]
    ((:call w) {"command" "up" "profile" "api"})
    (golden w "status" (calls w {"command" "status"}))
    (golden w "targets" (calls w {"command" "targets"}))
    (golden w "programs" (calls w {"command" "programs"}))
    (golden w "projects" (calls w {"command" "projects"}))))

(deftest golden-up-switch
  (with-world [w]
    (golden w "up" (calls w {"command" "up" "profile" "api" "wait" "true" "no_deps" false}
                          {"command" "up" "profile" "nope"}
                          {"command" "up"}
                          {"command" "up" "target" "shop/api" "env" {"X" "1" "P" {"pass" "a/b"}}}
                          {"command" "up" "target" "shop/db" "env" {"X" {"bogus" "y"}}}))
    (golden w "switch" (calls w {"command" "switch" "profile" "blog"}
                              {"command" "switch" "profile" "nope"}))))

(deftest golden-down-stop-restart
  (with-world [w]
    ((:call w) {"command" "up" "profile" "api"})
    (golden w "restart" (calls w {"command" "restart" "profile" "api"}
                               {"command" "restart" "profile" "api" "recreate" true "env" {"Y" "2"}}
                               {"command" "restart" "profile" "nope"}))
    (golden w "stop" (calls w {"command" "stop" "profile" "api"} {"command" "stop"}))
    ((:call w) {"command" "up" "profile" "api"})
    (golden w "down" (calls w {"command" "down" "profile" "api"} {"command" "down" "profile" "nope"}))))

(deftest golden-build
  ;; the refusals only: a built answer carries a measured duration
  ;; (pipeline.build_test covers the build itself)
  (with-world [w]
    (golden w "build" (calls w {"command" "build" "profile" "nope"}
                             {"command" "build"}
                             {"command" "build" "profile" "api" "services" "zzz"}))))

(deftest golden-touch-ps-logs
  (with-world [w]
    ((:call w) {"command" "up" "profile" "api"})
    (golden w "touch" (calls w {"command" "touch" "profile" "api"}
                             {"command" "touch"}
                             {"command" "touch" "project" "shop"}
                             {"command" "touch" "profile" "nope"}))
    (golden w "ps" (calls w {"command" "ps" "profile" "api"} {"command" "ps"}))
    (golden w "logs" (calls w {"command" "logs" "profile" "api" "tail" 5}
                            {"command" "logs" "profile" "api"}))))

(deftest golden-claim-release-who-nrepl
  (with-world [w]
    (golden w "claim" (calls w {"command" "claim" "profile" "api" "agent" "ling-1"}
                             {"command" "claim" "target" "api" "agent_id" "ling-2"}
                             {"command" "claim" "target" "api" "agent" "coordinator:x" "note" "gate" "ttl_minutes" "240"}
                             {"command" "claim" "target" "api" "agent" "coordinator:x" "note" "x" "ttl_minutes" 481}
                             {"command" "claim" "target" "api" "agent" "c" "ttl_minutes" "abc"}
                             {"command" "claim" "target" "stack:nope" "agent" "ling-1"}))
    (golden w "who" (calls w {"command" "who"}))
    (golden w "nrepl" (calls w {"command" "nrepl"}
                             {"command" "nrepl" "path" "/w/shop/api/src/x.clj"}
                             {"command" "nrepl" "project" "shop"}))
    (golden w "release" (calls w {"command" "release" "target" "api" "agent" "ling-2"}
                               {"command" "release" "profile" "api" "agent" "ling-1" "stop" "true"}
                               {"command" "release" "target" "stack:nope" "agent" "ling-1"}))))

(deftest golden-reap-adopt
  (with-world [w]
    (stub/run-outside! (:engine w) "blog" #{"ghost"})
    (golden w "adopt" (calls w {"command" "adopt"}))
    (golden w "reap" (calls w {"command" "reap"}))))

(deftest golden-stacks
  (with-world [w]
    (golden w "plan" (calls w {"command" "plan" "stack" "shop"} {"command" "plan" "stack" "nope"}))
    (golden w "stack-up" (calls w {"command" "stack-up" "stack" "shop" "run" "shoprun1" "wait" "false"}
                                {"command" "stack-up" "stack" "nope" "run" "nope1"}))
    (golden w "stack-status" (calls w {"command" "stack-status"} {"command" "stack-status" "run" "shoprun1"}))
    (golden w "claim-stack" (calls w {"command" "claim" "target" "stack:shoprun1" "agent" "ling-1"}
                                   {"command" "release" "target" "stack:shoprun1" "agent" "ling-1"}))
    (golden w "stack-down" (calls w {"command" "stack-down" "run" "shoprun1"}
                                  {"command" "stack-down" "run" "nope1"}))))

(deftest golden-test-why-flaky
  (with-world [w]
    (golden w "test" (calls w {"command" "test" "suites" "smoke" "projects" "shop" "run" "dry001" "dry_run" true}
                            {"command" "test" "suites" "smoke" "run" "ci001" "keep_up" "false" "skip_fails" false}
                            {"command" "test" "suites" "nope" "run" "ci002"}))
    (golden w "why" (calls w {"command" "why" "test" "nope"}
                           {"command" "why" "test" "smoke/shop/c.bad0" "run" "ci001"}))
    (golden w "flaky" (calls w {"command" "flaky"}
                             {"command" "flaky" "suite" "smoke" "limit" "1"}
                             {"command" "flaky" "project" "shop" "limit" 0}
                             {"command" "flaky" "limit" "x"}))))

(deftest golden-faults
  (with-world [w]
    (let [settings {:compose/projects
                    {"db" {:project/id "db" :project/dir "/w/db" :project/provides {"pg" {:service "pg" :port 5432}}}
                     "a" {:project/id "a" :project/dir "/w/a" :project/needs {"pg" {:via :toxiproxy}}}}}
          resolution {:resolution/instances {"db/pg" {:instance/id "db/pg" :instance/capability "pg" :instance/provider "db"
                                                      :instance/service "pg" :instance/share? true
                                                      :instance/consumers ["a"] :instance/aliases ["pg"]}}
                      :resolution/bindings {"a" {"pg" "db/pg"}}}
          before (calls w {"command" "faults" "run" "run1"})]
      (faults/install! (:ctx @(:state (:a w))) (:ok (pfaults/plan settings resolution "run1")) "http://x")
      (golden w "faults" (into before
                               (calls w {"command" "faults" "run" "run1" "op" "add" "proxy" "a.pg"
                                         "toxic" {"type" "latency" "stream" "upstream" "attributes" {"latency" 100}}}
                                      {"command" "faults" "run" "run1"}
                                      {"command" "faults" "run" "run1" "op" "add" "proxy" "a.pg" "toxic" "latency"}
                                      {"command" "faults" "run" "run1" "op" "reset"}))))))

(deftest golden-reload
  (with-world [w] (golden w "reload" (calls w {"command" "reload"}))))

(deftest every-command-has-a-golden
  (let [locked #{"help" "status" "targets" "programs" "up" "switch" "down" "stop" "restart" "build" "touch" "ps"
                 "logs" "claim" "release" "who" "nrepl" "reap" "adopt" "projects" "flaky" "faults" "reload"
                 "stack-up" "stack-down" "stack-status" "plan" "why" "test"}]
    (is (= locked (set sut/commands)) "a new command gets its golden here")))
