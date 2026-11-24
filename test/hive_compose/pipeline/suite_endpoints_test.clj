(ns hive-compose.pipeline.suite-endpoints-test
  "Request 4a (F4) on the stub engine: `test` gives a CONTAINER runner the
   endpoints of every service of the project under test and of the
   instances on its network, ports from the compose model; dry_run shows
   them; a :suite/endpoints entry naming nothing reachable is refused at
   plan time, before anything starts."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-compose.pipeline.suites :as suites]
            [hive-compose.stub :as stub]
            [hive-compose.stub-runner :as sr]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(def projects
  {"sim" {:project/id "sim" :project/dir "/w/sim"
          :project/provides {"bank-sim" {:service "webhook-sim" :exclusive? true}}}
   "pg" {:project/id "pg" :project/dir "/w/pg"
         :project/provides {"postgres" {:service "db" :port 5432}}}
   "app" {:project/id "app" :project/dir "/w/app"
         :project/needs {"bank-sim" {:share? false} "postgres" {}}}})

(def world
  {"sim" {"webhook-sim" {:image "sim:1" :ports [8080]}}
   "pg" {"db" {}}
   "app" {"svc-pay-a" {:image "pay:1" :ports [8094 9464] :deps ["svc-pay-b"]}
         "svc-pay-b" {:image "bol:1" :ports [9292]}}})

(defn- ctx [suite-defs]
  (let [hex (atom 0)]
    {:engine (stub/engine {} {} world)
     :suite-runner (sr/suite-runner {})
     :settings {:compose/projects projects :compose/profiles {} :compose/suites suite-defs
                :compose/default-ttl-minutes 60 :compose/up-timeout-ms 120000}
     :state (atom {:active {} :current nil})
     :now (constantly 1000)
     :state-dir (str (System/getProperty "java.io.tmpdir") "/hc-endpoints-test")
     :rand-hex #(format "%06x" (swap! hex inc))
     :id-source (fn [n] (apply str (repeat (* 2 n) "d")))
     :save! (fn [_] (r/ok nil))}))

(def payment
  {:suite/id "svc-pay-b" :suite/image "pay-model:1" :suite/projects ["app"]
   :suite/env {"HIVE_ENDPOINT_SVC_PAY_B" "http://by-hand:1"}
   :suite/endpoints {"PAY_A_URL" {:service "svc-pay-a"}
                     "SIM_URL" {:service "webhook-sim" :path "/__sim"}}})

(deftest dry-run-shows-the-resolved-endpoint-env
  (let [res (suites/test! (ctx {"svc-pay-b" payment}) {:dry-run? true})
        runner (first (get-in res [:ok :runners]))]
    (is (r/ok? res) (pr-str res))
    (is (= {"HIVE_ENDPOINT_SVC_PAY_B" "http://svc-pay-b:9292"
            "HIVE_ENDPOINT_SVC_PAY_A" "http://svc-pay-a:8094"
            "HIVE_ENDPOINT_SVC_PAY_A_9464" "http://svc-pay-a:9464"
            "HIVE_ENDPOINT_WEBHOOK_SIM" "http://webhook-sim:8080"
            "HIVE_ENDPOINT_DB" "http://db:5432"
            "PAY_A_URL" "http://svc-pay-a:8094"
            "SIM_URL" "http://webhook-sim:8080/__sim"}
           (:endpoints runner))
        "the project's services from its model, the private sim and the shared db by alias (Provide :port)")
    (is (= "http://by-hand:1" (get-in runner [:env "HIVE_ENDPOINT_SVC_PAY_B"])) ":suite/env wins over a generated value")
    (is (= "http://webhook-sim:8080/__sim" (get-in runner [:env "SIM_URL"])))
    (is (string? (get-in runner [:env "HIVE_ENDPOINTS"])))))

(deftest the-runner-gets-it-on-a-real-run
  (let [c (ctx {"svc-pay-b" payment})
        res (suites/test! c {})
        run (first (sr/suite-runs (:suite-runner c)))]
    (is (r/ok? res) (pr-str res))
    (is (= "http://svc-pay-a:8094" (get-in run [:env "PAY_A_URL"])))))

(deftest an-unknown-endpoint-is-refused-at-plan-time
  (let [c (ctx {"svc-pay-b" (assoc-in payment [:suite/endpoints "X"] {:service "svc-sync"})})]
    (doseq [opts [{:dry-run? true} {}]]
      (let [res (suites/test! c opts)]
        (is (= :compose/unknown-endpoint (:error res)) (pr-str res))
        (is (= [{:var "X" :service "svc-sync" :problem :unknown-service}] (:endpoints res)))))
    (is (empty? (sr/suite-runs (:suite-runner c))))
    (is (empty? (filter #(= :up-project (first %)) (stub/calls (:engine c)))) "nothing started")))

(deftest a-host-runner-gets-no-endpoints
  (let [res (suites/test! (ctx {"go" {:suite/id "go" :suite/command ["go" "test"] :suite/projects ["app"]}})
                          {:dry-run? true})
        runner (first (get-in res [:ok :runners]))]
    (is (r/ok? res) (pr-str res))
    (is (nil? (:endpoints runner)))
    (is (not-any? #(re-find #"^HIVE_ENDPOINT" %) (keys (:env runner))))))
