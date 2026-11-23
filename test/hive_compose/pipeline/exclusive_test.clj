(ns hive-compose.pipeline.exclusive-test
  "Request 6 on the stub engine: a stack or a matrix in which two consumers
   would share an :exclusive? capability is refused by plan, stack-up and
   test (dry run and real) before anything starts; with :share? false on
   every need each consumer gets its own instance."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-compose.api :as api]
            [hive-compose.pipeline.stacks :as stacks]
            [hive-compose.pipeline.suites :as suites]
            [hive-compose.stub :as stub]
            [hive-compose.stub-runner :as sr]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- projects [share?]
  {"sim" {:project/id "sim" :project/dir "/w/sim"
          :project/provides {"bank-sim" {:service "webhook-sim" :version "1.0" :exclusive? true
                                       :env {"BANK_SIM_URL" "http://webhook-sim:8080"}}}}
   "svc-pay-b" {:project/id "svc-pay-b" :project/dir "/w/svc-pay-b"
              :project/needs {"bank-sim" (if share? {} {:share? false})}}
   "svc-pay-a" {:project/id "svc-pay-a" :project/dir "/w/svc-pay-a"
             :project/needs {"bank-sim" (if share? {} {:share? false})}}})

(def world {"sim" {"webhook-sim" {}} "svc-pay-b" {"svc-pay-b" {}} "svc-pay-a" {"bol" {}}})

(defn- ctx [share?]
  (let [hex (atom 0)]
    {:engine (stub/engine {} {} world)
     :suite-runner (sr/suite-runner {})
     :settings {:compose/projects (projects share?) :compose/profiles {}
                :compose/default-ttl-minutes 60 :compose/up-timeout-ms 120000
                :compose/stacks {"svc-pay-b" {:stack/id "svc-pay-b" :stack/consumers ["svc-pay-a" "svc-pay-b"]}}
                :compose/suites {"e2e" {:suite/id "e2e" :suite/image "e2e:1"
                                        :suite/projects ["svc-pay-a" "svc-pay-b"]}}}
     :state (atom {:active {} :current nil})
     :now (constantly 1000)
     :state-dir (str (System/getProperty "java.io.tmpdir") "/hc-exclusive-test")
     :rand-hex #(format "%06x" (swap! hex inc))
     :id-source (fn [n] (apply str (repeat (* 2 n) "b")))
     :save! (fn [_] (r/ok nil))}))

(defn- refusal? [res]
  (and (= :compose/exclusive-capability (:error res))
       (= "bank-sim" (:capability res))
       (= ["svc-pay-a" "svc-pay-b"] (:consumers res))
       (re-find #":share\? false" (:hint res))))

(deftest plan-stack-up-and-test-refuse-a-shared-exclusive-capability
  (let [c (ctx true)]
    (testing "plan"
      (is (refusal? (stacks/plan c {:stack "svc-pay-b"}))))
    (testing "stack-up: refused before anything is recorded or started"
      (is (refusal? (stacks/stack-up! c {:stack "svc-pay-b"})))
      (is (empty? (filter #(= :up-project (first %)) (stub/calls (:engine c)))))
      (is (empty? (:stacks @(:state c)))))
    (testing "test, dry run and real: the matrix stack is refused, no runner starts"
      (is (refusal? (suites/test! c {:dry-run? true})))
      (is (refusal? (suites/test! c {})))
      (is (empty? (sr/suite-runs (:suite-runner c)))))
    (testing "HTTP status of the category"
      (is (= 400 (api/http-status (stacks/plan c {:stack "svc-pay-b"})))))))

(deftest each-consumer-gets-its-own-instance-with-share-false
  (let [c (ctx false)
        res (stacks/stack-up! c {:stack "svc-pay-b"})]
    (is (r/ok? res) (pr-str res))
    (is (= #{"sim/bank-sim@svc-pay-a" "sim/bank-sim@svc-pay-b"} (set (map :id (get-in res [:ok :instances])))))
    (is (every? false? (map :shared? (get-in res [:ok :instances]))))))
