(ns hive-compose.promote.ready-test
  "F3: readiness and the opt-in not-ready exit in the cell-verdict law, the
   readiness step's spec and outcome, and the runner image facts (F2) a
   summary carries per suite."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [hive-compose.promote.report :as report]
            [hive-compose.promote.suite :as suite]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- rep [statuses]
  (r/ok (report/->report :junit (map-indexed (fn [i s] {:case/id (str "c" i) :case/name (str "c" i)
                                                        :case/classname nil :case/status s :case/time-s nil
                                                        :case/message nil :case/output nil})
                                             statuses))))

(deftest exit-2-keeps-its-meaning-unless-the-suite-opts-in
  (testing "no opt-in: a report decides, exit 2 with a passing report is a failed run, not could-not-run"
    (is (= {:status :failed :reason :runner/exit} (suite/cell-verdict 2 (rep [:passed]) {:report-required? true})))
    (is (= {:status :error :reason :runner/died} (suite/cell-verdict 2 nil {}))))
  (testing ":suite/not-ready-exit 2: could-not-run even with a report, even one that failed"
    (is (= {:status :error :reason :runner/not-ready}
           (suite/cell-verdict 2 (rep [:passed :failed]) {:report-required? true :not-ready-exit 2})))
    (is (= {:status :passed} (suite/cell-verdict 0 (rep [:passed]) {:not-ready-exit 2})) "another exit is read as before")
    (is (= {:status :failed :reason :cases/failed} (suite/cell-verdict 1 (rep [:failed]) {:not-ready-exit 2}))))
  (testing "a readiness step that said no: could-not-run whatever else"
    (is (= {:status :error :reason :suite/not-ready} (suite/cell-verdict 0 (rep [:passed]) {:not-ready? true})))))

(deftest verdict-policy-carries-the-opt-in-only-when-declared
  (is (= {:report-required? false :skip-fails? false} (suite/verdict-policy {:suite/command "t"} nil)))
  (is (= {:report-required? false :skip-fails? false :not-ready-exit 3}
         (suite/verdict-policy {:suite/command "t" :suite/not-ready-exit 3} nil))))

(def ^:private gen-exit (gen/one-of [(gen/return nil) (gen/choose 0 4) (gen/return 137)]))
(def ^:private gen-rep (gen/one-of [(gen/return nil)
                                    (gen/return (r/err :report/none {}))
                                    (gen/return (r/err :report/malformed {}))
                                    (gen/fmap rep (gen/vector (gen/elements report/statuses) 0 4))]))
(def ^:private gen-policy
  (gen/hash-map :report-required? gen/boolean :skip-fails? gen/boolean :timed-out? gen/boolean
                :oom? gen/boolean))

(defspec not-ready-is-could-not-run-and-the-opt-in-never-changes-other-exits 500
  (prop/for-all [exit gen-exit r gen-rep policy gen-policy nre (gen/choose 1 4) not-ready? gen/boolean]
    (let [base (suite/cell-verdict exit r policy)
          opted (suite/cell-verdict exit r (assoc policy :not-ready-exit nre))
          nr (suite/cell-verdict exit r (assoc policy :not-ready? not-ready?))]
      (and
       ;; opt-in: the declared exit is could-not-run, whatever the report says
       (if (= exit nre) (= {:status :error :reason :runner/not-ready} opted) (= base opted))
       ;; a readiness step that said no is could-not-run, never a pass
       (if not-ready? (= {:status :error :reason :suite/not-ready} nr) (= base nr))
       ;; and nothing makes a not-ready cell :passed
       (not= :passed (:status (suite/cell-verdict exit r (assoc policy :not-ready? true))))))))

(deftest the-readiness-step-runs-where-the-tests-run
  (let [spec {:runner :container :image "x/sync:1" :name "hive-r1-sync-dc-0a" :command ["go" "test"]
              :test-id "sync/dc" :timeout-ms 1800000 :env {"A" "1"} :collect-from "/x" :verdict-policy {}}
        rs (suite/ready-spec {:suite/id "sync" :suite/ready ["wait-ready" "--wait"] :suite/ready-timeout-s 90} spec)]
    (is (= ["wait-ready" "--wait"] (:command rs)))
    (is (= 90000 (:timeout-ms rs)))
    (is (= "sync/dc#ready" (:test-id rs)))
    (is (= "hive-r1-sync-dc-0a-ready" (:name rs)) "its own container")
    (is (= [:container "x/sync:1" {"A" "1"}] [(:runner rs) (:image rs) (:env rs)]))
    (is (not-any? #(contains? rs %) [:collect-from :verdict-policy]))
    (is (= (* 1000 suite/default-ready-timeout-s)
           (:timeout-ms (suite/ready-spec {:suite/ready "true"} spec))))
    (is (nil? (suite/ready-spec {:suite/id "sync"} spec)) "no step declared: nothing runs")))

(deftest ready-only-on-a-clean-exit
  (is (= {:ready? true :exit 0} (suite/ready-outcome (r/ok {:exit 0}))))
  (is (= {:ready? false :exit 2} (suite/ready-outcome (r/ok {:exit 2}))))
  (is (= {:ready? false :timed-out? true} (suite/ready-outcome (r/ok {:exit nil :timed-out? true}))))
  (is (= {:ready? false :error :compose/runner-failed} (suite/ready-outcome (r/err :compose/runner-failed {})))))

(deftest runner-images-per-suite
  (is (= {"sync" {:image "x/sync:1" :id "sha256:aa" :labels {"git.sha" "abc"}}}
         (suite/runner-images [{:suite/id "sync" :runner {:image "x/sync:1" :id "sha256:aa" :labels {"git.sha" "abc"}}}
                               {:suite/id "sync@off" :runner {:image "x/sync:1" :id "sha256:aa" :labels {"git.sha" "abc"}}}
                               {:suite/id "load"}])))
  (is (= ["sha256:aa" "sha256:bb"]
         (get-in (suite/runner-images [{:suite/id "s" :runner {:image "i" :id "sha256:aa"}}
                                       {:suite/id "s" :runner {:image "i" :id "sha256:bb"}}])
                 ["s" :ids]))
      "a tag that moved mid-matrix is visible"))
