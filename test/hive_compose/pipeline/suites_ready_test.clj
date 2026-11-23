(ns hive-compose.pipeline.suites-ready-test
  "F3 and F2 on the stub engine and the stub suite runner: a suite's
   readiness step runs once before its first cell and a not-ready suite runs
   no test (exit 2); the opt-in not-ready exit is could-not-run even with a
   report; the runner image facts reach the cell, result.edn and summary.edn;
   a go test -json report is read end to end."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [hive-compose.pipeline.suites :as suites]
            [hive-compose.stub :as stub]
            [hive-compose.stub-runner :as sr]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(def projects
  {"shop" {:project/id "shop" :project/dir "/w/shop"}})

(def world {"shop" {"api" {}}})

(def suite-defs
  {"sync" {:suite/id "sync" :suite/image "x/sync:local" :suite/projects ["shop"]
           :suite/variants {"on" {"R" "1"} "off" {"R" "0"}}}
   "load" {:suite/id "load" :suite/command ["k6" "run"] :suite/projects ["shop"]}})

(defn- tmp-dir []
  (str (java.nio.file.Files/createTempDirectory "hc-ready" (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- ctx [suites scripts]
  (let [hex (atom 0)]
    {:engine (stub/engine {} {} world)
     :suite-runner (sr/suite-runner scripts)
     :settings {:compose/projects projects :compose/profiles {} :compose/suites suites
                :compose/default-ttl-minutes 60}
     :state (atom {:active {} :current nil})
     :now (constantly 5000)
     :state-dir (tmp-dir)
     :rand-hex #(format "%06x" (swap! hex inc))
     :id-source (fn [n] (apply str (repeat (* 2 n) "a")))}))

(defn- test-ids [c] (mapv :test-id (sr/suite-runs (:suite-runner c))))

(deftest a-ready-suite-runs-its-step-once-then-its-cells
  (let [suites (assoc-in suite-defs ["sync" :suite/ready] ["wait-ready" "--wait-forward"])
        c (ctx suites {"sync@off/shop#ready" {:exit 0}})
        res (suites/test! c {:suites "sync"})
        ready-run (first (sr/suite-runs (:suite-runner c)))]
    (is (= :passed (get-in res [:ok :status])) (pr-str res))
    (is (= ["sync@off/shop#ready" "sync@off/shop" "sync@on/shop"] (test-ids c))
        "once per suite, before its first cell, not per variant")
    (is (= ["wait-ready" "--wait-forward"] (:command ready-run)))
    (is (= "x/sync:local" (:image ready-run)) "in the suite's own image")
    (is (= 300000 (:timeout-ms ready-run)) "default :suite/ready-timeout-s 300")))

(deftest a-suite-that-is-not-ready-runs-no-test-and-could-not-run
  (let [suites (-> suite-defs
                   (assoc-in ["sync" :suite/ready] "wait-ready")
                   (assoc-in ["sync" :suite/ready-timeout-s] 5))]
    (doseq [[why script] {"exit 1" {:exit 1} "timeout" {:timed-out? true} "cannot start" {:error :compose/runner-failed}}]
      (testing why
        (let [c (ctx suites {"sync@off/shop#ready" script})
              res (suites/test! c {})
              cells (get-in res [:ok :cells])
              sync-cells (filter #(= "sync" (subs (:suite/id %) 0 4)) cells)]
          (is (= [:error 2] [(get-in res [:ok :status]) (get-in res [:ok :exit])]))
          (is (= ["load/shop" "sync@off/shop#ready"] (test-ids c)) "no test of the suite ran; another suite did")
          (is (= 2 (count sync-cells)))
          (is (every? #(= [:error :suite/not-ready] [(:status %) (:reason %)]) sync-cells))
          (is (= :passed (:status (first (filter #(= "load" (:suite/id %)) cells)))))
          (is (some? (get-in (first sync-cells) [:runner-error :hint]))))))))

(deftest the-not-ready-exit-is-opt-in
  (let [raw (sr/junit "load" 1 0)]
    (testing "without it, exit 2 with a passing report is a failed run (exit 1)"
      (let [res (suites/test! (ctx suite-defs {"load" {:exit 2 :raw raw}}) {:suites "load"})]
        (is (= [:failed 1 :runner/exit] [(get-in res [:ok :status]) (get-in res [:ok :exit])
                                         (get-in res [:ok :cells 0 :reason])]))))
    (testing "with :suite/not-ready-exit 2 it could not run (exit 2), report or not"
      (let [res (suites/test! (ctx (assoc-in suite-defs ["load" :suite/not-ready-exit] 2)
                                   {"load" {:exit 2 :raw raw}})
                              {:suites "load"})]
        (is (= [:error 2 :runner/not-ready] [(get-in res [:ok :status]) (get-in res [:ok :exit])
                                             (get-in res [:ok :cells 0 :reason])]))))))

(deftest the-runner-image-is-on-the-cell-result-and-summary
  (let [facts {:image "x/sync:local" :id "sha256:0123" :labels {"org.opencontainers.image.revision" "abc123"}}
        c (ctx (update suite-defs "sync" dissoc :suite/variants) {"sync" {:exit 0 :passed 1 :runner facts}})
        res (:ok (suites/test! c {:suites "sync"}))
        cell (first (:cells res))]
    (is (= facts (:runner cell)) "the cell answer")
    (is (= {"sync" facts} (:runners res)) "the run answer, per suite")
    (let [summary (edn/read-string (slurp (:summary-file res)))
          result (edn/read-string (slurp (io/file (:reports-dir cell) ".." "result.edn")))]
      (is (= {"sync" facts} (:runners summary)) "summary.edn has it per suite")
      (is (= facts (:runner result)) "result.edn too"))))

(deftest a-go-test-json-report-is-read-end-to-end
  (let [jsonl (slurp (io/resource "go-reports/go-test-e2e-sync.jsonl"))
        c (ctx (assoc-in suite-defs ["load" :suite/report-format] :go-test-json)
               {"load" {:exit 1 :raw jsonl}})
        res (:ok (suites/test! c {:suites "load"}))
        cell (first (:cells res))]
    (is (= [:failed 1] [(:status res) (:exit res)]))
    (is (= {:passed 64 :failed 1 :error 0 :skipped 1} (get-in cell [:report :report/totals])))
    (is (= :go-test-json (get-in cell [:report :report/format])))))
