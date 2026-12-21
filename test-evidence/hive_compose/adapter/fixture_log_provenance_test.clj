(ns hive-compose.adapter.fixture-log-provenance-test
  "Check fixture attribution from real, scoped Docker Compose logs."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [hive-compose.adapter.cli :as cli]
            [hive-compose.port :as port]
            [hive-compose.promote.fixture-evidence :as fixture]
            [hive-compose.promote.why :as why]
            [hive-dsl.result :as r]
            [hive-test.evidence :as evidence])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

;; SPDX-License-Identifier: MIT

(defn- succeed! [result]
  (if (r/ok? result)
    (:ok result)
    (throw (ex-info "Fixture Compose command failed" result))))

(defn- fetch-logs [engine profile line-count]
  (let [deadline (+ (System/nanoTime) 12000000000)]
    (loop []
      (let [out (:out (succeed! (port/-logs engine profile ["writer"] 20)))
            logs (why/split-compose-logs out)]
        (cond
          (= line-count (count (str/split-lines (get logs "writer" "")))) logs
          (< (System/nanoTime) deadline) (do (Thread/sleep 100) (recur))
          :else (throw (ex-info "The fixture did not emit its log lines" {:projects (keys logs)})))))))

(defn- with-compose-logs [lines use-logs!]
  (let [root (doto (io/file "target/fixture-log-provenance") .mkdirs)
        dir (.toFile (Files/createTempDirectory (.toPath root) "logs-" (make-array FileAttribute 0)))
        manifest (io/file dir "compose.json")
        project (str "hc-log-provenance-" (random-uuid))
        profile {:profile/id project :profile/project project :profile/timestamps? true
                 :profile/dir (.getAbsolutePath dir) :profile/files ["compose.json"]}
        engine (cli/make-engine {:compose/timeout-ms 10000 :compose/up-timeout-ms 30000})
        service {"image" "alpine:3.19" "pull_policy" "never" "network_mode" "none"
                 "entrypoint" ["/bin/busybox" "printf"]
                 "command" (into ["%s\\n"] lines)}]
    (try
      (spit manifest (json/write-str {"services" {"writer" service}}))
      (let [started (System/currentTimeMillis)]
        (try
          (succeed! (port/-up! engine profile ["writer"]))
          (let [logs (fetch-logs engine profile (count lines))]
            (use-logs! logs [started (System/currentTimeMillis)]))
          (finally (succeed! (port/-down! engine profile ["writer"])))))
      (finally
        (io/delete-file manifest true)
        (io/delete-file dir true)))))

(deftest ^:integration only-the-owning-case-in-compose-logs-becomes-evidence
  (let [run (str (random-uuid))
        identity "hive.operation=op/update hive.artifact.revision=6 hive.request.id=request-1"
        lines [(str "hive.run.id=" run " case-a-shadow " identity)
               (str "test.id=confirmed hive.run.id=" run " " identity)
               (str "test.id=confirmed hive.run.id=foreign " identity)
               (str "hive.run.id=" run " test.id=neighbor message=\"mentioned case-a\" " identity)]
        check {:check/id :check/log :check/operation :op/update :check/revision 6
               :check/request "request-1" :check/layer :infrastructure :check/want :present}]
    (with-compose-logs
      lines
      (fn [logs window]
        (let [joins (fixture/log-joins logs {:run run :test-ids ["case-a" "confirmed"]
                                            :window window :slack-ms 2000})
              translated (fn [case]
                           (fixture/->evidence-run {:fixture/joins joins} run
                                                  {:case->check {case :check/log}}))]
          (is (= ["writer"] (vec (keys logs))))
          (is (= ["confirmed"] (mapv :join/test-id joins)))
          (is (= [1] (mapv :join/lines joins)))
          (is (= :passed (:report/status (evidence/diagnose run [check] (translated "confirmed")))))
          (is (= :incomplete (:report/status (evidence/diagnose run [check] (translated "case-a"))))))))))
