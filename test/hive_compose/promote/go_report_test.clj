(ns hive-compose.promote.go-report-test
  "The `go test -json` reader: a synthetic stream shaped like a real host
   pass (two packages, 64 pass, 1 fail, 1 skip, subtests, OutputType frame /
   error / error-continue, then the package fail that follows the failed
   test), a build failure as go 1.24 reports it, truncation, and the law
   over generated event streams."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [hive-compose.boundary.report :as br]
            [hive-compose.promote.report :as report]
            [hive-compose.promote.suite :as suite]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

;; beside reports/, not in it: report_test reads every file under reports/
(defn- fixture [f] (slurp (io/resource (str "go-reports/" f))))

(def ^:private sync-pkg "example.com/acme/e2e/sync")

(deftest a-host-pass-reads-case-for-case
  (let [res (br/parse (fixture "go-test-e2e-sync.jsonl"))
        rep (:ok res)
        by (into {} (map (juxt :case/name :case/status)) (:report/cases rep))]
    (is (r/ok? res) (pr-str (dissoc res :message)))
    (is (report/valid-report? rep))
    (is (= :go-test-json (:report/format rep)) ":auto detects it")
    (is (= {:passed 64 :failed 1 :error 0 :skipped 1} (:report/totals rep)))
    (is (= 66 (count (:report/cases rep))))
    (is (= {"TestReverseLegNewRecord" :failed "TestHardGuardDisabled" :skipped}
           (into {} (remove (comp #{:passed} val)) by)))
    (testing "the package fail that FOLLOWS a failed test is that test's, not could-not-run"
      (is (not (r/err? res))))
    (let [bad (first (report/failed-cases rep))]
      (is (= (str sync-pkg "/TestReverseLegNewRecord") (:case/id bad)))
      (is (= sync-pkg (:case/classname bad)))
      (is (= 23.19 (:case/time-s bad)))
      (is (str/includes? (:case/message bad) "new record should have reached the source store"))
      (is (str/ends-with? (:case/message bad) "--- FAIL: TestReverseLegNewRecord (23.19s)"))
      (is (not (str/includes? (:case/message bad) "=== RUN")) "frame lines are not the message"))
    (is (str/includes? (:case/message (first (filter #(= :skipped (:case/status %)) (:report/cases rep))))
                       "hard-guard assertion N/A"))
    (testing "subtests are cases of their own, their parent too"
      (is (= :passed (get by "TestUtil003/token_401")))
      (is (= :passed (get by "TestUtil003"))))
    (testing "a cell over it fails (exit 1), never could-not-run"
      (is (= {:status :failed :reason :cases/failed} (suite/cell-verdict 1 res {:report-required? true}))))))

(deftest a-package-failing-with-no-failed-test-could-not-run
  (testing "a build failure (go 1.24 build-output, FailedBuild)"
    (let [res (br/parse (fixture "go-test-build-fail.jsonl") :go-test-json)]
      (is (= :report/package-failed (:error res)))
      (is (= ["example.com/shop/cart"] (:packages res)))
      (is (str/includes? (:message res) "undefined: Totl") "the build output names why")
      (is (= {:status :error :reason :report/package-failed} (suite/cell-verdict 1 res {:report-required? true})))))
  (testing "a panic outside a test, a TestMain exit"
    (let [res (report/parse-go-test-json
               (str "{\"Action\":\"start\",\"Package\":\"p\"}\n"
                    "{\"Action\":\"output\",\"Package\":\"p\",\"Output\":\"TestMain: db unreachable\\n\"}\n"
                    "{\"Action\":\"output\",\"Package\":\"p\",\"Output\":\"FAIL\\tp\\t0.01s\\n\"}\n"
                    "{\"Action\":\"fail\",\"Package\":\"p\",\"Elapsed\":0.01}\n"))]
      (is (= :report/package-failed (:error res)))
      (is (str/includes? (:message res) "TestMain: db unreachable"))))
  (testing "a test that panicked or timed out never ends: the package failed under it"
    (let [res (report/parse-go-test-json
               (str "{\"Action\":\"run\",\"Package\":\"p\",\"Test\":\"TestA\"}\n"
                    "{\"Action\":\"output\",\"Package\":\"p\",\"Test\":\"TestA\",\"Output\":\"panic: test timed out after 30m0s\\n\"}\n"
                    "{\"Action\":\"fail\",\"Package\":\"p\",\"Elapsed\":1800}\n"))]
      (is (= :report/package-failed (:error res)))
      (is (str/includes? (:message res) "TestA")))))

(deftest a-truncated-stream-is-malformed
  (let [lines (str/split-lines (fixture "go-test-e2e-sync.jsonl"))]
    (testing "cut before its package's end"
      (let [res (br/parse (str/join "\n" (take 100 lines)) :go-test-json)]
        (is (= [:report/malformed :go/unfinished-package] [(:error res) (:reason res)]))
        (is (= {:status :error :reason :report/malformed} (suite/cell-verdict 0 res {})))))
    (testing "cut inside a JSON line"
      (let [res (br/parse (str (str/join "\n" (take 30 lines)) "\n{\"Time\":\"2026-11-23T13:1") :go-test-json)]
        (is (= [:report/malformed :go/bad-json 31] [(:error res) (:reason res) (:line res)])))))
  (testing "a test with run and no end in a package that passed"
    (is (= :go/unfinished-test
           (:reason (report/parse-go-test-json
                     (str "{\"Action\":\"run\",\"Package\":\"p\",\"Test\":\"TestA\"}\n"
                          "{\"Action\":\"pass\",\"Package\":\"p\"}\n"))))))
  (testing "no event at all"
    (is (= :go/no-events (:reason (report/parse-go-test-json "go: downloading x v1.0.0\n"))))))

(deftest non-json-lines-of-the-go-command-are-tolerated
  (let [res (report/parse-go-test-json
             (str "go: downloading example.com/x v1.2.3\n"
                  "{\"Action\":\"run\",\"Package\":\"p\",\"Test\":\"TestA\"}\n"
                  "{\"Action\":\"pass\",\"Package\":\"p\",\"Test\":\"TestA\",\"Elapsed\":0.5}\n"
                  "{\"Action\":\"pass\",\"Package\":\"p\",\"Elapsed\":0.5}\n"))]
    (is (r/ok? res))
    (is (= [["p/TestA" :passed 0.5]] (map (juxt :case/id :case/status :case/time-s) (:report/cases (:ok res))))))
  (is (= :go/not-an-event (:reason (report/parse-go-test-json "{\"Time\":\"x\"}\n")))
      "a JSON object that is no event is not go's"))

(deftest auto-detects-only-go-events-and-reads-only-jsonl-files
  (is (= :go-test-json (report/detect-format "{\"Action\":\"start\",\"Package\":\"p\"}")))
  (is (= :go-test-json (report/detect-format "go: downloading x\n{\"Action\":\"start\",\"Package\":\"p\"}")))
  (is (nil? (report/detect-format "{\"name\":\"pkg\",\"version\":\"1.0.0\"}")) "a package.json is not a report")
  (let [dir (str (java.nio.file.Files/createTempDirectory "hc-go" (make-array java.nio.file.attribute.FileAttribute 0)))]
    (spit (io/file dir "go.jsonl") (fixture "go-test-e2e-sync.jsonl"))
    (spit (io/file dir "package.json") "{\"name\":\"x\"}")
    (is (= ["go.jsonl"] (mapv #(.getName ^java.io.File %) (br/report-files dir))))
    (is (= {:passed 64 :failed 1 :error 0 :skipped 1}
           (get-in (br/read-reports dir) [:ok :report/totals])))))

;; ---------------------------------------------------------------------------
;; The law over generated streams: every test that ended maps to exactly its
;; verdict; a stream with a failed or unfinished test never passes a cell.

(def ^:private gen-test
  (gen/tuple (gen/elements [:passed :failed :skipped :unfinished])
             gen/boolean                                     ;; a subtest?
             (gen/vector (gen/elements ["log line\n" "    x_test.go:9: got 2\n" "{not json}\n"]) 0 3)))

(def ^:private gen-pkg
  (gen/tuple (gen/vector gen-test 0 5)
             (gen/frequency [[9 (gen/return false)] [1 (gen/return true)]])))   ;; cut before its end?

(defn- ev [m] (json/write-str m))

(defn- test-name [i sub?] (if sub? (str "TestP" i "/case_" i) (str "Test" i)))

(defn- render-pkg
  "go's events for package `p`: per test run, frame, its lines, its end
   (none when unfinished), then the package's end (fail when a test failed
   or never ended, skip with no test, else pass), dropped when `cut?`."
  [p [tests cut?] stray?]
  (let [action {:passed "pass" :failed "fail" :skipped "skip"}
        body (mapcat (fn [i [st sub? outs]]
                       (let [t (test-name i sub?)]
                         (concat [(ev {"Action" "run" "Package" p "Test" t})
                                  (ev {"Action" "output" "Package" p "Test" t "Output" (str "=== RUN   " t "\n")})]
                                 (map #(ev {"Action" "output" "Package" p "Test" t "Output" %}) outs)
                                 (when stray? ["go: downloading example.com/y v0.1.0"])
                                 (when-let [a (action st)]
                                   [(ev {"Action" a "Package" p "Test" t "Elapsed" 0.25})]))))
                     (range) tests)
        sts (set (map first tests))
        end (cond (or (:failed sts) (:unfinished sts)) "fail" (empty? tests) "skip" :else "pass")]
    (concat [(ev {"Action" "start" "Package" p})] body
            (when-not cut? [(ev {"Action" end "Package" p "Elapsed" 1.5})]))))

(defspec every-stream-maps-to-exactly-its-terminal-verdicts 300
  (prop/for-all [pkgs (gen/vector gen-pkg 1 3)
                 stray? gen/boolean]
    (let [names (map #(str "example.com/m/p" %) (range))
          text (str/join "\n" (mapcat (fn [p pk] (render-pkg p pk stray?)) names pkgs))
          res (report/parse-go-test-json text)
          tests (for [[p [ts _]] (map vector names pkgs) [i [st sub?]] (map-indexed vector ts)]
                  [(str p "/" (test-name i sub?)) st])
          cut? (some second pkgs)
          unfinished? (some #(= :unfinished (second %)) tests)
          failed? (some #(= :failed (second %)) tests)
          verdict (suite/cell-verdict (if (or failed? unfinished?) 1 0) res {:report-required? true})]
      (and
       (cond
         cut? (= [:report/malformed :go/unfinished-package] [(:error res) (:reason res)])
         unfinished? (= :report/package-failed (:error res))
         :else (and (r/ok? res)
                    (report/valid-report? (:ok res))
                    (= tests (map (juxt :case/id :case/status) (:report/cases (:ok res))))))
       ;; the law: a failed or unfinished test, or a truncated stream, never passes
       (if (or cut? unfinished? failed?)
         (not= :passed (:status verdict))
         true)))))

(defspec go-parse-never-throws 300
  (prop/for-all [lines (gen/vector (gen/one-of [gen/string-ascii
                                                (gen/elements ["{" "{}" "{\"Action\":1}" "{\"Action\":\"run\"}"
                                                               "{\"Action\":\"fail\",\"Package\":\"p\"}"
                                                               "{\"Action\":\"run\",\"Package\":\"p\",\"Test\":\"T\"}"
                                                               "{\"Action\":\"pass\",\"Package\":\"p\",\"Test\":\"T\"}"
                                                               "[1,2]" "null"])])
                                   0 12)]
    (let [res (try (report/parse-go-test-json (str/join "\n" lines)) (catch Throwable t {:thrown t}))]
      (and (not (:thrown res))
           (or (and (r/ok? res) (report/valid-report? (:ok res)))
               (#{:report/malformed :report/package-failed} (:error res)))))))
